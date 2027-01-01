// This file Copyright © Transmission authors and contributors.
// It may be used under GPLv2 (SPDX: GPL-2.0-only), GPLv3 (SPDX: GPL-3.0-only),
// or any future license endorsed by Mnemosyne LLC.
// License text can be found in the licenses/ folder.

#pragma once

#ifndef __TRANSMISSION__
#error only libtransmission should #include this header.
#endif

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <unordered_map>
#include <vector>

#include "libtransmission/block-info.h"
#include "libtransmission/types.h"

namespace tr
{

// Times the blocks requested from one peer, to decide when a request
// is overdue and how many requests to keep outstanding.
//
// Sequential downloads use short limits so that a seek takes effect quickly.
// Both limits grow with the peer's response time, so that a peer which is
// merely slow to answer is neither cancelled nor left idle.
//
// Their queue is sized from how long each answer took. A peer that could send
// more answers in its response time, so it is asked for more. Once requests
// wait behind each other, the wait shows how many the peer can keep up with.
// The queue is cut short now and then to tell waiting from response time.
class PeerRequestTimer
{
public:
    using Clock = std::chrono::steady_clock;
    using Duration = std::chrono::milliseconds;

    static auto constexpr Timeout = Duration{ 25000 };
    static auto constexpr SequentialTimeout = Duration{ 3000 };

    static auto constexpr QueueDuration = Duration{ 10000 };
    static auto constexpr SequentialQueueDuration = Duration{ 1000 };

    static auto constexpr MinQueueSize = size_t{ 32U };
    // Any faster, and the queue could grow past what the peer can send before
    // the requests are overdue.
    static auto constexpr SequentialQueueGrowth = size_t{ 3U };

    // How many blocks to keep requested from a peer that sends at this rate.
    [[nodiscard]] size_t queue_size(uint64_t const bytes_per_second, bool const is_sequential) const noexcept
    {
        return is_sequential ? sequential_queue_size_ : std::max(blocks_in(QueueDuration, bytes_per_second), MinQueueSize);
    }

    // How long the latest answer took, including its wait behind earlier requests.
    [[nodiscard]] std::optional<Duration> delivery_time() const noexcept
    {
        return delivery_time_;
    }

    void on_sent(tr_block_index_t const block, Clock::time_point const now, bool const is_sequential)
    {
        auto const queue_size = std::size(requests_) + 1U;
        requests_.insert_or_assign(
            block,
            Request{
                .sent_at = now,
                .timeout = is_sequential ? sequential_timeout() : Timeout,
                .max_wait = is_sequential ? sequential_max_wait() : Timeout,
                .is_sequential = is_sequential,
                .queue_size = queue_size,
            });
    }

    void on_received(tr_block_index_t const block, Clock::time_point const now)
    {
        auto const request = requests_.extract(block);

        // This may be a late answer to the request that timed out, even if the block
        // has been requested again. Either way it says nothing about the newer request.
        if (auto const timed_out = timed_out_.extract(block); timed_out)
        {
            last_answer_ = { .sent_at = timed_out.mapped(), .received_at = now };
            return;
        }

        if (!request)
        {
            return;
        }

        last_answer_ = { .sent_at = request.mapped().sent_at, .received_at = now };
        on_answered(request.mapped(), now);
    }

    // The peer won't be answering this request.
    void on_dropped(tr_block_index_t const block)
    {
        requests_.erase(block);
    }

    // The peer dropped all requests.
    void clear()
    {
        requests_.clear();
        timed_out_.clear();
    }

    // Starts over with one block, for when the earlier size may no longer suit the peer.
    void forget_queue()
    {
        n_measured_ = 0U;
        best_queue_size_ = 0U;
        sequential_queue_size_ = 1U;
    }

    // Stops timing the overdue requests and returns their blocks.
    [[nodiscard]] std::vector<tr_block_index_t> take_overdue(Clock::time_point const now)
    {
        auto overdue = std::vector<tr_block_index_t>{};
        auto const current_timeout = sequential_timeout();
        auto back_off = false;

        for (auto const& [block, request] : requests_)
        {
            if (now >= deadline(request))
            {
                overdue.push_back(block);
                back_off |= request.is_sequential && request.timeout >= current_timeout;
            }
        }

        for (auto const block : overdue)
        {
            timed_out_.try_emplace(block, requests_.extract(block).mapped().sent_at);
        }

        if (back_off)
        {
            backoff_ = std::min(backoff_ * 2, MaxBackoff);
            forget_queue();
        }

        std::ranges::sort(overdue);
        return overdue;
    }

private:
    struct Request
    {
        Clock::time_point sent_at;
        Duration timeout;
        Duration max_wait;
        bool is_sequential;
        size_t queue_size; // including this request
    };

    struct Answer
    {
        Clock::time_point sent_at;
        Clock::time_point received_at;
    };

    [[nodiscard]] static constexpr size_t blocks_in(Duration const duration, uint64_t const bytes_per_second) noexcept
    {
        return bytes_per_second * static_cast<uint64_t>(duration.count()) / 1000U / tr_block_info::BlockSize;
    }

    [[nodiscard]] Duration sequential_timeout() const noexcept
    {
        auto const timeout = SequentialTimeout + 2 * response_time_;
        return std::min(timeout * backoff_, Timeout);
    }

    [[nodiscard]] Duration sequential_max_wait() const noexcept
    {
        auto const queue_duration = SequentialQueueDuration + response_time_;
        return std::min(sequential_timeout() + queue_duration, Timeout);
    }

    [[nodiscard]] Clock::time_point deadline(Request const& request) const noexcept
    {
        // While the peer is still answering requests sent before this one,
        // this one is waiting its turn.
        auto const is_queued = last_answer_ && last_answer_->sent_at <= request.sent_at;
        auto const waiting_since = is_queued ? std::max(request.sent_at, last_answer_->received_at) : request.sent_at;
        return std::min(waiting_since + request.timeout, request.sent_at + request.max_wait);
    }

    [[nodiscard]] static constexpr Duration to_duration(Clock::duration const duration) noexcept
    {
        return std::chrono::duration_cast<Duration>(duration);
    }

    void on_answered(Request const& request, Clock::time_point const now)
    {
        auto const elapsed = to_duration(now - request.sent_at);
        delivery_time_ = elapsed;
        backoff_ = 1;

        if (is_measuring())
        {
            if (request.queue_size <= MeasureQueueSize)
            {
                on_measured(elapsed, now);
            }
            return;
        }

        // Requests that were sent while the queue was being measured or filling up
        // had a shorter wait than the queue now has.
        if (request.sent_at < measured_at_ || request.queue_size < std::size(requests_))
        {
            return;
        }

        // The first answers can be unusually slow.
        response_time_ = std::min(response_time_, elapsed);

        // If the request hardly had to wait, there's no telling yet how many the peer can keep up with.
        auto const largest = request.queue_size * SequentialQueueGrowth;
        if (elapsed < response_time_ + SequentialQueueDuration / 10)
        {
            sequential_queue_size_ = largest;
            return;
        }

        auto const target = response_time_ + SequentialQueueDuration;
        sequential_queue_size_ = std::min(largest, scale(request.queue_size, target, elapsed));
        if (sequential_queue_size_ >= best_queue_size_)
        {
            best_queue_size_ = sequential_queue_size_;
            best_queue_target_ = target;
        }

        // A queue that keeps shrinking means that the peer either sends less or takes longer to answer.
        auto const interval = std::max(MinMeasureInterval, 10 * response_time_);
        auto const has_shrunk = sequential_queue_size_ < best_queue_size_ * 3U / 4U;
        auto const is_short = sequential_queue_size_ <= MeasureQueueSize * SequentialQueueGrowth;
        if (now >= measured_at_ + (has_shrunk ? interval : 6 * interval) && (has_shrunk || !is_short))
        {
            size_before_measuring_ = sequential_queue_size_;
            n_measured_ = 0U;
            sequential_queue_size_ = MeasureQueueSize;
        }
    }

    [[nodiscard]] static size_t scale(size_t const queue_size, Duration const target, Duration const elapsed)
    {
        auto const n_blocks = static_cast<double>(queue_size) * target.count() / elapsed.count();
        return std::max(static_cast<size_t>(std::lround(n_blocks)), size_t{ 1U });
    }

    // Response time can only be told apart from waiting time while the queue is short.
    [[nodiscard]] bool is_measuring() const noexcept
    {
        return n_measured_ < MeasureQueueSize;
    }

    [[nodiscard]] size_t queue_size_after_measuring() const
    {
        auto const target = response_time_ + SequentialQueueDuration;
        if (best_queue_size_ == 0U)
        {
            return std::min(
                MeasureQueueSize * SequentialQueueGrowth,
                scale(MeasureQueueSize, target, std::max(response_time_, Duration{ 1 })));
        }

        // If the peer takes longer to answer, then that is why the queue shrank.
        // Otherwise the peer sends less than it did.
        auto const is_slower_to_answer = target > best_queue_target_ + SequentialQueueDuration / 2;
        return is_slower_to_answer ? scale(best_queue_size_, target, best_queue_target_) : size_before_measuring_;
    }

    void on_measured(Duration const elapsed, Clock::time_point const now)
    {
        response_time_ = n_measured_ == 0U ? elapsed : std::max(response_time_, elapsed);
        sequential_queue_size_ = MeasureQueueSize;
        if (++n_measured_ == MeasureQueueSize)
        {
            measured_at_ = now;
            sequential_queue_size_ = queue_size_after_measuring();
            best_queue_size_ = 0U;
        }
    }

    static auto constexpr MaxBackoff = 16;
    static auto constexpr MeasureQueueSize = size_t{ 3U };
    static auto constexpr MinMeasureInterval = Duration{ 10000 };

    std::unordered_map<tr_block_index_t, Request> requests_;

    // when blocks whose answer may still arrive were first requested
    std::unordered_map<tr_block_index_t, Clock::time_point> timed_out_;

    std::optional<Answer> last_answer_;
    std::optional<Duration> delivery_time_;
    Duration response_time_ = Duration::zero();
    size_t sequential_queue_size_ = 1U;

    size_t n_measured_ = 0U;
    Clock::time_point measured_at_;
    size_t size_before_measuring_ = 0U;
    size_t best_queue_size_ = 0U; // since the last measurement
    Duration best_queue_target_ = SequentialQueueDuration;

    int backoff_ = 1; // doubles with each timeout until the peer answers in time
};

} // namespace tr
