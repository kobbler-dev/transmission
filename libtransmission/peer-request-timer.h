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
    static auto constexpr SequentialMinQueueSize = size_t{ 4U };

    static auto constexpr MeasureInterval = Duration{ 10000 };

    // How many blocks to keep requested from a peer that sends at this rate.
    [[nodiscard]] size_t queue_size(uint64_t bytes_per_second, bool const is_sequential, Clock::time_point const now)
    {
        if (!is_sequential)
        {
            return std::max(blocks_in(QueueDuration, bytes_per_second), MinQueueSize);
        }

        // Risk only one block on a peer that has yet to send any.
        if (!response_time_)
        {
            return 1U;
        }

        // Response time can only be told apart from queueing time when the queue is short.
        if (now >= measure_at_)
        {
            return SequentialMinQueueSize;
        }

        // The short queue also lowers the rate, so go by the earlier one until that has passed.
        if (now < rate_dip_ends_at_)
        {
            bytes_per_second = std::max(bytes_per_second, bytes_per_second_);
        }
        bytes_per_second_ = bytes_per_second;

        return std::max(blocks_in(SequentialQueueDuration + *response_time_, bytes_per_second), SequentialMinQueueSize);
    }

    void on_sent(tr_block_index_t const block, Clock::time_point const now, bool const is_sequential)
    {
        auto const queue_is_short = std::size(requests_) < SequentialMinQueueSize;
        requests_.insert_or_assign(
            block,
            Request{
                .sent_at = now,
                .timeout = is_sequential ? sequential_timeout() : Timeout,
                .max_wait = is_sequential ? sequential_max_wait() : Timeout,
                .is_sequential = is_sequential,
                .queue_is_short = queue_is_short,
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

        auto const sent_at = request.mapped().sent_at;
        last_answer_ = { .sent_at = sent_at, .received_at = now };
        if (request.mapped().queue_is_short)
        {
            set_response_time(std::chrono::duration_cast<Duration>(now - sent_at), now);
        }
    }

    // The peer won't be answering this request.
    void on_dropped(tr_block_index_t const block)
    {
        requests_.erase(block);
    }

    void clear()
    {
        requests_.clear();
        timed_out_.clear();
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
            measure_at_ = now;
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
        bool queue_is_short;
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
        auto const timeout = SequentialTimeout + 2 * response_time_.value_or(Duration::zero());
        return std::min(timeout * backoff_, Timeout);
    }

    [[nodiscard]] Duration sequential_max_wait() const noexcept
    {
        auto const queue_duration = SequentialQueueDuration + response_time_.value_or(Duration::zero());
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

    void set_response_time(Duration const elapsed, Clock::time_point const now)
    {
        if (now >= measure_at_)
        {
            rate_dip_ends_at_ = now + RateWindow + elapsed;
        }

        response_time_ = elapsed;
        measure_at_ = now + std::max(MeasureInterval, 10 * elapsed);
        backoff_ = 1;
    }

    static auto constexpr MaxBackoff = 16;

    // how far back tr_bandwidth looks to work out a rate
    static auto constexpr RateWindow = Duration{ 2000 };

    std::unordered_map<tr_block_index_t, Request> requests_;

    // when blocks whose answer may still arrive were first requested
    std::unordered_map<tr_block_index_t, Clock::time_point> timed_out_;

    std::optional<Answer> last_answer_;
    std::optional<Duration> response_time_;
    Clock::time_point measure_at_;
    int backoff_ = 1; // doubles with each timeout until the peer answers in time

    uint64_t bytes_per_second_ = 0U;
    Clock::time_point rate_dip_ends_at_;
};

} // namespace tr
