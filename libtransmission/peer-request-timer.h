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
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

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

    void on_sent(tr_block_index_t const block, Clock::time_point const now, bool const is_sequential)
    {
        auto const queue_is_short = std::size(requests_) < SequentialMinQueueSize;
        requests_.insert_or_assign(
            block,
            Request{
                .sent_at = now,
                .timeout = is_sequential ? sequential_timeout() : Timeout,
                .is_sequential = is_sequential,
                .queue_is_short = queue_is_short,
                .is_retry = timed_out_.contains(block),
            });
    }

    void on_received(tr_block_index_t const block, Clock::time_point const now)
    {
        timed_out_.erase(block);

        auto const iter = requests_.find(block);
        if (iter == std::end(requests_))
        {
            return;
        }

        auto const request = iter->second;
        requests_.erase(iter);
        last_answer_ = { .sent_at = request.sent_at, .received_at = now };

        // There's no telling which of the requests a retried block answers.
        if (!request.is_retry)
        {
            update_response_time(request, std::chrono::duration_cast<Duration>(now - request.sent_at));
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
            requests_.erase(block);
            timed_out_.insert(block);
        }

        if (back_off)
        {
            backoff_ = std::min(backoff_ * 2, MaxBackoff);
        }

        std::ranges::sort(overdue);
        return overdue;
    }

    // How long the peer should be kept busy by the requests it has.
    [[nodiscard]] Duration queue_duration(bool const is_sequential) const noexcept
    {
        return is_sequential ? SequentialQueueDuration + response_time_.value_or(Duration::zero()) : QueueDuration;
    }

    [[nodiscard]] size_t min_queue_size(bool const is_sequential) const noexcept
    {
        if (!is_sequential)
        {
            return MinQueueSize;
        }

        // Risk only one block on a peer that has yet to send any.
        return response_time_ ? SequentialMinQueueSize : 1U;
    }

private:
    struct Request
    {
        Clock::time_point sent_at;
        Duration timeout;
        bool is_sequential;
        bool queue_is_short;
        bool is_retry;
    };

    struct Answer
    {
        Clock::time_point sent_at;
        Clock::time_point received_at;
    };

    [[nodiscard]] Duration sequential_timeout() const noexcept
    {
        auto const timeout = SequentialTimeout + 2 * response_time_.value_or(Duration::zero());
        return std::min(timeout * backoff_, Timeout);
    }

    [[nodiscard]] Clock::time_point deadline(Request const& request) const noexcept
    {
        // While the peer is still answering requests sent before this one,
        // this one is waiting its turn.
        auto const is_queued = last_answer_ && last_answer_->sent_at <= request.sent_at;
        auto const waiting_since = is_queued ? std::max(request.sent_at, last_answer_->received_at) : request.sent_at;
        return std::min(waiting_since + request.timeout, request.sent_at + Timeout);
    }

    void update_response_time(Request const& request, Duration const elapsed)
    {
        backoff_ = 1;

        // Time spent behind a long queue isn't response time,
        // so a request sent then can only show that the estimate is too high.
        if (!response_time_ || request.queue_is_short || elapsed < *response_time_)
        {
            response_time_ = elapsed;
        }
    }

    static auto constexpr MaxBackoff = 8;

    std::unordered_map<tr_block_index_t, Request> requests_;

    // blocks whose first answer may still arrive
    std::unordered_set<tr_block_index_t> timed_out_;

    std::optional<Answer> last_answer_;
    std::optional<Duration> response_time_;
    int backoff_ = 1; // doubles with each timeout until the peer answers in time
};

} // namespace tr
