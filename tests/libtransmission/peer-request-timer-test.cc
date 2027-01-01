// This file Copyright © Transmission authors and contributors.
// It may be used under GPLv2 (SPDX: GPL-2.0-only), GPLv3 (SPDX: GPL-3.0-only),
// or any future license endorsed by Mnemosyne LLC.
// License text can be found in the licenses/ folder.

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <deque>
#include <functional>
#include <random>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <libtransmission/transmission.h>

#include <libtransmission/block-info.h>
#include <libtransmission/peer-request-timer.h>
#include <libtransmission/types.h>

using namespace std::literals;

namespace tr::test
{

class PeerRequestTimerTest : public ::testing::Test
{
protected:
    using Blocks = std::vector<tr_block_index_t>;

    static auto constexpr Sequential = true;
    static auto constexpr Normal = false;

    void send(Blocks const& blocks, bool const is_sequential = Sequential)
    {
        for (auto const block : blocks)
        {
            timer_.on_sent(block, now_, is_sequential);
        }
    }

    void receive(Blocks const& blocks)
    {
        for (auto const block : blocks)
        {
            timer_.on_received(block, now_);
        }
    }

    // One request at a time, so that the answer is a clean measurement.
    void answerIn(PeerRequestTimer::Duration const response_time)
    {
        send({ 999U });
        now_ += response_time;
        receive({ 999U });
    }

    [[nodiscard]] Blocks overdueAfter(PeerRequestTimer::Duration const elapsed)
    {
        now_ += elapsed;
        return timer_.take_overdue(now_);
    }

    [[nodiscard]] size_t queueSize() const
    {
        return timer_.queue_size(0U, Sequential);
    }

    // Worked out from the timeout that it leads to.
    void expectResponseTime(PeerRequestTimer::Duration const expected)
    {
        auto timer = timer_;
        timer.clear();
        timer.on_sent(1U, now_, Sequential);
        auto const timeout = PeerRequestTimer::SequentialTimeout + 2 * expected;
        EXPECT_EQ(Blocks{}, timer.take_overdue(now_ + timeout - 1ms));
        EXPECT_EQ(Blocks{ 1U }, timer.take_overdue(now_ + timeout));
    }

    struct Transfer
    {
        int blocks_per_second = 0;
        size_t longest_queue = 0U;
        size_t n_overdue = 0U;
    };

    void startOver()
    {
        timer_ = {};
        pending_.clear();
        sent_last_ = now_;
    }

    // A peer that answers each request `latency()` after it arrives, in order,
    // and can send this many blocks a second.
    Transfer simulate(
        std::function<PeerRequestTimer::Duration()> const& latency,
        int const max_blocks_per_second,
        std::chrono::seconds const duration)
    {
        auto transfer = Transfer{};
        auto n_received = 0;
        auto const end = now_ + duration;
        while (now_ < end)
        {
            while (std::size(pending_) < queueSize())
            {
                sent_last_ = std::max(sent_last_ + 1000ms / max_blocks_per_second, now_ + latency());
                pending_.emplace_back(next_block_, sent_last_);
                send({ next_block_++ });
            }

            transfer.longest_queue = std::max(transfer.longest_queue, std::size(pending_));
            now_ = pending_.front().second;
            transfer.n_overdue += std::size(timer_.take_overdue(now_));
            receive({ pending_.front().first });
            pending_.pop_front();
            ++n_received;
        }

        transfer.blocks_per_second = n_received / static_cast<int>(duration.count());
        return transfer;
    }

    Transfer simulate(
        PeerRequestTimer::Duration const latency,
        int const max_blocks_per_second,
        std::chrono::seconds const duration)
    {
        return simulate([latency]() { return latency; }, max_blocks_per_second, duration);
    }

    PeerRequestTimer timer_;
    PeerRequestTimer::Clock::time_point now_;

    // what the simulated peer has yet to send, and when it will
    std::deque<std::pair<tr_block_index_t, PeerRequestTimer::Clock::time_point>> pending_;
    PeerRequestTimer::Clock::time_point sent_last_;
    tr_block_index_t next_block_ = 1000U;
};

TEST_F(PeerRequestTimerTest, normalLimitsIgnoreResponseTime)
{
    answerIn(2s);

    EXPECT_EQ(32U, timer_.queue_size(0U, Normal));
    EXPECT_EQ(1000U, timer_.queue_size(100U * tr_block_info::BlockSize, Normal));
    send({ 1U }, Normal);
    EXPECT_EQ(Blocks{}, overdueAfter(24999ms));
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(1ms));
}

TEST_F(PeerRequestTimerTest, asksNewPeerForOneBlockUntilItAnswers)
{
    EXPECT_EQ(1U, queueSize());
    send({ 1U });
    EXPECT_EQ(Blocks{}, overdueAfter(2999ms));
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(1ms));
    EXPECT_EQ(1U, queueSize());

    answerIn(0ms);
    EXPECT_EQ(PeerRequestTimer::SequentialQueueGrowth, queueSize());
}

TEST_F(PeerRequestTimerTest, queueHoldsOneSecondPlusResponseTime)
{
    struct TestCase
    {
        PeerRequestTimer::Duration latency;
        int blocks_per_second;
        size_t longest_queue;
    };

    static auto constexpr TestCases = std::array{
        TestCase{ .latency = 30ms, .blocks_per_second = 200, .longest_queue = 207U },
        TestCase{ .latency = 2000ms, .blocks_per_second = 100, .longest_queue = 303U },
        TestCase{ .latency = 5000ms, .blocks_per_second = 50, .longest_queue = 303U },
        TestCase{ .latency = 0ms, .blocks_per_second = 4, .longest_queue = 9U },
    };

    for (auto const& [latency, blocks_per_second, longest_queue] : TestCases)
    {
        startOver();
        answerIn(latency);
        EXPECT_EQ(0U, simulate(latency, blocks_per_second, 90s).n_overdue);

        auto const settled = simulate(latency, blocks_per_second, 300s);
        EXPECT_LE(blocks_per_second * 3 / 4, settled.blocks_per_second);
        EXPECT_GE(longest_queue, settled.longest_queue);
        EXPECT_EQ(0U, settled.n_overdue);
    }
}

TEST_F(PeerRequestTimerTest, queueFollowsPeersSpeed)
{
    for (auto const blocks_per_second : { 200, 100, 200 })
    {
        simulate(30ms, blocks_per_second, 30s);
        auto const settled = simulate(30ms, blocks_per_second, 30s);
        EXPECT_LE(blocks_per_second * 9 / 10, settled.blocks_per_second);
        EXPECT_GE(static_cast<size_t>(blocks_per_second) * 11U / 10U, settled.longest_queue);
    }
}

TEST_F(PeerRequestTimerTest, peerThatTakesLongerToAnswerKeepsItsSpeed)
{
    for (auto const latency : { 1060ms, 1100ms, 1200ms, 2000ms })
    {
        startOver();
        simulate(30ms, 200, 30s);
        simulate(latency, 200, 30s);
        EXPECT_LE(180, simulate(latency, 200, 300s).blocks_per_second);
    }
}

TEST_F(PeerRequestTimerTest, peerThatAnswersUnevenlyKeepsItsSpeed)
{
    auto rng = std::minstd_rand{ 1U };
    for (auto const& [shortest, longest] : { std::pair{ 30, 1000 }, std::pair{ 30, 2000 }, std::pair{ 1000, 3000 } })
    {
        startOver();
        auto const latency = [&rng, shortest, longest]()
        {
            return PeerRequestTimer::Duration{ shortest + static_cast<int>(rng() % static_cast<unsigned>(longest - shortest)) };
        };
        simulate(latency, 200, 30s);
        EXPECT_LE(140, simulate(latency, 200, 600s).blocks_per_second);
    }
}

TEST_F(PeerRequestTimerTest, peerThatGotSlowerIsNotOverloadedAfterForgettingItsQueue)
{
    simulate(50ms, 200, 30s);
    now_ += 10min;

    timer_.clear();
    timer_.forget_queue();
    pending_.clear();
    EXPECT_EQ(1U, queueSize());
    EXPECT_EQ(0U, simulate(50ms, 10, 30s).n_overdue);
}

TEST_F(PeerRequestTimerTest, responseTimeIsLongestOfThreeAnswersToShortQueue)
{
    for (auto const response_time : { 100ms, 900ms, 300ms })
    {
        answerIn(response_time);
    }
    expectResponseTime(900ms);

    send({ 1U, 2U, 3U, 4U, 5U });
    now_ += 1s;
    receive({ 5U });
    expectResponseTime(900ms); // had to wait
}

TEST_F(PeerRequestTimerTest, peerThatSlowsDownDoesNotGetItsOldQueueBack)
{
    // The timer may be at any point between two measurements.
    for (auto steady = 20s; steady < 80s; steady += 5s)
    {
        startOver();
        simulate(300ms, 200, steady);
        for (auto const blocks_per_second : { 180, 160, 140, 120, 100, 80, 60 })
        {
            simulate(300ms, blocks_per_second, 1s);
        }
        EXPECT_EQ(0U, simulate(300ms, 40, 60s).n_overdue) << steady.count();
    }
}

TEST_F(PeerRequestTimerTest, shortQueueStaysShort)
{
    simulate(0ms, 1, 30s);
    EXPECT_GE(4U, simulate(0ms, 1, 300s).longest_queue);
}

TEST_F(PeerRequestTimerTest, slowFirstAnswerIsForgotten)
{
    answerIn(650ms);
    simulate(30ms, 200, 10s);
    EXPECT_GE(220U, simulate(30ms, 200, 10s).longest_queue);
}

TEST_F(PeerRequestTimerTest, lateAnswerDoesNotChangeLimits)
{
    answerIn(1s);

    send({ 1U });
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(5s));
    send({ 1U });
    now_ += 10ms;
    receive({ 1U });
    EXPECT_EQ(1U, queueSize());
    send({ 2U });
    EXPECT_EQ(Blocks{}, overdueAfter(9999ms)); // still backed off
}

TEST_F(PeerRequestTimerTest, stalledPeerHoldsOneBlock)
{
    answerIn(0ms);
    EXPECT_LT(1U, queueSize());

    send({ 1U });
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(3s));
    EXPECT_EQ(1U, queueSize());
}

TEST_F(PeerRequestTimerTest, deliveryTimeIncludesWaitBehindOtherRequests)
{
    EXPECT_FALSE(timer_.delivery_time());

    send({ 1U, 2U });
    now_ += 1s;
    receive({ 1U });
    EXPECT_EQ(1s, timer_.delivery_time());
    now_ += 1s;
    receive({ 2U });
    EXPECT_EQ(2s, timer_.delivery_time());

    send({ 3U });
    EXPECT_EQ(Blocks{ 3U }, overdueAfter(25s));
    receive({ 3U });
    EXPECT_EQ(2s, timer_.delivery_time()); // too late to count
}

TEST_F(PeerRequestTimerTest, lateAnswerShowsThatPeerIsStillAnswering)
{
    for (auto const retry : { false, true })
    {
        timer_ = {};
        answerIn(0ms);

        send({ 1U });
        now_ += 1s;
        send({ 2U });
        EXPECT_EQ(Blocks{ 1U }, overdueAfter(2s));
        if (retry)
        {
            send({ 1U });
        }
        now_ += 900ms;
        receive({ 1U });
        EXPECT_EQ(Blocks{}, overdueAfter(1s)); // 3.9 seconds after it was sent
        EXPECT_EQ(Blocks{ 2U }, overdueAfter(100ms)); // no longer than its turn can take
    }
}

TEST_F(PeerRequestTimerTest, backsOffUntilPeerAnswersInTime)
{
    for (auto const timeout : { 3s, 6s, 12s, 24s, 25s, 25s })
    {
        send({ 1U });
        EXPECT_EQ(Blocks{}, overdueAfter(timeout - 1ms));
        EXPECT_EQ(Blocks{ 1U }, overdueAfter(1ms));
    }
    EXPECT_EQ(1U, queueSize());

    answerIn(1s);
    send({ 2U });
    EXPECT_EQ(Blocks{ 2U }, overdueAfter(5s));
}

TEST_F(PeerRequestTimerTest, backoffIncludesResponseTime)
{
    answerIn(1s);

    send({ 1U });
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(5s));
    send({ 2U });
    EXPECT_EQ(Blocks{}, overdueAfter(9999ms));
    EXPECT_EQ(Blocks{ 2U }, overdueAfter(1ms));
}

TEST_F(PeerRequestTimerTest, requestsSentTogetherBackOffOnce)
{
    answerIn(0ms);

    send({ 1U });
    now_ += 1s;
    send({ 2U });
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(2s));
    EXPECT_EQ(Blocks{ 2U }, overdueAfter(1s));

    send({ 3U });
    EXPECT_EQ(Blocks{ 3U }, overdueAfter(6s));
}

TEST_F(PeerRequestTimerTest, normalTimeoutDoesNotAffectSequentialLimits)
{
    answerIn(1s);

    send({ 1U }, Normal);
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(25s));

    send({ 2U });
    EXPECT_EQ(Blocks{ 2U }, overdueAfter(5s));
}

TEST_F(PeerRequestTimerTest, changingModeKeepsDeadlinesOfOutstandingRequests)
{
    send({ 1U }, Normal);
    send({ 2U }, Sequential);
    EXPECT_EQ(Blocks{ 2U }, overdueAfter(3s));
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(22s));
}

TEST_F(PeerRequestTimerTest, requestWaitingItsTurnIsNotOverdue)
{
    answerIn(0ms);

    send({ 1U, 2U });
    now_ += 900ms;
    receive({ 1U });
    EXPECT_EQ(Blocks{}, overdueAfter(2999ms));
    EXPECT_EQ(Blocks{ 2U }, overdueAfter(1ms));
}

TEST_F(PeerRequestTimerTest, peerThatSlowsDownCannotHoldItsWholeQueue)
{
    answerIn(0ms);

    send({ 1U, 2U, 3U, 4U, 5U });
    now_ += 2s;
    receive({ 1U });
    EXPECT_EQ(Blocks{}, overdueAfter(1999ms));
    EXPECT_EQ((Blocks{ 2U, 3U, 4U, 5U }), overdueAfter(1ms));
}

TEST_F(PeerRequestTimerTest, skippedRequestIsOverdue)
{
    answerIn(0ms);

    send({ 1U });
    now_ += 1s;
    send({ 2U });
    now_ += 1s;
    receive({ 2U });
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(1s));
}

TEST_F(PeerRequestTimerTest, droppedRequestsAreNeverOverdue)
{
    send({ 1U, 2U, 3U });
    timer_.on_dropped(1U);
    EXPECT_EQ((Blocks{ 2U, 3U }), overdueAfter(3s));

    send({ 4U });
    timer_.clear();
    EXPECT_EQ(Blocks{}, overdueAfter(1h));
}

TEST_F(PeerRequestTimerTest, clearForgetsTimedOutRequests)
{
    send({ 1U });
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(3s));
    timer_.clear();

    send({ 1U });
    now_ += 1s;
    receive({ 1U });
    expectResponseTime(1s);
}

} // namespace tr::test
