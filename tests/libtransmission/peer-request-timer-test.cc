// This file Copyright © Transmission authors and contributors.
// It may be used under GPLv2 (SPDX: GPL-2.0-only), GPLv3 (SPDX: GPL-3.0-only),
// or any future license endorsed by Mnemosyne LLC.
// License text can be found in the licenses/ folder.

#include <chrono>
#include <cstddef>
#include <cstdint>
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

    // The queue size, in blocks, for a peer that sends this many blocks a second.
    [[nodiscard]] size_t queueSize(uint64_t const blocks_per_second, bool const is_sequential = Sequential)
    {
        return timer_.queue_size(blocks_per_second * tr_block_info::BlockSize, is_sequential, now_);
    }

    // Worked out from how long a queue it leads to.
    [[nodiscard]] PeerRequestTimer::Duration responseTime()
    {
        return PeerRequestTimer::Duration{ queueSize(1000U) } - PeerRequestTimer::SequentialQueueDuration;
    }

    PeerRequestTimer timer_;
    PeerRequestTimer::Clock::time_point now_;
};

TEST_F(PeerRequestTimerTest, normalLimitsIgnoreResponseTime)
{
    answerIn(2s);

    EXPECT_EQ(32U, queueSize(0U, Normal));
    EXPECT_EQ(1000U, queueSize(100U, Normal));
    send({ 1U }, Normal);
    EXPECT_EQ(Blocks{}, overdueAfter(24999ms));
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(1ms));
}

TEST_F(PeerRequestTimerTest, asksNewPeerForOneBlockUntilItAnswers)
{
    EXPECT_EQ(1U, queueSize(100U));
    send({ 1U });
    EXPECT_EQ(Blocks{}, overdueAfter(2999ms));
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(1ms));
    EXPECT_EQ(1U, queueSize(100U));

    answerIn(0ms);
    EXPECT_EQ(4U, queueSize(0U));
    EXPECT_EQ(100U, queueSize(100U));
}

TEST_F(PeerRequestTimerTest, limitsGrowWithResponseTime)
{
    answerIn(2s);

    EXPECT_EQ(300U, queueSize(100U));
    send({ 1U });
    EXPECT_EQ(Blocks{}, overdueAfter(6999ms));
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(1ms));
}

TEST_F(PeerRequestTimerTest, responseTimeFollowsPeerUpAndDown)
{
    for (auto const response_time : { 100ms, 2000ms, 300ms })
    {
        answerIn(response_time);
        EXPECT_EQ(response_time, responseTime());
    }
}

TEST_F(PeerRequestTimerTest, timeSpentInLongQueueIsNotResponseTime)
{
    answerIn(500ms);

    send({ 1U, 2U, 3U, 4U, 5U });
    now_ += 2s;
    receive({ 5U });
    EXPECT_EQ(500ms, responseTime());
    receive({ 4U });
    EXPECT_EQ(2s, responseTime());
}

TEST_F(PeerRequestTimerTest, shortensQueueToMeasureAgain)
{
    answerIn(500ms);

    EXPECT_EQ(150U, queueSize(100U));
    now_ += 9999ms;
    EXPECT_EQ(150U, queueSize(100U));
    now_ += 1ms;
    EXPECT_EQ(4U, queueSize(100U));

    // The short queue lowered the rate, which takes the rate window to recover.
    answerIn(1s);
    EXPECT_EQ(200U, queueSize(2U));
    now_ += 2999ms;
    EXPECT_EQ(200U, queueSize(2U));
    now_ += 1ms;
    EXPECT_EQ(4U, queueSize(2U));
}

TEST_F(PeerRequestTimerTest, measuresSlowPeerLessOften)
{
    answerIn(3s);

    now_ += 29999ms;
    EXPECT_EQ(400U, queueSize(100U));
    now_ += 1ms;
    EXPECT_EQ(4U, queueSize(100U));
}

TEST_F(PeerRequestTimerTest, lateAnswerIsNotMeasured)
{
    answerIn(1s);

    send({ 1U });
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(5s));
    send({ 1U });
    now_ += 10ms;
    receive({ 1U });
    EXPECT_EQ(4U, queueSize(1000U)); // still waiting to measure

    send({ 1U });
    now_ += 2s;
    receive({ 1U });
    EXPECT_EQ(2s, responseTime());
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
    EXPECT_EQ(1U, queueSize(100U));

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
    EXPECT_EQ(1s, responseTime());
}

} // namespace tr::test
