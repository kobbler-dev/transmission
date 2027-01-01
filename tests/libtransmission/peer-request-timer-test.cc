// This file Copyright © Transmission authors and contributors.
// It may be used under GPLv2 (SPDX: GPL-2.0-only), GPLv3 (SPDX: GPL-3.0-only),
// or any future license endorsed by Mnemosyne LLC.
// License text can be found in the licenses/ folder.

#include <chrono>
#include <vector>

#include <gtest/gtest.h>

#include <libtransmission/transmission.h>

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

    [[nodiscard]] PeerRequestTimer::Duration responseTime() const
    {
        return timer_.queue_duration(Sequential) - PeerRequestTimer::SequentialQueueDuration;
    }

    PeerRequestTimer timer_;
    PeerRequestTimer::Clock::time_point now_;
};

TEST_F(PeerRequestTimerTest, normalLimitsIgnoreResponseTime)
{
    answerIn(2s);

    EXPECT_EQ(PeerRequestTimer::QueueDuration, timer_.queue_duration(Normal));
    EXPECT_EQ(PeerRequestTimer::MinQueueSize, timer_.min_queue_size(Normal));
    send({ 1U }, Normal);
    EXPECT_EQ(Blocks{}, overdueAfter(24999ms));
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(1ms));
}

TEST_F(PeerRequestTimerTest, asksNewPeerForOneBlockUntilItAnswers)
{
    EXPECT_EQ(1U, timer_.min_queue_size(Sequential));
    send({ 1U });
    EXPECT_EQ(Blocks{}, overdueAfter(2999ms));
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(1ms));
    EXPECT_EQ(1U, timer_.min_queue_size(Sequential));

    answerIn(100ms);
    EXPECT_EQ(PeerRequestTimer::SequentialMinQueueSize, timer_.min_queue_size(Sequential));
}

TEST_F(PeerRequestTimerTest, limitsGrowWithResponseTime)
{
    answerIn(2s);

    EXPECT_EQ(3s, timer_.queue_duration(Sequential));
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

    send({ 6U });
    now_ += 200ms;
    receive({ 6U });
    EXPECT_EQ(200ms, responseTime());
}

TEST_F(PeerRequestTimerTest, lateAnswerToRetriedBlockIsNotMeasured)
{
    answerIn(1s);

    send({ 1U });
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(5s));
    send({ 1U });
    now_ += 10ms;
    receive({ 1U });
    EXPECT_EQ(1s, responseTime());

    // the block's next request can be measured again
    send({ 1U });
    now_ += 2s;
    receive({ 1U });
    EXPECT_EQ(2s, responseTime());
}

TEST_F(PeerRequestTimerTest, backsOffUntilPeerAnswersInTime)
{
    for (auto const timeout : { 3s, 6s, 12s, 24s, 24s })
    {
        send({ 1U });
        EXPECT_EQ(Blocks{}, overdueAfter(timeout - 1ms));
        EXPECT_EQ(Blocks{ 1U }, overdueAfter(1ms));
    }
    EXPECT_EQ(0ms, responseTime());

    answerIn(1s);
    send({ 2U });
    EXPECT_EQ(Blocks{ 2U }, overdueAfter(5s));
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
    answerIn(100ms);

    send({ 1U }, Normal);
    EXPECT_EQ(Blocks{ 1U }, overdueAfter(25s));

    EXPECT_EQ(100ms, responseTime());
    send({ 2U });
    EXPECT_EQ(Blocks{ 2U }, overdueAfter(3200ms));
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
    send({ 1U, 2U, 3U, 4U });
    for (auto const block : { 1U, 2U, 3U })
    {
        EXPECT_EQ(Blocks{}, overdueAfter(2900ms));
        receive({ block });
    }
    EXPECT_EQ(Blocks{}, overdueAfter(2999ms));
    EXPECT_EQ(Blocks{ 4U }, overdueAfter(1ms));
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

TEST_F(PeerRequestTimerTest, noRequestOutlivesTheNormalTimeout)
{
    send({ 1U, 2U, 3U, 4U, 5U, 6U, 7U, 8U, 9U, 10U });
    for (tr_block_index_t block = 1U; block < 10U; ++block)
    {
        now_ += 2700ms;
        receive({ block });
    }
    EXPECT_EQ(Blocks{}, overdueAfter(699ms));
    EXPECT_EQ(Blocks{ 10U }, overdueAfter(1ms));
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

} // namespace tr::test
