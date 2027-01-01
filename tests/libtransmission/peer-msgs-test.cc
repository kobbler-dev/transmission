// This file Copyright (C) 2013-2022 Mnemosyne LLC.
// It may be used under GPLv2 (SPDX: GPL-2.0-only), GPLv3 (SPDX: GPL-3.0-only),
// or any future license endorsed by Mnemosyne LLC.
// License text can be found in the licenses/ folder.

#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include <event2/util.h>

#include <gtest/gtest.h>

#include <libtransmission/transmission.h>

#include <libtransmission/block-info.h>
#include <libtransmission/net.h>
#include <libtransmission/peer-socket-tcp.h>
#include <libtransmission/session.h>
#include <libtransmission/torrent.h>

#include "test-fixtures.h"

using namespace std::literals;

namespace tr::test
{

class PeerMsgsTest : public SessionTest
{
protected:
    static auto constexpr Choke = uint8_t{ 0 };
    static auto constexpr Unchoke = uint8_t{ 1 };
    static auto constexpr Interested = uint8_t{ 2 };
    static auto constexpr Bitfield = uint8_t{ 5 };
    static auto constexpr Request = uint8_t{ 6 };
    static auto constexpr Piece = uint8_t{ 7 };
    static auto constexpr Cancel = uint8_t{ 8 };
    static auto constexpr HaveAll = uint8_t{ 14 };
    static auto constexpr Reject = uint8_t{ 16 };

    static auto constexpr LessThanRechokePeriod = 3s;
    static auto constexpr MoreThanSequentialTimeout = 5s;

    void TearDown() override
    {
        tr_net_close_socket(peer_);
        SessionTest::TearDown();
    }

    // Starts the torrent and connects a peer to it.
    void connectPeer(tr_torrent* const tor)
    {
        tr_torrentStart(tor);
        EXPECT_TRUE(waitFor([tor]() { return tr_torrentStat(tor).activity == TR_STATUS_DOWNLOAD; }, 5s));
        std::this_thread::sleep_for(1s); // starting a torrent causes an early rechoke; wait it out

        auto sockpair = std::array<evutil_socket_t, 2>{ -1, -1 };
        EXPECT_EQ(0, evutil_socketpair(TR_IF_WIN32(AF_INET, AF_UNIX), SOCK_STREAM, 0, std::data(sockpair)));
        EXPECT_EQ(0, evutil_make_socket_nonblocking(sockpair[0]));
        EXPECT_EQ(0, evutil_make_socket_nonblocking(sockpair[1]));
        peer_ = static_cast<tr_socket_t>(sockpair[1]);

        session_->run_in_session_thread(
            [this, sock = static_cast<tr_socket_t>(sockpair[0])]()
            {
                auto const addr = tr_socket_address{ *tr_address::from_string("127.0.0.1"sv), tr_port::from_host(8080) };
                session_->addIncoming(tr_peer_socket_tcp::create(*session_, addr, sock));
            });

        auto const& info_hash = tor->info_hash();
        send("\023BitTorrent protocol"sv);
        send("\0\0\0\0\0\0\0\4"sv); // supports the Fast Extension
        send({ reinterpret_cast<char const*>(std::data(info_hash)), std::size(info_hash) });
        send("-XX0000-000000000000"sv);
    }

    void sendMessage(uint8_t const id, std::string_view const payload = {}) const
    {
        auto const len = htonl(static_cast<uint32_t>(std::size(payload) + 1U));
        send({ reinterpret_cast<char const*>(&len), sizeof(len) });
        send({ reinterpret_cast<char const*>(&id), sizeof(id) });
        send(payload);
    }

    // Answers a request with a block of zeroes.
    void sendBlock(std::string_view const request) const
    {
        // a block message starts with the piece and offset, as a request does
        auto payload = std::string{ request.substr(0, sizeof(uint32_t) * 2U) };
        payload.append(tr_block_info::BlockSize, '\0');
        sendMessage(Piece, payload);
    }

    // The payloads of all messages of this type that the peer has been sent.
    [[nodiscard]] std::vector<std::string> received(uint8_t const id)
    {
        auto buf = std::array<char, 4096>{};
        for (auto n = recv(peer_, std::data(buf), std::size(buf), 0); n > 0; n = recv(peer_, std::data(buf), std::size(buf), 0))
        {
            received_.append(std::data(buf), static_cast<size_t>(n));
        }

        static auto constexpr HandshakeLen = size_t{ 68U };
        auto payloads = std::vector<std::string>{};
        auto len = uint32_t{};
        for (auto pos = HandshakeLen; pos + sizeof(len) < std::size(received_); pos += sizeof(len) + ntohl(len))
        {
            received_.copy(reinterpret_cast<char*>(&len), sizeof(len), pos);
            if (len != 0U && static_cast<uint8_t>(received_[pos + sizeof(len)]) == id)
            {
                payloads.push_back(received_.substr(pos + sizeof(len) + sizeof(id), ntohl(len) - sizeof(id)));
            }
        }
        return payloads;
    }

private:
    void send(std::string_view bytes) const
    {
        // the socket's buffer may be smaller than a block
        auto const send_some = [this, &bytes]()
        {
            auto const n = ::send(peer_, std::data(bytes), std::size(bytes), 0);
            bytes.remove_prefix(n > 0 ? static_cast<size_t>(n) : 0U);
            return std::empty(bytes);
        };
        EXPECT_TRUE(waitFor(send_some, 5s));
    }

    tr_socket_t peer_ = TR_BAD_SOCKET;
    std::string received_;
};

TEST_F(PeerMsgsTest, showsInterestPromptlyAfterHaveAll)
{
    connectPeer(zeroTorrentInit(ZeroTorrentState::NoFiles));
    sendMessage(HaveAll);
    EXPECT_TRUE(waitFor([this]() { return std::size(received(Interested)) == 1U; }, LessThanRechokePeriod));
}

TEST_F(PeerMsgsTest, showsInterestPromptlyAfterBitfield)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    connectPeer(tor);

    // the peer has only the first piece
    auto bitfield = std::string((tor->piece_count() + 7U) / 8U, '\0');
    bitfield.front() = '\x80';
    sendMessage(Bitfield, bitfield);
    EXPECT_TRUE(waitFor([this]() { return std::size(received(Interested)) == 1U; }, LessThanRechokePeriod));
}

TEST_F(PeerMsgsTest, sequentialDownloadGivesPeerMoreTimeAfterTimeout)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    tor->set_sequential_download(true);
    connectPeer(tor);
    sendMessage(HaveAll);
    sendMessage(Unchoke);

    EXPECT_TRUE(
        waitFor([this]() { return std::size(received(Cancel)) == 1U; }, LessThanRechokePeriod + MoreThanSequentialTimeout));
    EXPECT_TRUE(waitFor([this]() { return std::size(received(Request)) == 2U; }, 1s));
    EXPECT_FALSE(waitFor([this]() { return std::size(received(Cancel)) > 1U; }, MoreThanSequentialTimeout));
}

TEST_F(PeerMsgsTest, sequentialDownloadRequestsMoreAfterQuickAnswer)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    tor->set_sequential_download(true);
    connectPeer(tor);
    sendMessage(HaveAll);
    sendMessage(Unchoke);
    EXPECT_TRUE(waitFor([this]() { return std::size(received(Request)) == 1U; }, LessThanRechokePeriod));

    sendBlock(received(Request).front());
    EXPECT_TRUE(waitFor([this]() { return std::size(received(Request)) == 4U; }, 1s));

    // start over after a choke, even if the peer still answers one of our requests
    auto const requests = received(Request);
    sendMessage(Choke);
    sendMessage(Reject, requests[1]);
    sendMessage(Reject, requests[2]);
    sendBlock(requests[3]);
    sendMessage(Unchoke);
    EXPECT_TRUE(waitFor([this]() { return std::size(received(Request)) == 5U; }, 1s));
}

TEST_F(PeerMsgsTest, sequentialDownloadGivesPeerMoreTimeWhenItSlowsDown)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    tor->set_sequential_download(true);
    connectPeer(tor);
    sendMessage(HaveAll);
    sendMessage(Unchoke);
    EXPECT_TRUE(waitFor([this]() { return std::size(received(Request)) == 1U; }, LessThanRechokePeriod));
    sendBlock(received(Request).front());
    EXPECT_TRUE(waitFor([this]() { return std::size(received(Request)) == 4U; }, 1s));

    // the queue shrinks until we can time a request on its own
    auto n_answered = size_t{ 1U };
    auto answer_at = std::vector<std::chrono::steady_clock::time_point>{};
    auto const answer_late = [this, &n_answered, &answer_at]()
    {
        auto const now = std::chrono::steady_clock::now();
        auto const requests = received(Request);
        answer_at.resize(std::size(requests), now + 1500ms);
        for (; n_answered < std::size(requests) && answer_at[n_answered] <= now; ++n_answered)
        {
            sendBlock(requests[n_answered]);
        }
        return std::size(requests) > n_answered + 3U;
    };
    EXPECT_TRUE(waitFor(answer_late, 6s));
}

TEST_F(PeerMsgsTest, sequentialDownloadGivesSlowToAnswerPeerMoreTime)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    tor->set_sequential_download(true);
    connectPeer(tor);
    sendMessage(HaveAll);
    sendMessage(Unchoke);
    EXPECT_TRUE(waitFor([this]() { return std::size(received(Request)) == 1U; }, LessThanRechokePeriod));

    std::this_thread::sleep_for(1500ms);
    sendBlock(received(Request).front());

    EXPECT_TRUE(waitFor([this]() { return std::size(received(Request)) > 1U; }, 1s));
    EXPECT_FALSE(waitFor([this]() { return std::size(received(Cancel)) != 0U; }, MoreThanSequentialTimeout));
}

} // namespace tr::test
