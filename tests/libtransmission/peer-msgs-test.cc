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
#include <vector>

#include <event2/util.h>

#include <gtest/gtest.h>

#include <libtransmission/transmission.h>

#include <libtransmission/bitfield.h>
#include <libtransmission/net.h>
#include <libtransmission/peer-mgr.h>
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
    // Less than the 10 seconds between rechokes.
    static auto constexpr Promptly = 3s;

    static auto constexpr RequestId = char{ 6 };
    static auto constexpr CancelId = char{ 8 };

    void TearDown() override
    {
        if (remote_ != TR_BAD_SOCKET)
        {
            tr_net_close_socket(remote_);
        }

        SessionTest::TearDown();
    }

    void connectPeer(tr_torrent* const tor)
    {
        tr_torrentStart(tor);
        ASSERT_TRUE(waitFor([tor]() { return tr_torrentStat(tor).activity == TR_STATUS_DOWNLOAD; }, 5s));

        auto sockets = std::array<evutil_socket_t, 2>{};
        ASSERT_EQ(0, evutil_socketpair(TR_IF_WIN32(AF_INET, AF_UNIX), SOCK_STREAM, 0, std::data(sockets)));
        ASSERT_EQ(0, evutil_make_socket_nonblocking(sockets[0]));
        ASSERT_EQ(0, evutil_make_socket_nonblocking(sockets[1]));
        remote_ = static_cast<tr_socket_t>(sockets[1]);

        session_->run_in_session_thread(
            [this, local = static_cast<tr_socket_t>(sockets[0])]()
            {
                auto const address = tr_socket_address{ *tr_address::from_string("127.0.0.1"sv), tr_port::from_host(48000) };
                session_->addIncoming(tr_peer_socket_tcp::create(*session_, address, local));
            });

        auto handshake = "\023BitTorrent protocol"s;
        handshake.append("\0\0\0\0\0\0\0\4"sv); // supports the Fast Extension
        auto const& info_hash = tor->info_hash();
        handshake.append(reinterpret_cast<char const*>(std::data(info_hash)), std::size(info_hash));
        handshake.append("-XX0000-000000000000"sv);
        sendToClient(handshake);
        ASSERT_TRUE(waitFor([tor]() { return std::size(tr_peerMgrPeerStats(tor)) == 1U; }, 5s));
    }

    void sendBitfield(tr_bitfield const& pieces) const
    {
        auto const raw = pieces.raw();
        sendMessage(5, { reinterpret_cast<char const*>(std::data(raw)), std::size(raw) });
    }

    void sendHaveAll() const
    {
        sendMessage(14, {});
    }

    void sendHave(uint8_t const piece) const
    {
        sendMessage(4, std::string{ '\0', '\0', '\0', static_cast<char>(piece) });
    }

    void sendUnchoke() const
    {
        sendMessage(1, {});
    }

    // How many messages of this type the client has sent, not counting its handshake.
    [[nodiscard]] size_t countReceived(char const id)
    {
        auto buf = std::array<char, 4096>{};
        for (;;)
        {
            auto const n = recv(remote_, std::data(buf), std::size(buf), 0);
            if (n <= 0)
            {
                break;
            }
            received_.append(std::data(buf), static_cast<size_t>(n));
        }

        static auto constexpr HandshakeLen = size_t{ 68U };
        auto count = size_t{};
        for (auto pos = HandshakeLen; pos + 4U < std::size(received_);)
        {
            auto len = size_t{};
            for (size_t i = 0U; i < 4U; ++i)
            {
                len = (len << 8U) | static_cast<uint8_t>(received_[pos + i]);
            }
            count += len != 0U && received_[pos + 4U] == id ? 1U : 0U;
            pos += 4U + len;
        }
        return count;
    }

    [[nodiscard]] static bool isInterested(tr_torrent const* const tor)
    {
        auto const peers = tr_peerMgrPeerStats(tor);
        return std::size(peers) == 1U && peers.front().client_is_interested;
    }

private:
    void sendMessage(char const id, std::string_view const payload) const
    {
        auto message = std::string(3U, '\0');
        message.push_back(static_cast<char>(std::size(payload) + 1U));
        message.push_back(id);
        message.append(payload);
        sendToClient(message);
    }

    void sendToClient(std::string_view const bytes) const
    {
        EXPECT_EQ(static_cast<int>(std::size(bytes)), send(remote_, std::data(bytes), std::size(bytes), 0));
    }

    std::string received_;
    tr_socket_t remote_ = TR_BAD_SOCKET;
};

TEST_F(PeerMsgsTest, showsInterestWhenSeedSendsBitfield)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    connectPeer(tor);

    auto pieces = tr_bitfield{ tor->piece_count() };
    pieces.set_has_all();
    sendBitfield(pieces);

    EXPECT_TRUE(waitFor([tor]() { return isInterested(tor); }, Promptly));
}

TEST_F(PeerMsgsTest, showsInterestWhenSeedSendsHaveAll)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    connectPeer(tor);

    sendHaveAll();

    EXPECT_TRUE(waitFor([tor]() { return isInterested(tor); }, Promptly));
}

TEST_F(PeerMsgsTest, showsInterestWhenPeerGetsItsFirstWantedPiece)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    connectPeer(tor);

    sendBitfield(tr_bitfield{ tor->piece_count() });
    sendHave(1U);

    EXPECT_TRUE(waitFor([tor]() { return isInterested(tor); }, Promptly));
}

TEST_F(PeerMsgsTest, staysUninterestedInPiecesItDoesNotWant)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    auto const first_file = tr_file_index_t{ 0U };
    tr_torrentSetFileDLs(tor, &first_file, 1U, false);
    connectPeer(tor);

    sendBitfield(tr_bitfield{ tor->piece_count() });
    sendHave(1U);

    EXPECT_FALSE(waitFor([tor]() { return isInterested(tor); }, 1s));
}

TEST_F(PeerMsgsTest, sequentialDownloadStartsWithSeveralRequests)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    tor->set_sequential_download(true);
    connectPeer(tor);

    sendHaveAll();
    sendUnchoke();

    EXPECT_TRUE(waitFor([this]() { return countReceived(RequestId) >= 4U; }, 1s));
}

TEST_F(PeerMsgsTest, sequentialDownloadWaitsLongerForPeerThatTimedOut)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    tor->set_sequential_download(true);
    connectPeer(tor);

    sendHaveAll();
    sendUnchoke();
    ASSERT_TRUE(waitFor([this]() { return countReceived(CancelId) != 0U; }, 6s));

    auto const n_cancels = countReceived(CancelId);
    EXPECT_FALSE(waitFor([this, n_cancels]() { return countReceived(CancelId) > n_cancels; }, 5s));
}

} // namespace tr::test
