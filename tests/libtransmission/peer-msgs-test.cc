// This file Copyright (C) 2013-2022 Mnemosyne LLC.
// It may be used under GPLv2 (SPDX: GPL-2.0-only), GPLv3 (SPDX: GPL-3.0-only),
// or any future license endorsed by Mnemosyne LLC.
// License text can be found in the licenses/ folder.

#include <algorithm>
#include <array>
#include <cerrno>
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

#include <libtransmission/bitfield.h>
#include <libtransmission/net.h>
#include <libtransmission/peer-mgr.h>
#include <libtransmission/peer-request-timer.h>
#include <libtransmission/peer-socket-tcp.h>
#include <libtransmission/session.h>
#include <libtransmission/torrent.h>
#include <libtransmission/tr-buffer.h>
#include <libtransmission/types.h>

#include "test-fixtures.h"

using namespace std::literals;

namespace tr::test
{

class PeerMsgsTest : public SessionTest
{
protected:
    // Less than the 10 seconds between rechokes, which also update interest.
    // connectPeer() waits out the extra rechoke that starting a torrent causes.
    static auto constexpr Promptly = 3s;

    void TearDown() override
    {
        if (remote_ != TR_BAD_SOCKET)
        {
            tr_net_close_socket(remote_);
        }

        SessionTest::TearDown();
    }

    void connectPeer(tr_torrent* const tor, bool const supports_fast = true)
    {
        tr_torrentStart(tor);
        ASSERT_TRUE(waitFor([tor]() { return tr_torrentStat(tor).activity == TR_STATUS_DOWNLOAD; }, 5s));
        std::this_thread::sleep_for(1s);

        auto sockets = std::array<evutil_socket_t, 2>{};
        ASSERT_EQ(0, evutil_socketpair(TR_IF_WIN32(AF_INET, AF_UNIX), SOCK_STREAM, 0, std::data(sockets)));
        remote_ = static_cast<tr_socket_t>(sockets[1]);
        ASSERT_EQ(0, evutil_make_socket_nonblocking(sockets[0]));
        ASSERT_EQ(0, evutil_make_socket_nonblocking(sockets[1]));

        session_->run_in_session_thread(
            [this, local = static_cast<tr_socket_t>(sockets[0])]()
            {
                auto const address = tr_socket_address{ *tr_address::from_string("127.0.0.1"sv), tr_port::from_host(48000) };
                session_->addIncoming(tr_peer_socket_tcp::create(*session_, address, local));
            });

        auto handshake = "\023BitTorrent protocol"s;
        handshake.append(supports_fast ? "\0\0\0\0\0\0\0\4"sv : "\0\0\0\0\0\0\0\0"sv);
        auto const& info_hash = tor->info_hash();
        handshake.append(reinterpret_cast<char const*>(std::data(info_hash)), std::size(info_hash));
        handshake.append("-XX0000-000000000000"sv);
        sendToClient(handshake);
        ASSERT_TRUE(waitFor([tor]() { return std::size(tr_peerMgrPeerStats(tor)) == 1U; }, 5s));
    }

    void sendBitfield(tr_bitfield const& pieces) const
    {
        auto raw = pieces.raw();
        raw.resize((std::size(pieces) + 7U) / 8U); // raw() omits trailing unset bytes
        sendMessage(MessageId::Bitfield, { reinterpret_cast<char const*>(std::data(raw)), std::size(raw) });
    }

    void sendHaveAll() const
    {
        sendMessage(MessageId::HaveAll, {});
    }

    void sendHave(tr_piece_index_t const piece) const
    {
        sendMessage(MessageId::Have, toBigEndian(piece));
    }

    void sendChoke() const
    {
        sendMessage(MessageId::Choke, {});
    }

    void sendUnchoke() const
    {
        sendMessage(MessageId::Unchoke, {});
    }

    struct BlockRequest
    {
        tr_piece_index_t piece = 0U;
        uint32_t offset = 0U;
        uint32_t length = 0U;
    };

    // Answers with zeroes, which is what the test torrents are made of.
    void sendBlock(BlockRequest const& request) const
    {
        auto payload = toBigEndian(request.piece) + toBigEndian(request.offset);
        payload.append(request.length, '\0');
        sendMessage(MessageId::Piece, payload);
    }

    void sendReject(BlockRequest const& request) const
    {
        sendMessage(MessageId::Reject, toBigEndian(request.piece) + toBigEndian(request.offset) + toBigEndian(request.length));
    }

    [[nodiscard]] static bool isSameBlock(BlockRequest const& a, BlockRequest const& b)
    {
        return a.piece == b.piece && a.offset == b.offset;
    }

    // Long enough for a sequential request to time out.
    void waitOutSequentialTimeout()
    {
        EXPECT_FALSE(waitFor(
            [this]()
            {
                readFromClient();
                return HasFatalFailure();
            },
            PeerRequestTimer::SequentialTimeout + 1s));
    }

    // Reads what the client sent since the last call.
    void readFromClient()
    {
        auto buf = std::array<char, 4096>{};
        for (;;)
        {
            auto const n = recv(remote_, std::data(buf), std::size(buf), 0);
            if (n <= 0)
            {
                ASSERT_NE(0, n) << "the client disconnected";
                auto const err = sockerrno;
                ASSERT_TRUE(err == EAGAIN || err == EWOULDBLOCK) << tr_net_strerror(err);
                break;
            }
            unread_.add(std::data(buf), static_cast<size_t>(n));
        }

        if (!skipped_handshake_ && std::size(unread_) >= HandshakeLen)
        {
            unread_.drain(HandshakeLen);
            skipped_handshake_ = true;
        }

        while (skipped_handshake_ && std::size(unread_) >= sizeof(uint32_t))
        {
            auto n_len = uint32_t{};
            std::copy_n(std::data(unread_), sizeof(n_len), reinterpret_cast<std::byte*>(&n_len));
            if (std::size(unread_) < sizeof(n_len) + ntohl(n_len))
            {
                break;
            }
            handleMessage(unread_.to_uint32());
        }
    }

    [[nodiscard]] bool waitForRequests(size_t const n_requests)
    {
        return waitFor(
            [this, n_requests]()
            {
                readFromClient();
                return HasFatalFailure() || std::size(requests_) >= n_requests;
            },
            Promptly);
    }

    std::vector<BlockRequest> requests_;
    std::vector<BlockRequest> cancels_;

    [[nodiscard]] static tr_bitfield bitfieldOf(tr_torrent const* const tor, tr_piece_index_t const piece)
    {
        auto pieces = tr_bitfield{ tor->piece_count() };
        pieces.set(piece);
        return pieces;
    }

    [[nodiscard]] static bool peerHasPieces(tr_torrent const* const tor)
    {
        auto const peers = tr_peerMgrPeerStats(tor);
        return std::size(peers) == 1U && peers.front().progress > 0.0F;
    }

    [[nodiscard]] static bool isInterested(tr_torrent const* const tor)
    {
        auto const peers = tr_peerMgrPeerStats(tor);
        return std::size(peers) == 1U && peers.front().client_is_interested;
    }

private:
    enum class MessageId : uint8_t
    {
        Choke = 0,
        Unchoke = 1,
        Have = 4,
        Bitfield = 5,
        Request = 6,
        Piece = 7,
        Cancel = 8,
        HaveAll = 14,
        Reject = 16,
    };

    static auto constexpr HandshakeLen = size_t{ 68U };

    void handleMessage(uint32_t const len)
    {
        if (len == 0U) // keepalive
        {
            return;
        }

        auto const id = static_cast<MessageId>(unread_.to_uint8());
        auto const payload_len = len - 1U;
        if (id == MessageId::Request || id == MessageId::Cancel)
        {
            auto request = BlockRequest{};
            request.piece = unread_.to_uint32();
            request.offset = unread_.to_uint32();
            request.length = unread_.to_uint32();
            (id == MessageId::Request ? requests_ : cancels_).push_back(request);
            return;
        }

        unread_.drain(payload_len);
    }

    [[nodiscard]] static std::string toBigEndian(uint32_t const value)
    {
        auto const network_order = htonl(value);
        return { reinterpret_cast<char const*>(&network_order), sizeof(network_order) };
    }

    void sendMessage(MessageId const id, std::string_view const payload) const
    {
        auto message = toBigEndian(static_cast<uint32_t>(std::size(payload) + 1U));
        message.push_back(static_cast<char>(id));
        message.append(payload);
        sendToClient(message);
    }

    void sendToClient(std::string_view bytes) const
    {
        // A socket buffer may be smaller than a block.
        EXPECT_TRUE(waitFor(
            [this, &bytes]()
            {
                auto const n_sent = send(remote_, std::data(bytes), std::size(bytes), 0);
                bytes.remove_prefix(n_sent > 0 ? static_cast<size_t>(n_sent) : 0U);
                return std::empty(bytes);
            },
            5s));
    }

    tr_socket_t remote_ = TR_BAD_SOCKET;
    tr::StackBuffer<4096U, std::byte> unread_;
    bool skipped_handshake_ = false;
};

TEST_F(PeerMsgsTest, showsInterestWhenSeedSendsBitfield)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    ASSERT_NO_FATAL_FAILURE(connectPeer(tor));

    auto pieces = tr_bitfield{ tor->piece_count() };
    pieces.set_has_all();
    sendBitfield(pieces);

    EXPECT_TRUE(waitFor([tor]() { return isInterested(tor); }, Promptly));
}

TEST_F(PeerMsgsTest, showsInterestWhenSeedSendsHaveAll)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    ASSERT_NO_FATAL_FAILURE(connectPeer(tor));

    sendHaveAll();

    EXPECT_TRUE(waitFor([tor]() { return isInterested(tor); }, Promptly));
}

TEST_F(PeerMsgsTest, showsInterestInMagnetPeerWithEverything)
{
    auto* const tor = zeroTorrentMagnetInit();
    ASSERT_NO_FATAL_FAILURE(connectPeer(tor));

    sendHaveAll();

    EXPECT_TRUE(waitFor([tor]() { return isInterested(tor); }, Promptly));
}

TEST_F(PeerMsgsTest, interestFollowsTheLatestBitfield)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    ASSERT_NO_FATAL_FAILURE(connectPeer(tor));

    sendBitfield(bitfieldOf(tor, tor->piece_count() - 1U));
    EXPECT_TRUE(waitFor([tor]() { return isInterested(tor); }, Promptly));

    sendBitfield(tr_bitfield{ tor->piece_count() });
    EXPECT_TRUE(waitFor([tor]() { return !isInterested(tor); }, Promptly));
    EXPECT_EQ(1U, std::size(tr_peerMgrPeerStats(tor)));
}

TEST_F(PeerMsgsTest, showsInterestWhenPeerGetsItsFirstWantedPiece)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    ASSERT_NO_FATAL_FAILURE(connectPeer(tor));

    sendBitfield(tr_bitfield{ tor->piece_count() });
    sendHave(1U);

    EXPECT_TRUE(waitFor([tor]() { return isInterested(tor); }, Promptly));
}

TEST_F(PeerMsgsTest, staysUninterestedInPiecesItDoesNotWant)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    auto const first_file = tr_file_index_t{ 0U };
    tr_torrentSetFileDLs(tor, &first_file, 1U, false);
    ASSERT_NO_FATAL_FAILURE(connectPeer(tor));

    sendBitfield(tr_bitfield{ tor->piece_count() });
    sendHave(1U);

    ASSERT_TRUE(waitFor([tor]() { return peerHasPieces(tor); }, Promptly));
    EXPECT_FALSE(waitFor([tor]() { return isInterested(tor); }, 1s));
    EXPECT_EQ(1U, std::size(tr_peerMgrPeerStats(tor)));
}

TEST_F(PeerMsgsTest, showsInterestOncePeersPiecesBecomeWanted)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    auto const first_file = tr_file_index_t{ 0U };
    tr_torrentSetFileDLs(tor, &first_file, 1U, false);
    ASSERT_NO_FATAL_FAILURE(connectPeer(tor));

    sendBitfield(bitfieldOf(tor, 1U));
    ASSERT_TRUE(waitFor([tor]() { return peerHasPieces(tor); }, Promptly));
    EXPECT_FALSE(isInterested(tor));

    tr_torrentSetFileDLs(tor, &first_file, 1U, true);
    EXPECT_TRUE(waitFor([tor]() { return isInterested(tor); }, 10s + Promptly)); // the next rechoke
}

TEST_F(PeerMsgsTest, staysUninterestedInPiecesItAlreadyHas)
{
    // every piece but the first is complete
    auto* const tor = zeroTorrentInit(ZeroTorrentState::Partial);
    ASSERT_TRUE(tor->has_piece(1U));
    ASSERT_TRUE(tor->has_piece(2U));
    ASSERT_NO_FATAL_FAILURE(connectPeer(tor));

    sendBitfield(bitfieldOf(tor, 1U));
    sendHave(2U);

    ASSERT_TRUE(waitFor([tor]() { return peerHasPieces(tor); }, Promptly));
    EXPECT_FALSE(waitFor([tor]() { return isInterested(tor); }, 1s));
    EXPECT_EQ(1U, std::size(tr_peerMgrPeerStats(tor)));
}

TEST_F(PeerMsgsTest, sequentialDownloadRequestsMoreOncePeerAnswers)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    tor->set_sequential_download(true);
    ASSERT_NO_FATAL_FAILURE(connectPeer(tor));

    sendHaveAll();
    sendUnchoke();
    ASSERT_TRUE(waitForRequests(1U));
    EXPECT_EQ(1U, std::size(requests_));

    sendBlock(requests_.front());
    EXPECT_TRUE(waitForRequests(1U + PeerRequestTimer::SequentialMinQueueSize));
    EXPECT_TRUE(std::empty(cancels_));
}

TEST_F(PeerMsgsTest, sequentialDownloadRetriesAfterTimeout)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    tor->set_sequential_download(true);
    ASSERT_NO_FATAL_FAILURE(connectPeer(tor));

    sendHaveAll();
    sendUnchoke();
    ASSERT_TRUE(waitForRequests(1U));

    EXPECT_TRUE(waitFor(
        [this]()
        {
            readFromClient();
            return HasFatalFailure() || std::size(cancels_) == 1U;
        },
        PeerRequestTimer::SequentialTimeout + Promptly));
    EXPECT_TRUE(waitForRequests(2U));
}

TEST_F(PeerMsgsTest, normalDownloadKeepsLongQueueAndTimeout)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    ASSERT_NO_FATAL_FAILURE(connectPeer(tor));

    sendHaveAll();
    sendUnchoke();

    EXPECT_TRUE(waitForRequests(PeerRequestTimer::MinQueueSize));
    waitOutSequentialTimeout();
    EXPECT_EQ(PeerRequestTimer::MinQueueSize, std::size(requests_));
    EXPECT_TRUE(std::empty(cancels_));
}

TEST_F(PeerMsgsTest, rejectedRequestDoesNotTimeOut)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    tor->set_sequential_download(true);
    ASSERT_NO_FATAL_FAILURE(connectPeer(tor));

    sendHaveAll();
    sendUnchoke();
    ASSERT_TRUE(waitForRequests(1U));
    auto const rejected = requests_.front();
    sendReject(rejected);

    waitOutSequentialTimeout();
    EXPECT_TRUE(std::ranges::none_of(cancels_, [&rejected](auto const& cancel) { return isSameBlock(cancel, rejected); }));
}

TEST_F(PeerMsgsTest, chokeDiscardsRequestsWithoutFastExtension)
{
    auto* const tor = zeroTorrentInit(ZeroTorrentState::NoFiles);
    tor->set_sequential_download(true);
    ASSERT_NO_FATAL_FAILURE(connectPeer(tor, false));

    auto everything = tr_bitfield{ tor->piece_count() };
    everything.set_has_all();
    sendBitfield(everything);
    sendUnchoke();
    ASSERT_TRUE(waitForRequests(1U));
    sendChoke();

    waitOutSequentialTimeout();
    EXPECT_TRUE(std::empty(cancels_));
}

} // namespace tr::test
