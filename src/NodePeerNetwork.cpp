#include "ProcessInternal.h"

#include <atomic>
#include <chrono>
#include <exception>
#include <memory>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#if !defined(_WIN32)
#include <sys/socket.h>
#endif

namespace dkv::process_detail {

std::vector<std::shared_ptr<PeerConnection>> establishPeerConnections(
    const Config& config, std::size_t nodeId)
{
    const auto nodePort = static_cast<unsigned>(config.basePort) + static_cast<unsigned>(nodeId);
    if (nodePort > 65535U) throw std::runtime_error("Node port exceeds 65535");
    auto listener = createListener(static_cast<std::uint16_t>(nodePort),
                                   static_cast<int>(config.nodeCount));
    std::vector<std::shared_ptr<PeerConnection>> peers(config.nodeCount);
    std::exception_ptr acceptError;
    std::atomic<bool> cancelAccept{false};
    std::thread acceptThread;
    if (nodeId != 0) {
        acceptThread = std::thread([&] {
            try {
                for (std::size_t expected = 0; expected < nodeId; ++expected) {
                    const auto acceptDeadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(config.socketTimeoutMs);
                    while (!waitReadable(listener.get(), 500U)) {
                        if (cancelAccept.load(std::memory_order_relaxed)) return;
                        if (std::chrono::steady_clock::now() >= acceptDeadline)
                            throw std::runtime_error("Timed out waiting for an inbound peer connection");
                    }
                    SocketGuard accepted(::accept(listener.get(), nullptr, nullptr));
                    if (!accepted) throw std::runtime_error("Peer accept failed");
                    setTimeouts(accepted.get(), config.socketTimeoutMs);
                    const auto hello = recvFrame(accepted.get());
                    if (hello.type != MessageType::Hello || hello.destination != nodeId ||
                        hello.source >= nodeId || !hello.payload.empty() || peers[hello.source])
                        throw std::runtime_error("Invalid peer handshake");
                    sendFrame(accepted.get(), MessageType::HelloAck,
                              static_cast<std::uint32_t>(nodeId), hello.source, {});
                    peers[hello.source] = std::make_shared<PeerConnection>(std::move(accepted));
                }
            } catch (...) { acceptError = std::current_exception(); }
        });
    }

    try {
        for (std::size_t peerId = nodeId + 1U; peerId < config.nodeCount; ++peerId) {
            auto socket = connectNode(static_cast<std::uint16_t>(static_cast<unsigned>(config.basePort) + static_cast<unsigned>(peerId)),
                                      config.socketTimeoutMs, [] { return true; });
            sendFrame(socket.get(), MessageType::Hello, static_cast<std::uint32_t>(nodeId),
                      static_cast<std::uint32_t>(peerId), {});
            const auto ack = recvFrame(socket.get());
            if (ack.type != MessageType::HelloAck || ack.source != peerId ||
                ack.destination != nodeId || !ack.payload.empty())
                throw std::runtime_error("Peer handshake acknowledgement failed");
            peers[peerId] = std::make_shared<PeerConnection>(std::move(socket));
        }
    } catch (...) {
        cancelAccept.store(true, std::memory_order_relaxed);
        if (acceptThread.joinable()) acceptThread.join();
        throw;
    }
    if (acceptThread.joinable()) acceptThread.join();
    if (acceptError) std::rethrow_exception(acceptError);
    listener.reset();
    for (std::size_t peerId = 0; peerId < config.nodeCount; ++peerId)
        if (peerId != nodeId && !peers[peerId]) throw std::runtime_error("Missing peer connection");

    return peers;
}

} // namespace dkv::process_detail
