#include "ProcessInternal.h"

#include <array>
#include <chrono>
#include <cstdint>
#include <exception>
#include <iostream>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include <sys/socket.h>
#include <unistd.h>

namespace {

void require(bool condition, const char* message) {
    if (!condition) throw std::runtime_error(message);
}

std::array<std::uint8_t, dkv::process_detail::kHeaderBytes> makeHeader(
    std::uint32_t magic, std::uint32_t payloadBytes) {
    using namespace dkv::process_detail;
    std::array<std::uint8_t, kHeaderBytes> header{};
    put32(header.data(), magic);
    put16(header.data() + 4, kProtocolVersion);
    header[6] = static_cast<std::uint8_t>(MessageType::Batch);
    put32(header.data() + 8, 1U);
    put32(header.data() + 12, 2U);
    put32(header.data() + 16, payloadBytes);
    return header;
}

void sendFragmented(int socket, const std::uint8_t* data, std::size_t size) {
    for (std::size_t offset = 0; offset < size; ++offset) {
        const auto sent = ::send(socket, data + offset, 1U, MSG_NOSIGNAL);
        if (sent != 1) throw std::runtime_error("fragmented test write failed");
        std::this_thread::sleep_for(std::chrono::microseconds(100));
    }
}

void testFragmentedFrameRead() {
    using namespace dkv::process_detail;
    int sockets[2]{};
    require(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0, "socketpair failed");
    SocketGuard reader(sockets[0]);
    SocketGuard writer(sockets[1]);

    const std::vector<std::uint8_t> payload{1, 2, 3, 4, 5, 6, 7};
    std::exception_ptr writerError;
    std::thread sender([&] {
        try {
            const auto header = makeHeader(kMagic, static_cast<std::uint32_t>(payload.size()));
            sendFragmented(writer.get(), header.data(), header.size());
            sendFragmented(writer.get(), payload.data(), payload.size());
        } catch (...) {
            writerError = std::current_exception();
        }
    });

    const auto frame = recvFrame(reader.get());
    sender.join();
    if (writerError) std::rethrow_exception(writerError);
    require(frame.type == MessageType::Batch, "fragmented frame type mismatch");
    require(frame.source == 1U && frame.destination == 2U, "fragmented frame identity mismatch");
    require(frame.payload == payload, "fragmented frame payload mismatch");
}

void testLargeFrameTransfer() {
    using namespace dkv::process_detail;
    int sockets[2]{};
    require(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0, "socketpair failed");
    SocketGuard receiver(sockets[0]);
    SocketGuard sender(sockets[1]);

    std::vector<std::uint8_t> payload(512U * 1024U);
    for (std::size_t i = 0; i < payload.size(); ++i)
        payload[i] = static_cast<std::uint8_t>((i * 31U) & 0xFFU);

    std::exception_ptr senderError;
    std::thread sendThread([&] {
        try { sendFrame(sender.get(), MessageType::Batch, 3U, 4U, payload); }
        catch (...) { senderError = std::current_exception(); }
    });
    const auto frame = recvFrame(receiver.get());
    sendThread.join();
    if (senderError) std::rethrow_exception(senderError);
    require(frame.payload == payload, "large frame payload mismatch");
}

void testInvalidMagicRejected() {
    using namespace dkv::process_detail;
    int sockets[2]{};
    require(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0, "socketpair failed");
    SocketGuard receiver(sockets[0]);
    SocketGuard sender(sockets[1]);
    const auto header = makeHeader(0xBAD0BAD0U, 0U);
    require(::send(sender.get(), header.data(), header.size(), MSG_NOSIGNAL) ==
        static_cast<ssize_t>(header.size()), "invalid-header test write failed");
    bool rejected = false;
    try { (void)recvFrame(receiver.get()); }
    catch (const std::runtime_error&) { rejected = true; }
    require(rejected, "invalid magic was accepted");
}

void testOversizedFrameRejectedBeforeAllocation() {
    using namespace dkv::process_detail;
    int sockets[2]{};
    require(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0, "socketpair failed");
    SocketGuard receiver(sockets[0]);
    SocketGuard sender(sockets[1]);
    const auto header = makeHeader(kMagic, kMaxFrameBytes + 1U);
    require(::send(sender.get(), header.data(), header.size(), MSG_NOSIGNAL) ==
        static_cast<ssize_t>(header.size()), "oversized-header test write failed");
    bool rejected = false;
    try { (void)recvFrame(receiver.get()); }
    catch (const std::runtime_error&) { rejected = true; }
    require(rejected, "oversized frame length was accepted");
}

void testTruncatedHeaderRejected() {
    using namespace dkv::process_detail;
    int sockets[2]{};
    require(::socketpair(AF_UNIX, SOCK_STREAM, 0, sockets) == 0, "socketpair failed");
    SocketGuard receiver(sockets[0]);
    SocketGuard sender(sockets[1]);
    const std::array<std::uint8_t, 7> partial{0x44, 0x4B, 0x56, 0x31, 0, 1, 3};
    require(::send(sender.get(), partial.data(), partial.size(), MSG_NOSIGNAL) ==
        static_cast<ssize_t>(partial.size()), "truncated-header test write failed");
    ::shutdown(sender.get(), SHUT_WR);
    bool rejected = false;
    try { (void)recvFrame(receiver.get()); }
    catch (const std::runtime_error&) { rejected = true; }
    require(rejected, "truncated frame header was accepted");
}

} // namespace

int main() {
    try {
        testFragmentedFrameRead();
        testLargeFrameTransfer();
        testInvalidMagicRejected();
        testOversizedFrameRejectedBeforeAllocation();
        testTruncatedHeaderRejected();
        std::cout << "Process wire tests: PASS (5 scenarios)\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "Process wire tests: FAIL: " << error.what() << '\n';
        return 1;
    }
}
