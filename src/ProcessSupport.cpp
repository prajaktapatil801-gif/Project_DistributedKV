#include "ProcessInternal.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <stdexcept>
#include <thread>
#include <vector>

#if defined(_WIN32)
#include <psapi.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#include <cerrno>
#include <sys/resource.h>
#include <sys/select.h>
#include <sys/socket.h>
#include <unistd.h>
#endif

namespace dkv::process_detail {

std::uint64_t processPeakRssBytes()
{
#if defined(_WIN32)
    PROCESS_MEMORY_COUNTERS_EX counters{};
    counters.cb = static_cast<DWORD>(sizeof(counters));
    if (!GetProcessMemoryInfo(GetCurrentProcess(),
        reinterpret_cast<PROCESS_MEMORY_COUNTERS*>(&counters), static_cast<DWORD>(sizeof(counters)))) return 0;
    return static_cast<std::uint64_t>(counters.PeakWorkingSetSize);
#else
    rusage usage{};
    if (getrusage(RUSAGE_SELF, &usage) != 0) return 0;
    return static_cast<std::uint64_t>(usage.ru_maxrss) * 1024U;
#endif
}
BoundedLineReader::BoundedLineReader(std::istream& input)
    : input_(input), buffer_(4U * 1024U * 1024U) {}

bool BoundedLineReader::next(std::string& line, std::size_t limit, bool& oversized) {
    line.clear();
    oversized = false;
    bool saw = false;
    for (;;) {
        if (position_ == available_) {
            if (eof_) return saw;
            input_.read(buffer_.data(), static_cast<std::streamsize>(buffer_.size()));
            available_ = static_cast<std::size_t>(input_.gcount());
            position_ = 0;
            if (available_ < buffer_.size()) eof_ = true;
            if (available_ == 0) return saw;
        }
        const char ch = buffer_[position_++];
        saw = true;
        if (ch == '\n') return true;
        if (line.size() < limit) line.push_back(ch);
        else oversized = true;
    }
}

void shutdownSocket(NativeSocket socket) noexcept
{
    if (socket == kInvalidSocket) return;
#if defined(_WIN32)
    ::shutdown(socket, SD_BOTH);
#else
    ::shutdown(socket, SHUT_RDWR);
#endif
}

void setTimeouts(NativeSocket socket, std::uint32_t timeoutMs) {
#if defined(_WIN32)
    const DWORD timeout = timeoutMs;
    if (setsockopt(socket, SOL_SOCKET, SO_RCVTIMEO, reinterpret_cast<const char*>(&timeout), static_cast<int>(sizeof(timeout))) == SOCKET_ERROR ||
        setsockopt(socket, SOL_SOCKET, SO_SNDTIMEO, reinterpret_cast<const char*>(&timeout), static_cast<int>(sizeof(timeout))) == SOCKET_ERROR)
        throw std::runtime_error("Failed to configure TCP socket timeouts");
#else
    timeval timeout{};
    timeout.tv_sec = static_cast<time_t>(timeoutMs / 1000U);
    timeout.tv_usec = static_cast<suseconds_t>((timeoutMs % 1000U) * 1000U);
    if (setsockopt(socket, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout)) != 0 ||
        setsockopt(socket, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout)) != 0)
        throw std::runtime_error("Failed to configure TCP socket timeouts");
#endif
}

SocketGuard connectNode(std::uint16_t port, std::uint32_t timeoutMs, const std::function<bool()>& isRunning) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(20);
    while (std::chrono::steady_clock::now() < deadline) {
        if (!isRunning()) throw std::runtime_error("Node worker exited before accepting its TCP connection");
        SocketGuard socket(::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP));
        if (socket) {
            sockaddr_in address{}; address.sin_family = AF_INET; address.sin_port = htons(port); address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
            if (::connect(socket.get(), reinterpret_cast<sockaddr*>(&address), static_cast<int>(sizeof(address))) == 0) { setTimeouts(socket.get(), timeoutMs); return socket; }
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    throw std::runtime_error("Timed out connecting to node listener on port " + std::to_string(port));
}
SocketGuard createListener(std::uint16_t port, int backlog) {
    SocketGuard listener(::socket(AF_INET, SOCK_STREAM, IPPROTO_TCP));
    if (!listener) throw std::runtime_error("Cannot create TCP listening socket");
    int reuse = 1;
#if defined(_WIN32)
    if (setsockopt(listener.get(), SOL_SOCKET, SO_REUSEADDR,
                   reinterpret_cast<const char*>(&reuse), static_cast<int>(sizeof(reuse))) == SOCKET_ERROR)
        throw std::runtime_error("Cannot configure TCP listener address reuse");
#else
    if (setsockopt(listener.get(), SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof(reuse)) != 0)
        throw std::runtime_error("Cannot configure TCP listener address reuse");
#endif
    sockaddr_in address{};
    address.sin_family = AF_INET;
    address.sin_port = htons(port);
    address.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
    if (::bind(listener.get(), reinterpret_cast<sockaddr*>(&address), static_cast<int>(sizeof(address))) != 0 ||
        ::listen(listener.get(), backlog) != 0) {
        throw std::runtime_error("TCP bind/listen failed on port " + std::to_string(port));
    }
    return listener;
}

bool waitReadable(NativeSocket socket, std::uint32_t timeoutMs) {
    fd_set readSet;
    FD_ZERO(&readSet);
    FD_SET(socket, &readSet);
    timeval timeout{};
    timeout.tv_sec = static_cast<long>(timeoutMs / 1000U);
    timeout.tv_usec = static_cast<long>((timeoutMs % 1000U) * 1000U);
#if defined(_WIN32)
    return select(0, &readSet, nullptr, nullptr, &timeout) > 0;
#else
    return select(socket + 1, &readSet, nullptr, nullptr, &timeout) > 0;
#endif
}
} // namespace dkv::process_detail
