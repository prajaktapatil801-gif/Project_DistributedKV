#pragma once

#include "dkv/Config.h"
#include "dkv/Types.h"

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <istream>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <vector>

#if defined(_WIN32)
#include <winsock2.h>
#include <windows.h>
#else
#include <sys/types.h>
#include <sys/socket.h>
#endif

namespace dkv::process_detail {

constexpr std::uint32_t kMagic = 0x444B5631U;
constexpr std::uint16_t kProtocolVersion = 1;
constexpr std::size_t kHeaderBytes = 20;
constexpr std::uint32_t kMaxFrameBytes = 16U * 1024U * 1024U;

enum class MessageType : std::uint8_t {
    Hello = 1, HelloAck = 2, Batch = 3, End = 4,
    AuditStart = 5, SnapshotRecord = 6, SnapshotEnd = 7, Error = 8
};

#if defined(_WIN32)
using NativeSocket = SOCKET;
constexpr NativeSocket kInvalidSocket = INVALID_SOCKET;
#else
using NativeSocket = int;
constexpr NativeSocket kInvalidSocket = -1;
#endif

class SocketGuard final {
public:
    explicit SocketGuard(NativeSocket value = kInvalidSocket) noexcept;
    ~SocketGuard();
    SocketGuard(const SocketGuard&) = delete;
    SocketGuard& operator=(const SocketGuard&) = delete;
    SocketGuard(SocketGuard&& other) noexcept;
    SocketGuard& operator=(SocketGuard&& other) noexcept;
    NativeSocket get() const noexcept;
    explicit operator bool() const noexcept;
    NativeSocket release() noexcept;
    void reset(NativeSocket value = kInvalidSocket) noexcept;
private:
    NativeSocket value_;
};

#if defined(_WIN32)
class WinsockRuntime final {
public:
    WinsockRuntime();
    ~WinsockRuntime();
};
#endif

class BoundedLineReader final {
public:
    explicit BoundedLineReader(std::istream& input);
    bool next(std::string& line, std::size_t limit, bool& oversized);
private:
    std::istream& input_;
    std::vector<char> buffer_;
    std::size_t position_{0};
    std::size_t available_{0};
    bool eof_{false};
};

struct Frame {
    MessageType type{};
    std::uint32_t source{0};
    std::uint32_t destination{0};
    std::vector<std::uint8_t> payload;
};

struct PeerConnection final {
    explicit PeerConnection(SocketGuard value);
    SocketGuard socket;
    std::mutex sendMutex;
};

#if defined(_WIN32)
class ChildProcess final {
public:
    explicit ChildProcess(const std::wstring& command);
    ~ChildProcess();
    bool running() const;
    ChildProcess(const ChildProcess&) = delete;
    ChildProcess& operator=(const ChildProcess&) = delete;
private:
    HANDLE process_{nullptr};
    HANDLE thread_{nullptr};
};
std::wstring quoteArg(const std::wstring& value);
#else
class ChildProcess final {
public:
    ChildProcess(const std::string& executable, const std::string& config,
                 const std::string& node);
    ~ChildProcess();
    bool running();
    ChildProcess(const ChildProcess&) = delete;
    ChildProcess& operator=(const ChildProcess&) = delete;
private:
    pid_t pid_{-1};
};
#endif

void put16(std::uint8_t* out, std::uint16_t value);
void put32(std::uint8_t* out, std::uint32_t value);
void put64(std::uint8_t* out, std::uint64_t value);
std::uint16_t get16(const std::uint8_t* input);
std::uint32_t get32(const std::uint8_t* input);
std::uint64_t get64(const std::uint8_t* input);
void sendFrame(NativeSocket socket, MessageType type, std::uint32_t source,
               std::uint32_t destination, const std::vector<std::uint8_t>& payload);
Frame recvFrame(NativeSocket socket);
std::vector<std::uint8_t> encodeRecordWire(const Record& record);
Record decodeRecordWire(const std::vector<std::uint8_t>& bytes, const Config& config);
std::vector<std::uint8_t> encodeBatchWire(const std::vector<Record>& records);
std::vector<Record> decodeBatchWire(const std::vector<std::uint8_t>& bytes, const Config& config);

std::uint64_t verificationHash(std::string_view value) noexcept;
std::size_t verificationOwner(std::string_view key, std::size_t nodeCount) noexcept;
bool parseExpectedRecord(const std::string& line, const Config& config,
                         std::uint64_t version, Record& record);
std::uint64_t makeVersion(std::size_t source, std::uint64_t row);
std::uint64_t processPeakRssBytes();
void shutdownSocket(NativeSocket socket) noexcept;
void setTimeouts(NativeSocket socket, std::uint32_t timeoutMs);
SocketGuard connectNode(std::uint16_t port, std::uint32_t timeoutMs,
                        const std::function<bool()>& isRunning);
SocketGuard createListener(std::uint16_t port, int backlog);
bool waitReadable(NativeSocket socket, std::uint32_t timeoutMs);
std::vector<std::shared_ptr<PeerConnection>> establishPeerConnections(
    const Config& config, std::size_t nodeId);

} // namespace dkv::process_detail
