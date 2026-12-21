#include "ProcessInternal.h"

#include <array>
#include <chrono>
#include <stdexcept>
#include <string>
#include <thread>
#include <utility>

#if defined(_WIN32)
#include <winsock2.h>
#else
#include <cerrno>
#include <csignal>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>
extern char** environ;
#endif

namespace dkv::process_detail {

SocketGuard::SocketGuard(NativeSocket value) noexcept : value_(value) {}
SocketGuard::~SocketGuard() { reset(); }
SocketGuard::SocketGuard(SocketGuard&& other) noexcept : value_(other.release()) {}
SocketGuard& SocketGuard::operator=(SocketGuard&& other) noexcept {
    if (this != &other) { reset(); value_ = other.release(); }
    return *this;
}
NativeSocket SocketGuard::get() const noexcept { return value_; }
SocketGuard::operator bool() const noexcept { return value_ != kInvalidSocket; }
NativeSocket SocketGuard::release() noexcept {
    const auto value = value_;
    value_ = kInvalidSocket;
    return value;
}
void SocketGuard::reset(NativeSocket value) noexcept {
    if (value_ != kInvalidSocket) {
#if defined(_WIN32)
        closesocket(value_);
#else
        ::close(value_);
#endif
    }
    value_ = value;
}
PeerConnection::PeerConnection(SocketGuard value) : socket(std::move(value)) {}


#if defined(_WIN32)
WinsockRuntime::WinsockRuntime() {
    WSADATA data{};
    if (WSAStartup(MAKEWORD(2, 2), &data) != 0) throw std::runtime_error("WSAStartup failed");
}
WinsockRuntime::~WinsockRuntime() { WSACleanup(); }


ChildProcess::ChildProcess(const std::wstring& command)
{
    STARTUPINFOW startup{};
    startup.cb = static_cast<DWORD>(sizeof(startup));

    PROCESS_INFORMATION info{};

    std::wstring mutableCommand = command;

    // Open a separate console window for each worker.
    const DWORD creationFlags = CREATE_NEW_CONSOLE;

    if (!CreateProcessW(nullptr, mutableCommand.data(), nullptr, nullptr, FALSE, creationFlags,
                        nullptr, nullptr, &startup, &info))
    {

        const DWORD errorCode = GetLastError();

        throw std::runtime_error("CreateProcessW failed. Windows error code: " +
                                 std::to_string(errorCode));
    }

    process_ = info.hProcess;
    thread_ = info.hThread;
}

ChildProcess::~ChildProcess() {
    if (thread_) CloseHandle(thread_);
    if (process_) {
        const DWORD result = WaitForSingleObject(process_, 30000);
        if (result == WAIT_TIMEOUT) {
            TerminateProcess(process_, 1);
            WaitForSingleObject(process_, 5000);
        }
        CloseHandle(process_);
    }
}
bool ChildProcess::running() const {
    return process_ && WaitForSingleObject(process_, 0) == WAIT_TIMEOUT;
}
std::wstring quoteArg(const std::wstring& value) { return L"\"" + value + L"\""; }
#else
namespace {
pid_t waitForChild(pid_t pid, int* status, int options) noexcept {
    pid_t result = -1;
    do {
        result = waitpid(pid, status, options);
    } while (result < 0 && errno == EINTR);
    return result;
}
} // namespace

ChildProcess::ChildProcess(const std::string& executable, const std::string& config,
                           const std::string& node) {
    std::array<char*, 5> args{const_cast<char*>(executable.c_str()), const_cast<char*>("--node"),
        const_cast<char*>(config.c_str()), const_cast<char*>(node.c_str()), nullptr};
    const int result = posix_spawn(&pid_, executable.c_str(), nullptr, nullptr, args.data(), environ);
    if (result != 0) throw std::runtime_error("posix_spawn failed with code " + std::to_string(result));
}
ChildProcess::~ChildProcess() {
    if (pid_ <= 0) return;

    int status = 0;
    if (waitForChild(pid_, &status, WNOHANG) == 0) {
        (void)kill(pid_, SIGTERM);
        bool exited = false;
        for (int attempt = 0; attempt < 50; ++attempt) {
            const auto result = waitForChild(pid_, &status, WNOHANG);
            if (result != 0) {
                exited = true;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        if (!exited) {
            (void)kill(pid_, SIGKILL);
            (void)waitForChild(pid_, &status, 0);
        }
    }
    pid_ = -1;
}
bool ChildProcess::running() {
    if (pid_ <= 0) return false;
    int status = 0;
    if (waitForChild(pid_, &status, WNOHANG) == 0) return true;
    pid_ = -1;
    return false;
}
#endif


} // namespace dkv::process_detail
