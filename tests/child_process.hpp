#pragma once

#include <cassert>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <utility>
#include <vector>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <cerrno>
#include <csignal>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>
#ifdef __APPLE__
#include <crt_externs.h>
#else
extern char** environ;
#endif
#endif

namespace chunkdb::test {

// Capture both streams through a pipe. EOF wakes a readiness wait even if
// the child failed before it could print the expected line.
class ChildProcess {
  public:
    ChildProcess(const std::string& binary, std::vector<std::string> arguments) {
#ifdef _WIN32
        const auto application = std::filesystem::path(binary).wstring();
        std::wstring command = L"\"" + application + L"\"";
        for (const auto& arg : arguments) {
            // These fixtures pass flags, names and file paths.
            assert(arg.find('"') == std::string::npos && !arg.ends_with('\\'));
            command += L" \"" + std::filesystem::path(arg).wstring() + L"\"";
        }
        SECURITY_ATTRIBUTES security{sizeof(SECURITY_ATTRIBUTES), nullptr, TRUE};
        HANDLE writer = nullptr;
        assert(CreatePipe(&reader_, &writer, &security, 0));
        assert(SetHandleInformation(reader_, HANDLE_FLAG_INHERIT, 0));
        STARTUPINFOW startup{};
        startup.cb = sizeof(startup);
        startup.dwFlags = STARTF_USESTDHANDLES;
        startup.hStdInput = CreateFileW(L"NUL", GENERIC_READ, FILE_SHARE_READ | FILE_SHARE_WRITE,
            &security, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
        assert(startup.hStdInput != INVALID_HANDLE_VALUE);
        startup.hStdOutput = startup.hStdError = writer;
        PROCESS_INFORMATION child{};
        assert(CreateProcessW(application.c_str(), command.data(), nullptr, nullptr, TRUE, 0, nullptr, nullptr, &startup, &child));
        CloseHandle(startup.hStdInput);
        CloseHandle(writer);
        CloseHandle(child.hThread);
        process_ = child.hProcess;
#else
        arguments.insert(arguments.begin(), binary);
        std::vector<char*> argv;
        for (auto& arg : arguments) argv.push_back(arg.data());
        argv.push_back(nullptr);
        int pipe_fds[2];
        assert(::pipe(pipe_fds) == 0);
        reader_ = pipe_fds[0];
        posix_spawn_file_actions_t actions;
        assert(posix_spawn_file_actions_init(&actions) == 0);
        assert(posix_spawn_file_actions_addclose(&actions, reader_) == 0);
        assert(posix_spawn_file_actions_adddup2(&actions, pipe_fds[1], STDOUT_FILENO) == 0);
        assert(posix_spawn_file_actions_adddup2(&actions, pipe_fds[1], STDERR_FILENO) == 0);
        assert(posix_spawn_file_actions_addclose(&actions, pipe_fds[1]) == 0);
#ifdef __APPLE__
        auto** environment = *_NSGetEnviron();
#else
        auto** environment = environ;
#endif
        assert(posix_spawn(&process_, binary.c_str(), &actions, nullptr, argv.data(), environment) == 0);
        posix_spawn_file_actions_destroy(&actions);
        ::close(pipe_fds[1]);
#endif
        capture_ = std::thread([this] { Capture(); });
    }

    ChildProcess(const ChildProcess&) = delete;
    ChildProcess& operator=(const ChildProcess&) = delete;
    ~ChildProcess() {
        if (!capture_.joinable()) return;
#ifdef _WIN32
        (void)TerminateProcess(process_, 99U);
#else
        (void)::kill(process_, SIGKILL);
#endif
        (void)Wait();
    }

    std::string WaitForLine(std::string_view message) {
        std::unique_lock lock(mutex_);
        const auto found = [&] {
            const auto at = output_.find(message);
            return at != std::string::npos && output_.find('\n', at) != std::string::npos;
        };
        if (!changed_.wait_for(lock, std::chrono::seconds(60), [&] { return ended_ || found(); }) || !found())
            throw std::runtime_error("child did not report " + std::string(message) + "\n" + output_);
        return output_;
    }

    std::string Output() {
        std::lock_guard lock(mutex_);
        return output_;
    }

    int Wait() {
#ifdef _WIN32
        assert(WaitForSingleObject(process_, 60000) == WAIT_OBJECT_0);
        DWORD status = 0;
        assert(GetExitCodeProcess(process_, &status));
        CloseHandle(process_);
        const int code = static_cast<int>(status);
#else
        int status = 0;
        pid_t result;
        do { result = ::waitpid(process_, &status, 0); } while (result < 0 && errno == EINTR);
        assert(result == process_);
        const int code = WIFEXITED(status) ? WEXITSTATUS(status) : -WTERMSIG(status);
#endif
        capture_.join();
        return code;
    }

    void Kill() {
#ifdef _WIN32
        const bool killed = TerminateProcess(process_, 99U) != 0;
        const int code = Wait();
        assert(killed && code == 99);
#else
        const int killed = ::kill(process_, SIGKILL);
        const int code = Wait();
        assert(killed == 0 && code == -SIGKILL);
#endif
    }

    void Stop() {
#ifdef _WIN32
        Kill();
#else
        assert(::kill(process_, SIGTERM) == 0);
        assert(Wait() == 0);
#endif
    }

  private:
    void Capture() {
        char buffer[4096];
        for (;;) {
#ifdef _WIN32
            DWORD count = 0;
            if (!ReadFile(reader_, buffer, sizeof(buffer), &count, nullptr) || count == 0U) break;
#else
            const auto count = ::read(reader_, buffer, sizeof(buffer));
            if (count < 0 && errno == EINTR) continue;
            if (count <= 0) break;
#endif
            std::lock_guard lock(mutex_);
            output_.append(buffer, static_cast<std::size_t>(count));
            changed_.notify_all();
        }
#ifdef _WIN32
        CloseHandle(reader_);
#else
        ::close(reader_);
#endif
        std::lock_guard lock(mutex_);
        ended_ = true;
        changed_.notify_all();
    }

#ifdef _WIN32
    HANDLE process_ = nullptr, reader_ = nullptr;
#else
    pid_t process_ = -1;
    int reader_ = -1;
#endif
    std::thread capture_;
    std::mutex mutex_;
    std::condition_variable changed_;
    std::string output_;
    bool ended_ = false;
};

}  // namespace chunkdb::test
