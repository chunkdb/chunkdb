#pragma once

#include <chrono>
#include <filesystem>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

namespace chunkdb {

class ReplicationGroup;

// How far a server is since its start. It has none before it knows that it takes the
// directory: a refused one stays as it was. The check then says `starting`.
enum class ServerPhase { kWaiting, kConverting, kJoining, kCopying, kServing, kCaughtUp };
[[nodiscard]] std::string_view ServerPhaseName(ServerPhase phase) noexcept;

// The phase of a member whose port is open. kCaughtUp once its tables have what a
// leader had committed. The caller stops asking then.
[[nodiscard]] ServerPhase GroupPhase(const ReplicationGroup& group);

inline constexpr std::string_view kServerPhaseFileName = "server.phase";

// The phase in the lock directory, for `chunkdb-healthcheck started`, which has no
// login and often no port to ask. The file outlives the process, so it also says
// which process wrote it. Used by one thread at a time, and only while this process
// holds the writer lock: the file of a running server is not for another one to
// replace.
class ServerPhaseFile {
  public:
    explicit ServerPhaseFile(const std::filesystem::path& root);
    ServerPhaseFile(const ServerPhaseFile&) = delete;
    ServerPhaseFile& operator=(const ServerPhaseFile&) = delete;

    // Writes only what is new. `started` is what the check reports. False while the
    // file cannot be written. The log then has the cause, and a call from a second
    // later tries again.
    bool Set(ServerPhase phase, bool started = false);
    // Removes what this process wrote.
    void Discard();

  private:
    const std::filesystem::path path_;
    // The lines that name this process, from the first call on.
    std::optional<std::string> process_{};
    std::optional<std::pair<ServerPhase, bool>> written_{};
    bool failing_ = false;
    std::chrono::steady_clock::time_point retry_at_{};
};

}  // namespace chunkdb
