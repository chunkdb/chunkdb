#include "server_phase.hpp"

#include <cstdint>
#include <exception>
#include <system_error>
#include <vector>

#ifdef __linux__
#include <fstream>
#include <sstream>
#endif

#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/logging.hpp"
#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_writes.hpp"

namespace chunkdb {
namespace {

// A process number comes back in the next container, and a copied volume brings the
// file of another host. The start time and the boot tell all of them apart. The
// check compares both with /proc. Other systems have no such check.
std::string ProcessLines() {
#ifdef __linux__
    std::string stat;
    std::string boot;
    {
        std::ifstream input("/proc/self/stat");
        std::getline(input, stat);
    }
    {
        std::ifstream input("/proc/sys/kernel/random/boot_id");
        std::getline(input, boot);
    }
    const auto pid = stat.substr(0U, stat.find(' '));
    // The second field is the program name in parentheses and can hold spaces. The
    // start time is field 22.
    std::istringstream fields(stat.substr(stat.rfind(')') + 1U));
    std::string start;
    for (int field = 3; field <= 22; ++field) fields >> start;
    if (fields && !pid.empty() && !boot.empty())
        return "pid=" + pid + "\nstart_ticks=" + start + "\nboot_id=" + boot + '\n';
    LogMessage(LogLevel::kWarn, LogComponent::kServer,
        "/proc does not identify this process, so chunkdb-healthcheck started cannot pass", {});
#endif
    return {};
}

}  // namespace

std::string_view ServerPhaseName(ServerPhase phase) noexcept {
    switch (phase) {
        case ServerPhase::kWaiting: return "waiting";
        case ServerPhase::kConverting: return "converting";
        case ServerPhase::kJoining: return "joining";
        case ServerPhase::kCopying: return "copying";
        case ServerPhase::kServing: return "serving";
        case ServerPhase::kCaughtUp: return "caught_up";
    }
    return "unknown";
}

ServerPhase GroupPhase(const ReplicationGroup& group) {
    const bool joining = group.joining.load();
    if (group.election) {
        const auto target = group.election->CatchUpTarget();
        // Without synchronous writes the election itself applies what it commits.
        if (!joining && target && (!group.writes || group.writes->Applied() >= *target)) return ServerPhase::kCaughtUp;
        if (group.election->WantedDirectory()) return ServerPhase::kCopying;
    }
    return joining ? ServerPhase::kJoining : ServerPhase::kServing;
}

ServerPhaseFile::ServerPhaseFile(const std::filesystem::path& root)
    : path_(root / kProcessLockDirName / kServerPhaseFileName) {}

bool ServerPhaseFile::Set(ServerPhase phase, bool started) {
    const std::pair next(phase, started);
    if (written_ == next) return true;
    const auto now = std::chrono::steady_clock::now();
    if (now < retry_at_) return false;
    try {
        if (!process_) {
            // Left by a crash in the middle of a replacement.
            CleanupAtomicTmpArtifacts(path_, /*exclusively_owned=*/true);
            process_ = ProcessLines();
        }
        const auto text = "version=1\nphase=" + std::string(ServerPhaseName(phase)) + "\nstarted=" +
            (started ? "1" : "0") + '\n' + *process_;
        const std::vector<std::uint8_t> bytes(text.begin(), text.end());
        // Not synced, because no later process believes it. As for writer.meta, the
        // failpoints of the data path stay armed.
        AtomicWrite(path_, bytes, /*fsync_file=*/false, /*fsync_directory=*/false, /*out_replaced=*/nullptr,
            /*after_rename_failpoint=*/nullptr, /*enable_generic_failpoints=*/false, /*before_replace=*/{},
            /*after_replace_crash_failpoint=*/nullptr, /*enable_replace_failpoints=*/false);
    } catch (const std::exception& error) {
        // The server itself is well, so it goes on.
        if (!std::exchange(failing_, true))
            LogMessage(LogLevel::kError, LogComponent::kServer,
                "the phase file cannot be written, so chunkdb-healthcheck started does not pass",
                {{"path", path_.string()}, {"error", error.what()}});
        retry_at_ = now + std::chrono::seconds(1);
        return false;
    }
    failing_ = false;
    written_ = next;
    return true;
}

void ServerPhaseFile::Discard() {
    if (!written_) return;
    written_.reset();
    std::error_code error;
    std::filesystem::remove(path_, error);
    if (error)
        LogMessage(LogLevel::kWarn, LogComponent::kServer, "the phase file of this start cannot be removed",
            {{"path", path_.string()}, {"error", error.message()}});
}

}  // namespace chunkdb
