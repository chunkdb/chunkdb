#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <mutex>
#include <optional>
#include <span>
#include <stop_token>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "chunk_connection.hpp"
#include "chunkdb/chunk_store.hpp"
#include "chunkdb/table_catalog.hpp"
#include "process_lock.hpp"
#include "replication_group.hpp"
#include "scram.hpp"

namespace chunkdb {

// How a server comes into a replication group without a bootstrap file. It either
// makes its directory the only member of a new group, or waits until another
// server has one. While it waits it answers its peers and says why.

// What --replication-member and the flags beside it ask for.
struct ReplicationStartupRequest {
    std::string member{};
    std::string endpoint{};
    // Where to look for the group. The own endpoint can be among them.
    std::vector<std::string> peers{};
    bool create = false;
    // No other group will do.
    std::optional<StoreId> group{};
    [[nodiscard]] bool given() const noexcept {
        return !member.empty() || !endpoint.empty() || !peers.empty() || create || group.has_value();
    }
};

// How far a directory is on its way into a group.
struct ReplicationDirectoryState {
    // Published, or decided by a creation or bootstrap that did not finish.
    std::optional<ReplicationMembership> membership{};
    // SealReplicationGroup has to finish a creation before the catalog opens.
    bool unfinished = false;
    bool tables = false;
    bool users = false;
    // A member that no bootstrap file made has elections and synchronous writes
    // without a flag.
    [[nodiscard]] bool created() const noexcept { return membership && membership->founders.empty(); }
};
// Reads only. A directory that does not exist yet is an empty one.
[[nodiscard]] ReplicationDirectoryState InspectReplicationDirectory(const std::filesystem::path& root);

// Throws std::invalid_argument unless the request can bring a directory in this
// state into a group. The flags of a member only have to agree with it, so one
// set of flags serves every start.
void CheckReplicationStartup(const ReplicationStartupRequest& request, const ReplicationDirectoryState& directory);

// The listed peers without this server, each once.
[[nodiscard]] std::vector<std::string> OtherReplicationPeers(const ReplicationStartupRequest& request);
// SHA-256 in hex over the listed peers and this server. Servers that look for each
// other have the same one, whether or not each lists itself.
[[nodiscard]] std::string ReplicationPeerListDigest(const ReplicationStartupRequest& request);

// What one listed peer answered to REPLICATION PROBE.
struct ReplicationProbeAnswer {
    enum class State { kWaiting, kCreating, kMember };
    // As this server lists it.
    std::string endpoint{};
    // Why there is no answer. The other fields then mean nothing.
    std::string failure{};
    State state = State::kWaiting;
    std::string member{};
    // The endpoint that the peer gives for itself.
    std::string own_endpoint{};
    // Of a server without a group.
    bool create = false;
    bool tables = false;
    std::string peers{};
    // The group of a member that answered it since its start, or nothing.
    std::string known_group{};
    // Of a member. The leader is empty while unknown.
    std::string group{};
    std::string genesis{};
    std::string leader_endpoint{};
    std::uint64_t features = 0U;
};
// Throws std::runtime_error for a reply that no server gives.
[[nodiscard]] ReplicationProbeAnswer ReadProbeReply(std::string endpoint, const ChunkReplyMap& reply);
// Asks one peer. Returns a failure and does not throw.
using ReplicationPeerProbe = std::function<ReplicationProbeAnswer(const std::string& endpoint, std::stop_token stop)>;

struct ReplicationStartupChoice {
    // kJoin: a listed peer is in a group that will do. kRefuse: the server has to
    // stop, because its directory has tables and a listed peer is in a group.
    enum class Kind { kWait, kCreate, kJoin, kRefuse };
    Kind kind = Kind::kWait;
    // For kWait and kJoin what SHOW REPLICATION GROUP reports.
    std::string_view reason{};
    std::string detail{};
    // The peers that it is about. Two choices with the same reason and peers are
    // the same news, whatever the detail says.
    std::string about{};
    // For kJoin the position of that peer in the answers.
    std::size_t peer = 0U;
};
// What the answers of all other listed peers mean for this server. At most one of
// the servers that see the same answers may create the group.
[[nodiscard]] ReplicationStartupChoice ChooseReplicationStart(const ReplicationStartupRequest& request, bool tables,
    std::span<const ReplicationProbeAnswer> answers);

// A server that has no group yet. Safe for concurrent use.
class ReplicationWaiting {
  public:
    ReplicationWaiting(ReplicationStartupRequest request, bool tables);
    ReplicationWaiting(const ReplicationWaiting&) = delete;
    ReplicationWaiting& operator=(const ReplicationWaiting&) = delete;

    // The reply to REPLICATION PROBE.
    void AppendProbe(std::string& reply) const;
    // The map of SHOW REPLICATION GROUP. Without `detailed` that of the greeting,
    // which every user gets, and the detail names the other servers.
    void AppendStatus(std::string& reply, bool detailed = true) const;

    // Asks the other peers again and again. True once this server may create the
    // group, and false after a stop. Throws std::invalid_argument when waiting
    // cannot help. The pause between two rounds grows while the answers stay the
    // same.
    [[nodiscard]] bool AwaitCreate(const ReplicationPeerProbe& probe, std::stop_token stop,
        std::chrono::milliseconds pause = std::chrono::milliseconds(1000));

  private:
    // Whether that is news.
    bool Show(bool creating, const ReplicationStartupChoice& choice);

    const ReplicationStartupRequest request_;
    const bool tables_;
    const std::vector<std::string> others_;
    const std::string list_;
    mutable std::mutex mutex_;
    std::condition_variable_any timer_;
    bool creating_ = false;
    std::string reason_{};
    std::string detail_{};
    std::string about_{};
    std::string known_group_{};
};

// Keeps other writers out of a directory while its server waits, and holds an
// empty directory for the catalog that the server needs meanwhile. The files of
// the real one stay closed.
class ReplicationWaitingRoom {
  public:
    explicit ReplicationWaitingRoom(const std::filesystem::path& root);
    ~ReplicationWaitingRoom();
    ReplicationWaitingRoom(const ReplicationWaitingRoom&) = delete;
    ReplicationWaitingRoom& operator=(const ReplicationWaitingRoom&) = delete;
    [[nodiscard]] const std::filesystem::path& path() const noexcept { return path_; }

  private:
    // Creates the directory before the lock in it.
    const std::filesystem::path root_;
    const ProcessLock lock_;
    const std::filesystem::path path_;
};

using FirstAdministrator = std::pair<std::string, scram::Verifier>;

// Turns a directory without a server, empty or not, into a group of itself. It
// opens it as a standalone one for the first administrator and the features that a
// group needs, and then seals it. The next call goes on after a crash.
void CreateReplicationGroup(CatalogConfig standalone, const std::optional<FirstAdministrator>& administrator,
    const ReplicationStartupRequest& request);

}  // namespace chunkdb
