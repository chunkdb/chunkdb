#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "crypto.hpp"

namespace chunkdb {

namespace cql { struct ReplicationRpc; }
class ProcessLock;
class ReplicationGenesis;
struct DataDirManifest;
struct DirectoryLogEntry;
class ReplicationDirectoryLog;
class ReplicationElection;
struct ReplicationLogFetchView;

inline constexpr std::string_view kReplicationGenesisFileName = "chunkdb.replication.pending";
inline constexpr std::size_t kReplicationFetchBytes = 32U * 1024U;

struct ReplicationVoter {
    std::string member;
    std::string endpoint;
    std::string user;
    friend bool operator==(const ReplicationVoter&, const ReplicationVoter&) = default;
};

struct ReplicationMembership {
    StoreId group{};
    crypto::Sha256Digest genesis{};
    std::string local_member;
    // Immutable bootstrap identities. Bits in initial_learners refer to
    // their sorted positions. Voting rights thereafter belong to the log.
    std::vector<ReplicationVoter> voters;
    std::uint64_t initial_learners = 0U;
    friend bool operator==(const ReplicationMembership&, const ReplicationMembership&) = default;
};

struct ReplicationTermVote {
    std::uint64_t term = 0U;
    std::string voted_for{};
    bool participating = false;
    friend bool operator==(const ReplicationTermVote&, const ReplicationTermVote&) = default;
};

[[nodiscard]] std::vector<std::uint8_t> EncodeReplicationMembership(const ReplicationMembership& membership,
    bool requires_log = false, const std::optional<ReplicationTermVote>& term_vote = std::nullopt);
[[nodiscard]] ReplicationMembership DecodeReplicationMembership(std::span<const std::uint8_t> bytes,
    bool* requires_log = nullptr, std::optional<ReplicationTermVote>* term_vote = nullptr);
[[nodiscard]] ReplicationMembership ReadReplicationBootstrap(const std::filesystem::path& path, std::string member);
[[nodiscard]] bool HasDistinctReplicationEndpoints(const ReplicationMembership& membership);
[[nodiscard]] std::string ReplicationDigestHex(const crypto::Sha256Digest& digest);
[[nodiscard]] std::string ReplicationRosterDigest(const ReplicationMembership& membership);
[[nodiscard]] std::string PrintReplicationGenesis(const std::filesystem::path& root, bool convert_shared_logs = false);
void ValidateReplicationSeed(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ReplicationMembership& requested);

[[nodiscard]] std::optional<ReplicationMembership> ReadReplicationDecision(
    const std::filesystem::path& root, const DataDirManifest& directory);
void RequireStandaloneMutation(const std::filesystem::path& root);

// Startup alone calls this, under the exclusive catalog lock, before serving
// sessions or opening writable table stores.
void ActivateReplicationGroup(const std::filesystem::path& root, const DataDirManifest& manifest,
    const ProcessLock& lock);

// Requires both exclusive directory locks and serialization with all manifest
// publishers. The expected term and vote come from checked startup or a
// successful publication. An uncertain publication requires restart.
void PersistReplicationTermVote(const std::filesystem::path& root, DataDirManifest& expected,
    ReplicationTermVote next);

struct AdmittedReplicationMembership {
    std::shared_ptr<const ReplicationGenesis> inventory{};
    std::shared_ptr<const ReplicationLogFetchView> fetch_view{};
};

[[nodiscard]] AdmittedReplicationMembership AdmitReplicationMembership(
    const std::filesystem::path& root, DataDirManifest& manifest,
    const std::optional<ReplicationMembership>& requested, const std::optional<ReplicationMembership>& pending,
    const std::function<std::vector<DirectoryLogEntry>(
        const ReplicationMembership&, const ReplicationDirectoryLog&)>& startup_fetch);

class ReplicationGroup {
  public:
    ReplicationGroup(std::optional<ReplicationMembership> membership,
        std::shared_ptr<const ReplicationLogFetchView> fetch_view, std::optional<std::uint64_t> term);
    const std::optional<ReplicationMembership> membership;
    const std::string roster_digest;
    const std::shared_ptr<const ReplicationLogFetchView> fetch_view;
    const std::optional<std::uint64_t> term;
    std::shared_ptr<ReplicationElection> election{};

    // A session holds the ticket for the lifetime of the peer connection.
    enum class Admission { kAccepted, kMismatch, kDuplicate };
    [[nodiscard]] Admission AdmitPeer(std::string_view user, bool bound, std::string_view group,
        std::string_view member, std::string_view genesis, std::string_view roster,
        std::shared_ptr<const ReplicationVoter>& ticket) const;

  private:
    mutable std::mutex mutex_;
    mutable std::vector<std::weak_ptr<const ReplicationVoter>> live_;
};

enum class ReplicationGroupReply { kShow, kHello, kPeerHello };
// Returns the session term from the very same snapshot as the greeting.
std::uint64_t AppendReplicationGroup(std::string& reply, const ReplicationGroup* group, ReplicationGroupReply kind);
[[nodiscard]] std::string HandleReplicationRpc(ReplicationElection& election, std::string_view member,
    const cql::ReplicationRpc& rpc);
// Only a connection holding an admitted peer ticket may fetch the log.
[[nodiscard]] std::string FetchReplicationLog(const ReplicationLogFetchView& view, std::uint64_t term,
    std::uint64_t index, std::uint64_t offset);

}  // namespace chunkdb
