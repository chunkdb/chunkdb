#pragma once

#include <atomic>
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

#include "chunkdb/backup_gate.hpp"
#include "chunkdb/chunk_store.hpp"
#include "crypto.hpp"

namespace chunkdb {

class ProcessLock;
class ReplicationGenesis;
struct DataDirManifest;
struct DirectoryLogEntry;
class ReplicationDirectoryLog;
struct ReplicationLogFetchView;
struct ReplicationTransfer;
struct ReplicationSnapshotStream;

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
    std::vector<ReplicationVoter> voters;
    friend bool operator==(const ReplicationMembership&, const ReplicationMembership&) = default;
};

[[nodiscard]] std::vector<std::uint8_t> EncodeReplicationMembership(const ReplicationMembership& membership,
    bool requires_log = false);
[[nodiscard]] ReplicationMembership DecodeReplicationMembership(std::span<const std::uint8_t> bytes,
    bool* requires_log = nullptr);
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
struct AdmittedReplicationMembership {
    std::shared_ptr<const ReplicationGenesis> inventory{};
    std::shared_ptr<const ReplicationLogFetchView> fetch_view{};
};

[[nodiscard]] AdmittedReplicationMembership AdmitReplicationMembership(
    const std::filesystem::path& root, DataDirManifest& manifest,
    const std::optional<ReplicationMembership>& requested, const std::optional<ReplicationMembership>& pending,
    const std::function<ReplicationTransfer(
        const ReplicationMembership&, const ReplicationDirectoryLog&)>& startup_fetch);

class ReplicationGroup {
  public:
    ReplicationGroup(std::optional<ReplicationMembership> membership,
        std::shared_ptr<const ReplicationLogFetchView> fetch_view);
    const std::optional<ReplicationMembership> membership;
    const std::string roster_digest;
    // A shared ticket covers a whole statement, including authentication
    // and read planning. Only a verified, durably applied cut is published.
    // The gate holds new readers behind a waiting publisher, so a steady
    // stream of reads cannot postpone catch-up.
    mutable BackupMaintenanceGate publication;
    // Set under exclusive publication before the first change to the cut.
    bool recovery_required = false;
    [[nodiscard]] bool RecoveryRequired() const;
    // Held across one catch-up round, including its transfer and staging.
    std::mutex receiving;
    std::shared_ptr<const ReplicationLogFetchView> fetch_view;

    // A session holds the ticket for the lifetime of the peer connection.
    enum class Admission { kAccepted, kMismatch, kDuplicate };
    [[nodiscard]] Admission AdmitPeer(std::string_view user, bool bound, std::string_view group,
        std::string_view member, std::string_view genesis, std::string_view roster,
        std::shared_ptr<const ReplicationVoter>& ticket) const;

    // Only a connection holding an admitted peer ticket may fetch the log.
    [[nodiscard]] std::string FetchLog(std::uint64_t term, std::uint64_t index, std::uint64_t offset) const;
    [[nodiscard]] std::string FetchSnapshot(const std::filesystem::path& root, std::uint64_t term,
        std::uint64_t index, std::uint64_t offset, std::shared_ptr<const ReplicationSnapshotStream>& stream) const;

  private:
    mutable std::mutex mutex_;
    mutable std::vector<std::weak_ptr<const ReplicationVoter>> live_;
#ifdef CHUNKDB_FAILPOINTS
    mutable std::atomic<bool> fail_fetch_entry_bound_{false};
    mutable std::atomic<bool> fail_fetch_first_entry_byte_bound_{false};
    mutable std::atomic<bool> fail_fetch_byte_bound_{false};
    mutable std::atomic<bool> fail_fetch_final_prefix_{false};
#endif
};

enum class ReplicationGroupReply { kShow, kHello, kPeerHello };
void AppendReplicationGroup(std::string& reply, const ReplicationGroup* group, ReplicationGroupReply kind);

}  // namespace chunkdb
