#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "replication_group.hpp"

namespace chunkdb {

inline constexpr std::string_view kReplicationDirectoryLogName = "chunkdb.replication.log";
inline constexpr std::string_view kReplicationAppliedName = "chunkdb.replication.applied";
inline constexpr std::size_t kReplicationLogMaxBytes = 64U * 1024U * 1024U;
inline constexpr std::size_t kReplicationLogMaxEntries = 65536U;

struct DirectoryLogPosition {
    std::uint64_t term = 0;
    std::uint64_t index = 0;
    friend bool operator==(const DirectoryLogPosition&, const DirectoryLogPosition&) = default;
};

struct DirectoryLogEntry {
    DirectoryLogPosition position{};
    std::vector<std::uint8_t> payload{};
    friend bool operator==(const DirectoryLogEntry&, const DirectoryLogEntry&) = default;
};

[[nodiscard]] crypto::Sha256Digest ExtendDirectoryLogPrefix(const crypto::Sha256Digest& prefix,
    const DirectoryLogEntry& entry);

// These original digests remain in the inventory when table records change.
struct DirectoryLogCatalogGenesis {
    crypto::Sha256Digest users{};
    std::optional<crypto::Sha256Digest> catalog{};
};

struct DirectoryLogSnapshot {
    DirectoryLogEntry entry{};
    crypto::Sha256Digest preceding_prefix{};
    DirectoryLogCatalogGenesis genesis{};
};

struct ReplicationLogFetchView {
    DirectoryLogPosition base{};
    // Contiguous committed entries strictly after the base.
    std::vector<DirectoryLogEntry> entries{};
    // Begins with the base (the zero digest for genesis), then one per entry.
    std::vector<crypto::Sha256Digest> prefixes{};
    DirectoryLogSnapshot snapshot{};

    [[nodiscard]] DirectoryLogPosition committed() const noexcept {
        return entries.empty() ? base : entries.back().position;
    }
};

// One owner under the exclusive directory lock serializes mutations. The
// caller authenticates the leader and verifies its term before calling Append.
// A read-only instance may also be opened by offline verification.
class ReplicationDirectoryLog {
  public:
    ReplicationDirectoryLog(ReplicationDirectoryLog&&) noexcept = default;
    ReplicationDirectoryLog& operator=(ReplicationDirectoryLog&&) noexcept = default;

    [[nodiscard]] static ReplicationDirectoryLog Initialize(const std::filesystem::path& root, const StoreId& directory,
        const ReplicationMembership& membership, const crypto::Sha256Digest& inventory);
    [[nodiscard]] static std::optional<ReplicationDirectoryLog> Read(const std::filesystem::path& root,
        const DataDirManifest& manifest, const std::optional<ReplicationMembership>& pending);

    [[nodiscard]] DirectoryLogPosition last() const;
    [[nodiscard]] std::uint64_t committed() const;
    [[nodiscard]] std::uint64_t applied() const;
    [[nodiscard]] DirectoryLogPosition applied_position() const;
    [[nodiscard]] const crypto::Sha256Digest& applied_prefix() const;
    [[nodiscard]] const DirectoryLogSnapshot& snapshot() const;
    // Entries strictly after snapshot().entry.position, starting at its index + 1.
    [[nodiscard]] std::span<const DirectoryLogEntry> entries() const;
    [[nodiscard]] const crypto::Sha256Digest& inventory_digest() const;

    // Consumes the startup log after replay and any compaction. Only the
    // base position and retained committed payloads belong in the fetch view.
    [[nodiscard]] ReplicationLogFetchView TakeFetchView() &&;

    // Prepare the receiver's log and applied proof in a private directory.
    // A received snapshot supersedes only history below its boundary. Local
    // table replay keeps the existing log, including its uncommitted tail.
    void StageCut(const std::filesystem::path& stage, const ReplicationMembership& membership,
        const crypto::Sha256Digest& inventory, const DirectoryLogSnapshot* received) const;

    // Startup confirms a replacement that may have survived before directory sync.
    void Confirm();
    // The caller holds publication admission and has synced and verified the
    // complete change. Advance exactly one committed entry.
    void AdvanceApplied(DirectoryLogPosition position);

    // The caller has verified the cut and retired any apply guard. Retire a
    // covered prefix when it reaches the startup compaction threshold.
    // Disk exhaustion before replacement defers this optional compaction.
    void CompactApplied(const DirectoryLogCatalogGenesis& genesis);

    // An absent match leaves the file untouched. On success the returned
    // position identifies the last entry matched by this append, even if a
    // longer, uncommitted local tail remains on disk. A replacement that
    // would exceed the log bounds can prune a verified applied prefix in
    // the same publication. The caller holds managed publication admission.
    [[nodiscard]] std::optional<DirectoryLogPosition> Append(DirectoryLogPosition previous,
        std::span<const DirectoryLogEntry> entries, std::uint64_t leader_commit);

  private:
    ReplicationDirectoryLog(std::filesystem::path path, const StoreId& directory,
        const ReplicationMembership& membership);
    void RequireUsable() const;
    void Publish(const DirectoryLogSnapshot& snapshot, std::span<const DirectoryLogEntry> entries,
        std::uint64_t committed, bool optional_compaction = false);
    void ReadApplied();
    [[nodiscard]] std::vector<std::uint8_t> EncodeApplied(DirectoryLogPosition position,
        const crypto::Sha256Digest& prefix) const;

    std::filesystem::path path_;
    StoreId directory_{};
    crypto::Sha256Digest membership_digest_{};
    crypto::Sha256Digest inventory_digest_{};
    DirectoryLogSnapshot snapshot_{};
    std::vector<DirectoryLogEntry> entries_{};
    std::uint64_t committed_ = 0;
    std::uint64_t applied_ = 0;
    crypto::Sha256Digest prior_applied_prefix_{};
    crypto::Sha256Digest applied_prefix_{};
    bool confirmed_ = false;
    bool uncertain_ = false;
    bool can_append_ = false;
};

}  // namespace chunkdb
