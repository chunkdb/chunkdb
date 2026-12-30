#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <span>
#include <string_view>
#include <vector>

#include "replication_group.hpp"
#include "replication_log_entry.hpp"
#include "replication_log_segments.hpp"

namespace chunkdb {

inline constexpr std::string_view kReplicationDirectoryLogName = "chunkdb.replication.log";
inline constexpr std::string_view kReplicationAppliedName = "chunkdb.replication.applied";

[[nodiscard]] crypto::Sha256Digest ExtendDirectoryLogPrefix(const crypto::Sha256Digest& prefix,
    const DirectoryLogEntry& entry);
// A write entry enters the chain by the digest of its payload, which the
// caller can compute before it holds a lock.
[[nodiscard]] crypto::Sha256Digest ExtendDirectoryLogPrefix(const crypto::Sha256Digest& prefix,
    DirectoryLogPosition position, std::size_t payload_bytes, const crypto::Sha256Digest& payload_digest);

// The members at a committed position, and what a log that starts there has to
// know. The payload is an election record that states them, not the entry of that
// position, which can be a write.
struct DirectoryLogSnapshot {
    DirectoryLogEntry entry{};
    // The digest of the log through the position.
    crypto::Sha256Digest prefix{};
};

// The replication log of one member: a header with the base, and append-only
// segments with the entries after it, so that an append does not rewrite the
// log. The applied record trails the tables, which redo the entries after it at
// the next start.
//
// One owner under the exclusive directory lock serializes mutations. The
// caller authenticates the leader and verifies its term before calling Append.
// A read-only instance may also be opened by offline verification.
class ReplicationDirectoryLog {
  public:
    ReplicationDirectoryLog(ReplicationDirectoryLog&&) noexcept = default;
    ReplicationDirectoryLog& operator=(ReplicationDirectoryLog&&) noexcept = default;

    [[nodiscard]] static ReplicationDirectoryLog Initialize(const std::filesystem::path& root, const StoreId& directory,
        const ReplicationMembership& membership, const crypto::Sha256Digest& inventory);
    // `pending` is the membership of a decision that is still there. Its log has
    // no entry yet.
    [[nodiscard]] static std::optional<ReplicationDirectoryLog> Read(const std::filesystem::path& root,
        const DataDirManifest& manifest, const std::optional<ReplicationMembership>& pending);

    [[nodiscard]] DirectoryLogPosition last() const;
    [[nodiscard]] std::uint64_t committed() const;
    [[nodiscard]] std::uint64_t applied() const;
    [[nodiscard]] DirectoryLogPosition applied_position() const;
    [[nodiscard]] const crypto::Sha256Digest& applied_prefix() const;
    // The base. Without a position the log starts with its first entry.
    [[nodiscard]] const DirectoryLogSnapshot& snapshot() const;
    // Entries strictly after snapshot().entry.position, starting at its index + 1.
    [[nodiscard]] std::span<const DirectoryLogEntry> entries() const;
    [[nodiscard]] const crypto::Sha256Digest& inventory_digest() const;

    // Prepares the log of a received cut and its applied record in a private
    // directory. It starts a new segment and keeps no entry.
    void StageCut(const std::filesystem::path& stage, const ReplicationMembership& membership,
        const crypto::Sha256Digest& inventory, const DirectoryLogSnapshot& received) const;

    // Startup confirms a replacement that may have survived before directory
    // sync, and opens the last segment for appends.
    void Confirm();

    // An absent match leaves the file untouched. On success the returned
    // position identifies the last entry matched by this append, even if a
    // longer, uncommitted local tail remains on disk.
    [[nodiscard]] std::optional<DirectoryLogPosition> Append(DirectoryLogPosition previous,
        std::span<const DirectoryLogEntry> entries, std::uint64_t leader_commit);

    // The leader stages entries in memory and writes them in batches. One
    // thread at a time writes, without the lock that guards everything else.
    struct PendingBatch {
        std::uint64_t previous = 0U;
        std::uint64_t through = 0U;
        std::vector<std::uint8_t> bytes{};
    };
    [[nodiscard]] std::uint64_t durable() const noexcept { return durable_; }
    void Stage(DirectoryLogEntry entry);
    [[nodiscard]] PendingBatch EncodePending() const;
    void Write(const PendingBatch& batch) { segments_->Append(batch.previous, batch.bytes); }
    void FinishPending(const PendingBatch& batch, bool written);
    // Drops staged entries after `index`, which no batch holds.
    void DropStaged(std::uint64_t index);
    void Commit(std::uint64_t index);

    // The tables are durable through this committed entry.
    void RecordApplied(DirectoryLogPosition position, const crypto::Sha256Digest& prefix);
    // Drops entries through a position at or below the applied record.
    // `record` is an election record with the members there.
    void MoveBase(DirectoryLogPosition position, const crypto::Sha256Digest& prefix, std::vector<std::uint8_t> record);

  private:
    ReplicationDirectoryLog(const std::filesystem::path& root, const StoreId& directory,
        const ReplicationMembership& membership);
    void RequireUsable() const;
    void PublishHeader(std::uint64_t first_segment);
    void ReadApplied();
    [[nodiscard]] std::vector<std::uint8_t> EncodeApplied(DirectoryLogPosition position,
        const crypto::Sha256Digest& prefix) const;

    std::filesystem::path path_;
    StoreId directory_{};
    crypto::Sha256Digest member_digest_{};
    crypto::Sha256Digest inventory_digest_{};
    DirectoryLogSnapshot snapshot_{};
    std::vector<DirectoryLogEntry> entries_{};
    std::uint64_t committed_ = 0;
    std::uint64_t applied_ = 0;
    crypto::Sha256Digest applied_prefix_{};
    bool confirmed_ = false;
    bool uncertain_ = false;
    std::unique_ptr<ReplicationLogSegments> segments_;
    std::uint64_t durable_ = 0U;
};

}  // namespace chunkdb
