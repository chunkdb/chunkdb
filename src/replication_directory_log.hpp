#pragma once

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

// One owner under the exclusive directory lock serializes mutations. The
// caller authenticates the leader and verifies its term before calling Append.
// A read-only instance may also be opened by offline verification.
class ReplicationDirectoryLog {
  public:
    ReplicationDirectoryLog(ReplicationDirectoryLog&&) noexcept = default;
    ReplicationDirectoryLog& operator=(ReplicationDirectoryLog&&) noexcept = default;

    static void Initialize(const std::filesystem::path& root, const StoreId& directory,
        const ReplicationMembership& membership, const crypto::Sha256Digest& inventory);
    [[nodiscard]] static std::optional<ReplicationDirectoryLog> Read(const std::filesystem::path& root,
        const DataDirManifest& manifest, const std::optional<ReplicationMembership>& pending);

    [[nodiscard]] DirectoryLogPosition last() const;
    [[nodiscard]] std::uint64_t committed() const;
    [[nodiscard]] std::uint64_t applied() const;
    [[nodiscard]] std::span<const DirectoryLogEntry> entries() const;
    [[nodiscard]] const crypto::Sha256Digest& inventory_digest() const;

    // Startup confirms a replacement that may have survived before directory sync.
    void Confirm();
    // The caller holds publication admission and has synced and verified the
    // complete change. Advance exactly one committed entry.
    void AdvanceApplied(DirectoryLogPosition position);

    // An absent match leaves the file untouched. On success the returned
    // position identifies the last entry matched by this append, even if a
    // longer, uncommitted local tail remains on disk.
    [[nodiscard]] std::optional<DirectoryLogPosition> Append(DirectoryLogPosition previous,
        std::span<const DirectoryLogEntry> entries, std::uint64_t leader_commit);

  private:
    ReplicationDirectoryLog(std::filesystem::path path, const StoreId& directory,
        const ReplicationMembership& membership);
    void RequireUsable() const;
    void Publish(std::span<const DirectoryLogEntry> entries, std::uint64_t committed);
    void ReadApplied();
    [[nodiscard]] std::vector<std::uint8_t> EncodeApplied(DirectoryLogPosition position,
        const crypto::Sha256Digest& prefix) const;

    std::filesystem::path path_;
    StoreId directory_{};
    crypto::Sha256Digest membership_digest_{};
    crypto::Sha256Digest inventory_digest_{};
    std::vector<DirectoryLogEntry> entries_{};
    std::uint64_t committed_ = 0;
    std::uint64_t applied_ = 0;
    crypto::Sha256Digest applied_prefix_{};
    bool confirmed_ = false;
    bool uncertain_ = false;
    bool can_append_ = false;
};

}  // namespace chunkdb
