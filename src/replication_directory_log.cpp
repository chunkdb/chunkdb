#include "replication_directory_log.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstddef>
#include <iterator>
#include <limits>
#include <stdexcept>
#include <system_error>
#include <utility>

#include "checkpoint.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/logging.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_snapshot.hpp"
#include "shared_file_input.hpp"
#include "store_manifest.hpp"

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif

namespace chunkdb {
namespace {

constexpr std::array<std::uint8_t, 4> kMagic{'C', 'K', 'R', 'L'};
constexpr std::array<std::uint8_t, 4> kAppliedMagic{'C', 'K', 'M', 'P'};
constexpr std::size_t kAppliedBytes = 140U;
constexpr std::size_t kAppliedIndexOffset = 96U;
constexpr std::size_t kHeaderBytes = 108U;
constexpr std::size_t kSnapshotHeaderBytes = kHeaderBytes + 8U + 1U + 3U * crypto::Sha256Digest{}.size() + 4U;
constexpr std::size_t kCrcBytes = 4U;
constexpr std::size_t kEntryHeaderBytes = 20U;
constexpr auto kMaxLogBytes = kReplicationLogMaxBytes;
constexpr auto kMaxEntries = kReplicationLogMaxEntries;
constexpr std::size_t kCompactEntries = 64U;
constexpr std::size_t kCompactBytes = 32U * 1024U * 1024U;

[[noreturn]] void InvalidLog(const char* detail) {
    throw std::runtime_error(std::string("replication directory log: ") + detail);
}

bool IsLogSpaceExhausted(const std::error_code& error) {
    if (error == std::errc::no_space_on_device) return true;
#ifdef _WIN32
    return error == std::error_code(ERROR_DISK_QUOTA_EXCEEDED, std::system_category());
#else
    return error == std::error_code(EDQUOT, std::generic_category()) ||
        error == std::error_code(EDQUOT, std::system_category());
#endif
}

}  // namespace

crypto::Sha256Digest ExtendDirectoryLogPrefix(const crypto::Sha256Digest& prefix, const DirectoryLogEntry& entry) {
    std::vector<std::uint8_t> header;
    header.reserve(kEntryHeaderBytes);
    WriteLe64(header, entry.position.term);
    WriteLe64(header, entry.position.index);
    WriteLe32(header, static_cast<std::uint32_t>(entry.payload.size()));
    crypto::Sha256 hash;
    hash.Update("chunkdb replication applied prefix v1");
    hash.Update(prefix);
    hash.Update(header);
    hash.Update(entry.payload);
    return hash.Finish();
}

namespace {

// Saturate above the limit so append can try a smaller retained prefix
// without treating the initial size estimate as a publication failure.
std::size_t CountBytes(std::span<const DirectoryLogEntry> entries, std::size_t used) {
    if (used > kMaxLogBytes) return kMaxLogBytes + 1U;
    for (const auto& entry : entries) {
        if (kEntryHeaderBytes > kMaxLogBytes - used || entry.payload.size() > kMaxLogBytes - used - kEntryHeaderBytes)
            return kMaxLogBytes + 1U;
        used += kEntryHeaderBytes + entry.payload.size();
    }
    return used;
}

const char* AppendLimit(std::size_t header_bytes, std::span<const DirectoryLogEntry> prefix,
    std::span<const DirectoryLogEntry> suffix) {
    if (prefix.size() + suffix.size() > kMaxEntries) return "entry limit exceeded";
    if (CountBytes(suffix, CountBytes(prefix, header_bytes + kCrcBytes)) > kMaxLogBytes)
        return "file size limit exceeded";
    return nullptr;
}

crypto::Sha256Digest TakeDigest(std::span<const std::uint8_t> bytes, std::size_t& offset) {
    crypto::Sha256Digest digest{};
    std::ranges::copy(bytes.subspan(offset, digest.size()), digest.begin());
    offset += digest.size();
    return digest;
}

}  // namespace

ReplicationDirectoryLog::ReplicationDirectoryLog(std::filesystem::path path, const StoreId& directory,
    const ReplicationMembership& membership)
    : path_(std::move(path)), directory_(directory),
      membership_digest_(crypto::Sha256Of(EncodeReplicationMembership(membership))) {}

ReplicationDirectoryLog ReplicationDirectoryLog::Initialize(const std::filesystem::path& root, const StoreId& directory,
    const ReplicationMembership& membership, const crypto::Sha256Digest& inventory) {
    const auto path = root / kReplicationDirectoryLogName;
    if (std::filesystem::symlink_status(path).type() != std::filesystem::file_type::not_found)
        InvalidLog("initialization would replace a published file");
    ReplicationDirectoryLog log(path, directory, membership);
    log.inventory_digest_ = inventory;
    log.Publish({}, {}, 0U);
    return log;
}

std::optional<ReplicationDirectoryLog> ReplicationDirectoryLog::Read(const std::filesystem::path& root,
    const DataDirManifest& manifest, const std::optional<ReplicationMembership>& pending) {
    const auto path = root / kReplicationDirectoryLogName;
    const auto input = ReadOptionalRegularFile(path, kMaxLogBytes, "replication directory log");
    if (!input) {
        if (std::filesystem::symlink_status(root / kReplicationAppliedName).type() != std::filesystem::file_type::not_found)
            InvalidLog("applied position requires a committed directory log");
        if (manifest.replication_log_required) InvalidLog("required file is missing");
        return std::nullopt;
    }
    const auto& membership = manifest.replication_membership ? manifest.replication_membership : pending;
    if (!membership) InvalidLog("file has no bootstrap or membership owner");
    ReplicationDirectoryLog log(path, manifest.data_dir_id, *membership);
    const auto& bytes = *input;
    if (bytes.size() < kHeaderBytes + kCrcBytes || !std::ranges::equal(kMagic, std::span(bytes).first(4U)) ||
        ReadLe16(bytes, 6U) != 0U)
        InvalidLog("invalid header");
    const auto version = ReadLe16(bytes, 4U);
    if (version != 2U && version != 3U) InvalidLog("unknown log version");
    const auto header_bytes = version == 3U ? kSnapshotHeaderBytes : kHeaderBytes;
    const auto end = bytes.size() - kCrcBytes;
    if (end < header_bytes) InvalidLog("truncated snapshot header");
    if (ReadLe32(bytes, end) != Crc32(bytes.data(), end)) InvalidLog("checksum mismatch");
    if (!std::ranges::equal(log.directory_, std::span(bytes).subspan(8U, 16U)) ||
        !std::ranges::equal(log.membership_digest_, std::span(bytes).subspan(24U, 32U)))
        InvalidLog("file belongs to another directory or membership");
    std::ranges::copy(std::span(bytes).subspan(56U, 32U), log.inventory_digest_.begin());
    log.committed_ = ReadLe64(bytes, 88U);
    const auto base_index = ReadLe64(bytes, 96U);
    const auto count = ReadLe32(bytes, 104U);
    if (count > kMaxEntries ||
        count > std::numeric_limits<std::uint64_t>::max() - base_index ||
        log.committed_ < base_index || log.committed_ - base_index > count ||
        (base_index == 0U) != (version == 2U))
        InvalidLog("invalid log boundaries");
    if ((!manifest.replication_log_required || pending) && (count != 0U || base_index != 0U))
        InvalidLog("nonempty log before bootstrap publication completed");
    log.can_append_ = manifest.replication_log_required && !pending && HasDistinctReplicationEndpoints(*membership);

    std::size_t offset = header_bytes;
    if (base_index != 0U) {
        auto& snapshot = log.snapshot_;
        snapshot.entry.position = {ReadLe64(bytes, kHeaderBytes), base_index};
        if (snapshot.entry.position.term == 0U) InvalidLog("snapshot term is zero");
        std::size_t field = kHeaderBytes + 8U;
        snapshot.preceding_prefix = TakeDigest(bytes, field);
        if (base_index == 1U && snapshot.preceding_prefix != crypto::Sha256Digest{})
            InvalidLog("invalid snapshot preceding prefix");
        snapshot.genesis.users = TakeDigest(bytes, field);
        const auto present = bytes[field++];
        const auto genesis_catalog = TakeDigest(bytes, field);
        if (present == 1U) snapshot.genesis.catalog = genesis_catalog;
        else if (present != 0U || genesis_catalog != crypto::Sha256Digest{})
            InvalidLog("invalid snapshot genesis catalog digest");
        const auto size = ReadLe32(bytes, field);
        if (size > end - offset) InvalidLog("truncated snapshot payload");
        const auto payload = std::span(bytes).subspan(offset, size);
        snapshot.entry.payload.assign(payload.begin(), payload.end());
        offset += size;
    }
    if (count > (end - offset) / kEntryHeaderBytes) InvalidLog("truncated entries");
    log.entries_.reserve(count);
    std::uint64_t last_term = log.snapshot_.entry.position.term;
    for (std::uint64_t index = 1U; index <= count; ++index) {
        if (end - offset < kEntryHeaderBytes) InvalidLog("truncated entry header");
        const DirectoryLogPosition position{ReadLe64(bytes, offset), ReadLe64(bytes, offset + 8U)};
        const auto size = ReadLe32(bytes, offset + 16U);
        offset += kEntryHeaderBytes;
        if (position.index != base_index + index || position.term == 0U || position.term < last_term || size > end - offset)
            InvalidLog("invalid entry");
        const auto content = std::span(bytes).subspan(offset, size);
        log.entries_.push_back({position, {content.begin(), content.end()}});
        offset += size;
        last_term = position.term;
    }
    if (offset != end) InvalidLog("trailing log bytes");
    log.ReadApplied();
    return log;
}

void ReplicationDirectoryLog::RequireUsable() const {
    if (uncertain_) InvalidLog("publication outcome is unknown; restart required");
}

DirectoryLogPosition ReplicationDirectoryLog::last() const {
    RequireUsable();
    return entries_.empty() ? snapshot_.entry.position : entries_.back().position;
}

std::uint64_t ReplicationDirectoryLog::committed() const {
    RequireUsable();
    return committed_;
}

std::uint64_t ReplicationDirectoryLog::applied() const {
    RequireUsable();
    return applied_;
}

DirectoryLogPosition ReplicationDirectoryLog::applied_position() const {
    RequireUsable();
    const auto base = snapshot_.entry.position;
    return applied_ == base.index ? base : entries_[static_cast<std::size_t>(applied_ - base.index - 1U)].position;
}

const crypto::Sha256Digest& ReplicationDirectoryLog::applied_prefix() const {
    RequireUsable();
    return applied_prefix_;
}

const DirectoryLogSnapshot& ReplicationDirectoryLog::snapshot() const {
    RequireUsable();
    return snapshot_;
}

ReplicationLogFetchView ReplicationDirectoryLog::TakeFetchView() && {
    RequireUsable();
    if (!confirmed_ || applied_ != committed_) InvalidLog("fetch requires a confirmed, applied log");
    const auto base = snapshot_.entry.position;
    const auto count = static_cast<std::ptrdiff_t>(committed_ - base.index);
    ReplicationLogFetchView view{.base = base, .entries = std::vector<DirectoryLogEntry>(
        std::make_move_iterator(entries_.begin()), std::make_move_iterator(entries_.begin() + count))};
    view.prefixes.reserve(view.entries.size() + 1U);
    view.prefixes.push_back(base.index == 0U ? crypto::Sha256Digest{}
        : ExtendDirectoryLogPrefix(snapshot_.preceding_prefix, snapshot_.entry));
    for (const auto& entry : view.entries)
        view.prefixes.push_back(ExtendDirectoryLogPrefix(view.prefixes.back(), entry));
    if (view.prefixes.back() != applied_prefix_) InvalidLog("fetch prefix differs from the applied proof");
    view.snapshot = std::move(snapshot_);
    return view;
}

void ReplicationDirectoryLog::StageCut(const std::filesystem::path& stage, const ReplicationMembership& membership,
    const crypto::Sha256Digest& inventory, const DirectoryLogSnapshot* received) const {
    RequireUsable();
    ReplicationDirectoryLog staged(stage / kReplicationDirectoryLogName, directory_, membership);
    if (!confirmed_ || !can_append_ || staged.membership_digest_ != membership_digest_)
        InvalidLog("installation requires a confirmed local membership");
    staged.inventory_digest_ = inventory;
    auto suffix = entries();
    const auto& boundary = received ? *received : snapshot_;
    auto position = boundary.entry.position;
    auto proof = position.index == 0U ? crypto::Sha256Digest{}
        : ExtendDirectoryLogPrefix(boundary.preceding_prefix, boundary.entry);
    if (received) {
        if (position.index <= committed_ || position.term < applied_position().term || applied_ != committed_)
            InvalidLog("snapshot would replace committed history");
        if (position.index <= last().index) {
            const auto count = static_cast<std::size_t>(position.index - snapshot_.entry.position.index);
            const auto& local = suffix[count - 1U];
            if (local.position.term == position.term) {
                auto prefix = applied_prefix_;
                for (const auto& entry : suffix.first(count).subspan(applied_ - snapshot_.entry.position.index))
                    prefix = ExtendDirectoryLogPrefix(prefix, entry);
                if (prefix != proof) InvalidLog("same snapshot position has different payloads");
                suffix = suffix.subspan(count);
            } else {
                suffix = {};
            }
        } else {
            suffix = {};
        }
    } else {
        for (const auto& entry : suffix.first(committed_ - position.index)) {
            position = entry.position;
            proof = ExtendDirectoryLogPrefix(proof, entry);
        }
    }
    staged.Publish(boundary, suffix, position.index);
    AtomicWrite(stage / kReplicationAppliedName, staged.EncodeApplied(position, proof), true, true);
}

std::span<const DirectoryLogEntry> ReplicationDirectoryLog::entries() const {
    RequireUsable();
    return entries_;
}

const crypto::Sha256Digest& ReplicationDirectoryLog::inventory_digest() const {
    RequireUsable();
    return inventory_digest_;
}

void ReplicationDirectoryLog::Confirm() {
    RequireUsable();
    if (confirmed_) return;
    SyncFilePath(path_);
    if (applied_ != 0U) SyncFilePath(path_.parent_path() / kReplicationAppliedName);
    SyncParentDirectory(path_);
    confirmed_ = true;
}

void ReplicationDirectoryLog::AdvanceApplied(DirectoryLogPosition position) {
    RequireUsable();
    const auto offset = static_cast<std::size_t>(applied_ - snapshot_.entry.position.index);
    if (applied_ == committed_ || position.index != applied_ + 1U ||
        entries_[offset].position != position)
        InvalidLog("applied position must advance through the committed prefix in order");
    const auto prefix = ExtendDirectoryLogPrefix(applied_prefix_, entries_[offset]);
    AtomicWrite(path_.parent_path() / kReplicationAppliedName, EncodeApplied(position, prefix), true, true,
        &uncertain_, nullptr, false, [] {
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLIED_BEFORE_RENAME_ONCE");
        }, "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLIED_AFTER_RENAME_ONCE");
    uncertain_ = false;
    applied_ = position.index;
    prior_applied_prefix_ = applied_prefix_;
    applied_prefix_ = prefix;
}

void ReplicationDirectoryLog::CompactApplied(const DirectoryLogCatalogGenesis& genesis) {
    RequireUsable();
    if (!can_append_ || applied_ == snapshot_.entry.position.index) return;
    if (!confirmed_ || applied_ != committed_) InvalidLog("compaction requires a confirmed, applied cut");
    const auto count = static_cast<std::size_t>(applied_ - snapshot_.entry.position.index);
    const auto applied = std::span(entries_).first(count);
    // A new base replaces the old base and keeps the last applied payload.
    if (count < kCompactEntries && CountBytes(applied.first(count - 1U), snapshot_.entry.payload.size()) < kCompactBytes)
        return;
    const auto suffix = std::span(entries_).subspan(count);
    DirectoryLogSnapshot replacement{
        .entry = applied.back(), .preceding_prefix = prior_applied_prefix_, .genesis = genesis,
    };
    try {
        Publish(replacement, suffix, committed_, /*optional_compaction=*/true);
    } catch (const std::system_error& error) {
        if (uncertain_ || !IsLogSpaceExhausted(error.code())) throw;
        LogMessage(LogLevel::kWarn, LogComponent::kRecovery, "directory log compaction deferred due to storage limits",
            {{"path", path_.string()}, {"error", error.what()}});
        return;
    }
    snapshot_ = std::move(replacement);
    entries_.erase(entries_.begin(), entries_.begin() + static_cast<std::ptrdiff_t>(count));
}

std::vector<std::uint8_t> ReplicationDirectoryLog::EncodeApplied(DirectoryLogPosition position,
    const crypto::Sha256Digest& prefix) const {
    std::vector<std::uint8_t> bytes(kAppliedMagic.begin(), kAppliedMagic.end());
    bytes.reserve(kAppliedBytes);
    WriteLe16(bytes, 1U);
    WriteLe16(bytes, 0U);
    bytes.insert(bytes.end(), directory_.begin(), directory_.end());
    bytes.insert(bytes.end(), membership_digest_.begin(), membership_digest_.end());
    bytes.insert(bytes.end(), inventory_digest_.begin(), inventory_digest_.end());
    WriteLe64(bytes, position.term);
    WriteLe64(bytes, position.index);
    bytes.insert(bytes.end(), prefix.begin(), prefix.end());
    WriteLe32(bytes, Crc32(bytes));
    return bytes;
}

void ReplicationDirectoryLog::ReadApplied() {
    const auto bytes = ReadOptionalRegularFile(path_.parent_path() / kReplicationAppliedName, kAppliedBytes,
        "replication applied position");
    const auto base = snapshot_.entry.position;
    if (!bytes) {
        if (base.index != 0U) InvalidLog("snapshot requires an applied position");
        return;
    }
    if (bytes->size() != kAppliedBytes) InvalidLog("invalid applied position length");
    const auto index = ReadLe64(*bytes, kAppliedIndexOffset);
    if (index == 0U || index < base.index || index > committed_)
        InvalidLog("applied position is outside the committed prefix");
    if (base.index != 0U) {
        prior_applied_prefix_ = snapshot_.preceding_prefix;
        applied_prefix_ = ExtendDirectoryLogPrefix(prior_applied_prefix_, snapshot_.entry);
    }
    const auto prefix = std::span(entries_).first(static_cast<std::size_t>(index - base.index));
    for (const auto& entry : prefix) {
        prior_applied_prefix_ = applied_prefix_;
        applied_prefix_ = ExtendDirectoryLogPrefix(prior_applied_prefix_, entry);
    }
    const auto position = prefix.empty() ? base : prefix.back().position;
    if (*bytes != EncodeApplied(position, applied_prefix_))
        InvalidLog("applied position does not match the committed prefix");
    applied_ = index;
}

std::optional<DirectoryLogPosition> ReplicationDirectoryLog::Append(DirectoryLogPosition previous,
    std::span<const DirectoryLogEntry> entries, std::uint64_t leader_commit) {
    RequireUsable();
    if (std::filesystem::symlink_status(path_.parent_path() / kReplicationInstallName).type() !=
        std::filesystem::file_type::not_found)
        InvalidLog("pending snapshot installation requires recovery before append");
    if (!can_append_ || std::filesystem::symlink_status(path_.parent_path() / kReplicationGenesisFileName).type() !=
            std::filesystem::file_type::not_found)
        InvalidLog("append requires completed bootstrap and distinct peer endpoints");
    const auto base = snapshot_.entry.position;
    if (previous.index < base.index || previous.index - base.index > entries_.size())
        return std::nullopt;
    const auto retained = static_cast<std::size_t>(previous.index - base.index);
    if (previous.term != (retained == 0U ? base.term : entries_[retained - 1U].position.term))
        return std::nullopt;
    if (entries.size() > kMaxEntries ||
        entries.size() > std::numeric_limits<std::uint64_t>::max() - previous.index)
        InvalidLog("entry limit exceeded");

    auto matched = previous;
    std::size_t changed = entries.size();
    for (std::size_t i = 0; i < entries.size(); ++i) {
        const auto& entry = entries[i];
        if (entry.position.index != matched.index + 1U || entry.position.term == 0U || entry.position.term < matched.term)
            InvalidLog("append batch is out of order");
        if (changed == entries.size()) {
            const auto offset = retained + i;
            if (offset == entries_.size()) {
                changed = i;
            } else {
                const auto& local = entries_[offset];
                if (entry.position.term != local.position.term) {
                    if (entry.position.index <= committed_) InvalidLog("append would replace committed history");
                    changed = i;
                } else if (entry.payload != local.payload) {
                    InvalidLog("same position has different payloads");
                }
            }
        }
        matched = entry.position;
    }

    const auto commit = std::max(committed_, std::min(leader_commit, matched.index));
    if (changed == entries.size()) {
        if (commit != committed_) Publish(snapshot_, entries_, commit);
        else Confirm();
    } else {
        const auto keep = retained + changed;
        auto prefix = std::span(entries_).first(keep);
        const auto suffix = entries.subspan(changed);
        const auto header_bytes = base.index == 0U ? kHeaderBytes : kSnapshotHeaderBytes + snapshot_.entry.payload.size();
        DirectoryLogSnapshot compacted;
        if (const auto* limit = AppendLimit(header_bytes, prefix, suffix)) {
            const auto covered = static_cast<std::size_t>(applied_ - base.index);
            if (covered == 0U) InvalidLog(limit);
            // Reconciliation already ruled out replacing committed entries.
            // Only drop the applied part of the matching retained prefix.
            const auto& boundary = prefix[covered - 1U];
            prefix = prefix.subspan(covered);
            if (const auto* compacted_limit = AppendLimit(kSnapshotHeaderBytes + boundary.payload.size(), prefix, suffix))
                InvalidLog(compacted_limit);
            const auto root = path_.parent_path();
            const auto manifest = ReadDataDirManifest(root);
            if (!manifest || manifest->data_dir_id != directory_ || !manifest->replication_log_required ||
                    !manifest->replication_membership ||
                    crypto::Sha256Of(EncodeReplicationMembership(*manifest->replication_membership)) != membership_digest_)
                InvalidLog("compaction requires the current local membership");
            const auto genesis = VerifyManagedCatalogCompaction(root, *manifest, *this);
            Confirm();
            compacted = {.entry = boundary, .preceding_prefix = prior_applied_prefix_, .genesis = genesis};
        }
        std::vector<DirectoryLogEntry> replacement;
        replacement.reserve(prefix.size() + suffix.size());
        replacement.insert(replacement.end(), prefix.begin(), prefix.end());
        replacement.insert(replacement.end(), suffix.begin(), suffix.end());
        const bool compacting = compacted.entry.position.index != 0U;
        Publish(compacting ? compacted : snapshot_, replacement, commit);
        if (compacting) snapshot_ = std::move(compacted);
        entries_.swap(replacement);
    }
    committed_ = commit;
    return matched;
}

void ReplicationDirectoryLog::Publish(const DirectoryLogSnapshot& snapshot, std::span<const DirectoryLogEntry> entries,
    std::uint64_t committed, bool optional_compaction) {
    const bool compacted = snapshot.entry.position.index != 0U;
    const auto header_bytes = compacted ? kSnapshotHeaderBytes + snapshot.entry.payload.size() : kHeaderBytes;
    const auto size = CountBytes(entries, header_bytes + kCrcBytes);
    if (size > kMaxLogBytes) InvalidLog("file size limit exceeded");
    std::vector<std::uint8_t> bytes;
    bytes.reserve(size);
    bytes.insert(bytes.end(), kMagic.begin(), kMagic.end());
    WriteLe16(bytes, compacted ? 3U : 2U);
    WriteLe16(bytes, 0U);
    bytes.insert(bytes.end(), directory_.begin(), directory_.end());
    bytes.insert(bytes.end(), membership_digest_.begin(), membership_digest_.end());
    bytes.insert(bytes.end(), inventory_digest_.begin(), inventory_digest_.end());
    WriteLe64(bytes, committed);
    WriteLe64(bytes, snapshot.entry.position.index);
    WriteLe32(bytes, static_cast<std::uint32_t>(entries.size()));
    if (compacted) {
        WriteLe64(bytes, snapshot.entry.position.term);
        bytes.insert(bytes.end(), snapshot.preceding_prefix.begin(), snapshot.preceding_prefix.end());
        bytes.insert(bytes.end(), snapshot.genesis.users.begin(), snapshot.genesis.users.end());
        bytes.push_back(snapshot.genesis.catalog ? 1U : 0U);
        const auto genesis_catalog = snapshot.genesis.catalog.value_or(crypto::Sha256Digest{});
        bytes.insert(bytes.end(), genesis_catalog.begin(), genesis_catalog.end());
        WriteLe32(bytes, static_cast<std::uint32_t>(snapshot.entry.payload.size()));
        bytes.insert(bytes.end(), snapshot.entry.payload.begin(), snapshot.entry.payload.end());
    }
    for (const auto& entry : entries) {
        WriteLe64(bytes, entry.position.term);
        WriteLe64(bytes, entry.position.index);
        WriteLe32(bytes, static_cast<std::uint32_t>(entry.payload.size()));
        bytes.insert(bytes.end(), entry.payload.begin(), entry.payload.end());
    }
    WriteLe32(bytes, Crc32(bytes));
    AtomicWrite(path_, bytes, true, true, &uncertain_, "CHUNKDB_FAILPOINT_DIRECTORY_LOG_SYNC_FAIL_ONCE", false, [&] {
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_BEFORE_RENAME_ONCE");
        if (kFailpointsCompiled && optional_compaction &&
            ConsumeFailpointEnv("CHUNKDB_FAILPOINT_DIRECTORY_LOG_COMPACTION_QUOTA_ONCE")) {
#ifdef _WIN32
            throw BuildWin32Error("failed to replace compacted directory log", path_, ERROR_DISK_QUOTA_EXCEEDED);
#else
            throw BuildErrnoError("failed to replace compacted directory log", path_, EDQUOT);
#endif
        }
    }, "CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_AFTER_RENAME_ONCE");
    uncertain_ = false;
    confirmed_ = true;
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_AFTER_SYNC_ONCE");
}

}  // namespace chunkdb
