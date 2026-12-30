#include "replication_directory_log.hpp"

#include <algorithm>
#include <array>
#include <cstddef>
#include <iterator>
#include <limits>
#include <stdexcept>
#include <utility>

#include "checkpoint.hpp"
#include "chunkdb/crc32.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_members.hpp"
#include "replication_snapshot.hpp"
#include "replication_write_entry.hpp"
#include "shared_file_input.hpp"
#include "store_manifest.hpp"

namespace chunkdb {
namespace {

constexpr std::array<std::uint8_t, 4> kMagic{'C', 'K', 'R', 'L'};
constexpr std::uint16_t kLogVersion = 5U;
constexpr std::array<std::uint8_t, 4> kAppliedMagic{'C', 'K', 'M', 'P'};
constexpr std::size_t kAppliedBytes = 140U;
constexpr std::size_t kAppliedIndexOffset = 96U;
// Offsets in the header, after the magic, the version, the directory and the member.
constexpr std::size_t kInventoryOffset = 56U;
constexpr std::size_t kBaseTermOffset = 88U;
constexpr std::size_t kBaseIndexOffset = 96U;
constexpr std::size_t kBasePrefixOffset = 104U;
constexpr std::size_t kFirstSegmentOffset = 136U;
constexpr std::size_t kRecordBytesOffset = 144U;
constexpr std::size_t kHeaderBytes = 148U;
constexpr std::size_t kCrcBytes = 4U;
constexpr std::size_t kEntryHeaderBytes = 20U;

[[noreturn]] void InvalidLog(const char* detail) {
    throw std::runtime_error(std::string("replication directory log: ") + detail);
}

}  // namespace

crypto::Sha256Digest ExtendDirectoryLogPrefix(const crypto::Sha256Digest& prefix, DirectoryLogPosition position,
    std::size_t payload_bytes, const crypto::Sha256Digest& payload_digest) {
    std::vector<std::uint8_t> header;
    header.reserve(kEntryHeaderBytes);
    WriteLe64(header, position.term);
    WriteLe64(header, position.index);
    WriteLe32(header, static_cast<std::uint32_t>(payload_bytes));
    crypto::Sha256 hash;
    hash.Update("chunkdb replication applied prefix v2");
    hash.Update(prefix);
    hash.Update(header);
    hash.Update(payload_digest);
    return hash.Finish();
}

crypto::Sha256Digest ExtendDirectoryLogPrefix(const crypto::Sha256Digest& prefix, const DirectoryLogEntry& entry) {
    if (IsTableEntry(entry))
        return ExtendDirectoryLogPrefix(prefix, entry.position, entry.payload.size(), crypto::Sha256Of(entry.payload));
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

ReplicationDirectoryLog::ReplicationDirectoryLog(const std::filesystem::path& root, const StoreId& directory,
    const ReplicationMembership& membership)
    : path_(root / kReplicationDirectoryLogName), directory_(directory),
      member_digest_(ReplicationMemberDigest(membership)),
      segments_(std::make_unique<ReplicationLogSegments>(root, directory_, member_digest_)) {}

ReplicationDirectoryLog ReplicationDirectoryLog::Initialize(const std::filesystem::path& root, const StoreId& directory,
    const ReplicationMembership& membership, const crypto::Sha256Digest& inventory) {
    ReplicationDirectoryLog log(root, directory, membership);
    if (std::filesystem::symlink_status(log.path_).type() != std::filesystem::file_type::not_found)
        InvalidLog("initialization would replace a published file");
    log.inventory_digest_ = inventory;
    // Until the header names it, the segment has no owner, and the next call
    // starts over.
    constexpr std::uint64_t first = 1U;
    log.segments_->Create(0U, first);
    log.PublishHeader(first);
    log.confirmed_ = true;
    return log;
}

std::optional<ReplicationDirectoryLog> ReplicationDirectoryLog::Read(const std::filesystem::path& root,
    const DataDirManifest& manifest, const std::optional<ReplicationMembership>& pending) {
    const auto input = ReadOptionalRegularFile(root / kReplicationDirectoryLogName,
        kHeaderBytes + kMaxMembersEntryBytes + kCrcBytes, "replication directory log");
    if (!input) {
        if (std::filesystem::symlink_status(root / kReplicationAppliedName).type() != std::filesystem::file_type::not_found)
            InvalidLog("applied position requires a committed directory log");
        if (manifest.replication_membership) InvalidLog("required file is missing");
        return std::nullopt;
    }
    const auto& membership = manifest.replication_membership ? manifest.replication_membership : pending;
    if (!membership) InvalidLog("file has no membership owner");
    ReplicationDirectoryLog log(root, manifest.data_dir_id, *membership);
    const auto& bytes = *input;
    if (bytes.size() < 8U || !std::ranges::equal(kMagic, std::span(bytes).first(4U)) || ReadLe16(bytes, 6U) != 0U)
        InvalidLog("invalid header");
    if (ReadLe16(bytes, 4U) != kLogVersion)
        InvalidLog("unknown log version; create the group again if a development build wrote this directory");
    if (bytes.size() < kHeaderBytes + kCrcBytes) InvalidLog("truncated header");
    const auto end = bytes.size() - kCrcBytes;
    if (ReadLe32(bytes, end) != Crc32(bytes.data(), end)) InvalidLog("checksum mismatch");
    if (!std::ranges::equal(log.directory_, std::span(bytes).subspan(8U, 16U)) ||
        !std::ranges::equal(log.member_digest_, std::span(bytes).subspan(24U, 32U)))
        InvalidLog("file belongs to another directory or membership");
    const auto digest = [&](std::size_t offset, crypto::Sha256Digest& value) {
        std::ranges::copy(std::span(bytes).subspan(offset, value.size()), value.begin());
    };
    digest(kInventoryOffset, log.inventory_digest_);
    auto& snapshot = log.snapshot_;
    snapshot.entry.position = {ReadLe64(bytes, kBaseTermOffset), ReadLe64(bytes, kBaseIndexOffset)};
    digest(kBasePrefixOffset, snapshot.prefix);
    const auto base = snapshot.entry.position;
    const auto first_segment = ReadLe64(bytes, kFirstSegmentOffset);
    const auto record = std::span(bytes).subspan(kHeaderBytes, end - kHeaderBytes);
    snapshot.entry.payload.assign(record.begin(), record.end());
    const bool starts = base.index == 0U;
    if ((base.term == 0U) != starts || first_segment == 0U || ReadLe32(bytes, kRecordBytesOffset) != record.size() ||
        (starts && (!record.empty() || snapshot.prefix != crypto::Sha256Digest{})))
        InvalidLog("invalid header");
    if (!starts && !IsElectionEntry(snapshot.entry)) InvalidLog("the base does not name the members");
    auto contents = log.segments_->Load(first_segment, base.index);
    if (!contents.entries.empty() && contents.entries.front().position.term < base.term)
        InvalidLog("entry terms go backwards after the base");
    log.entries_ = std::move(contents.entries);
    if (pending && (!starts || !log.entries_.empty())) InvalidLog("nonempty log before its membership was published");
    log.durable_ = log.last().index;
    log.committed_ = log.durable_;
    log.ReadApplied();
    log.committed_ = std::max(contents.commit, log.applied_);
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

void ReplicationDirectoryLog::StageCut(const std::filesystem::path& stage, const ReplicationMembership& membership,
    const crypto::Sha256Digest& inventory, const DirectoryLogSnapshot& received) const {
    RequireUsable();
    ReplicationDirectoryLog staged(stage, directory_, membership);
    if (!confirmed_ || staged.member_digest_ != member_digest_)
        InvalidLog("installation requires a confirmed local membership");
    // The election compared the cut with this log. An entry above it that
    // the leader also has arrives again.
    const auto cut = received.entry.position;
    if (cut.index <= committed_ || cut.term < applied_position().term)
        InvalidLog("snapshot would replace committed history");
    staged.inventory_digest_ = inventory;
    staged.snapshot_ = received;
    const auto number = segments_->next();
    staged.segments_->Create(cut.index, number);
    staged.PublishHeader(number);
    AtomicWrite(stage / kReplicationAppliedName, staged.EncodeApplied(cut, received.prefix), true, true);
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
    segments_->Repair();
    SyncFilePath(path_);
    if (applied_ != 0U) SyncFilePath(path_.parent_path() / kReplicationAppliedName);
    SyncParentDirectory(path_);
    confirmed_ = true;
}

std::vector<std::uint8_t> ReplicationDirectoryLog::EncodeApplied(DirectoryLogPosition position,
    const crypto::Sha256Digest& prefix) const {
    std::vector<std::uint8_t> bytes(kAppliedMagic.begin(), kAppliedMagic.end());
    bytes.reserve(kAppliedBytes);
    WriteLe16(bytes, 1U);
    WriteLe16(bytes, 0U);
    bytes.insert(bytes.end(), directory_.begin(), directory_.end());
    bytes.insert(bytes.end(), member_digest_.begin(), member_digest_.end());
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
    applied_prefix_ = snapshot_.prefix;
    const auto applied = std::span(entries_).first(static_cast<std::size_t>(index - base.index));
    for (const auto& entry : applied) applied_prefix_ = ExtendDirectoryLogPrefix(applied_prefix_, entry);
    const auto position = applied.empty() ? base : applied.back().position;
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
    if (std::filesystem::symlink_status(path_.parent_path() / kReplicationGenesisFileName).type() !=
        std::filesystem::file_type::not_found)
        InvalidLog("append requires a published membership");
    const auto base = snapshot_.entry.position;
    if (previous.index < base.index || previous.index - base.index > entries_.size())
        return std::nullopt;
    const auto retained = static_cast<std::size_t>(previous.index - base.index);
    if (previous.term != (retained == 0U ? base.term : entries_[retained - 1U].position.term))
        return std::nullopt;
    if (entries.size() > std::numeric_limits<std::uint64_t>::max() - previous.index) InvalidLog("log index exhausted");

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

    // The hint in the next batch is enough: a restart finds the commit
    // index again from the leader, or from the tables.
    const auto commit = std::max(committed_, std::min(leader_commit, matched.index));
    if (durable_ != last().index) InvalidLog("append would overtake staged entries");
    if (changed != entries.size()) {
        const auto suffix = entries.subspan(changed);
        const auto preceding = previous.index + changed;
        std::vector<DirectoryLogEntry> copy(suffix.begin(), suffix.end());
        entries_.reserve(retained + changed + copy.size());
        uncertain_ = true;
        segments_->Append(preceding, ReplicationLogSegments::EncodeBatch(preceding, commit, suffix));
        uncertain_ = false;
        entries_.resize(retained + changed);
        std::ranges::move(copy, std::back_inserter(entries_));
        durable_ = matched.index;
    }
    committed_ = commit;
    return matched;
}

void ReplicationDirectoryLog::PublishHeader(std::uint64_t first_segment) {
    std::vector<std::uint8_t> bytes(kMagic.begin(), kMagic.end());
    bytes.reserve(kHeaderBytes + snapshot_.entry.payload.size() + kCrcBytes);
    WriteLe16(bytes, kLogVersion);
    WriteLe16(bytes, 0U);
    bytes.insert(bytes.end(), directory_.begin(), directory_.end());
    bytes.insert(bytes.end(), member_digest_.begin(), member_digest_.end());
    bytes.insert(bytes.end(), inventory_digest_.begin(), inventory_digest_.end());
    WriteLe64(bytes, snapshot_.entry.position.term);
    WriteLe64(bytes, snapshot_.entry.position.index);
    bytes.insert(bytes.end(), snapshot_.prefix.begin(), snapshot_.prefix.end());
    WriteLe64(bytes, first_segment);
    WriteLe32(bytes, static_cast<std::uint32_t>(snapshot_.entry.payload.size()));
    bytes.insert(bytes.end(), snapshot_.entry.payload.begin(), snapshot_.entry.payload.end());
    WriteLe32(bytes, Crc32(bytes));
    AtomicWrite(path_, bytes, true, true, nullptr, nullptr, false, [] {
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_LOG_HEADER_BEFORE_RENAME_ONCE");
    }, "CHUNKDB_FAILPOINT_CRASH_REPLICATION_LOG_HEADER_AFTER_RENAME_ONCE");
}

void ReplicationDirectoryLog::Stage(DirectoryLogEntry entry) {
    RequireUsable();
    const auto previous = last();
    if (entry.position.index != previous.index + 1U || entry.position.term < previous.term)
        InvalidLog("staged entry is out of order");
    entries_.push_back(std::move(entry));
}

ReplicationDirectoryLog::PendingBatch ReplicationDirectoryLog::EncodePending() const {
    RequireUsable();
    const auto offset = static_cast<std::size_t>(durable_ - snapshot_.entry.position.index);
    const auto pending = std::span(entries_).subspan(offset);
    // The commit index matters for the final entry of a membership change. The other
    // members take it only from a leader that knows the joint one as committed,
    // and after a restart this batch is all that says so.
    return {.previous = durable_, .through = last().index,
        .bytes = ReplicationLogSegments::EncodeBatch(durable_, committed_, pending)};
}

void ReplicationDirectoryLog::FinishPending(const PendingBatch& batch, bool written) {
    if (!written) {
        uncertain_ = true;
        return;
    }
    durable_ = batch.through;
}

void ReplicationDirectoryLog::DropStaged(std::uint64_t index) {
    RequireUsable();
    if (index < durable_) InvalidLog("durable entries cannot be dropped");
    const auto keep = static_cast<std::size_t>(index - snapshot_.entry.position.index);
    if (keep < entries_.size()) entries_.resize(keep);
}

void ReplicationDirectoryLog::Commit(std::uint64_t index) {
    RequireUsable();
    if (index > last().index) InvalidLog("commit index is above the log");
    committed_ = std::max(committed_, index);
}

void ReplicationDirectoryLog::RecordApplied(DirectoryLogPosition position, const crypto::Sha256Digest& prefix) {
    RequireUsable();
    if (position.index <= applied_) return;
    if (position.index > committed_ || position.index > durable_)
        InvalidLog("applied position is outside the durable committed prefix");
    AtomicWrite(path_.parent_path() / kReplicationAppliedName, EncodeApplied(position, prefix), true, true,
        &uncertain_, nullptr, false, [] {
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLIED_BEFORE_RENAME_ONCE");
        }, "CHUNKDB_FAILPOINT_CRASH_REPLICATION_APPLIED_AFTER_RENAME_ONCE");
    uncertain_ = false;
    applied_ = position.index;
    applied_prefix_ = prefix;
}

void ReplicationDirectoryLog::MoveBase(DirectoryLogPosition position, const crypto::Sha256Digest& prefix,
    std::vector<std::uint8_t> record) {
    RequireUsable();
    const auto base = snapshot_.entry.position;
    if (position.index <= base.index) return;
    if (position.index > applied_) InvalidLog("only applied entries can leave the log");
    uncertain_ = true;
    snapshot_ = {.entry = {position, std::move(record)}, .prefix = prefix};
    const auto first = segments_->FirstFor(position.index);
    PublishHeader(first);
    entries_.erase(entries_.begin(), entries_.begin() + static_cast<std::ptrdiff_t>(position.index - base.index));
    segments_->Retire(first);
    uncertain_ = false;
}

}  // namespace chunkdb
