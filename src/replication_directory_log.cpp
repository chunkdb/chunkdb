#include "replication_directory_log.hpp"

#include <algorithm>
#include <array>
#include <map>
#include <stdexcept>
#include <utility>

#include "checkpoint.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/table_catalog.hpp"
#include "shared_file_input.hpp"
#include "store_manifest.hpp"

namespace chunkdb {
namespace {

constexpr std::array<std::uint8_t, 4> kMagic{'C', 'K', 'R', 'L'};
constexpr std::size_t kHeaderBytes = 108U;
constexpr std::size_t kCrcBytes = 4U;
constexpr std::size_t kEntryHeaderBytes = 20U;
constexpr std::size_t kMaxLogBytes = 64U * 1024U * 1024U;
constexpr std::size_t kMaxEntries = 65536U;

[[noreturn]] void InvalidLog(const char* detail) {
    throw std::runtime_error(std::string("replication directory log: ") + detail);
}

crypto::Sha256Digest GenesisTables(const std::filesystem::path& root) {
    const auto tables = root / "tables";
    RequirePlainPath(tables, true);
    std::map<std::string, crypto::Sha256Digest> manifests;
    for (const auto& entry : std::filesystem::directory_iterator(tables)) {
        const auto name = entry.path().filename().string();
        if (!IsValidTableName(name)) continue;
        if (entry.is_symlink()) InvalidLog("linked table in genesis catalog");
        if (!entry.is_directory()) continue;
        RequireNoPathLinks(root, entry.path().lexically_relative(root));
        const auto manifest = ReadOptionalRegularFile(StoreManifestPath(entry.path()), kStoreManifestMaxSize,
            "genesis table manifest");
        if (!manifest) InvalidLog("table manifest is missing from genesis catalog");
        manifests.emplace(name, crypto::Sha256Of(*manifest));
    }
    crypto::Sha256 hash;
    hash.Update("chunkdb replication genesis tables v1");
    for (const auto& [name, digest] : manifests) {
        const std::array length{static_cast<std::uint8_t>(name.size())};
        hash.Update(length);
        hash.Update(name);
        hash.Update(digest);
    }
    return hash.Finish();
}

std::size_t CountBytes(std::span<const DirectoryLogEntry> entries, std::size_t used) {
    for (const auto& entry : entries) {
        if (kEntryHeaderBytes > kMaxLogBytes - used || entry.payload.size() > kMaxLogBytes - used - kEntryHeaderBytes)
            InvalidLog("file size limit exceeded");
        used += kEntryHeaderBytes + entry.payload.size();
    }
    return used;
}

}  // namespace

ReplicationDirectoryLog::ReplicationDirectoryLog(std::filesystem::path path, const StoreId& directory,
    const ReplicationMembership& membership)
    : path_(std::move(path)), directory_(directory),
      membership_digest_(crypto::Sha256Of(EncodeReplicationMembership(membership))) {}

void ReplicationDirectoryLog::Initialize(const std::filesystem::path& root, const StoreId& directory,
    const ReplicationMembership& membership, const crypto::Sha256Digest& inventory) {
    const auto path = root / kReplicationDirectoryLogName;
    if (std::filesystem::symlink_status(path).type() != std::filesystem::file_type::not_found)
        InvalidLog("initialization would replace a published file");
    ReplicationDirectoryLog log(path, directory, membership);
    log.Publish({}, 0U, inventory);
}

std::optional<ReplicationDirectoryLog> ReplicationDirectoryLog::Read(const std::filesystem::path& root,
    const DataDirManifest& manifest, const std::optional<ReplicationMembership>& pending) {
    const auto path = root / kReplicationDirectoryLogName;
    const auto input = ReadOptionalRegularFile(path, kMaxLogBytes, "replication directory log");
    if (!input) {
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
    if (version != 1U && version != 2U) InvalidLog("unknown log version");
    const auto end = bytes.size() - kCrcBytes;
    if (ReadLe32(bytes, end) != Crc32(bytes.data(), end)) InvalidLog("checksum mismatch");
    if (!std::ranges::equal(log.directory_, std::span(bytes).subspan(8U, 16U)) ||
        !std::ranges::equal(log.membership_digest_, std::span(bytes).subspan(24U, 32U)))
        InvalidLog("file belongs to another directory or membership");
    const auto binding = std::span(bytes).subspan(56U, 32U);
    if (version == 1U) {
        if (!std::ranges::equal(GenesisTables(root), binding))
            InvalidLog("table catalog differs from the sealed genesis");
    } else {
        std::ranges::copy(binding, log.inventory_digest_.emplace().begin());
    }
    log.committed_ = ReadLe64(bytes, 88U);
    const auto count = ReadLe32(bytes, 104U);
    if (count > kMaxEntries || count > (end - kHeaderBytes) / kEntryHeaderBytes ||
        log.committed_ > count || ReadLe64(bytes, 96U) != 0U)
        InvalidLog("invalid log boundaries");
    if ((!manifest.replication_log_required || pending) && count != 0U)
        InvalidLog("nonempty log before bootstrap publication completed");
    log.can_append_ = manifest.replication_log_required && !pending && version == 2U &&
        HasDistinctReplicationEndpoints(*membership);

    log.entries_.reserve(count);
    std::size_t offset = kHeaderBytes;
    std::uint64_t last_term = 0;
    for (std::uint64_t index = 1U; index <= count; ++index) {
        if (end - offset < kEntryHeaderBytes) InvalidLog("truncated entry header");
        const DirectoryLogPosition position{ReadLe64(bytes, offset), ReadLe64(bytes, offset + 8U)};
        const auto size = ReadLe32(bytes, offset + 16U);
        offset += kEntryHeaderBytes;
        if (position.index != index || position.term == 0U || position.term < last_term || size > end - offset)
            InvalidLog("invalid entry");
        const auto content = std::span(bytes).subspan(offset, size);
        log.entries_.push_back({position, {content.begin(), content.end()}});
        offset += size;
        last_term = position.term;
    }
    if (offset != end) InvalidLog("trailing log bytes");
    return log;
}

void ReplicationDirectoryLog::RequireUsable() const {
    if (uncertain_) InvalidLog("publication outcome is unknown; restart required");
}

DirectoryLogPosition ReplicationDirectoryLog::last() const {
    RequireUsable();
    return entries_.empty() ? DirectoryLogPosition{} : entries_.back().position;
}

std::uint64_t ReplicationDirectoryLog::committed() const {
    RequireUsable();
    return committed_;
}

std::span<const DirectoryLogEntry> ReplicationDirectoryLog::entries() const {
    RequireUsable();
    return entries_;
}

const std::optional<crypto::Sha256Digest>& ReplicationDirectoryLog::inventory_digest() const {
    RequireUsable();
    return inventory_digest_;
}

void ReplicationDirectoryLog::UpgradeGenesis(const crypto::Sha256Digest& inventory) {
    RequireUsable();
    if (inventory_digest_ || !entries_.empty()) InvalidLog("only a legacy empty log can upgrade its genesis record");
    Publish({}, 0U, inventory);
    inventory_digest_ = inventory;
}

void ReplicationDirectoryLog::Confirm() {
    RequireUsable();
    if (confirmed_) return;
    SyncFilePath(path_);
    SyncParentDirectory(path_);
    confirmed_ = true;
}

std::optional<DirectoryLogPosition> ReplicationDirectoryLog::Append(DirectoryLogPosition previous,
    std::span<const DirectoryLogEntry> entries, std::uint64_t leader_commit) {
    RequireUsable();
    if (!can_append_) InvalidLog("append requires completed bootstrap and distinct peer endpoints");
    if (previous.index > entries_.size() || previous.term !=
            (previous.index == 0U ? 0U : entries_[static_cast<std::size_t>(previous.index - 1U)].position.term))
        return std::nullopt;
    if (entries.size() > kMaxEntries - previous.index) InvalidLog("entry limit exceeded");

    auto matched = previous;
    std::size_t changed = entries.size();
    for (std::size_t i = 0; i < entries.size(); ++i) {
        const auto& entry = entries[i];
        if (entry.position.index != matched.index + 1U || entry.position.term == 0U || entry.position.term < matched.term)
            InvalidLog("append batch is out of order");
        if (changed == entries.size()) {
            if (matched.index == entries_.size()) {
                changed = i;
            } else {
                const auto& local = entries_[static_cast<std::size_t>(matched.index)];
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
        if (commit != committed_) Publish(entries_, commit, *inventory_digest_);
        else Confirm();
    } else {
        const auto keep = static_cast<std::size_t>(previous.index) + changed;
        const auto prefix = std::span(entries_).first(keep);
        const auto suffix = entries.subspan(changed);
        (void)CountBytes(suffix, CountBytes(prefix, kHeaderBytes + kCrcBytes));
        std::vector<DirectoryLogEntry> replacement;
        replacement.reserve(keep + suffix.size());
        replacement.insert(replacement.end(), prefix.begin(), prefix.end());
        replacement.insert(replacement.end(), suffix.begin(), suffix.end());
        Publish(replacement, commit, *inventory_digest_);
        entries_.swap(replacement);
    }
    committed_ = commit;
    return matched;
}

void ReplicationDirectoryLog::Publish(std::span<const DirectoryLogEntry> entries, std::uint64_t committed,
    const crypto::Sha256Digest& inventory) {
    std::vector<std::uint8_t> bytes;
    bytes.reserve(CountBytes(entries, kHeaderBytes + kCrcBytes));
    bytes.insert(bytes.end(), kMagic.begin(), kMagic.end());
    WriteLe16(bytes, 2U);
    WriteLe16(bytes, 0U);
    bytes.insert(bytes.end(), directory_.begin(), directory_.end());
    bytes.insert(bytes.end(), membership_digest_.begin(), membership_digest_.end());
    bytes.insert(bytes.end(), inventory.begin(), inventory.end());
    WriteLe64(bytes, committed);
    WriteLe64(bytes, 0U);  // applied index, advanced by managed apply
    WriteLe32(bytes, static_cast<std::uint32_t>(entries.size()));
    for (const auto& entry : entries) {
        WriteLe64(bytes, entry.position.term);
        WriteLe64(bytes, entry.position.index);
        WriteLe32(bytes, static_cast<std::uint32_t>(entry.payload.size()));
        bytes.insert(bytes.end(), entry.payload.begin(), entry.payload.end());
    }
    WriteLe32(bytes, Crc32(bytes));
    AtomicWrite(path_, bytes, true, true, &uncertain_, "CHUNKDB_FAILPOINT_DIRECTORY_LOG_SYNC_FAIL_ONCE", false, [] {
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_BEFORE_RENAME_ONCE");
    }, "CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_AFTER_RENAME_ONCE");
    uncertain_ = false;
    confirmed_ = true;
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_DIRECTORY_LOG_AFTER_SYNC_ONCE");
}

}  // namespace chunkdb
