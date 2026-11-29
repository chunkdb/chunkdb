#include "table_swap_guard.hpp"

#include <algorithm>
#include <array>
#include <fstream>
#include <map>
#include <optional>
#include <sstream>
#include <stdexcept>
#include <system_error>
#include <vector>

#include "backup.hpp"
#include "backup_directory.hpp"
#include "checkpoint.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "commit_owner_bootstrap.hpp"
#include "durability_io.hpp"
#include "shared_file_input.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "verify.hpp"

namespace chunkdb {
namespace {

using Bytes = std::vector<std::uint8_t>;
constexpr std::array<std::uint8_t, 4U> kMagic{'C', 'K', 'S', 'W'};
constexpr std::array<std::uint8_t, 4U> kGenerationMagic{'C', 'K', 'D', 'G'};
constexpr std::string_view kGenerationName = ".chunkdb.table_generation";
constexpr std::size_t kNoNamesSize = 8U + 16U + 2U * (1U + 16U) + 8U + 4U;
constexpr std::size_t kPromotionSealSize = 2U * (8U + crypto::Sha256Digest{}.size());
constexpr std::size_t kMaxSize = kNoNamesSize + 2U * kMaxTableNameLength + kPromotionSealSize;

struct SwapGuard {
    StoreId directory{};
    std::array<std::string, 2U> names{};
    std::array<StoreId, 2U> ids{};
    std::array<std::uint8_t, 8U> suffix{};
    PromotionInventorySeal seal{};

    [[nodiscard]] bool promotion() const noexcept { return names[0] == names[1]; }
};

std::filesystem::file_type EntryType(const std::filesystem::path& path) {
    std::error_code error;
    const auto status = std::filesystem::symlink_status(path, error);
    if (error == std::errc::no_such_file_or_directory) return std::filesystem::file_type::not_found;
    if (error) throw std::filesystem::filesystem_error("cannot inspect swap entry", path, error);
    return status.type();
}

Bytes ReadPublicationRecord(const std::filesystem::path& path, std::uint64_t size) {
    SharedFileInput input(path);
    if (!input) throw std::runtime_error("cannot open table publication record: " + path.string());
    Bytes bytes(static_cast<std::size_t>(size));
    input.read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    if (!input || input.peek() != std::char_traits<char>::eof() || input.bad())
        throw std::runtime_error("table publication record changed while reading: " + path.string());
    return bytes;
}

[[noreturn]] void Bad(const std::filesystem::path& path, const std::string& why) {
    throw std::runtime_error("invalid swap guard " + path.string() + ": " + why);
}

void Validate(const std::filesystem::path& path, const SwapGuard& guard) {
    if (!IsValidTableName(guard.names[0]) || !IsValidTableName(guard.names[1]) || guard.names[0] > guard.names[1])
        Bad(path, "table names or order");
    if (guard.directory == StoreId{} || guard.ids[0] == StoreId{} || guard.ids[1] == StoreId{} ||
        guard.ids[0] == guard.ids[1])
        Bad(path, "zero or repeated identity");
}

std::optional<SwapGuard> ReadGuard(const std::filesystem::path& path) {
    const auto type = EntryType(path);
    if (type == std::filesystem::file_type::not_found) return std::nullopt;
    if (type != std::filesystem::file_type::regular) Bad(path, "record is not a regular file");
    const auto size = std::filesystem::file_size(path);
    if (size < kNoNamesSize + 2U || size > kMaxSize) Bad(path, "record length");
    std::ifstream input(path, std::ios::binary);
    if (!input) Bad(path, "cannot read record");
    Bytes bytes(static_cast<std::size_t>(size));
    input.read(reinterpret_cast<char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    if (!input || input.peek() != std::char_traits<char>::eof() || input.bad())
        Bad(path, "record changed while reading");
    const auto version = ReadLe16(bytes, 4U);
    if (!std::equal(kMagic.begin(), kMagic.end(), bytes.begin()) || (version != 1U && version != 2U) ||
        ReadLe16(bytes, 6U) != 0U)
        Bad(path, "magic, version or reserved field");
    const auto end = bytes.size() - 4U;
    if (ReadLe32(bytes, end) != Crc32(bytes.data(), end)) Bad(path, "checksum");

    SwapGuard guard;
    std::size_t at = 8U;
    const auto read_bytes = [&](auto& field) {
        if (field.size() > end - at) Bad(path, "truncated field");
        std::copy_n(bytes.data() + at, field.size(), field.begin());
        at += field.size();
    };
    read_bytes(guard.directory);
    for (std::size_t i = 0U; i < guard.names.size(); ++i) {
        if (at == end) Bad(path, "missing table name");
        const auto length = bytes[at++];
        if (length > kMaxTableNameLength || length > end - at) Bad(path, "table name length");
        guard.names[i].assign(reinterpret_cast<const char*>(bytes.data() + at), length);
        at += length;
        read_bytes(guard.ids[i]);
    }
    read_bytes(guard.suffix);
    if (guard.promotion() != (version == 2U)) Bad(path, "promotion requires a checked inventory");
    if (guard.promotion()) {
        if (end - at != kPromotionSealSize) Bad(path, "promotion inventory seal length");
        guard.seal.size = ReadLe64(bytes, at); at += 8U;
        read_bytes(guard.seal.digest);
        guard.seal.manifest_size = ReadLe64(bytes, at); at += 8U;
        read_bytes(guard.seal.manifest_digest);
    }
    if (at != end) Bad(path, "trailing bytes");
    Validate(path, guard);
    return guard;
}

std::string SuffixHex(const std::array<std::uint8_t, 8U>& suffix) {
    constexpr std::string_view hex = "0123456789abcdef";
    std::string name;
    for (const auto byte : suffix) {
        name += hex[byte >> 4U];
        name += hex[byte & 0x0fU];
    }
    return name;
}

struct SwapPaths {
    std::filesystem::path pending{}, tables{}, first{}, second{}, parked{}, staging{}, inventory{};
};

SwapPaths Paths(const std::filesystem::path& root, const SwapGuard& guard) {
    const auto tables = root / "tables";
    if (guard.promotion()) {
        const auto staging = root / ".chunkdb.staging";
        const auto leaf = guard.names[0] + "." + SuffixHex(guard.suffix);
        return {root / kTableSwapPendingFileName, tables, tables / guard.names[0],
            staging / leaf, staging / (leaf + ".old"), staging, staging / (leaf + ".inventory")};
    }
    return {root / kTableSwapPendingFileName, tables, tables / guard.names[0],
        tables / guard.names[1], tables / (".chunkdb.swap." + SuffixHex(guard.suffix)), {}, {}};
}

std::optional<StoreManifest> TableAt(const std::filesystem::path& path) {
    const auto type = EntryType(path);
    if (type == std::filesystem::file_type::not_found) return std::nullopt;
    if (type != std::filesystem::file_type::directory)
        throw std::runtime_error("not a table directory: " + path.string());
    const auto manifest = ReadStoreManifest(path);
    if (!manifest) throw std::runtime_error("missing table manifest: " + StoreManifestPath(path).string());
    return manifest;
}

enum class SwapStep { kParkFirst, kMoveSecond, kMoveParked, kSync };

SwapStep NextStep(const std::filesystem::path& root, const SwapPaths& paths, const SwapGuard& guard) {
    try {
        const auto directory = ReadDataDirManifest(root);
        if (!directory || directory->data_dir_id != guard.directory)
            throw std::runtime_error("data directory identity changed");
        if (EntryType(paths.tables) != std::filesystem::file_type::directory)
            throw std::runtime_error("not a tables directory: " + paths.tables.string());
        if (guard.promotion() && EntryType(paths.staging) != std::filesystem::file_type::directory)
            throw std::runtime_error("not a staging directory: " + paths.staging.string());
        const auto first = TableAt(paths.first);
        const auto second = TableAt(paths.second);
        const auto parked = TableAt(paths.parked);
        if (guard.promotion()) {
            for (const auto* table : {&first, &second, &parked})
                if (*table && (*table)->commit_owner != directory->commit_owner)
                    throw std::runtime_error("promotion table owner scope differs from the directory");
        }
        const auto& a = guard.ids[0];
        const auto& b = guard.ids[1];
        const auto old = [&](const auto& table) {
            return table && table->store_id == a && (!guard.promotion() || table->follower.has_value());
        };
        const auto next = [&](const auto& table) {
            return table && table->store_id == b && (!guard.promotion() ||
                (!table->follower && table->lineage && table->lineage->parent_epoch == a));
        };
        if (old(first) && next(second) && !parked) return SwapStep::kParkFirst;
        if (!first && next(second) && old(parked)) return SwapStep::kMoveSecond;
        if (next(first) && !second && old(parked)) return guard.promotion() ? SwapStep::kSync : SwapStep::kMoveParked;
        if (!guard.promotion() && next(first) && old(second) && !parked) return SwapStep::kSync;
        throw std::runtime_error("table identities do not match any swap step");
    } catch (const std::exception& error) {
        Bad(paths.pending, error.what());
    }
}

void Crash(const char* key) {
    if (ConsumeFailpointEnv(key)) ExitAbruptly(86);
}

void InjectFailure(const char* key, const char* action, const std::filesystem::path& path) {
    if (ConsumeFailpointEnv(key))
        throw std::runtime_error(std::string("injected failure ") + action + ": " + path.string());
}

void RemoveGuard(const SwapPaths& paths, const std::filesystem::path& root) {
    InjectFailure("CHUNKDB_FAILPOINT_SWAP_TABLES_REMOVE_GUARD_FAIL_ONCE", "removing swap guard", paths.pending);
    if (!std::filesystem::remove(paths.pending))
        throw std::runtime_error("swap guard disappeared: " + paths.pending.string());
    Crash("CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_GUARD_UNLINK_ONCE");
#ifdef CHUNKDB_FAILPOINTS
    SyncDirectoryPath(root, ConsumeFailpointEnv("CHUNKDB_FAILPOINT_SWAP_TABLES_REMOVE_SYNC_FAIL_ONCE"));
#else
    SyncDirectoryPath(root);
#endif
    Crash("CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_GUARD_REMOVE_ONCE");
}

std::error_code ParkFirst(const SwapPaths& paths) {
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_SWAP_TABLES_PARK_FIRST_FAIL_ONCE"))
        return std::make_error_code(std::errc::io_error);
    const auto moved = MoveDirectoryNoReplace(paths.first, paths.parked);
    if (!moved) Crash("CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_PARK_FIRST_ONCE");
    return moved;
}

void Complete(const std::filesystem::path& root, const SwapPaths& paths, SwapStep step) {
    switch (step) {
        case SwapStep::kParkFirst:
            if (const auto moved = ParkFirst(paths))
                throw std::filesystem::filesystem_error("cannot park first swap table", paths.first, paths.parked, moved);
            [[fallthrough]];
        case SwapStep::kMoveSecond:
            InjectFailure("CHUNKDB_FAILPOINT_SWAP_TABLES_MOVE_SECOND_FAIL_ONCE", "moving second swap table", paths.second);
            if (const auto moved = MoveDirectoryNoReplace(paths.second, paths.first))
                throw std::filesystem::filesystem_error("cannot move second swap table", paths.second, paths.first, moved);
            Crash("CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_MOVE_SECOND_ONCE");
            [[fallthrough]];
        case SwapStep::kMoveParked:
            InjectFailure("CHUNKDB_FAILPOINT_SWAP_TABLES_MOVE_PARKED_FAIL_ONCE", "moving parked swap table", paths.parked);
            if (const auto moved = MoveDirectoryNoReplace(paths.parked, paths.second))
                throw std::filesystem::filesystem_error("cannot move parked swap table", paths.parked, paths.second, moved);
            Crash("CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_MOVE_PARKED_ONCE");
            [[fallthrough]];
        case SwapStep::kSync:
#ifdef CHUNKDB_FAILPOINTS
            SyncDirectoryPath(paths.tables, ConsumeFailpointEnv("CHUNKDB_FAILPOINT_SWAP_TABLES_SYNC_FAIL_ONCE"));
#else
            SyncDirectoryPath(paths.tables);
#endif
            Crash("CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_TABLES_SYNC_ONCE");
            RemoveGuard(paths, root);
            break;
    }
}

PendingPromotion PromotionSuccessor(const SwapPaths& paths, const SwapGuard& guard, SwapStep step) {
    return {step == SwapStep::kSync ? paths.first : paths.second, paths.inventory, guard.seal};
}

// Only publish this while the guard is present, and sync it before the
// first move. A reader can then detect a whole guarded change missed
// between its two guard checks.
void AdvancePublicationGeneration(const std::filesystem::path& root) {
    const auto id = NewStoreId();
    Bytes bytes(kGenerationMagic.begin(), kGenerationMagic.end());
    bytes.insert(bytes.end(), id.begin(), id.end());
    WriteLe32(bytes, Crc32(bytes));
    AtomicWrite(root / kGenerationName, bytes, true, true, nullptr, nullptr, /*enable_generic_failpoints=*/false);
}

// A returned error means the first move was refused and we durably withdrew
// the guard while both tables were still at their original paths.
std::error_code CompletePromotion(const std::filesystem::path& root, const SwapPaths& paths,
    const SwapGuard& guard, SwapStep step) {
    if (step == SwapStep::kParkFirst) {
        const auto error = ConsumeFailpointEnv("CHUNKDB_FAILPOINT_PROMOTE_PARK_FIRST_FAIL_ONCE")
            ? std::make_error_code(std::errc::cross_device_link) : MoveDirectoryNoReplace(paths.first, paths.parked);
        if (error) {
            if (NextStep(root, paths, guard) != SwapStep::kParkFirst)
                throw std::filesystem::filesystem_error("cannot confirm that the follower stayed in place",
                    paths.first, paths.parked, error);
            RemoveGuard(paths, root);
            return error;
        }
        Crash("CHUNKDB_FAILPOINT_CRASH_PROMOTE_AFTER_PARK_ONCE");
    }
    if (step != SwapStep::kSync) {
        // Settle both parents of the first move before reusing the table path.
        SyncDirectoryPath(paths.staging);
        SyncDirectoryPath(paths.tables);
        if (const auto error = MoveDirectoryNoReplace(paths.second, paths.first))
            throw std::filesystem::filesystem_error("cannot install the promoted table", paths.second, paths.first, error);
        Crash("CHUNKDB_FAILPOINT_CRASH_PROMOTE_AFTER_MOVE_ONCE");
    }
#ifdef CHUNKDB_FAILPOINTS
    SyncDirectoryPath(paths.tables, ConsumeFailpointEnv("CHUNKDB_FAILPOINT_PROMOTE_SYNC_FAIL_ONCE"));
#else
    SyncDirectoryPath(paths.tables);
#endif
    SyncDirectoryPath(paths.staging);
    Crash("CHUNKDB_FAILPOINT_CRASH_PROMOTE_AFTER_SYNC_ONCE");
    RemoveGuard(paths, root);
    return {};
}

Bytes Encode(const SwapGuard& guard) {
    Bytes bytes(kMagic.begin(), kMagic.end());
    WriteLe16(bytes, guard.promotion() ? 2U : 1U);
    WriteLe16(bytes, 0U);
    bytes.insert(bytes.end(), guard.directory.begin(), guard.directory.end());
    for (std::size_t i = 0U; i < guard.names.size(); ++i) {
        const auto& name = guard.names[i];
        bytes.push_back(static_cast<std::uint8_t>(name.size()));
        bytes.insert(bytes.end(), name.begin(), name.end());
        bytes.insert(bytes.end(), guard.ids[i].begin(), guard.ids[i].end());
    }
    bytes.insert(bytes.end(), guard.suffix.begin(), guard.suffix.end());
    if (guard.promotion()) {
        WriteLe64(bytes, guard.seal.size);
        bytes.insert(bytes.end(), guard.seal.digest.begin(), guard.seal.digest.end());
        WriteLe64(bytes, guard.seal.manifest_size);
        bytes.insert(bytes.end(), guard.seal.manifest_digest.begin(), guard.seal.manifest_digest.end());
    }
    WriteLe32(bytes, Crc32(bytes));
    return bytes;
}

void Recover(const std::filesystem::path& root, const SwapGuard& guard) {
    const auto paths = Paths(root, guard);
    const auto step = NextStep(root, paths, guard);
    if (guard.promotion()) {
        const auto successor = PromotionSuccessor(paths, guard, step);
        successor.VerifyInventory();
        std::ostringstream findings;
        if (VerifyTableDirectory(successor.successor, findings).errors != 0U)
            Bad(paths.pending, "promotion successor failed verification: " + findings.str());
    }
    // The visible guard may have failed its publication sync. Write the
    // validated decision to a fresh file before depending on it for a move.
    AtomicWrite(paths.pending, Encode(guard), /*fsync_file=*/true, /*fsync_directory=*/true,
        nullptr, nullptr, /*enable_generic_failpoints=*/false);
    AdvancePublicationGeneration(root);
    if (guard.promotion()) {
        if (const auto error = CompletePromotion(root, paths, guard, step))
            LogMessage(LogLevel::kWarn, LogComponent::kRecovery, "promotion could not park follower; follower kept",
                {{"table", guard.names[0]}, {"error", error.message()}});
    } else {
        Complete(root, paths, step);
    }
}

}  // namespace

bool TableSwapPending(const std::filesystem::path& root) {
    return EntryType(root / kTableSwapPendingFileName) != std::filesystem::file_type::not_found;
}

void RequireNoPendingTableSwap(const std::filesystem::path& root) {
    if (TableSwapPending(root))
        throw std::runtime_error("pending swap needs recovery: " + (root / kTableSwapPendingFileName).string());
}

std::optional<StoreId> ReadTablePublicationGeneration(const std::filesystem::path& root) {
    const auto path = root / kGenerationName;
    const auto type = EntryType(path);
    if (type == std::filesystem::file_type::not_found) return std::nullopt;
    constexpr auto size = kGenerationMagic.size() + StoreId{}.size() + 4U;
    if (type != std::filesystem::file_type::regular || std::filesystem::file_size(path) != size)
        throw std::runtime_error("invalid table publication generation: " + path.string());
    const auto bytes = ReadPublicationRecord(path, size);
    if (!std::equal(kGenerationMagic.begin(), kGenerationMagic.end(), bytes.begin()) ||
        ReadLe32(bytes, size - 4U) != Crc32(bytes.data(), size - 4U))
        throw std::runtime_error("invalid table publication generation: " + path.string());
    StoreId id{};
    std::copy_n(bytes.begin() + kGenerationMagic.size(), id.size(), id.begin());
    if (id == StoreId{}) throw std::runtime_error("zero table publication generation: " + path.string());
    return id;
}

PromotionInventorySeal WritePromotionInventory(const std::filesystem::path& successor,
    const std::filesystem::path& inventory, std::stop_token cancelled) {
    BackupRecord record;
    backup_detail::WalkDirectory(successor, [&](const auto& entry) {
        if (cancelled.stop_requested()) throw std::runtime_error("PROMOTE TABLE cancelled");
        const auto status = entry.symlink_status();
        if (std::filesystem::is_directory(status)) return;
        if (!std::filesystem::is_regular_file(status))
            throw std::runtime_error("non-plain promotion artifact: " + entry.path().string());
        const auto relative = entry.path().lexically_relative(successor);
        if (relative != kStoreManifestFileName) record.files.push_back(InspectBackupFile(successor, relative, cancelled));
    });
    const auto bytes = SerializeBackupRecord(record);
    AtomicWrite(inventory, bytes, true, true, nullptr, nullptr, /*enable_generic_failpoints=*/false);
    return {.size = bytes.size(), .digest = crypto::Sha256Of(bytes), .manifest_size = 0U, .manifest_digest = {}};
}

void PendingPromotion::VerifyInventory() const {
    const auto checked_file = [](const auto& path, std::uint64_t size, std::uint64_t limit,
                                 const crypto::Sha256Digest& digest) {
        if (size == 0U || size > limit || EntryType(path) != std::filesystem::file_type::regular ||
            std::filesystem::file_size(path) != size)
            throw std::runtime_error("promotion inventory length or file type mismatch: " + path.string());
        auto bytes = ReadPublicationRecord(path, size);
        if (crypto::Sha256Of(bytes) != digest)
            throw std::runtime_error("promotion inventory checksum mismatch: " + path.string());
        return bytes;
    };
    const auto record = ParseBackupRecord(checked_file(inventory, seal.size, kMaxBackupRecordBytes, seal.digest));
    if (record.created_at_ms != 0U || !record.tables.empty() || !record.skipped.empty() || record.archive_anchor)
        throw std::runtime_error("invalid promotion inventory: " + inventory.string());
    (void)checked_file(StoreManifestPath(successor), seal.manifest_size, kStoreManifestMaxSize, seal.manifest_digest);
    std::map<std::filesystem::path, const BackupFileRecord*> expected;
    for (const auto& file : record.files) {
        if (file.relative_path == kStoreManifestFileName)
            throw std::runtime_error("promotion inventory repeats the manifest: " + inventory.string());
        expected.emplace(file.relative_path, &file);
    }
    backup_detail::WalkDirectory(successor, [&](const auto& entry) {
        const auto status = entry.symlink_status();
        if (std::filesystem::is_directory(status)) return;
        const auto relative = entry.path().lexically_relative(successor);
        if (relative == kStoreManifestFileName) return;  // Checked separately.
        const auto match = expected.find(relative);
        if (match == expected.end())
            throw std::runtime_error("unexpected promotion artifact: " + entry.path().string());
        const auto& file = *match->second;
        if (!std::filesystem::is_regular_file(status) || std::filesystem::file_size(entry.path()) != file.size)
            throw std::runtime_error("promotion inventory length or file type mismatch: " + entry.path().string());
        const auto actual = InspectBackupFile(successor, relative);
        if (actual.size != file.size || actual.crc32 != file.crc32)
            throw std::runtime_error("promotion inventory checksum mismatch: " + entry.path().string());
        expected.erase(match);
    });
    if (!expected.empty())
        throw std::runtime_error("missing promotion artifact: " + (successor / expected.begin()->first).string());
}

std::string PromotionStageName(std::string_view name, const StoreId& staging_id) {
    return std::string(name) + "." + StoreIdHex(staging_id).substr(0U, 16U);
}

void PublishTablePromotion(const std::filesystem::path& root, const std::string& name,
    const StoreId& old_epoch, const StoreId& new_epoch, const StoreId& staging_id,
    const PromotionInventorySeal& seal, bool& recovery_required) {
    const auto directory = ReadDataDirManifest(root);
    if (!directory) throw std::runtime_error("data directory manifest disappeared");
    const auto pending = root / kTableSwapPendingFileName;
    SwapGuard guard{directory->data_dir_id, {name, name}, {old_epoch, new_epoch}, {}, seal};
    std::copy_n(staging_id.begin(), guard.suffix.size(), guard.suffix.begin());
    Validate(pending, guard);
    const auto paths = Paths(root, guard);
    if (NextStep(root, paths, guard) != SwapStep::kParkFirst)
        Bad(pending, "table identities changed before promotion");
    RequireSameRenameFilesystem(paths.first, paths.staging);
    RequireSameRenameFilesystem(paths.second, paths.tables);
    const auto bytes = Encode(guard);
    InjectFailure("CHUNKDB_FAILPOINT_PROMOTE_BEFORE_GUARD_FAIL_ONCE", "publishing table promotion", pending);
    EnterStatementDecision();
    recovery_required = true;
    try {
        if (!PublishNewFile(pending, bytes, "CHUNKDB_FAILPOINT_CRASH_PROMOTE_BEFORE_GUARD_ONCE",
                "CHUNKDB_FAILPOINT_CRASH_PROMOTE_AFTER_GUARD_PUBLISH_ONCE"))
            throw std::runtime_error("table directory guard already exists: " + pending.string());
    } catch (const std::exception&) {
        recovery_required = TableSwapPending(root);
        throw;
    }
    Crash("CHUNKDB_FAILPOINT_CRASH_PROMOTE_AFTER_GUARD_SYNC_ONCE");
    AdvancePublicationGeneration(root);
    const auto refused = CompletePromotion(root, paths, guard, SwapStep::kParkFirst);
    recovery_required = false;
    if (refused)
        throw std::filesystem::filesystem_error("cannot park the promotion follower", paths.first, paths.parked, refused);
}

void RecoverPendingTableSwap(const std::filesystem::path& root) {
    const auto pending = root / kTableSwapPendingFileName;
    if (const auto guard = ReadGuard(pending)) {
        Recover(root, *guard);
    } else {
        // A process can exit after unlink but before its directory sync.
        // Settle the unlink before allowing the names to change again.
        SyncDirectoryPath(root);
    }
    CleanupAtomicTmpArtifacts(pending);
    CleanupAtomicTmpArtifacts(root / kGenerationName);
}

void RecoverFencedTableSwap(const std::filesystem::path& root, std::string_view name) {
    const auto guard = ReadGuard(root / kTableSwapPendingFileName);
    if (guard && (guard->names[0] == name || guard->names[1] == name)) {
        CommitOwnerBootstrap::ValidateDirectoryScopes(root, AccessMode::kReadWrite);
        Recover(root, *guard);
    } else {
        // The record may already be gone when its removal or undo failed
        // to sync. Do not let either fenced name reopen until it is durable.
        SyncDirectoryPath(root);
    }
}

bool ValidatePendingTableSwap(const std::filesystem::path& root, std::string* parked_table,
    PendingPromotion* promotion) {
    if (parked_table) parked_table->clear();
    if (promotion) *promotion = {};
    const auto guard = ReadGuard(root / kTableSwapPendingFileName);
    if (!guard) return false;
    const auto paths = Paths(root, *guard);
    const auto step = NextStep(root, paths, *guard);
    if (guard->promotion()) {
        if (promotion) *promotion = PromotionSuccessor(paths, *guard, step);
    } else if (parked_table && (step == SwapStep::kMoveSecond || step == SwapStep::kMoveParked)) {
        *parked_table = paths.parked.filename().string();
    }
    return true;
}

#ifdef _WIN32
void SwapTableDirectoriesGuarded(const std::filesystem::path& root,
    const std::array<std::string, 2U>& names, const std::array<StoreId, 2U>& ids, bool& recovery_required) {
    const auto directory = ReadDataDirManifest(root);
    if (!directory) throw std::runtime_error("data directory manifest disappeared");
    SwapGuard guard{directory->data_dir_id, names, ids, {}, {}};
    const auto random = NewStoreId();
    std::copy_n(random.begin(), guard.suffix.size(), guard.suffix.begin());
    const auto paths = Paths(root, guard);
    Validate(paths.pending, guard);
    if (NextStep(root, paths, guard) != SwapStep::kParkFirst)
        Bad(paths.pending, "table identities changed before publication");
    const auto bytes = Encode(guard);
    InjectFailure("CHUNKDB_FAILPOINT_SWAP_TABLES_PUBLISH_FAIL_ONCE", "publishing swap guard", paths.pending);
    recovery_required = true;
    try {
        if (!PublishNewFile(paths.pending, bytes, "CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_BEFORE_GUARD_PUBLISH_ONCE",
                "CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_GUARD_PUBLISH_ONCE"))
            throw std::runtime_error("swap guard already exists: " + paths.pending.string());
    } catch (const std::exception&) {
        recovery_required = TableSwapPending(root);
        throw;
    }
    Crash("CHUNKDB_FAILPOINT_CRASH_SWAP_TABLES_AFTER_GUARD_SYNC_ONCE");
    AdvancePublicationGeneration(root);
    if (const auto moved = ParkFirst(paths)) {
        // The first rename failed without moving either table. Refuse only
        // after durably taking back the decision.
        RemoveGuard(paths, root);
        recovery_required = false;
        throw std::filesystem::filesystem_error("cannot park first swap table", paths.first, paths.parked, moved);
    }
    Complete(root, paths, SwapStep::kMoveSecond);
    recovery_required = false;
}
#endif

}  // namespace chunkdb
