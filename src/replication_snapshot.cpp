#include "replication_snapshot.hpp"

#include <algorithm>
#include <array>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>

#include "checkpoint.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/table_catalog.hpp"
#include "durability_io.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_genesis.hpp"
#include "shared_file_input.hpp"
#include "store_manifest.hpp"
#include "users.hpp"
#include "verify.hpp"

namespace chunkdb {
namespace {

using Bytes = std::vector<std::uint8_t>;
using View = std::span<const std::uint8_t>;
using Digest = crypto::Sha256Digest;
using Path = std::filesystem::path;

[[noreturn]] void Invalid(std::string_view reason) {
    throw std::runtime_error("replication snapshot: " + std::string(reason));
}

void Put(Bytes& bytes, View data) {
    bytes.insert(bytes.end(), data.begin(), data.end());
}

class Reader {
  public:
    explicit Reader(View data) : data_(data) {}
    View Take(std::size_t count) {
        if (count > data_.size()) Invalid("truncated payload");
        const auto part = data_.first(count);
        data_ = data_.subspan(count);
        return part;
    }
    std::string_view Text(std::size_t count) {
        const auto part = Take(count);
        return {reinterpret_cast<const char*>(part.data()), part.size()};
    }
    Digest Hash() {
        Digest digest{};
        std::ranges::copy(Take(digest.size()), digest.begin());
        return digest;
    }
    std::uint64_t Number(std::size_t size) {
        const auto bytes = Take(size);
        std::uint64_t value = 0U;
        for (auto it = bytes.rbegin(); it != bytes.rend(); ++it) value = (value << 8U) | *it;
        return value;
    }
    std::uint32_t Length() { return static_cast<std::uint32_t>(Number(4U)); }
    bool Empty() const noexcept { return data_.empty(); }
  private:
    View data_;
};

bool Present(const Path& path) {
    return std::filesystem::symlink_status(path).type() != std::filesystem::file_type::not_found;
}

Path Stage(const Path& root) {
    const auto lock = root / ".chunkdb.lock";
    RequirePlainPath(lock, true);
    return lock / "replication.stage";
}

void ClearStage(const Path& root) {
    const auto stage = Stage(root);
    if (!Present(stage)) return;
    RequirePlainPath(stage, true);
    std::filesystem::remove_all(stage);
    SyncParentDirectory(stage);
}

bool LocalOnly(std::string_view name) {
    return name == ".chunkdb.lock" || name == "chunkdb.snapshot.live" || name == "chunkdb.snapshot.changes";
}

void CheckPath(std::string_view name) {
    if (name.empty() || name.size() > 4096U) Invalid("invalid table artifact path length");
    bool first = true;
    for (;;) {
        const auto slash = name.find('/');
        const auto component = name.substr(0U, slash);
        if (component.empty() || component.size() > 255U || component.back() == '.' || LocalOnly(component) ||
            component == ".chunkdb.durability" || component == kNativeWalConversionFileName ||
            (first && !IsValidTableName(component)) ||
            !std::ranges::all_of(component, [](char c) {
                return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') ||
                    c == '_' || c == '-' || c == '.';
            })) Invalid("unsafe table artifact path");
        if (slash == name.npos) break;
        name.remove_prefix(slash + 1U);
        first = false;
    }
}

std::uint64_t Ceiling(const Path& table) {
    const auto record = ReadOptionalRegularFile(table / "chunkdb.version", kVersionClockRecordSize, "table clock");
    std::uint64_t value = 0U;
    if (record && !TryParseVersionClockRecord(*record, &value)) Invalid("invalid table version clock");
    return value;
}

void CheckTables(const Path& previous, const Path& tables, const DataDirManifest& manifest) {
    std::set<StoreId> epochs;
    for (const auto& entry : std::filesystem::directory_iterator(tables)) {
        const auto table = entry.path();
        const auto prior = previous / table.filename();
        const auto before = ReadStoreManifest(prior);
        const auto after = ReadStoreManifest(table);
        if (!before || !after || before->store_id != after->store_id || !epochs.insert(after->store_id).second ||
            before->lineage != after->lineage || before->follower != after->follower ||
            !manifest.commit_owner || after->commit_owner != manifest.commit_owner ||
            (TableScopedFeatures(manifest.features).incompat & ~after->features.incompat) != 0U)
            Invalid("table epoch or ownership differs from the local cut");
        if (after->schema.version < before->schema.version || after->name_floor < before->name_floor ||
            Ceiling(table) < Ceiling(prior))
            Invalid("table version would regress");
        RequireCompatibleTableOptions(after->features, DecodeTableOptions(after->options));
        std::ostringstream findings;
        std::uint64_t previous_revision = 0U;
        std::uint64_t incoming_revision = 0U;
        if (VerifyTableDirectory(prior, findings, &previous_revision).errors != 0U ||
            VerifyTableDirectory(table, findings, &incoming_revision).errors != 0U)
            Invalid("invalid prepared table: " + findings.str());
        if (incoming_revision < previous_revision) Invalid("table revision would regress");
    }
    for (const auto& entry : std::filesystem::directory_iterator(previous)) {
        if (!Present(tables / entry.path().filename())) Invalid("snapshot omits a local table");
    }
}

}  // namespace

std::vector<std::uint8_t> CaptureReplicationTables(const Path& tables) {
    RequirePlainPath(tables, true);
    std::vector<std::string> names;
    std::size_t used = 0U;
    for (auto it = std::filesystem::recursive_directory_iterator(tables);
            it != std::filesystem::recursive_directory_iterator(); ++it) {
        if (LocalOnly(it->path().filename().string())) {
            it.disable_recursion_pending();
            continue;
        }
        auto name = it->path().lexically_relative(tables).generic_string();
        CheckPath(name);
        if (name.size() + 41U > kReplicationLogMaxBytes - used) Invalid("tables exceed the transfer bound");
        used += name.size() + 41U;
        names.push_back(std::move(name));
    }
    std::ranges::sort(names);
    Bytes result;
    result.reserve(used);
    for (const auto& name : names) {
        const auto path = tables / name;
        const bool directory = std::filesystem::symlink_status(path).type() == std::filesystem::file_type::directory;
        RequirePlainPath(path, directory);
        Bytes content;
        if (!directory) {
            SharedFileHandle file(path, true);
            const auto size = file.Size();
            if (size > kReplicationLogMaxBytes - used) Invalid("tables exceed the transfer bound");
            content = ReadMeasuredFile(file, size, path);
            used += content.size();
        }
        WriteLe32(result, static_cast<std::uint32_t>(name.size()));
        Put(result, crypto::Bytes(name));
        result.push_back(directory ? 'D' : 'F');
        WriteLe32(result, static_cast<std::uint32_t>(content.size()));
        Put(result, crypto::Sha256Of(content));
        Put(result, content);
    }
    return result;
}

Bytes EncodeManagedTableEntry(const Path& before, const Path& after, View catalog) {
    const auto prior = crypto::Sha256Of(CaptureReplicationTables(before));
    const auto image = CaptureReplicationTables(after);
    if (catalog.size() > kReplicationLogMaxBytes || catalog.size() + image.size() + 44U > kReplicationLogMaxBytes)
        Invalid("table entry exceeds the log bound");
    Bytes bytes{'C', 'K', 'M', 'T'};
    WriteLe16(bytes, 1U);
    WriteLe16(bytes, 0U);
    Put(bytes, prior);
    WriteLe32(bytes, static_cast<std::uint32_t>(image.size()));
    Put(bytes, image);
    Put(bytes, catalog);
    return bytes;
}

std::optional<ManagedTableImage> DecodeManagedTables(const DirectoryLogEntry& entry, View& catalog) {
    catalog = entry.payload;
    if (catalog.size() < 4U || !std::ranges::equal(catalog.first(4U), crypto::Bytes("CKMT"))) return std::nullopt;
    Reader input(catalog.subspan(4U));
    if (input.Length() != 1U) Invalid("unsupported table entry version");
    ManagedTableImage tables{.before = input.Hash(), .image = input.Take(input.Length())};
    catalog = catalog.subspan(44U + tables.image.size());
    return tables;
}

Bytes EncodeReplicationSnapshot(const Path& root, const ReplicationMembership& membership,
    const ReplicationLogFetchView& view) {
    const auto manifest = ReadDataDirManifest(root).value();
    const auto log = ReplicationDirectoryLog::Read(root, manifest, std::nullopt).value();
    if (manifest.replication_membership != membership || view.base.index == 0U ||
        log.applied_position() != view.committed() || log.applied_prefix() != view.prefixes.back() ||
        log.applied() != log.committed() || Present(root / kReplicationInstallName) || Present(root / kReplicationApplyName))
        Invalid("source does not have a settled snapshot cut");
    VerifyManagedCatalog(root, manifest, log);
    const auto& entry = view.entries.empty() ? view.snapshot.entry : view.entries.back();
    const auto& prior = view.entries.empty() ? view.snapshot.preceding_prefix : view.prefixes[view.entries.size() - 1U];
    const auto tables = CaptureReplicationTables(root / "tables");
    Bytes bytes{'C', 'K', 'R', 'S'};
    WriteLe16(bytes, 1U);
    WriteLe16(bytes, 0U);
    Put(bytes, membership.group);
    Put(bytes, membership.genesis);
    Put(bytes, crypto::Bytes(ReplicationRosterDigest(membership)));
    WriteLe64(bytes, entry.position.term);
    WriteLe64(bytes, entry.position.index);
    Put(bytes, prior);
    WriteLe32(bytes, static_cast<std::uint32_t>(entry.payload.size()));
    Put(bytes, entry.payload);
    WriteLe32(bytes, static_cast<std::uint32_t>(tables.size()));
    Put(bytes, tables);
    return bytes;
}

ReceivedSnapshot DecodeReplicationSnapshot(const Bytes& bytes, const ReplicationMembership& membership,
    DirectoryLogPosition expected) {
    Reader input(bytes);
    if (input.Text(4U) != "CKRS" || input.Length() != 1U ||
        !std::ranges::equal(input.Take(16U), membership.group) || input.Hash() != membership.genesis ||
        input.Text(64U) != ReplicationRosterDigest(membership))
        Invalid("snapshot membership or genesis differs");
    ReceivedSnapshot result;
    auto& boundary = result.boundary;
    boundary.entry.position = {input.Number(8U), input.Number(8U)};
    boundary.preceding_prefix = input.Hash();
    if (boundary.entry.position != expected || expected.term == 0U || expected.index == 0U ||
        (expected.index == 1U && boundary.preceding_prefix != Digest{}))
        Invalid("invalid snapshot term, index or prefix");
    const auto payload = input.Take(input.Length());
    const auto tables = input.Take(input.Length());
    if (payload.empty() || payload.size() > kReplicationLogMaxBytes || tables.size() > kReplicationLogMaxBytes ||
        !input.Empty()) Invalid("invalid snapshot length");
    boundary.entry.payload.assign(payload.begin(), payload.end());
    result.tables.assign(tables.begin(), tables.end());
    return result;
}

void StageReplicationTables(const Path& root, const DataDirManifest& manifest, View image) {
    if (Present(root / kReplicationInstallName)) Invalid("an install is already pending");
    ClearStage(root);
    const auto tables = Stage(root) / "tables";
    EnsureDirectoryPathExists(tables, true);
    Reader input(image);
    std::string_view previous;
    while (!input.Empty()) {
        const auto name = input.Text(input.Length());
        CheckPath(name);
        if (name <= previous) Invalid("duplicate or unordered table artifact");
        previous = name;
        const auto kind = input.Text(1U);
        const auto size = input.Length();
        const auto digest = input.Hash();
        const auto content = input.Take(size);
        if (crypto::Sha256Of(content) != digest) Invalid("table artifact checksum mismatch");
        const auto path = tables / name;
        RequirePlainPath(path.parent_path(), true);
        if (Present(path)) Invalid("table path alias");
        if (kind == "D" && size == 0U) {
            if (!std::filesystem::create_directory(path)) Invalid("failed to create staged directory");
            SyncDirectoryPath(path);
            SyncParentDirectory(path);
        } else if (kind == "F") {
            AtomicWriteStream(path, [&](const AtomicFileSink& sink) { sink(content); }, true, true);
        } else {
            Invalid("invalid table artifact type");
        }
    }
    CheckTables(root / "tables", tables, manifest);
    if (!std::ranges::equal(CaptureReplicationTables(tables), image)) Invalid("staged table bytes differ");
}

namespace {

// A missing old catalog or applied record is represented by the zero digest.
// The guard binds both sides of each move, including the receiver's
// log (with its selected tail), inventory and local applied proof.
constexpr std::array<std::string_view, 6U> kParts{
    "tables", kUsersFileName, kCatalogRevisionFileName, kReplicationInventoryName,
    kReplicationDirectoryLogName, kReplicationAppliedName,
};
// An election base changes only the log and its applied proof.
constexpr std::size_t kLogPart = 4U;
static_assert(kParts[kLogPart] == kReplicationDirectoryLogName && kParts.back() == kReplicationAppliedName);
constexpr std::uint16_t kDirectoryGuard = 1U;
constexpr std::uint16_t kLogGuard = 2U;

constexpr std::size_t GuardSize(std::size_t first) {
    return 8U + 32U + 32U + (kParts.size() - first) * 64U + 4U;
}

Digest PartDigest(const Path& path, bool tables) {
    if (!Present(path)) return {};
    if (tables) return crypto::Sha256Of(CaptureReplicationTables(path));
    SharedFileHandle file(path, true);
    auto remaining = file.Size();
    crypto::Sha256 hash;
    std::array<std::uint8_t, 65536U> buffer{};
    while (remaining != 0U) {
        const auto got = file.Read(std::span(buffer).first(static_cast<std::size_t>(
            std::min<std::uint64_t>(remaining, buffer.size()))));
        if (!got) Invalid("install file shortened");
        hash.Update(std::span(buffer).first(got));
        remaining -= got;
    }
    if (file.Read(buffer)) Invalid("install file grew");
    return hash.Finish();
}

struct InstallPlan {
    std::size_t first = 0U;
    DirectoryLogPosition target{};
    std::array<bool, kParts.size()> move{};
    bool park = false;
};

InstallPlan ReadPlan(const Path& root, const DataDirManifest& manifest) {
    const auto bytes = ReadOptionalRegularFile(root / kReplicationInstallName, GuardSize(0U), "replication install");
    if (!bytes || (bytes->size() != GuardSize(0U) && bytes->size() != GuardSize(kLogPart)) ||
        ReadLe32(*bytes, bytes->size() - 4U) != Crc32(bytes->data(), bytes->size() - 4U))
        Invalid("invalid install guard checksum or length");
    InstallPlan plan{.first = bytes->size() == GuardSize(0U) ? 0U : kLogPart};
    Reader input(*bytes);
    if (input.Text(4U) != "CKRI" || input.Length() != (plan.first == 0U ? kDirectoryGuard : kLogGuard) ||
        input.Hash() != crypto::Sha256Of(SerializeDataDirManifest(manifest)) ||
        !manifest.replication_log_required || !manifest.replication_membership ||
        Present(root / kReplicationGenesisFileName) || Present(root / kReplicationApplyName))
        Invalid("install guard has no matching membership or conflicts with recovery");
    const DirectoryLogPosition previous{input.Number(8U), input.Number(8U)};
    plan.target = {input.Number(8U), input.Number(8U)};
    if (plan.target.index <= previous.index || plan.target.term < previous.term || !plan.target.term)
        Invalid("regressing guarded position");
    const auto stage = Stage(root);
    RequirePlainPath(stage, true);
    for (std::size_t i = plan.first; i < kParts.size(); ++i) {
        const auto before = input.Hash();
        const auto after = input.Hash();
        const auto live = PartDigest(root / kParts[i], i == 0U);
        const auto incoming = PartDigest(stage / kParts[i], i == 0U);
        if (after == Digest{} || (before == Digest{} && kParts[i] != kReplicationAppliedName &&
                kParts[i] != kCatalogRevisionFileName))
            Invalid("invalid guarded file digest");
        if (i == 0U) {
            const auto parked = PartDigest(stage / "prior", true);
            plan.park = parked == Digest{};
            if ((!plan.park && parked != before) ||
                (plan.park && (live != before || incoming != after)) ||
                (!plan.park && incoming != Digest{} && live != Digest{}))
                Invalid("guarded table switch differs from both cuts");
        }
        plan.move[i] = incoming != Digest{};
        if (plan.move[i]) {
            if (incoming != after || live != (i == 0U && !plan.park ? Digest{} : before))
                Invalid("guarded successor or previous file changed");
        } else if (live != after) {
            Invalid("missing or corrupt guarded successor");
        }
    }
    // The log can have moved while the applied proof is still in staging.
    // Check the decision against that proof before completing any more moves.
    const auto applied = ReadOptionalRegularFile((plan.move.back() ? stage : root) / kReplicationAppliedName,
        140U, "guarded replication position");
    if (!applied || applied->size() != 140U || ReadLe64(*applied, 88U) != plan.target.term ||
        ReadLe64(*applied, 96U) != plan.target.index || ReadLe32(*applied, 136U) != Crc32(applied->data(), 136U))
        Invalid("guarded target differs from the prepared position");
    return plan;
}

void MoveDirectory(const Path& from, const Path& to) {
    if (const auto error = MoveDirectoryNoReplace(from, to))
        throw std::system_error(error, "switch replication tables");
    SyncParentDirectory(to);
    SyncParentDirectory(from);
}

}  // namespace

void VerifyReplicationInstall(const Path& root, const DataDirManifest& manifest) {
    (void)ReadPlan(root, manifest);
}

void RecoverReplicationInstall(const Path& root, const DataDirManifest& manifest) {
    const auto guard = root / kReplicationInstallName;
    if (Present(guard)) {
        const auto plan = ReadPlan(root, manifest);
        const auto stage = Stage(root);
        SyncFilePath(guard);
        SyncDirectoryPath(root);
        SyncDirectoryPath(stage);
        if (plan.park) {
            MoveDirectory(root / "tables", stage / "prior");
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_PARK_ONCE");
        }
        if (plan.move[0]) {
            MoveDirectory(stage / "tables", root / "tables");
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_TABLES_ONCE");
        }
        for (std::size_t i = 1U; i < kParts.size(); ++i) {
            if (!plan.move[i]) continue;
            const auto name = kParts[i];
            if (const auto error = ReplaceAtomicFile(stage / name, root / name))
                throw std::system_error(error, "switch replication snapshot file");
            if (name == kReplicationDirectoryLogName)
                CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_LOG_ONCE");
            SyncDirectoryPath(root);
            SyncDirectoryPath(stage);
        }
        const auto installed = ReplicationDirectoryLog::Read(root, manifest, std::nullopt);
        if (!installed || installed->applied_position() != plan.target || installed->committed() != plan.target.index)
            Invalid("guarded log and applied position disagree");
        // A log guard leaves the verified catalog and tables in place.
        // Startup checks them during replay.
        if (plan.first == 0U) VerifyManagedCatalog(root, manifest, *installed);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_APPLIED_ONCE");
        if (!std::filesystem::remove(guard)) Invalid("install guard disappeared");
        SyncDirectoryPath(root);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_RETIRED_ONCE");
    }
    CleanupAtomicTmpArtifacts(guard, true);
    ClearStage(root);
}

namespace {

// Stage the log last, guard the parts from `first` on, and switch them. The
// expected digests cover the staged files that precede the log.
void SwitchCut(const Path& root, const DataDirManifest& manifest, ReplicationDirectoryLog& log,
    const DirectoryLogSnapshot* received, const Digest& inventory, std::size_t first,
    const std::array<std::optional<Digest>, kLogPart>& expected, const std::function<void()>& recheck) {
    const auto stage = Stage(root);
    log.StageCut(stage, manifest.replication_membership.value(), inventory, received);
    const auto staged = ReplicationDirectoryLog::Read(stage, manifest, std::nullopt).value();
    const auto target = staged.applied_position();
    const auto prior = log.applied_position();
    if (target.index <= prior.index || target.term < prior.term || staged.committed() != target.index ||
        staged.inventory_digest() != inventory || target.index < log.committed())
        Invalid("snapshot would regress the local cut");
    SyncDirectoryPath(stage);
    SyncParentDirectory(stage);
    Bytes guard{'C', 'K', 'R', 'I'};
    WriteLe16(guard, first == 0U ? kDirectoryGuard : kLogGuard);
    WriteLe16(guard, 0U);
    Put(guard, crypto::Sha256Of(SerializeDataDirManifest(manifest)));
    WriteLe64(guard, prior.term);
    WriteLe64(guard, prior.index);
    WriteLe64(guard, target.term);
    WriteLe64(guard, target.index);
    for (std::size_t i = first; i < kParts.size(); ++i) {
        Put(guard, PartDigest(root / kParts[i], i == 0U));
        const auto after = PartDigest(stage / kParts[i], i == 0U);
        if (after == Digest{} || (i < kLogPart && expected[i] && after != *expected[i]))
            Invalid("staged files changed before publication");
        Put(guard, after);
    }
    WriteLe32(guard, Crc32(guard));
    const auto path = root / kReplicationInstallName;
    AtomicWrite(path, guard, true, true, nullptr, nullptr, false, [&] {
        if (recheck) recheck();
        const auto current = ReadDataDirManifest(root);
        if (!current || SerializeDataDirManifest(*current) != SerializeDataDirManifest(manifest) ||
            Present(path) || Present(root / kReplicationApplyName) || Present(root / kReplicationGenesisFileName))
            Invalid("membership or publication admission changed");
        const auto durable = ReplicationDirectoryLog::Read(root, manifest, std::nullopt).value();
        if (durable.applied_position() != prior || durable.applied_prefix() != log.applied_prefix() ||
            durable.committed() != log.committed() || durable.last() != log.last() ||
            durable.inventory_digest() != log.inventory_digest() || !std::ranges::equal(durable.entries(), log.entries()))
            Invalid("local term or cut changed before installation");
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_BEFORE_GUARD_ONCE");
    }, "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_RENAME_ONCE");
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_SYNC_ONCE");
    RecoverReplicationInstall(root, manifest);
    log = ReplicationDirectoryLog::Read(root, manifest, std::nullopt).value();
    log.Confirm();
}

}  // namespace

void PublishReplicationCut(const Path& root, const DataDirManifest& manifest, ReplicationDirectoryLog& log,
    const DirectoryLogSnapshot* received, View users, const Bytes& catalog, const std::function<void()>& recheck) {
    const auto stage = Stage(root);
    const auto inventory = ReplicationGenesis::StageTableInventory(root, stage, log.inventory_digest());
    AtomicWrite(stage / kUsersFileName, Bytes(users.begin(), users.end()), true, true);
    AtomicWrite(stage / kCatalogRevisionFileName, catalog, true, true);
    SwitchCut(root, manifest, log, received, inventory, 0U,
        {std::nullopt, crypto::Sha256Of(users), crypto::Sha256Of(catalog), inventory}, recheck);
}

void PublishElectionBase(const Path& root, const DataDirManifest& manifest, ReplicationDirectoryLog& log,
    const DirectoryLogSnapshot& base) {
    if (Present(root / kReplicationInstallName)) Invalid("an install is already pending");
    ClearStage(root);
    EnsureDirectoryPathExists(Stage(root), true);
    SwitchCut(root, manifest, log, &base, log.inventory_digest(), kLogPart, {}, {});
}

}  // namespace chunkdb
