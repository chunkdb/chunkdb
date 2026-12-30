#include "replication_snapshot.hpp"

#include <algorithm>
#include <array>
#include <map>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>

#include "catalog_revision.hpp"
#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/table_catalog.hpp"
#include "durability_io.hpp"
#include "migrations_records.hpp"
#include "range_store.hpp"
#include "replication_catalog_replay.hpp"
#include "replication_members.hpp"
#include "shared_file_input.hpp"
#include "store_manifest.hpp"
#include "txn_group.hpp"
#include "users.hpp"
#include "verify.hpp"

namespace chunkdb {
namespace {

using Bytes = std::vector<std::uint8_t>;
using View = std::span<const std::uint8_t>;
using Digest = crypto::Sha256Digest;
using Path = std::filesystem::path;

constexpr std::uint16_t kSnapshotVersion = 4U;
// Sections of a snapshot, in ascending order. A reader refuses an unknown one
// that its writer marked as required.
constexpr std::uint16_t kLedgerSection = 1U;
constexpr std::uint16_t kFeaturesSection = 2U;
constexpr std::uint16_t kRangesSection = 3U;
constexpr std::uint16_t kRequiredSection = 1U;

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
    // A table name and its epoch. An absent side has neither.
    std::pair<std::string, StoreId> Table() {
        std::pair<std::string, StoreId> table;
        table.first = Text(static_cast<std::size_t>(Number(1U)));
        std::ranges::copy(Take(table.second.size()), table.second.begin());
        if (table.first.empty() != (table.second == StoreId{}) ||
            (!table.first.empty() && !IsTableDirectoryName(table.first)))
            Invalid("invalid table name or epoch");
        return table;
    }
    bool Empty() const noexcept { return data_.empty(); }
  private:
    View data_;
};

void PutTable(Bytes& bytes, std::string_view name, const StoreId& epoch) {
    bytes.push_back(static_cast<std::uint8_t>(name.size()));
    Put(bytes, crypto::Bytes(name));
    Put(bytes, epoch);
}

void PutTree(Bytes& bytes, const ReplicationTree& tree, std::uint64_t version_floor) {
    Put(bytes, tree.digest);
    WriteLe64(bytes, tree.record_bytes);
    WriteLe64(bytes, tree.content_bytes);
    WriteLe64(bytes, version_floor);
}

void PutCommits(Bytes& bytes, const RetainedCommits& commits) {
    WriteLe64(bytes, commits.last_txn);
    WriteLe32(bytes, static_cast<std::uint32_t>(commits.requests.size()));
    for (const auto& record : commits.requests) {
        WriteLe32(bytes, static_cast<std::uint32_t>(record.size()));
        Put(bytes, record);
    }
    const auto section = [&](std::uint16_t type, View content) {
        WriteLe16(bytes, type);
        WriteLe16(bytes, kRequiredSection);
        WriteLe32(bytes, static_cast<std::uint32_t>(content.size()));
        Put(bytes, content);
    };
    section(kLedgerSection, commits.ledger);
    Bytes features;
    WriteLe32(features, commits.features);
    section(kFeaturesSection, features);
    // Older members know no such section, and a group without ranges has none.
    if ((commits.features & kFeatureRangeParts) != 0U) section(kRangesSection, commits.ranges);
}

// Reads to the end of the input.
RetainedCommits TakeCommits(Reader& input) {
    RetainedCommits commits;
    commits.last_txn = input.Number(8U);
    const auto count = input.Length();
    for (std::uint32_t i = 0U; i < count; ++i) {
        const auto record = input.Take(input.Length());
        commits.requests.emplace_back(record.begin(), record.end());
    }
    if (commits.last_txn == 0U && count != 0U) Invalid("retained commits without a transaction");
    std::uint64_t previous = 0U;
    bool ledger = false;
    bool features = false;
    while (!input.Empty()) {
        const auto type = input.Number(2U);
        const auto flags = input.Number(2U);
        const auto content = input.Take(input.Length());
        if (type <= previous || flags > kRequiredSection) Invalid("invalid snapshot section");
        previous = type;
        if (type == kLedgerSection) {
            if (content.size() > kMaxMigrationRecordsBytes) Invalid("the migration ledger is too large");
            commits.ledger.assign(content.begin(), content.end());
            ledger = true;
        } else if (type == kFeaturesSection) {
            if (content.size() != 4U) Invalid("invalid feature bits");
            Reader section(content);
            commits.features = section.Length();
            features = true;
        } else if (type == kRangesSection) {
            if (content.empty() || content.size() > kMaxRangeFileBytes) Invalid("invalid length of the ranges");
            commits.ranges.assign(content.begin(), content.end());
        } else if (flags == kRequiredSection) {
            Invalid("unknown required snapshot section");
        }
    }
    if (!ledger || !features) Invalid("a required snapshot section is missing");
    if (((commits.features & kFeatureRangeParts) != 0U) != !commits.ranges.empty())
        Invalid("the ranges and the feature range_parts must both be present or absent");
    return commits;
}

ReplicationTree TakeTree(Reader& input) {
    ReplicationTree tree{.digest = input.Hash()};
    tree.record_bytes = input.Number(8U);
    tree.content_bytes = input.Number(8U);
    return tree;
}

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

}  // namespace

TableNamespace ReadTableNamespace(const Path& tables) {
    RequirePlainPath(tables, true);
    TableNamespace names;
    std::set<StoreId> epochs;
    for (const auto& entry : std::filesystem::directory_iterator(tables)) {
        const auto name = entry.path().filename().string();
        if (name == ".chunkdb.lock") continue;
        RequirePlainPath(entry.path(), true);
        const auto manifest = ReadStoreManifest(entry.path());
        if (!manifest || !IsTableDirectoryName(name)) Invalid("missing table manifest or invalid table name");
        if (!epochs.insert(manifest->store_id).second) Invalid("table epoch appears twice");
        names.emplace(name, manifest->store_id);
    }
    return names;
}

void ReadDirectoryRecords(const Path& root, RetainedCommits* commits) {
    commits->ledger = ReadOptionalRegularFile(root / kMigrationsFileName, kMaxMigrationRecordsBytes,
        "migration ledger").value_or(Bytes{});
    const auto manifest = ReadDataDirManifest(root).value();
    commits->features = manifest.features.incompat;
    if ((commits->features & kFeatureRangeParts) == 0U) return;
    const auto ranges = ReadRangeFile(root, manifest.data_dir_id);
    if (!ranges) Invalid("source has no ranges");
    commits->ranges = EncodeRangeFile(*ranges);
}

Bytes EncodeReplicationSnapshot(const Path& root, const ReplicationMembership& membership,
    const DirectoryLogSnapshot& boundary, const ReplicationInventoryTables& tables, const TableNamespace& names,
    std::span<const std::uint8_t> users, const RetainedCommits& commits) {
    const auto& entry = boundary.entry;
    if (!IsElectionEntry(entry)) throw std::logic_error("a snapshot needs the members at its position");
    Bytes bytes{'C', 'K', 'R', 'S'};
    WriteLe16(bytes, kSnapshotVersion);
    WriteLe16(bytes, 0U);
    Put(bytes, membership.group);
    Put(bytes, membership.genesis);
    WriteLe64(bytes, entry.position.term);
    WriteLe64(bytes, entry.position.index);
    Put(bytes, boundary.prefix);
    WriteLe32(bytes, static_cast<std::uint32_t>(entry.payload.size()));
    Put(bytes, entry.payload);
    PutTree(bytes, tables.records.tree, tables.version_floor);
    WriteLe32(bytes, static_cast<std::uint32_t>(names.size()));
    for (const auto& [name, epoch] : names) PutTable(bytes, name, epoch);
    const auto catalog = ReadCatalogRevision(root);
    if (users.empty() || !catalog || catalog->in_progress) Invalid("source has no settled catalog");
    WriteLe32(bytes, static_cast<std::uint32_t>(users.size()));
    Put(bytes, users);
    Put(bytes, EncodeCatalogRevision(*catalog));
    PutCommits(bytes, commits);
    if (bytes.size() > kReplicationSnapshotBytes) Invalid("snapshot metadata exceeds the transfer bound");
    return bytes;
}

ReceivedSnapshot DecodeReplicationSnapshot(const Bytes& bytes, const ReplicationMembership& membership,
    DirectoryLogPosition expected) {
    Reader input(bytes);
    if (input.Text(4U) != "CKRS" || input.Length() != kSnapshotVersion ||
        !std::ranges::equal(input.Take(16U), membership.group) || input.Hash() != membership.genesis)
        Invalid("snapshot version, group or genesis differs");
    ReceivedSnapshot result;
    auto& entry = result.boundary.entry;
    entry.position.term = input.Number(8U);
    entry.position.index = input.Number(8U);
    result.boundary.prefix = input.Hash();
    if (entry.position != expected || expected.term == 0U || expected.index == 0U)
        Invalid("invalid snapshot term or index");
    const auto payload = input.Take(input.Length());
    if (payload.size() > kMaxMembersEntryBytes) Invalid("invalid snapshot length");
    entry.payload.assign(payload.begin(), payload.end());
    if (!IsElectionEntry(entry)) Invalid("a snapshot does not name the members");
    result.tree = TakeTree(input);
    result.version_floor = input.Number(8U);
    const auto count = input.Length();
    for (std::uint32_t i = 0U; i < count; ++i) {
        auto [name, epoch] = input.Table();
        if (name.empty() || !result.tables.emplace(std::move(name), epoch).second)
            Invalid("invalid snapshot table names");
    }
    const auto users = input.Take(input.Length());
    const auto catalog = input.Take(kCatalogRevisionFileSize);
    if (users.size() > kMaxUsersFileBytes) Invalid("users image is too large");
    result.users.assign(users.begin(), users.end());
    result.catalog.assign(catalog.begin(), catalog.end());
    result.commits = TakeCommits(input);
    return result;
}

void CheckStagedTables(const Path& root, const DataDirManifest& manifest, const ReplicationTree& tree,
    const TableNamespace& expected) {
    const auto previous = root / "tables";
    const auto tables = StagedReplicationTables(root, tree.digest);
    if (!Present(tables)) Invalid("the table payload is missing");
    CheckReplicationTree(StagedReplicationRecords(root, tree), tables, ReplicationTreeCheck::kMetadata);
    if (ReadTableNamespace(tables) != expected) Invalid("table epoch or name differs from the declared namespace");
    std::map<StoreId, std::string> held;
    for (const auto& [name, epoch] : ReadTableNamespace(previous)) held.emplace(epoch, name);
    for (const auto& [name, epoch] : expected) {
        const auto table = tables / name;
        const auto after = ReadStoreManifest(table);
        if (!after || !manifest.commit_owner || after->commit_owner != manifest.commit_owner ||
            (TableScopedFeatures(manifest.features).incompat & ~after->features.incompat) != 0U)
            Invalid("table ownership differs from the local directory");
        RequireCompatibleTableOptions(after->features, DecodeTableOptions(after->options));
        std::ostringstream findings;
        if (VerifyTableDirectory(table, findings).errors != 0U)
            Invalid("invalid prepared table: " + findings.str());
        const auto known = held.find(epoch);
        if (known == held.end()) continue;
        const auto before = ReadStoreManifest(previous / known->second);
        if (!before || before->lineage != after->lineage || before->follower != after->follower)
            Invalid("table epoch has a different history in the local cut");
        // The revisions of two members can differ here. They come from the log.
        if (after->schema.version < before->schema.version || after->name_floor < before->name_floor)
            Invalid("table version would regress");
    }
}

namespace {

// A missing applied record, and missing users before the first copy, are
// represented by the zero digest. The guard binds both sides of each move,
// including the receiver's log, inventory and local applied proof. The digests
// of `tables` name the trees, which two inventories describe.
constexpr std::array<std::string_view, 6U> kParts{
    "tables", kUsersFileName, kCatalogRevisionFileName, kReplicationInventoryName,
    kReplicationDirectoryLogName, kReplicationAppliedName,
};
constexpr std::size_t kInventoryPart = 3U;
constexpr std::size_t kLogPart = 4U;
static_assert(kParts[kInventoryPart] == kReplicationInventoryName);
static_assert(kParts[kLogPart] == kReplicationDirectoryLogName && kParts.back() == kReplicationAppliedName);
constexpr std::uint16_t kGuardVersion = 4U;
// The magic and the version, the root manifest, two positions, both sides of
// each part, the retained commits and the checksum.
constexpr std::size_t kGuardBytes = 8U + 32U + 32U + kParts.size() * 64U + 32U + 4U;
constexpr std::string_view kStagedCommits = "commits";

Digest PartDigest(const Path& path) {
    if (!Present(path)) return {};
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
    DirectoryLogPosition target{};
    std::array<bool, kParts.size()> move{};
    bool park = false;
    Digest tree{};
};

// Exactly one of three names holds each tree at every step of the switch.
void PlanTables(const Path& root, InstallPlan& plan, const Digest& before, const Digest& after,
    const Digest& live_inventory, const Digest& next_inventory, ReplicationTreeCheck check) {
    const auto live = root / "tables";
    const auto next = StagedReplicationTables(root, after);
    const auto prior = Stage(root) / "prior";
    const bool parked = Present(prior);
    plan.tree = after;
    plan.move[0] = Present(next);
    plan.park = !parked;
    if (Present(live) != (parked != plan.move[0]) || (plan.park && !plan.move[0]))
        Invalid("guarded table switch differs from both cuts");
    // The inventory moves after the tables, so until then it describes the
    // previous tree. Afterwards the parked tree is no longer needed.
    if (plan.move[kInventoryPart]) {
        const auto held = ReplicationGenesis::ReadTables(root / kReplicationInventoryName, live_inventory);
        if (held.records.tree.digest != before) Invalid("guarded table switch differs from both cuts");
    } else if (plan.move[0]) {
        Invalid("guarded inventory moved before its tables");
    }
    const auto described = ReplicationGenesis::ReadTables(
        (plan.move[kInventoryPart] ? Stage(root) : root) / kReplicationInventoryName, next_inventory);
    if (described.records.tree.digest != after) Invalid("guarded inventory describes other tables");
    CheckReplicationTree(described.records, plan.move[0] ? next : live, check);
}

InstallPlan ReadPlan(const Path& root, const DataDirManifest& manifest, ReplicationTreeCheck check) {
    const auto bytes = ReadOptionalRegularFile(root / kReplicationInstallName, kGuardBytes, "replication install");
    if (!bytes || bytes->size() != kGuardBytes ||
        ReadLe32(*bytes, bytes->size() - 4U) != Crc32(bytes->data(), bytes->size() - 4U))
        Invalid("invalid install guard checksum or length");
    InstallPlan plan;
    Reader input(*bytes);
    if (input.Text(4U) != "CKRI" || input.Length() != kGuardVersion ||
        input.Hash() != crypto::Sha256Of(SerializeDataDirManifest(manifest)) ||
        !manifest.replication_membership || Present(root / kReplicationGenesisFileName))
        Invalid("install guard has no matching membership or conflicts with recovery");
    DirectoryLogPosition previous;
    previous.term = input.Number(8U);
    previous.index = input.Number(8U);
    plan.target.term = input.Number(8U);
    plan.target.index = input.Number(8U);
    if (plan.target.index <= previous.index || plan.target.term < previous.term || !plan.target.term)
        Invalid("regressing guarded position");
    const auto stage = Stage(root);
    RequirePlainPath(stage, true);
    std::array<std::pair<Digest, Digest>, kParts.size()> digests{};
    for (std::size_t i = 0U; i < kParts.size(); ++i) {
        const auto before = input.Hash();
        const auto after = input.Hash();
        digests[i] = {before, after};
        // The first copy of a joined member brings its users.
        const bool first_users = kParts[i] == kUsersFileName && previous.index == 0U &&
            manifest.replication_membership->joined;
        if (after == Digest{} || (before == Digest{} && kParts[i] != kReplicationAppliedName && !first_users))
            Invalid("invalid guarded file digest");
        if (i == 0U) continue;
        const auto live = PartDigest(root / kParts[i]);
        const auto incoming = PartDigest(stage / kParts[i]);
        plan.move[i] = incoming != Digest{};
        if (plan.move[i]) {
            if (incoming != after || live != before) Invalid("guarded successor or previous file changed");
        } else if (live != after) {
            Invalid("missing or corrupt guarded successor");
        }
    }
    // The commits stay staged until the guard goes: publishing them again
    // changes nothing.
    if (input.Hash() != PartDigest(stage / kStagedCommits)) Invalid("guarded commits changed");
    PlanTables(root, plan, digests[0].first, digests[0].second, digests[kInventoryPart].first,
        digests[kInventoryPart].second, check);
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

void PublishStagedCommits(const Path& root, const Path& stage, const DataDirManifest& manifest) {
    const auto bytes = LoadFile(stage / kStagedCommits, kReplicationSnapshotBytes);
    Reader input(bytes);
    const auto commits = TakeCommits(input);
    if (!manifest.commit_owner) Invalid("invalid staged commits");
    // A member that missed a migration would accept its name a second time.
    const auto ledger = root / kMigrationsFileName;
    CleanupAtomicTmpArtifacts(ledger, true);
    if (!commits.ledger.empty() &&
            commits.ledger != ReadOptionalRegularFile(ledger, kMaxMigrationRecordsBytes, "migration ledger"))
        AtomicWrite(ledger, commits.ledger, true, true);
    if (!commits.ranges.empty()) {
        // The header names the directory, so each member has its own.
        auto ranges = DecodeRangeFile(commits.ranges);
        ranges.directory = manifest.data_dir_id;
        const auto path = root / kRangesFileName;
        CleanupAtomicTmpArtifacts(path, true);
        AtomicWrite(path, EncodeRangeFile(ranges), true, true, nullptr, nullptr, false,
            [] { CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_BEFORE_RANGES_ONCE"); },
            "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_AFTER_RANGES_ONCE");
    }
    if (commits.last_txn == 0U) return;
    SettleManagedTxnFiles(root, *manifest.commit_owner);
    PublishManagedTxnFiles(root, *manifest.commit_owner, commits.last_txn, commits.requests);
}

void MoveSegments(const Path& stage, const Path& root) {
    const auto from = stage / kReplicationSegmentsName;
    const auto to = root / kReplicationSegmentsName;
    RequirePlainPath(from, true);
    RequirePlainPath(to, true);
    std::vector<Path> names;
    for (const auto& file : std::filesystem::directory_iterator(from)) {
        RequirePlainPath(file.path());
        names.push_back(file.path().filename());
    }
    for (const auto& name : names)
        if (const auto error = ReplaceAtomicFile(from / name, to / name))
            throw std::system_error(error, "switch replication log segment");
    SyncDirectoryPath(to);
    SyncDirectoryPath(from);
}

}  // namespace

void VerifyReplicationInstall(const Path& root, const DataDirManifest& manifest) {
    (void)ReadPlan(root, manifest, ReplicationTreeCheck::kContents);
}

void RecoverReplicationInstall(const Path& root, const DataDirManifest& manifest) {
    const auto guard = root / kReplicationInstallName;
    if (Present(guard)) {
        const auto plan = ReadPlan(root, manifest, ReplicationTreeCheck::kMetadata);
        const auto stage = Stage(root);
        SyncFilePath(guard);
        SyncDirectoryPath(root);
        SyncDirectoryPath(stage);
        if (plan.park) {
            MoveDirectory(root / "tables", stage / "prior");
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_PARK_ONCE");
        }
        if (plan.move[0]) {
            MoveDirectory(StagedReplicationTables(root, plan.tree), root / "tables");
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_TABLES_ONCE");
        }
        PublishStagedCommits(root, stage, manifest);
        for (std::size_t i = 1U; i < kParts.size(); ++i) {
            if (!plan.move[i]) continue;
            const auto name = kParts[i];
            // The header names the new segment, so the segment goes first.
            if (name == kReplicationDirectoryLogName) MoveSegments(stage, root);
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
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_APPLIED_ONCE");
        if (!std::filesystem::remove(guard)) Invalid("install guard disappeared");
        SyncDirectoryPath(root);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_RETIRED_ONCE");
    }
    CleanupAtomicTmpArtifacts(guard, true);
    ClearStage(root);
}

void PublishReplicationCut(const Path& root, const DataDirManifest& manifest, ReplicationDirectoryLog& log,
    const ReceivedSnapshot& snapshot, std::uint64_t version_floor) {
    const auto path = root / kReplicationInstallName;
    if (Present(path)) Invalid("an install is already pending");
    ClearStage(root);
    const auto stage = Stage(root);
    EnsureDirectoryPathExists(stage, true);
    const ReplicationInventoryTables tables{.records = StagedReplicationRecords(root, snapshot.tree),
        .version_floor = version_floor};
    Bytes commits;
    PutCommits(commits, snapshot.commits);
    AtomicWrite(stage / kStagedCommits, commits, true, true);
    const auto inventory = ReplicationGenesis::StageTableInventory(root, stage, log.inventory_digest(), tables);
    AtomicWrite(stage / kUsersFileName, snapshot.users, true, true);
    AtomicWrite(stage / kCatalogRevisionFileName, snapshot.catalog, true, true);
    // The log comes last. Then the guard names every changed part.
    log.StageCut(stage, manifest.replication_membership.value(), inventory, snapshot.boundary);
    const auto staged = ReplicationDirectoryLog::Read(stage, manifest, std::nullopt).value();
    const auto target = staged.applied_position();
    const auto prior = log.applied_position();
    if (target.index <= prior.index || target.term < prior.term || staged.committed() != target.index ||
        staged.inventory_digest() != inventory || target.index < log.committed())
        Invalid("snapshot would regress the local cut");
    SyncDirectoryPath(stage);
    SyncParentDirectory(stage);
    Bytes guard{'C', 'K', 'R', 'I'};
    WriteLe16(guard, kGuardVersion);
    WriteLe16(guard, 0U);
    Put(guard, crypto::Sha256Of(SerializeDataDirManifest(manifest)));
    WriteLe64(guard, prior.term);
    WriteLe64(guard, prior.index);
    WriteLe64(guard, target.term);
    WriteLe64(guard, target.index);
    const auto held = ReplicationGenesis::ReadTables(root / kReplicationInventoryName, log.inventory_digest());
    Put(guard, held.records.tree.digest);
    Put(guard, snapshot.tree.digest);
    const std::array<Digest, kLogPart> expected{snapshot.tree.digest, crypto::Sha256Of(snapshot.users),
        crypto::Sha256Of(snapshot.catalog), inventory};
    for (std::size_t i = 1U; i < kParts.size(); ++i) {
        Put(guard, PartDigest(root / kParts[i]));
        const auto after = PartDigest(stage / kParts[i]);
        if (after == Digest{} || (i < kLogPart && after != expected[i]))
            Invalid("staged files changed before publication");
        Put(guard, after);
    }
    Put(guard, crypto::Sha256Of(commits));
    WriteLe32(guard, Crc32(guard));
    AtomicWrite(path, guard, true, true, nullptr, nullptr, false, [&] {
        // The election owns the log and holds its lock here.
        const auto current = ReadDataDirManifest(root);
        if (!current || SerializeDataDirManifest(*current) != SerializeDataDirManifest(manifest) || Present(path) ||
            Present(root / kReplicationGenesisFileName))
            Invalid("membership or publication admission changed");
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_BEFORE_GUARD_ONCE");
    }, "CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_RENAME_ONCE");
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_GUARD_SYNC_ONCE");
    RecoverReplicationInstall(root, manifest);
    log = ReplicationDirectoryLog::Read(root, manifest, std::nullopt).value();
    log.Confirm();
}

}  // namespace chunkdb
