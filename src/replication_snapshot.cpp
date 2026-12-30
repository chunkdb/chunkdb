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

#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/table_catalog.hpp"
#include "durability_io.hpp"
#include "migrations_records.hpp"
#include "replication_catalog_replay.hpp"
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

// Sections of a table entry, in ascending order. An unknown section changes
// what replay must do, so a member refuses it.
constexpr std::uint16_t kTreeSection = 1U;
constexpr std::uint16_t kNamesSection = 2U;
constexpr std::uint16_t kCatalogSection = 3U;
constexpr std::size_t kTreeSectionBytes = 88U;
constexpr std::uint16_t kSnapshot = 2U;
constexpr std::uint16_t kSynchronousSnapshot = 4U;
// Sections of a snapshot through writes, in ascending order. A reader refuses
// an unknown one that its writer marked as required.
constexpr std::uint16_t kLedgerSection = 1U;
constexpr std::uint16_t kFeaturesSection = 2U;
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
            (!table.first.empty() && !IsValidTableName(table.first)))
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
        } else if (flags == kRequiredSection) {
            Invalid("unknown required snapshot section");
        }
    }
    if (!ledger || !features) Invalid("a required snapshot section is missing");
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

std::uint64_t Ceiling(const Path& table) {
    const auto record = ReadOptionalRegularFile(table / "chunkdb.version", kVersionClockRecordSize, "table clock");
    std::uint64_t value = 0U;
    if (record && !TryParseVersionClockRecord(*record, &value)) Invalid("invalid table version clock");
    return value;
}

std::vector<TableNameChange> NameChanges(const TableNamespace& before, const TableNamespace& after) {
    std::map<StoreId, std::string> held;
    std::map<StoreId, std::string> next;
    for (const auto& [name, epoch] : before) held.emplace(epoch, name);
    for (const auto& [name, epoch] : after) next.emplace(epoch, name);
    std::vector<TableNameChange> changes;
    std::set<std::string_view> replaced;
    for (const auto& [name, epoch] : before) {
        if (const auto moved = next.find(epoch); moved != next.end()) {
            if (moved->second != name) changes.push_back({name, epoch, moved->second, epoch});
            continue;
        }
        const auto successor = after.find(name);
        if (successor != after.end() && !held.contains(successor->second)) {
            changes.push_back({name, epoch, name, successor->second});
            replaced.insert(name);
        } else {
            changes.push_back({name, epoch, {}, {}});
        }
    }
    for (const auto& [name, epoch] : after)
        if (!held.contains(epoch) && !replaced.contains(name)) changes.push_back({{}, {}, name, epoch});
    return changes;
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
        if (!manifest || !IsValidTableName(name)) Invalid("missing table manifest or invalid table name");
        if (!epochs.insert(manifest->store_id).second) Invalid("table epoch appears twice");
        names.emplace(name, manifest->store_id);
    }
    return names;
}

void ApplyTableNames(TableNamespace& tables, std::span<const TableNameChange> changes) {
    for (const auto& change : changes) {
        if (change.from.empty()) continue;
        const auto held = tables.find(change.from);
        if (held == tables.end() || held->second != change.from_epoch)
            Invalid("table name change does not extend the local tables");
        tables.erase(held);
    }
    for (const auto& change : changes) {
        if (!change.to.empty() && !tables.emplace(change.to, change.to_epoch).second)
            Invalid("table name change uses a name twice");
    }
    std::set<StoreId> epochs;
    for (const auto& [_, epoch] : tables)
        if (!epochs.insert(epoch).second) Invalid("table epoch appears twice");
}

Bytes EncodeManagedTableEntry(const ManagedTableChange& change, View catalog) {
    Bytes bytes{'C', 'K', 'M', 'T'};
    WriteLe16(bytes, 2U);
    WriteLe16(bytes, 0U);
    const auto section = [&](std::uint16_t tag, View content) {
        WriteLe16(bytes, tag);
        WriteLe16(bytes, 0U);
        WriteLe32(bytes, static_cast<std::uint32_t>(content.size()));
        Put(bytes, content);
    };
    Bytes tree;
    Put(tree, change.before);
    PutTree(tree, change.tree, change.version_floor);
    section(kTreeSection, tree);
    if (!change.names.empty()) {
        Bytes names;
        for (const auto& name : change.names) {
            PutTable(names, name.from, name.from_epoch);
            PutTable(names, name.to, name.to_epoch);
        }
        section(kNamesSection, names);
    }
    if (catalog.size() > kReplicationLogMaxBytes - bytes.size() - 8U) Invalid("table entry exceeds the log bound");
    section(kCatalogSection, catalog);
    return bytes;
}

Bytes PrepareManagedTableEntry(const Path& root, const Path& before, const Path& after,
    std::uint64_t version_floor, View catalog) {
    // The preceding tree can belong to an earlier entry that is not applied.
    ManagedTableChange change{.before = DescribeReplicationTree(before).digest, .version_floor = version_floor,
        .names = NameChanges(ReadTableNamespace(before), ReadTableNamespace(after))};
    change.tree = StageLocalReplicationTree(root, after);
    return EncodeManagedTableEntry(change, catalog);
}

std::optional<ManagedTableChange> DecodeManagedTables(const DirectoryLogEntry& entry, View& catalog) {
    catalog = entry.payload;
    if (catalog.size() < 4U || !std::ranges::equal(catalog.first(4U), crypto::Bytes("CKMT"))) return std::nullopt;
    Reader input(catalog.subspan(4U));
    if (input.Length() != 2U) Invalid("unsupported table entry version");
    ManagedTableChange change;
    catalog = {};
    std::uint16_t previous = 0U;
    while (!input.Empty()) {
        const auto tag = static_cast<std::uint16_t>(input.Number(2U));
        if (input.Number(2U) != 0U || tag <= previous || tag > kCatalogSection)
            Invalid("unsupported table entry section");
        previous = tag;
        const auto content = input.Take(input.Length());
        Reader section(content);
        if (tag == kTreeSection) {
            if (content.size() != kTreeSectionBytes) Invalid("invalid table tree section");
            change.before = section.Hash();
            change.tree = TakeTree(section);
            change.version_floor = section.Number(8U);
        } else if (tag == kNamesSection) {
            while (!section.Empty()) {
                auto [from, from_epoch] = section.Table();
                auto [to, to_epoch] = section.Table();
                // Both sides name either one epoch or one name.
                if ((from.empty() && to.empty()) ||
                    (!from.empty() && !to.empty() && (from == to) == (from_epoch == to_epoch)))
                    Invalid("invalid table name change");
                change.names.push_back({std::move(from), from_epoch, std::move(to), to_epoch});
            }
        } else {
            catalog = content;
        }
    }
    if (change.before == Digest{} || change.tree.digest == Digest{} || catalog.empty())
        Invalid("table entry lacks a required section");
    return change;
}

void ReadDirectoryRecords(const Path& root, RetainedCommits* commits) {
    commits->ledger = ReadOptionalRegularFile(root / kMigrationsFileName, kMaxMigrationRecordsBytes,
        "migration ledger").value_or(Bytes{});
    commits->features = ReadDataDirManifest(root).value().features.incompat;
}

Bytes EncodeReplicationSnapshot(const Path& root, const ReplicationMembership& membership,
    const DirectoryLogSnapshot& boundary, const ReplicationInventoryTables& tables) {
    const auto users = ReadUsersFileImage(root).value_or(Bytes{});
    return EncodeReplicationSnapshot(root, membership, boundary, tables, ReadTableNamespace(root / "tables"), users, nullptr);
}

Bytes EncodeReplicationSnapshot(const Path& root, const ReplicationMembership& membership,
    const DirectoryLogSnapshot& boundary, const ReplicationInventoryTables& tables, const TableNamespace& names,
    std::span<const std::uint8_t> users, const RetainedCommits* commits) {
    const auto& entry = boundary.entry;
    if (boundary.covered.has_value() != (commits != nullptr) || (commits && !IsElectionEntry(entry)))
        throw std::logic_error("a snapshot that covers writes needs its members and its retained commits");
    Bytes bytes{'C', 'K', 'R', 'S'};
    WriteLe16(bytes, commits ? kSynchronousSnapshot : kSnapshot);
    WriteLe16(bytes, 0U);
    Put(bytes, membership.group);
    Put(bytes, membership.genesis);
    WriteLe64(bytes, entry.position.term);
    WriteLe64(bytes, entry.position.index);
    Put(bytes, boundary.covered ? *boundary.covered : boundary.preceding_prefix);
    WriteLe32(bytes, static_cast<std::uint32_t>(entry.payload.size()));
    Put(bytes, entry.payload);
    PutTree(bytes, tables.records.tree, tables.version_floor);
    WriteLe32(bytes, static_cast<std::uint32_t>(names.size()));
    for (const auto& [name, epoch] : names) PutTable(bytes, name, epoch);
    if (IsElectionEntry(entry)) {
        const auto catalog = ReadCatalogRevision(root);
        if (users.empty() || !catalog || catalog->in_progress) Invalid("source has no settled catalog");
        WriteLe32(bytes, static_cast<std::uint32_t>(users.size()));
        Put(bytes, users);
        Put(bytes, EncodeCatalogRevision(*catalog));
    }
    if (commits) PutCommits(bytes, *commits);
    if (bytes.size() > kReplicationSnapshotBytes) Invalid("snapshot metadata exceeds the transfer bound");
    return bytes;
}

ReceivedSnapshot DecodeReplicationSnapshot(const Bytes& bytes, const ReplicationMembership& membership,
    DirectoryLogPosition expected) {
    Reader input(bytes);
    const auto magic = input.Text(4U);
    const auto version = input.Length();
    const bool synchronous = version == kSynchronousSnapshot;
    if (magic != "CKRS" || (version != kSnapshot && !synchronous) ||
        !std::ranges::equal(input.Take(16U), membership.group) || input.Hash() != membership.genesis)
        Invalid("snapshot version, group or genesis differs");
    ReceivedSnapshot result;
    auto& boundary = result.boundary;
    boundary.entry.position.term = input.Number(8U);
    boundary.entry.position.index = input.Number(8U);
    const auto prefix = input.Hash();
    if (synchronous) boundary.covered = prefix;
    else boundary.preceding_prefix = prefix;
    if (boundary.entry.position != expected || expected.term == 0U || expected.index == 0U ||
        (!synchronous && expected.index == 1U && boundary.preceding_prefix != Digest{}))
        Invalid("invalid snapshot term, index or prefix");
    const auto payload = input.Take(input.Length());
    if (payload.empty() || payload.size() > kReplicationLogMaxBytes) Invalid("invalid snapshot length");
    boundary.entry.payload.assign(payload.begin(), payload.end());
    result.tree = TakeTree(input);
    result.version_floor = input.Number(8U);
    const auto count = input.Length();
    for (std::uint32_t i = 0U; i < count; ++i) {
        auto [name, epoch] = input.Table();
        if (name.empty() || !result.tables.emplace(std::move(name), epoch).second)
            Invalid("invalid snapshot table names");
    }
    if (IsElectionEntry(boundary.entry)) {
        const auto users = input.Take(input.Length());
        const auto catalog = input.Take(kCatalogRevisionFileSize);
        if (users.size() > kMaxUsersFileBytes) Invalid("users image is too large");
        result.users.assign(users.begin(), users.end());
        result.catalog.assign(catalog.begin(), catalog.end());
    }
    if (synchronous) {
        if (!IsElectionEntry(boundary.entry)) Invalid("a snapshot through writes does not name the members");
        result.commits = TakeCommits(input);
    }
    if (!input.Empty()) Invalid("invalid snapshot length");
    return result;
}

void CheckStagedTables(const Path& root, const DataDirManifest& manifest, const ReplicationTree& tree,
    const TableNamespace& expected, std::uint64_t version_floor, bool synchronous) {
    const auto previous = root / "tables";
    const auto tables = StagedReplicationTables(root, tree.digest);
    if (!Present(tables)) Invalid("the table payload is missing");
    CheckReplicationTree(StagedReplicationRecords(root, tree), tables, ReplicationTreeCheck::kMetadata);
    if (ReadTableNamespace(tables) != expected) Invalid("table epoch or name differs from the declared namespace");
    const auto local = ReadTableNamespace(previous);
    std::map<StoreId, std::string> held;
    for (const auto& [name, epoch] : local) {
        held.emplace(epoch, name);
        const auto next = expected.find(name);
        // The ceilings of two members differ, and synchronous writes take
        // their revisions from the log, not from the local ceiling.
        if (!synchronous && (next == expected.end() || next->second != epoch) && Ceiling(previous / name) > version_floor)
            Invalid("version floor is below a table that gives up its name");
    }
    for (const auto& [name, epoch] : expected) {
        const auto table = tables / name;
        const auto after = ReadStoreManifest(table);
        if (!after || !manifest.commit_owner || after->commit_owner != manifest.commit_owner ||
            (TableScopedFeatures(manifest.features).incompat & ~after->features.incompat) != 0U)
            Invalid("table ownership differs from the local directory");
        RequireCompatibleTableOptions(after->features, DecodeTableOptions(after->options));
        std::ostringstream findings;
        std::uint64_t incoming_revision = 0U;
        if (VerifyTableDirectory(table, findings, &incoming_revision).errors != 0U)
            Invalid("invalid prepared table: " + findings.str());
        const auto known = held.find(epoch);
        if (known == held.end()) continue;
        const auto prior = previous / known->second;
        const auto before = ReadStoreManifest(prior);
        if (!before || before->lineage != after->lineage || before->follower != after->follower)
            Invalid("table epoch has a different history in the local cut");
        if (after->schema.version < before->schema.version || after->name_floor < before->name_floor ||
            (!synchronous && Ceiling(table) < Ceiling(prior)))
            Invalid("table version would regress");
        if (synchronous) continue;
        std::uint64_t previous_revision = 0U;
        if (VerifyTableDirectory(prior, findings, &previous_revision).errors != 0U)
            Invalid("invalid local table: " + findings.str());
        if (incoming_revision < previous_revision) Invalid("table revision would regress");
    }
}

namespace {

// A missing old catalog or applied record is represented by the zero digest.
// The guard binds both sides of each move, including the receiver's
// log (with its selected tail), inventory and local applied proof. The
// digests of `tables` name the trees, which two inventories describe.
constexpr std::array<std::string_view, 6U> kParts{
    "tables", kUsersFileName, kCatalogRevisionFileName, kReplicationInventoryName,
    kReplicationDirectoryLogName, kReplicationAppliedName,
};
constexpr std::size_t kInventoryPart = 3U;
// An election base changes only the log and its applied proof.
constexpr std::size_t kLogPart = 4U;
static_assert(kParts[kInventoryPart] == kReplicationInventoryName);
static_assert(kParts[kLogPart] == kReplicationDirectoryLogName && kParts.back() == kReplicationAppliedName);
constexpr std::uint16_t kLogGuard = 2U;
constexpr std::uint16_t kDirectoryGuard = 3U;
// As a directory guard, with the retained commits. The previous tables have
// changed since the inventory that names them.
constexpr std::uint16_t kSynchronousGuard = 4U;
constexpr std::string_view kStagedCommits = "commits";

constexpr std::size_t GuardSize(std::size_t first) {
    return 8U + 32U + 32U + (kParts.size() - first) * 64U + 4U;
}
constexpr std::size_t kSynchronousGuardBytes = GuardSize(0U) + 32U;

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
    std::size_t first = 0U;
    DirectoryLogPosition target{};
    std::array<bool, kParts.size()> move{};
    bool park = false;
    bool synchronous = false;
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
        if (!plan.synchronous) CheckReplicationTree(held.records, parked ? prior : live, check);
    } else if (plan.move[0]) {
        Invalid("guarded inventory moved before its tables");
    }
    const auto described = ReplicationGenesis::ReadTables(
        (plan.move[kInventoryPart] ? Stage(root) : root) / kReplicationInventoryName, next_inventory);
    if (described.records.tree.digest != after) Invalid("guarded inventory describes other tables");
    CheckReplicationTree(described.records, plan.move[0] ? next : live, check);
}

InstallPlan ReadPlan(const Path& root, const DataDirManifest& manifest, ReplicationTreeCheck check) {
    const auto bytes = ReadOptionalRegularFile(root / kReplicationInstallName, kSynchronousGuardBytes, "replication install");
    if (!bytes || (bytes->size() != GuardSize(0U) && bytes->size() != GuardSize(kLogPart) &&
            bytes->size() != kSynchronousGuardBytes) ||
        ReadLe32(*bytes, bytes->size() - 4U) != Crc32(bytes->data(), bytes->size() - 4U))
        Invalid("invalid install guard checksum or length");
    InstallPlan plan{.first = bytes->size() == GuardSize(kLogPart) ? kLogPart : 0U,
        .synchronous = bytes->size() == kSynchronousGuardBytes};
    Reader input(*bytes);
    if (input.Text(4U) != "CKRI" ||
        input.Length() != (plan.synchronous ? kSynchronousGuard : plan.first == 0U ? kDirectoryGuard : kLogGuard) ||
        input.Hash() != crypto::Sha256Of(SerializeDataDirManifest(manifest)) ||
        !manifest.replication_membership || Present(root / kReplicationGenesisFileName) ||
        // With synchronous writes it stays, and the cut covers its entry.
        (!plan.synchronous && Present(root / kReplicationApplyName)))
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
    for (std::size_t i = plan.first; i < kParts.size(); ++i) {
        const auto before = input.Hash();
        const auto after = input.Hash();
        digests[i] = {before, after};
        // The first copy of a joined member brings its users.
        const bool first_users = kParts[i] == kUsersFileName && previous.index == 0U &&
            manifest.replication_membership->joined;
        if (after == Digest{} || (before == Digest{} && kParts[i] != kReplicationAppliedName &&
                kParts[i] != kCatalogRevisionFileName && !first_users))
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
    if (plan.synchronous && input.Hash() != PartDigest(stage / kStagedCommits))
        Invalid("guarded commits changed");
    if (plan.first == 0U)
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
        if (plan.first == 0U) {
            if (plan.park) {
                MoveDirectory(root / "tables", stage / "prior");
                CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_PARK_ONCE");
            }
            if (plan.move[0]) {
                MoveDirectory(StagedReplicationTables(root, plan.tree), root / "tables");
                CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_TABLES_ONCE");
            }
        }
        if (plan.synchronous) PublishStagedCommits(root, stage, manifest);
        for (std::size_t i = 1U; i < kParts.size(); ++i) {
            if (!plan.move[i]) continue;
            const auto name = kParts[i];
            // The header names the new segment, so the segment goes first.
            if (plan.synchronous && name == kReplicationDirectoryLogName) MoveSegments(stage, root);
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
        if (plan.first == 0U && !plan.synchronous) VerifyManagedCatalog(root, manifest, *installed, /*contents=*/false);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_APPLIED_ONCE");
        if (!std::filesystem::remove(guard)) Invalid("install guard disappeared");
        SyncDirectoryPath(root);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_RETIRED_ONCE");
    }
    CleanupAtomicTmpArtifacts(guard, true);
    ClearStage(root);
}

namespace {

// What the caller already knows about the staged files that precede the log.
struct StagedCut {
    Digest tree{};
    Digest users{};
    Digest catalog{};
    Digest inventory{};
    std::optional<Digest> commits{};
};

// Stage the log last, guard the changed parts, and switch them. Without a
// prepared cut only the log and its applied proof change.
void SwitchCut(const Path& root, const DataDirManifest& manifest, ReplicationDirectoryLog& log,
    const DirectoryLogSnapshot* received, const std::optional<StagedCut>& cut) {
    const auto stage = Stage(root);
    const auto inventory = cut ? cut->inventory : log.inventory_digest();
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
    WriteLe16(guard, !cut ? kLogGuard : cut->commits ? kSynchronousGuard : kDirectoryGuard);
    WriteLe16(guard, 0U);
    Put(guard, crypto::Sha256Of(SerializeDataDirManifest(manifest)));
    WriteLe64(guard, prior.term);
    WriteLe64(guard, prior.index);
    WriteLe64(guard, target.term);
    WriteLe64(guard, target.index);
    std::array<Digest, kLogPart> expected{};
    if (cut) {
        expected = {cut->tree, cut->users, cut->catalog, cut->inventory};
        const auto held = ReplicationGenesis::ReadTables(root / kReplicationInventoryName, log.inventory_digest());
        Put(guard, held.records.tree.digest);
        Put(guard, cut->tree);
    }
    for (std::size_t i = cut ? 1U : kLogPart; i < kParts.size(); ++i) {
        Put(guard, PartDigest(root / kParts[i]));
        const auto after = PartDigest(stage / kParts[i]);
        if (after == Digest{} || (i < kLogPart && after != expected[i]))
            Invalid("staged files changed before publication");
        Put(guard, after);
    }
    if (cut && cut->commits) Put(guard, *cut->commits);
    WriteLe32(guard, Crc32(guard));
    const auto path = root / kReplicationInstallName;
    AtomicWrite(path, guard, true, true, nullptr, nullptr, false, [&] {
        const auto current = ReadDataDirManifest(root);
        if (!current || SerializeDataDirManifest(*current) != SerializeDataDirManifest(manifest) ||
            Present(path) || (!(cut && cut->commits) && Present(root / kReplicationApplyName)) ||
            Present(root / kReplicationGenesisFileName))
            Invalid("membership or publication admission changed");
        // The election owns a segmented log and holds its lock here. The file
        // has the commit index only as a hint.
        if (log.segmented()) return CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_REPLICATION_INSTALL_BEFORE_GUARD_ONCE");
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

void OpenStage(const Path& root) {
    if (Present(root / kReplicationInstallName)) Invalid("an install is already pending");
    ClearStage(root);
    EnsureDirectoryPathExists(Stage(root), true);
}

}  // namespace

void PublishReplicationCut(const Path& root, const DataDirManifest& manifest, ReplicationDirectoryLog& log,
    const DirectoryLogSnapshot* received, const ReplicationCut& cut) {
    OpenStage(root);
    const auto stage = Stage(root);
    const ReplicationInventoryTables tables{.records = StagedReplicationRecords(root, cut.tree),
        .version_floor = cut.version_floor};
    std::optional<Digest> commits;
    if (cut.commits) {
        Bytes bytes;
        PutCommits(bytes, *cut.commits);
        AtomicWrite(stage / kStagedCommits, bytes, true, true);
        commits = crypto::Sha256Of(bytes);
    }
    const StagedCut staged{.tree = cut.tree.digest, .users = crypto::Sha256Of(cut.users),
        .catalog = crypto::Sha256Of(cut.catalog),
        .inventory = ReplicationGenesis::StageTableInventory(root, stage, log.inventory_digest(), tables),
        .commits = commits};
    AtomicWrite(stage / kUsersFileName, Bytes(cut.users.begin(), cut.users.end()), true, true);
    AtomicWrite(stage / kCatalogRevisionFileName, Bytes(cut.catalog.begin(), cut.catalog.end()), true, true);
    SwitchCut(root, manifest, log, received, staged);
}

void PublishElectionBase(const Path& root, const DataDirManifest& manifest, ReplicationDirectoryLog& log,
    const DirectoryLogSnapshot& base) {
    OpenStage(root);
    SwitchCut(root, manifest, log, &base, std::nullopt);
}

}  // namespace chunkdb
