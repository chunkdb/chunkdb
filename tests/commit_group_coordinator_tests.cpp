#include <algorithm>
#include <array>
#include <cassert>
#include <cstdio>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <initializer_list>
#include <limits>
#include <map>
#include <optional>
#include <span>
#include <sstream>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "archive_base_format.hpp"
#include "backup.hpp"
#include "checkpoint.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunk_store_internal.hpp"
#include "commit_group_coordinator.hpp"
#include "directory_alias_test_utils.hpp"
#include "feed_slot_records.hpp"
#include "populated_index_format.hpp"
#include "process_lock.hpp"
#include "store_manifest.hpp"
#include "table_indexes.hpp"
#include "test_utils.hpp"
#include "txn_history.hpp"
#include "txn_test_utils.hpp"
#include "wal_replay_source.hpp"
#include "wal_writer.hpp"

#ifdef _WIN32
#include <windows.h>
#else
#include <sys/wait.h>
#include <unistd.h>
#endif

namespace {
using namespace chunkdb;
using Bytes = std::vector<std::uint8_t>;
using Path = std::filesystem::path;
const CommitOwnerScope kScope{{1U}, {2U}, CommitOwnerRole::kCatalog};
constexpr const char* kRoot = "chunkdb.groups.owner";
constexpr const char* kObjects = "chunkdb.groups.objects";
constexpr const char* kJournals = "chunkdb.groups.journal";

void Save(const Path& path, std::span<const std::uint8_t> bytes) {
    std::ofstream output(path, std::ios::binary | std::ios::trunc);
    output.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    output.close(); assert(output.good());
}
void Append(const Path& path, std::span<const std::uint8_t> bytes) {
    std::ofstream output(path, std::ios::binary | std::ios::app);
    output.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    output.close(); assert(output.good());
}
template <typename F> void RejectWith(std::string_view reason, F action) {
    bool rejected = false;
    try { action(); }
    catch (const std::exception& error) {
        rejected = std::string_view(error.what()).find(reason) != std::string_view::npos;
        if (!rejected) std::fprintf(stderr, "unexpected refusal: %s\n", error.what());
    }
    assert(rejected);
}
Bytes InactiveBytes() {
    CommitOwnerRoot root; root.scope = kScope;
    const auto bytes = SerializeCommitOwnerRoot(root); return {bytes.begin(), bytes.end()};
}
Bytes Decision(const CommitGroupId& id) {
    CommitGroupDecision decision; decision.directory_id = kScope.directory_id; decision.id = id; decision.created_ms = 1U;
    return SerializeCommitGroupDecision(decision);
}
Bytes Receipt(const CommitGroupId& id, std::span<const std::uint8_t> decision) {
    const auto bytes = SerializeCommitGroupReceipt({kScope.directory_id, id, crypto::Sha256Of(decision)});
    return {bytes.begin(), bytes.end()};
}
Path Leaf(const Path& root, const CommitJournalContext& context) { return root / kJournals / CommitJournalLeafName(context); }

struct Fixture {
    test::ScopedTempDir temporary{"chunkdb-group-coordinator"};
    Path root = std::filesystem::canonical(temporary.path());
    ProcessLock lock{root, ProcessLock::PinRootForArtifacts{}};
    Fixture() { Save(root / "sentinel", Bytes{'s'}); }
    void Sentinel() const { assert(LoadFile(root / "sentinel") == Bytes{'s'}); }
};

void Absent() {
    Fixture f;
    CommitGroupCoordinator writer(f.root, kScope, f.lock, false);
    assert(!writer.ReadOwner());
    RejectWith("canonical owner is missing", [&] { (void)writer.StageActivation(); });
    assert(!std::filesystem::exists(f.root / kRoot) && !std::filesystem::exists(f.root / kJournals));
    assert(!std::filesystem::exists(f.root / kObjects));
    f.Sentinel();
}
void Bootstrap() {
    Fixture f;
    {
        CommitGroupCoordinator reader(f.root, kScope);
        assert(!reader.writable());
        RejectWith("read-only coordinator cannot install", [&] { (void)reader.InstallInactiveOwner(); });
        RejectWith("read-only coordinator cannot stage", [&] { (void)reader.StageActivation(); });
    }
    assert(!std::filesystem::exists(f.root / kRoot));
    CommitGroupCoordinator writer(f.root, kScope, f.lock, false);
    assert(writer.InstallInactiveOwner().installed);
    const auto owner = writer.ReadOwner();
    assert(owner && owner->value.state == CommitOwnerState::kInactive && owner->value.generation == 1U);
    assert(LoadFile(f.root / kRoot) == InactiveBytes());
    assert(!writer.InstallInactiveOwner().installed && LoadFile(f.root / kRoot) == InactiveBytes());
    RejectWith("incompatible exclusive writer scope", [&] { CommitGroupCoordinator shared(f.root, kScope, f.lock, true); });
    f.Sentinel();
}
void InactiveGeneration() {
    Fixture f;
    CommitOwnerRoot second; second.scope = kScope; second.generation = 2U;
    const auto bytes = SerializeCommitOwnerRoot(second);
    Save(f.root / kRoot, bytes);
    CommitGroupCoordinator writer(f.root, kScope, f.lock, false);
    RejectWith("INACTIVE owner root generation is not one", [&] { (void)writer.ReadOwner(); });
    RejectWith("INACTIVE owner root generation is not one", [&] { (void)writer.StageActivation(); });
    RejectWith("not the generation-one INACTIVE root", [&] { (void)writer.InstallInactiveOwner(); });
    assert(LoadFile(f.root / kRoot) == Bytes(bytes.begin(), bytes.end()));
    assert(!std::filesystem::exists(f.root / kJournals));
}
void Activation() {
    Fixture f;
    CommitGroupActivation candidate;
    {
        CommitGroupCoordinator writer(f.root, kScope, f.lock, false);
        (void)writer.InstallInactiveOwner();
        candidate = writer.StageActivation();
        const auto& value = candidate.value;
        assert(value.state == CommitOwnerState::kActive && value.generation == 2U && value.scope == kScope);
        assert(value.reference_context.directory_id == kScope.directory_id && value.reference_context.generation == 1U);
        assert(value.reference_replay.bytes == 64U && value.counter_owner == CommitGroupId{} && value.counter_ceiling == 0U);
        const auto header = SerializeCommitJournalHeader(value.reference_context);
        assert(LoadFile(Leaf(f.root, value.reference_context)) == Bytes(header.begin(), header.end()));
        // A second activation uses a fresh journal identity and leaves the first unselected.
        const auto again = writer.StageActivation();
        assert(again.value.reference_context.journal_id != value.reference_context.journal_id);
        writer.ValidateActivation(candidate);
    }
    assert(LoadFile(f.root / kRoot) == InactiveBytes());
    CommitGroupCoordinator reader(f.root, kScope);
    const auto owner = reader.ReadOwner();
    assert(owner && owner->value.state == CommitOwnerState::kInactive);
    reader.ValidateActivation(candidate);
    const auto selection = reader.AdmitSelection(candidate.value);
    assert(selection.scan.certified.cut.bytes == 64U && selection.scan.cursors.size() == 2U);
    assert(selection.journal.value.generation == 1U && selection.ids.generation == 1U);
    f.Sentinel();
}
void ActivationBinding() {
    Fixture f;
    const auto inactive = InactiveBytes();
    CommitGroupCoordinator writer(f.root, kScope, f.lock, false);
    (void)writer.InstallInactiveOwner();
    const auto candidate = writer.StageActivation();
    const auto& context = candidate.value.reference_context;
    const auto leaf = Leaf(f.root, context);
    const auto header = LoadFile(leaf);
    // A same-length valid header of another journal generation refuses.
    auto other = context; other.journal_id[0U] ^= 0x80U;
    const auto foreign = SerializeCommitJournalHeader(other);
    Save(leaf, foreign);
    RejectWith("journal header does not match its generation", [&] { writer.ValidateActivation(candidate); });
    Save(leaf, header);
    writer.ValidateActivation(candidate);
    // Any record above the cut means the candidate no longer names an empty journal.
    const auto decision = Decision(CommitGroupId{0xA1U});
    Append(leaf, decision);
    RejectWith("activation journal is not empty", [&] { writer.ValidateActivation(candidate); });
    Save(leaf, header);
    std::filesystem::remove(leaf);
    RejectWith("open relative owner object", [&] { writer.ValidateActivation(candidate); });
    Save(leaf, header);
    writer.ValidateActivation(candidate);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    // A generation-three object is refused when read as a generation-two successor.
    auto third = candidate.value; third.generation = 3U;
    const CommitGroupActivation late{io.StageRoot(third).reference, third};
    RejectWith("generation", [&] { writer.ValidateActivation(late); });
    // A generation-two INACTIVE object reaches the successor check and fails it.
    CommitOwnerRoot second; second.scope = kScope; second.generation = 2U;
    const CommitGroupActivation inactive_successor{io.StageRoot(second).reference, second};
    RejectWith("inactive successor", [&] { writer.ValidateActivation(inactive_successor); });
    // A candidate whose object differs from its value refuses.
    auto mismatched = candidate; mismatched.value.reference_replay.sha256[0U] ^= 1U;
    RejectWith("does not match its candidate", [&] { writer.ValidateActivation(mismatched); });
    // First activation still requires an empty ID inventory.
    const auto empty = candidate.value.reference_replay;
    CommitIdEntry entry;
    entry.user = "u"; entry.id = {'a'}; entry.group_id = CommitGroupId{0xA1U};
    entry.decision_sha256 = crypto::Sha256Of(decision); entry.fingerprint = crypto::Sha256Of(Bytes{'f'}); entry.created_ms = 1U;
    auto with_ids = candidate.value;
    with_ids.id_inventory = io.StageIdInventory({context, 1U, empty, {entry}}).reference;
    const CommitGroupActivation retained{io.StageRoot(with_ids).reference, with_ids};
    RejectWith("retained ID entries are not admitted by this build", [&] { writer.ValidateActivation(retained); });
    // A canonical root that already names the candidate is not an INACTIVE predecessor.
    const auto objects = f.root / kObjects;
    std::string digest;
    for (const auto byte : candidate.root.sha256) { constexpr char d[] = "0123456789abcdef"; digest += d[byte >> 4U]; digest += d[byte & 15U]; }
    Save(f.root / kRoot, LoadFile(objects / digest));
    RejectWith("canonical owner is not INACTIVE", [&] { writer.ValidateActivation(candidate); });
    RejectWith("canonical owner is not INACTIVE", [&] { (void)writer.StageActivation(); });
    Save(f.root / kRoot, inactive);
    writer.ValidateActivation(candidate);
    f.Sentinel();
}
void AdmitSelection() {
    Fixture f;
    CommitGroupCoordinator writer(f.root, kScope, f.lock, false);
    (void)writer.InstallInactiveOwner();
    const auto candidate = writer.StageActivation();
    const auto& context = candidate.value.reference_context;
    const auto a = Decision(CommitGroupId{0xA1U});
    const auto receipt = Receipt(CommitGroupId{0xA1U}, a);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    std::uint64_t end = 0U;
    {
        auto journal = io.OpenJournal(context);
        (void)journal.Scan(io.ReadJournalInventory(candidate.value.journal_inventory).value);
        (void)journal.Append(a);
        end = journal.Append(receipt);
        journal.Sync();
    }
    // Test-only: select the candidate canonically to admit a journal with records.
    Save(f.root / kRoot, SerializeCommitOwnerRoot(candidate.value));
    const auto owner = writer.ReadOwner();
    assert(owner && owner->value == candidate.value);
    const auto selection = writer.AdmitSelection(owner->value);
    assert(selection.scan.uncertified.size() == 2U);
    assert(selection.scan.uncertified[0].kind == CommitRecordKind::kDecision && selection.scan.uncertified[1].kind == CommitRecordKind::kReceipt);
    assert(selection.scan.uncertified[0].group == selection.scan.uncertified[1].group);
    assert(selection.scan.complete_bytes == end && selection.scan.measured_bytes == end);
    // A generation-two inventory certifying both records, selected by a generation-three root.
    Bytes prefix = LoadFile(Leaf(f.root, context));
    assert(prefix.size() == end);
    const CommitJournalCut cut{end, CommitGroupId{0xA1U}, CommitRecordKind::kReceipt, crypto::Sha256Of(prefix)};
    auto next = candidate.value; next.generation = 3U;
    next.journal_inventory = io.StageJournalInventory({context, 2U, cut}).reference;
    Save(f.root / kRoot, SerializeCommitOwnerRoot(next));
    const auto certified = writer.AdmitSelection(next);
    assert(certified.scan.certified.cut == cut && certified.scan.uncertified.empty());
    assert(certified.scan.cursors[0].cut.bytes == 64U && certified.scan.cursors[1].cut.bytes == 64U);
    // A shortened certified prefix is damage.
    std::filesystem::resize_file(Leaf(f.root, context), end - 1U);
    RejectWith("shorter than its certified cut", [&] { (void)writer.AdmitSelection(next); });
    // A pending replacement is not admitted.
    auto pending = next; pending.state = CommitOwnerState::kPending;
    pending.replacement_plan = {CommitOwnerObjectKind::kReplacementPlan, 68U, {7U}};
    pending.previous_root = {CommitOwnerObjectKind::kRoot, 512U, {8U}};
    RejectWith("pending owner replacement is not admitted", [&] { (void)writer.AdmitSelection(pending); });
    CommitOwnerRoot inactive; inactive.scope = kScope;
    RejectWith("owner root has no selections", [&] { (void)writer.AdmitSelection(inactive); });
    f.Sentinel();
}

const StoreId kRecoveryEpoch{3U};
const CommitGroupId kRecoveryGroup{4U};
constexpr std::array<ChunkCoord, 2U> kRecoveryCoords{{{0, 0}, {1, 0}}};

StoreManifest RecoveryTable() {
    StoreManifest table;
    table.features.incompat |= kFeatureCommitGroups;
    table.geometry.block_bits = 8U;
    table.store_id = kRecoveryEpoch;
    table.schema = SingleBitsColumnSchema(8U);
    table.commit_owner = kScope;
    return table;
}

CommitOwnerRoot PrepareRecoveryFixture(const Path& root, CommitGroupCoordinator& writer) {
    DataDirManifest catalog;
    catalog.features.incompat |= kFeatureCommitGroups;
    catalog.data_dir_id = kScope.directory_id;
    catalog.commit_owner = kScope;
    Save(DataDirManifestPath(root), SerializeDataDirManifest(catalog));
    const auto table = root / "tables" / "alpha";
    std::filesystem::create_directories(table);
    Save(StoreManifestPath(table), SerializeStoreManifest(RecoveryTable()));
    (void)writer.InstallInactiveOwner();
    return writer.StageActivation().value;
}

void AppendRecoveryFrame(Bytes& wal, const WalGroupRef& ref, std::uint8_t byte = 7U, std::uint64_t revision = 12U) {
    WalFrameBuilder frame(&wal, 1U, {}, {}, false, ref);
    frame.AppendSpan(0U, &byte, 1U);
    (void)frame.Finish(revision, 34U);
}

struct RecoveryRecords {
    std::array<Path, 2U> paths{};
    std::array<Bytes, 2U> wals{};
    Bytes decision;
    Bytes receipt;

    explicit RecoveryRecords(const Path& root) {
        const auto table = RecoveryTable();
        const Geometry geometry(table.geometry, table.schema);
        CommitGroupDecision value;
        value.directory_id = kScope.directory_id;
        value.id = kRecoveryGroup;
        value.created_ms = 34U;
        value.versions.push_back({kRecoveryEpoch, 12U, "alpha"});
        for (std::size_t i = 0U; i < wals.size(); ++i) {
            const auto coord = kRecoveryCoords[i];
            paths[i] = ChunkWalPath(root / "tables" / "alpha", geometry, coord);
            auto& wal = wals[i];
            wal = BuildWalHeader(coord, kRecoveryEpoch, table.features, geometry.dims());
            const auto offset = wal.size();
            AppendRecoveryFrame(wal, {kRecoveryGroup, wals.size(), i});
            CommitGroupMember member;
            member.table_epoch = kRecoveryEpoch;
            member.coord = coord;
            member.revision = 12U;
            member.commit_time_ms = 34U;
            member.schema_version = 1U;
            member.frame_offset = offset;
            member.frame_bytes = wal.size() - offset;
            member.frame_sha256 = crypto::Sha256Of(std::span(wal).subspan(offset));
            value.members.push_back(member);
        }
        decision = SerializeCommitGroupDecision(value);
        receipt = Receipt(value.id, decision);
    }

    void SaveWal(std::size_t index, bool torn = false) const {
        const auto& path = paths[index];
        std::filesystem::create_directories(path.parent_path());
        const auto& wal = wals[index];
        Save(path, std::span(wal).first(wal.size() - (torn ? 1U : 0U)));
    }
};

void RecoveryInputBinding() {
    Fixture f;
    CommitGroupCoordinator writer(f.root, kScope, f.lock, false);
    auto owner = PrepareRecoveryFixture(f.root, writer);
    const RecoveryRecords records(f.root);
    const auto leaf = Leaf(f.root, owner.reference_context);
    const auto noop_record = [](const auto&, bool, const auto&) {};
    const auto noop_wal = [](const auto&) {};
    const auto discover = [&] { return writer.DiscoverRecoveryInputs(noop_record, noop_wal, noop_wal); };
    RejectWith("requires an ACTIVE owner", [&] { (void)discover(); });
    const CommitGroupCoordinator reader(f.root, kScope);
    RejectWith("requires the exclusive writer", [&] { (void)reader.DiscoverRecoveryInputs(noop_record, noop_wal, noop_wal); });

    Append(leaf, records.decision);
    const auto prefix = LoadFile(leaf);
    const CommitJournalCut cut{prefix.size(), kRecoveryGroup, CommitRecordKind::kDecision, crypto::Sha256Of(prefix)};
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    owner.generation = 3U;
    owner.journal_inventory = io.StageJournalInventory({owner.reference_context, 2U, cut}).reference;
    Save(f.root / kRoot, SerializeCommitOwnerRoot(owner));
    Append(leaf, records.receipt);
    records.SaveWal(0U);
    records.SaveWal(1U);
    unsigned visited = 0U;
    const auto inputs = writer.DiscoverRecoveryInputs([&](const auto& record, bool certified, const auto&) {
        assert(record.group == kRecoveryGroup);
        assert(certified == (record.kind == CommitRecordKind::kDecision));
        ++visited;
    }, [&](const auto&) { assert(visited == 2U); }, noop_wal);
    assert(visited == 2U && inputs.journal_certified == cut);
    writer.ValidateRecoveryInputs(inputs);
    const auto journal = LoadFile(leaf);
    const auto other = Decision(CommitGroupId{7U});
    RejectWith("journal changed during admission", [&] {
        (void)writer.DiscoverRecoveryInputs([&](const auto& record, bool, const auto&) {
            if (record.kind == CommitRecordKind::kReceipt) Append(leaf, other);
        }, [](const auto&) { assert(false); }, noop_wal);
    });
    Save(leaf, journal);

    bool appended = false;
    RejectWith("selected journal changed", [&] {
        (void)writer.DiscoverRecoveryInputs(noop_record, [&](const auto&) {
            if (!appended) { Append(leaf, other); appended = true; }
        }, noop_wal);
    });
    assert(appended && LoadFile(leaf).size() == journal.size() + other.size());
    RejectWith("selected journal changed", [&] { writer.ValidateRecoveryInputs(inputs); });
    Save(leaf, journal);

    const auto current = discover();
    // Replacing the journal by byte-identical contents changes its native binding.
    const auto displaced = f.root / "displaced-journal";
    std::filesystem::rename(leaf, displaced);
    Save(leaf, journal);
    RejectWith("selected journal changed", [&] { writer.ValidateRecoveryInputs(current); });
    records.SaveWal(1U, true);
    const auto after_replacement = discover();
    records.SaveWal(1U);
    RejectWith("native bindings or extents changed", [&] { writer.ValidateRecoveryInputs(after_replacement); });

    const CommitCounterRecord counter{kScope, {12U}, 2U, 128U};
    owner.counter_owner = counter.counter_owner;
    owner.counter_ceiling = 64U;
    Save(f.root / kRoot, SerializeCommitOwnerRoot(owner));
    const auto counter_path = f.root / kCommitCounterName;
    const auto raw = SerializeCommitCounter(counter);
    Save(counter_path, raw);
    const auto counted = discover();
    assert(counted.counter.exclusive_ceiling == counter.exclusive_ceiling);
    writer.ValidateRecoveryInputs(counted);
    const auto displaced_counter = f.root / "displaced-counter";
    std::filesystem::rename(counter_path, displaced_counter);
    Save(counter_path, raw);
    RejectWith("selected counter changed", [&] { writer.ValidateRecoveryInputs(counted); });
    assert(LoadFile(counter_path) == Bytes(raw.begin(), raw.end()) && LoadFile(displaced_counter) == LoadFile(counter_path));
    f.Sentinel();
}

void RewritePreservingWriteTime(const Path& path, std::span<const std::uint8_t> bytes) {
    assert(std::filesystem::file_size(path) == bytes.size());
#ifdef _WIN32
    const auto open = [&](DWORD access) {
        const auto handle = CreateFileW(path.c_str(), access, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
            nullptr, OPEN_EXISTING, FILE_ATTRIBUTE_NORMAL, nullptr);
        assert(handle != INVALID_HANDLE_VALUE);
        return handle;
    };
    const auto writer = open(GENERIC_WRITE | FILE_READ_ATTRIBUTES);
    BY_HANDLE_FILE_INFORMATION before{};
    assert(GetFileInformationByHandle(writer, &before) != 0);
    DWORD written = 0U;
    assert(WriteFile(writer, bytes.data(), static_cast<DWORD>(bytes.size()), &written, nullptr) != 0);
    assert(written == bytes.size() && CloseHandle(writer) != 0);

    // Close the data writer before restoring the exact native timestamp.
    const auto metadata = open(FILE_WRITE_ATTRIBUTES | FILE_READ_ATTRIBUTES);
    assert(SetFileTime(metadata, nullptr, nullptr, &before.ftLastWriteTime) != 0);
    BY_HANDLE_FILE_INFORMATION after{};
    assert(GetFileInformationByHandle(metadata, &after) != 0 && CloseHandle(metadata) != 0);
    assert(after.dwVolumeSerialNumber == before.dwVolumeSerialNumber && after.nFileIndexHigh == before.nFileIndexHigh &&
        after.nFileIndexLow == before.nFileIndexLow && CompareFileTime(&after.ftCreationTime, &before.ftCreationTime) == 0 &&
        CompareFileTime(&after.ftLastWriteTime, &before.ftLastWriteTime) == 0);
#else
    const auto before = std::filesystem::last_write_time(path);
    Save(path, bytes);
    std::filesystem::last_write_time(path, before);
    assert(std::filesystem::last_write_time(path) == before);
#endif
    assert(std::filesystem::file_size(path) == bytes.size());
}

void RecoveryInputContentBinding() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    const auto selected = PrepareRecoveryFixture(f.root, owner);
    Save(f.root / kRoot, SerializeCommitOwnerRoot(selected));
    const RecoveryRecords records(f.root);
    const auto journal_path = Leaf(f.root, selected.reference_context);
    Append(journal_path, records.decision);
    records.SaveWal(0U);
    const auto discard = [](const auto&) {};
    const auto discover = [&] { return owner.DiscoverRecoveryInputs([](const auto&, bool, const auto&) {}, discard, discard); };
    const auto original = discover();
    auto changed_wal = BuildWalHeader(kRecoveryCoords[0], kRecoveryEpoch, RecoveryTable().features);
    AppendRecoveryFrame(changed_wal, {kRecoveryGroup, 2U, 0U}, 8U);
    assert(changed_wal.size() == records.wals[0].size() && changed_wal != records.wals[0]);
    RewritePreservingWriteTime(records.paths[0], changed_wal);
    RejectWith("native bindings or extents changed", [&] { owner.ValidateRecoveryInputs(original); });
    assert(LoadFile(records.paths[0]) == changed_wal);

    const auto after_wal = discover();
    const auto journal = LoadFile(journal_path);
    auto changed_decision = ParseCommitGroupDecision(records.decision, kScope.directory_id);
    ++changed_decision.created_ms;
    auto changed_journal = Bytes(journal.begin(), journal.begin() + kCommitJournalHeaderBytes);
    const auto encoded = SerializeCommitGroupDecision(changed_decision);
    changed_journal.insert(changed_journal.end(), encoded.begin(), encoded.end());
    assert(changed_journal.size() == journal.size() && changed_journal != journal);
    RewritePreservingWriteTime(journal_path, changed_journal);
    RejectWith("selected journal changed", [&] { owner.ValidateRecoveryInputs(after_wal); });
    assert(LoadFile(journal_path) == changed_journal);

    // A change after the frame visitor must not replace the scan's prefix in
    // the binding, even if the new bytes would themselves form a valid WAL.
    RejectWith("owner artifact bytes changed during scan", [&] {
        (void)owner.DiscoverRecoveryInputs([](const auto&, bool, const auto&) {}, [&](const auto&) {
            RewritePreservingWriteTime(records.paths[0], records.wals[0]);
        }, discard);
    });

    auto bad_tail = records.wals[0];
    bad_tail.back() ^= 1U;
    RewritePreservingWriteTime(records.paths[0], bad_tail);
    bool saw_tail = false;
    std::optional<CommitGroupRecoveryInputs> admitted;
    RejectWith("owner artifact bytes changed during scan", [&] {
        admitted = owner.DiscoverRecoveryInputs([](const auto&, bool, const auto&) {},
            [](const auto&) { assert(false); }, [&](const auto& wal) {
                assert(wal.scan.end == CommitGroupWalEnd::kCrashTail && wal.measured_bytes == bad_tail.size());
                saw_tail = true;
                // Repair after the scanner classifies the tail and before it
                // can bind those facts to a digest of the now-complete file.
                RewritePreservingWriteTime(records.paths[0], records.wals[0]);
            });
    });
    assert(saw_tail && !admitted && LoadFile(records.paths[0]) == records.wals[0]);
}

void RecoveryScratchWriteFailure() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    const auto selected = PrepareRecoveryFixture(f.root, owner);
    const auto root_bytes = SerializeCommitOwnerRoot(selected);
    Save(f.root / kRoot, root_bytes);
    const RecoveryRecords records(f.root);
    const auto journal_path = Leaf(f.root, selected.reference_context);
    Append(journal_path, records.decision);
    Append(journal_path, Decision(CommitGroupId{7U}));
    const auto journal = LoadFile(journal_path);
    for (std::size_t i = 0U; i < records.paths.size(); ++i) records.SaveWal(i);

    std::optional<txn_test::ScopedEnv> full;
    std::optional<CommitGroupRecoveryInputs> admitted;
    unsigned visited = 0U;
    const auto journal_visitor = [&](const auto& record, bool, const auto&) {
        ++visited;
        assert(visited == 1U && record.kind == CommitRecordKind::kDecision && record.group == kRecoveryGroup);
        full.emplace("CHUNKDB_FAILPOINT_GROUP_RECOVERY_SCRATCH_ENOSPC_ONCE", "1");
    };
    const auto unexpected_wal = [](const auto&) { assert(false); };
    RejectWith("write commit group recovery scratch", [&] {
        admitted = owner.DiscoverRecoveryInputs(journal_visitor, unexpected_wal, unexpected_wal);
    });
    assert(visited == 1U && !admitted);
    assert(LoadFile(journal_path) == journal);
    for (std::size_t i = 0U; i < records.paths.size(); ++i) assert(LoadFile(records.paths[i]) == records.wals[i]);
    assert(LoadFile(f.root / kRoot) == Bytes(root_bytes.begin(), root_bytes.end()));
}

struct MembershipFacts {
    std::vector<CommitGroupRecoveryGroup> groups{};
    std::vector<CommitGroupRecoveryMember> members{};
    std::vector<CommitGroupWalFrame> undecided{};
    std::vector<CommitGroupLiveWal> wals{};
};

MembershipFacts DiscoverMembership(const CommitGroupCoordinator& owner) {
    MembershipFacts facts;
    const auto inputs = owner.DiscoverRecoveryMembership({
        .group = [&](const auto& group) { facts.groups.push_back(group); },
        .member = [&](const auto& member) { facts.members.push_back(member); },
        .undecided_frame = [&](const auto& frame) { facts.undecided.push_back(frame); },
        .wal = [&](const auto& wal) { facts.wals.push_back(wal); },
    });
    owner.ValidateRecoveryInputs(inputs);
    return facts;
}

MembershipFacts DiscoverEvidence(const CommitGroupCoordinator& owner, std::vector<CommitIdEntry>* retained = nullptr) {
    MembershipFacts facts;
    const auto inputs = owner.DiscoverRecoveryEvidence({
        .group = [&](const auto& group) { facts.groups.push_back(group); },
        .member = [&](const auto& member) { facts.members.push_back(member); },
        .undecided_frame = [&](const auto& frame) { facts.undecided.push_back(frame); },
        .wal = [&](const auto& wal) { facts.wals.push_back(wal); },
        .retained_id = [&](const auto& entry) { if (retained) retained->push_back(entry); },
    });
    owner.ValidateRecoveryInputs(inputs);
    return facts;
}

struct RecoveryPlanFacts {
    MembershipFacts membership{};
    std::vector<CommitGroupRecoveryCut> cuts{};
};

void CollectRecoveryPlan(const CommitGroupCoordinator& owner, RecoveryPlanFacts& facts) {
    facts = {};
    const auto inputs = owner.AdmitRecoveryPlan({
        .group = [&](const auto& group) { facts.membership.groups.push_back(group); },
        .member = [&](const auto& member) { facts.membership.members.push_back(member); },
        .undecided_frame = [&](const auto& frame) { facts.membership.undecided.push_back(frame); },
        .wal = [&](const auto& wal) { facts.membership.wals.push_back(wal); },
        .cut = [&](const auto& cut) { facts.cuts.push_back(cut); },
    });
    owner.ValidateRecoveryInputs(inputs);
}

struct NativeProofFiles {
    Path table_path{};
    Path image_path{};
    Path wal_path{};
    Bytes image{};
    Bytes wal{};
    CommitGroupMember member{};

    explicit NativeProofFiles(const Path& root) : table_path(root) {
        const auto table = RecoveryTable();
        const Geometry geometry(table.geometry, table.schema);
        member.table_epoch = kRecoveryEpoch;
        member.coord = kRecoveryCoords.front();
        member.revision = 12U;
        member.commit_time_ms = 34U;
        member.schema_version = 1U;
        image_path = ChunkDataPath(table_path, geometry, member.coord);
        wal_path = ChunkWalPath(table_path, geometry, member.coord);
        image = SerializeChunkImage(geometry, member.coord, Bytes(geometry.ChunkPayloadBytes(), 7U), FullPresenceBitmap(geometry),
            CheckpointCompression::kNone, 2U, 20U, kRecoveryEpoch);
        member.rollback_base = {CommitRollbackBaseKind::kImage, 2U, 20U, 1U, image.size(), crypto::Sha256Of(image)};

        wal = BuildWalHeader(member.coord, kRecoveryEpoch, table.features);
        // Earlier GROUP bytes may be structurally checked without resolving
        // whether this earlier group's effects survive replay.
        AppendRecoveryFrame(wal, {{5U}, 1U, 0U}, 7U, 3U);
        member.certified_prefix = {wal.size(), crypto::Sha256Of(wal)};
        {
            WalFrameBuilder volatile_frame(&wal, 1U);
            const std::uint8_t value = 8U;
            volatile_frame.AppendSpan(0U, &value, 1U);
            (void)volatile_frame.Finish(4U, 32U);
        }
        member.wal_before_bytes = wal.size();
        member.frame_offset = wal.size();
        AppendRecoveryFrame(wal, {kRecoveryGroup, 2U, 0U});
        member.frame_bytes = wal.size() - member.frame_offset;
        member.frame_sha256 = crypto::Sha256Of(std::span(wal).subspan(static_cast<std::size_t>(member.frame_offset)));
    }

    void SaveImage() const;
};

Bytes RecoveryIndexInventory(IndexInventoryHeader header, std::span<const IndexInventoryEntry> entries = {}) {
    header.count = entries.size();
    std::ostringstream output;
    WriteIndexInventory(output, header, entries);
    const auto bytes = output.str();
    return Bytes(bytes.begin(), bytes.end());
}

void NativeProofFiles::SaveImage() const {
    std::filesystem::create_directories(image_path.parent_path());
    Save(image_path, image);
    const auto index = table_path / "chunkdb.index";
    if (!std::filesystem::exists(index)) Save(index, RecoveryIndexInventory({.table_id = kRecoveryEpoch}));
}

struct EmptyAnchorFiles {
    NativeProofFiles native;
    Geometry geometry{RecoveryTable().geometry, RecoveryTable().schema};
    Path inventory_path{};
    Path log_path{};
    LargeChunkCoord large{};
    ChunkIndexRecord deletion{};
    Bytes header{};
    Bytes log{};
    CommitGroupMember retained{};
    CommitGroupMember unwritten{};

    explicit EmptyAnchorFiles(const Path& table_path)
        : native(table_path), inventory_path(table_path / "chunkdb.index"),
          log_path(native.image_path.parent_path() / "chunkdb.index"), large(geometry.ChunkToLarge(native.member.coord)),
          deletion{.kind = ChunkIndexKind::kDeleted, .coord = native.member.coord, .revision = 2U,
              .commit_time_ms = 20U, .schema_version = 1U},
          header(SerializeChunkIndexHeader({kRecoveryEpoch, geometry.dims(), large})), log(header),
          retained(native.member), unwritten(native.member) {
        const auto bytes = SerializeChunkIndexRecord(deletion, geometry, large);
        log.insert(log.end(), bytes.begin(), bytes.end());
        retained.rollback_base = {CommitRollbackBaseKind::kRetainedEmpty, deletion.revision,
            deletion.commit_time_ms, deletion.schema_version, 0U, {}};
        retained.certified_prefix = {};
        unwritten.rollback_base = {};
        unwritten.certified_prefix = {};
    }

    Bytes Inventory(std::uint64_t cut = 0U, std::uint64_t floor = 0U) const {
        const IndexInventoryHeader identity{.table_id = kRecoveryEpoch, .dims = geometry.dims(),
            .retained_deletion_floor = floor, .generation = cut == 0U ? 1U : 2U};
        if (cut == 0U) return RecoveryIndexInventory(identity);
        const std::array entries{IndexInventoryEntry{.coord = large, .committed_bytes = cut}};
        return RecoveryIndexInventory(identity, entries);
    }
};

void RecoveryNativeProofs() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    const auto selected = PrepareRecoveryFixture(f.root, owner);
    const auto table = f.root / "tables" / "alpha";
    const NativeProofFiles files(table);
    const auto verify = [&](const CommitGroupMember& member) { return owner.VerifyRecoveryNativeProofs("alpha", member); };
    RejectWith("requires an ACTIVE owner", [&] { (void)verify(files.member); });
    Save(f.root / kRoot, SerializeCommitOwnerRoot(selected));
    const CommitGroupCoordinator reader(f.root, kScope);
    RejectWith("requires the exclusive writer", [&] { (void)reader.VerifyRecoveryNativeProofs("alpha", files.member); });

    files.SaveImage();
    Save(files.wal_path, files.wal);
    const RecoveryRecords records(f.root);
    records.SaveWal(1U);
    auto decision = ParseCommitGroupDecision(records.decision, kScope.directory_id);
    decision.members.front() = files.member;
    Append(Leaf(f.root, selected.reference_context), SerializeCommitGroupDecision(decision));
    const auto facts = DiscoverMembership(owner);
    assert(facts.members.size() == 2U && facts.members.front().live_frame && facts.undecided.size() == 1U);
    const auto admitted = verify(facts.members.front().expected);
    assert(admitted.rollback_anchor == files.member.rollback_base && admitted.wal_prefix == files.member.certified_prefix);
    auto header_only = files.member;
    header_only.certified_prefix.bytes = ChunkWalHeaderBytes(header_only.dims);
    header_only.certified_prefix.sha256 = crypto::Sha256Of(std::span(files.wal).first(
        static_cast<std::size_t>(header_only.certified_prefix.bytes)));
    assert(verify(header_only).wal_prefix == header_only.certified_prefix);

    auto request = files.member;
    request.table_epoch[0] ^= 1U;
    RejectWith("scope, epoch or dimensions differ", [&] { (void)verify(request); });
    request = files.member;
    request.dims = 3U;
    RejectWith("scope, epoch or dimensions differ", [&] { (void)verify(request); });
    {
        test::ScopedDirectoryAlias alias(table, f.root / "tables" / "redirected");
        RejectWith("owner ", [&] { (void)owner.VerifyRecoveryNativeProofs("redirected", files.member); });
    }

    request = files.member;
    ++request.rollback_base.image_bytes;
    RejectWith("image anchor extent differs", [&] { (void)verify(request); });
    request = files.member;
    request.rollback_base.image_sha256.front() ^= 1U;
    RejectWith("image anchor digest differs", [&] { (void)verify(request); });
    for (auto field : {&CommitRollbackBase::revision, &CommitRollbackBase::commit_time_ms, &CommitRollbackBase::schema_version}) {
        request = files.member;
        ++(request.rollback_base.*field);
        RejectWith("image anchor producing identity differs", [&] { (void)verify(request); });
    }
    auto damaged_image = files.image;
    damaged_image.back() ^= 1U;
    Save(files.image_path, damaged_image);
    request = files.member;
    request.rollback_base.image_sha256 = crypto::Sha256Of(damaged_image);
    RejectWith("checksum mismatch", [&] { (void)verify(request); });
    files.SaveImage();

    request = files.member;
    request.certified_prefix.sha256.front() ^= 1U;
    RejectWith("certified pre-group WAL prefix digest differs", [&] { (void)verify(request); });
    request = files.member;
    --request.certified_prefix.bytes;
    request.certified_prefix.sha256 = crypto::Sha256Of(std::span(files.wal).first(static_cast<std::size_t>(request.certified_prefix.bytes)));
    RejectWith("outside a complete boundary", [&] { (void)verify(request); });
    request = files.member;
    request.certified_prefix.bytes = request.wal_before_bytes + 1U;
    RejectWith("exceeds the pre-group boundary", [&] { (void)verify(request); });

    std::filesystem::remove(files.image_path);
    RejectWith("missing rollback image anchor", [&] { (void)verify(files.member); });
    Save(table / "chunkdb.index", RecoveryIndexInventory({.table_id = kRecoveryEpoch}));
    request = files.member;
    request.rollback_base = {};
    const auto prefix_only = verify(request);
    assert(prefix_only.rollback_anchor == CommitRollbackBase{} && prefix_only.wal_prefix == files.member.certified_prefix);
    std::filesystem::remove(files.wal_path);
    RejectWith("missing certified pre-group WAL", [&] { (void)verify(request); });
    files.SaveImage();
    request = files.member;
    request.certified_prefix = {};
    const auto image_only = verify(request);
    assert(image_only.rollback_anchor == files.member.rollback_base && !image_only.wal_prefix);
    f.Sentinel();
}

void StandaloneRecoveryNativeProofs() {
    Fixture f;
    const CommitOwnerScope scope{kRecoveryEpoch, {8U}, CommitOwnerRole::kStandalone};
    auto table = RecoveryTable();
    table.commit_owner = scope;
    Save(StoreManifestPath(f.root), SerializeStoreManifest(table));
    CommitGroupCoordinator owner(f.root, scope, f.lock, false);
    (void)owner.InstallInactiveOwner();
    Save(f.root / kRoot, SerializeCommitOwnerRoot(owner.StageActivation().value));
    const NativeProofFiles files(f.root);
    files.SaveImage();
    Save(files.wal_path, files.wal);
    RejectWith("takes no managed table name", [&] { (void)owner.VerifyRecoveryNativeProofs("alpha", files.member); });
    const auto proofs = owner.VerifyRecoveryNativeProofs({}, files.member);
    assert(proofs.rollback_anchor == files.member.rollback_base && proofs.wal_prefix == files.member.certified_prefix);
    std::filesystem::remove(files.image_path);
    Save(f.root / "chunkdb.index", RecoveryIndexInventory({.table_id = kRecoveryEpoch}));
    auto empty = files.member;
    empty.rollback_base = {};
    const auto empty_proofs = owner.VerifyRecoveryNativeProofs({}, empty);
    assert(empty_proofs.rollback_anchor == CommitRollbackBase{} && empty_proofs.wal_prefix == empty.certified_prefix);
}

void RecoveryEmptyAnchors() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    Save(f.root / kRoot, SerializeCommitOwnerRoot(PrepareRecoveryFixture(f.root, owner)));
    const EmptyAnchorFiles files(f.root / "tables" / "alpha");
    const auto verify = [&](const CommitGroupMember& member) { return owner.VerifyRecoveryNativeProofs("alpha", member); };
    RejectWith("missing rollback coordinate inventory", [&] { (void)verify(files.unwritten); });
    Save(files.inventory_path, files.Inventory());
    auto invalid_member = files.unwritten;
    invalid_member.rollback_base.revision = 2U;
    RejectWith("never-written rollback base has state", [&] { (void)verify(invalid_member); });
    invalid_member.rollback_base.kind = static_cast<CommitRollbackBaseKind>(0xFFU);
    invalid_member.rollback_base.schema_version = 1U;
    RejectWith("rollback base identity", [&] { (void)verify(invalid_member); });
    const auto unwritten = verify(files.unwritten);
    assert(unwritten.rollback_anchor == CommitRollbackBase{} && !unwritten.wal_prefix);
    assert(!std::filesystem::exists(files.log_path.parent_path()));
    RejectWith("missing committed retained-empty rollback anchor", [&] { (void)verify(files.retained); });

    std::filesystem::create_directories(files.log_path.parent_path());
    const auto selected = files.Inventory(files.log.size());
    auto damaged_inventory = selected;
    damaged_inventory.back() ^= 1U;
    Save(files.inventory_path, damaged_inventory);
    RejectWith("index inventory checksum mismatch", [&] { (void)verify(files.retained); });
    Save(files.inventory_path, selected);
    RejectWith("missing rollback coordinate log", [&] { (void)verify(files.retained); });
    Save(files.log_path, std::span(files.log).first(files.log.size() - 1U));
    RejectWith("shorter than its committed boundary", [&] { (void)verify(files.retained); });
    auto invalid = files.log;
    invalid.back() ^= 1U;
    Save(files.log_path, invalid);
    RejectWith("record checksum mismatch", [&] { (void)verify(files.retained); });
    auto other = files.deletion;
    other.coord = kRecoveryCoords[1U];
    Save(files.log_path, files.header);
    Append(files.log_path, SerializeChunkIndexRecord(other, files.geometry, files.large));
    RejectWith("missing committed retained-empty rollback anchor", [&] { (void)verify(files.retained); });
    assert(verify(files.unwritten).rollback_anchor == CommitRollbackBase{});
    Save(files.log_path, files.log);
    const auto retained = verify(files.retained);
    assert(retained.rollback_anchor == files.retained.rollback_base && !retained.wal_prefix);
    {
        // A v2 live count in the same committed shard is checked by the point
        // proof and still goes to the full reader's accounting callback.
        auto mixed = files.log;
        const ChunkIndexRecord counted{.kind = ChunkIndexKind::kLive, .coord = kRecoveryCoords[1U],
            .revision = 3U, .commit_time_ms = 21U, .schema_version = 1U, .present_blocks = 1U};
        const auto raw = SerializeChunkIndexRecord(counted, files.geometry, files.large);
        mixed.insert(mixed.end(), raw.begin(), raw.end());
        Save(files.log_path, mixed);
        Save(files.inventory_path, files.Inventory(mixed.size()));
        assert(verify(files.retained).rollback_anchor == files.retained.rollback_base);
        std::istringstream input(std::string(mixed.begin(), mixed.end()));
        unsigned visits = 0U;
        const auto checked = ReadChunkIndexLog(input, mixed.size(), files.geometry, kRecoveryEpoch, files.large, mixed.size(),
            [&](const ChunkIndexRecord& record) {
                assert(record.coord == counted.coord && record.revision == counted.revision && record.present_blocks == 1U);
                ++visits;
            });
        assert(checked.empty_boundaries.at(files.deletion.coord).revision == files.deletion.revision && visits == 1U);
        Save(files.log_path, files.log);
        Save(files.inventory_path, selected);
    }
    RejectWith("conflicts with a committed empty boundary", [&] { (void)verify(files.unwritten); });
    for (auto field : {&CommitRollbackBase::revision, &CommitRollbackBase::commit_time_ms, &CommitRollbackBase::schema_version}) {
        auto wrong = files.retained;
        ++(wrong.rollback_base.*field);
        RejectWith("retained-empty rollback anchor producing identity differs", [&] { (void)verify(wrong); });
    }

    Save(files.native.wal_path, files.native.wal);
    auto with_prefix = files.retained;
    with_prefix.certified_prefix = files.native.member.certified_prefix;
    const auto both = verify(with_prefix);
    assert(both.rollback_anchor == files.retained.rollback_base && both.wal_prefix == with_prefix.certified_prefix);
    files.native.SaveImage();
    RejectWith("conflicts with a canonical image", [&] { (void)verify(files.retained); });
    RejectWith("conflicts with a canonical image", [&] { (void)verify(files.unwritten); });
    std::filesystem::remove(files.native.image_path);

    auto forget = files.deletion;
    forget.kind = ChunkIndexKind::kForget;
    const auto record = SerializeChunkIndexRecord(forget, files.geometry, files.large);
    Append(files.log_path, record);
    const auto with_forget = LoadFile(files.log_path);
    assert(verify(files.retained).rollback_anchor == files.retained.rollback_base);
    assert(LoadFile(files.inventory_path) == selected && LoadFile(files.log_path) == with_forget);
    Save(files.inventory_path, files.Inventory(with_forget.size()));
    RejectWith("forget record exceeds the retained deletion floor", [&] { (void)verify(files.retained); });
    Save(files.inventory_path, files.Inventory(with_forget.size(), forget.revision));
    RejectWith("missing committed retained-empty rollback anchor", [&] { (void)verify(files.retained); });
    RejectWith("conflicts with a committed empty boundary", [&] { (void)verify(files.unwritten); });

    Save(files.inventory_path, RecoveryIndexInventory({.table_id = kRecoveryEpoch, .compaction_pending = true,
        .retained_deletion_floor = 2U, .compaction_through = 2U}));
    RejectWith("pending coordinate compaction", [&] { (void)verify(files.unwritten); });
    assert(LoadFile(files.log_path) == with_forget && LoadFile(files.native.wal_path) == files.native.wal);
    f.Sentinel();
}

struct RecoveryObservationFixture {
    Path root_path{};
    CommitOwnerRoot empty{};
    CommitOwnerRoot selected{};
    CommitOwnerGroupValue group{};
    std::array<CommitOwnerMemberValue, 2U> members{};
    std::array<CommitOwnerObservation, 2U> capsules{};
    std::array<CommitOwnerObjectRef, 2U> member_refs{};
    std::array<CommitOwnerObjectRef, 2U> capsule_refs{};

    RecoveryObservationFixture(const Path& root, const CommitOwnerRoot& initial, CommitOwnerArtifactIo& io,
        std::optional<CommitOwnerNativeRef> first_image = {}, std::span<const Bytes> earlier_records = {})
        : root_path(root), empty(initial), selected(empty) {
        selected.generation = empty.generation + 1U;
        CommitGroupDecision decision;
        decision.directory_id = kScope.directory_id;
        decision.id = kRecoveryGroup;
        decision.versions.push_back({kRecoveryEpoch, 12U, "alpha"});
        for (const auto& coord : kRecoveryCoords) {
            CommitGroupMember member;
            member.table_epoch = kRecoveryEpoch;
            member.coord = coord;
            member.kind = CommitGroupMemberKind::kObserved;
            member.revision = 12U;
            member.commit_time_ms = 34U;
            member.schema_version = 1U;
            decision.members.push_back(member);
        }
        const auto raw = SerializeCommitGroupDecision(decision);
        const auto context = empty.reference_context;
        std::uint64_t start = kCommitJournalHeaderBytes;
        std::uint64_t end = 0U;
        {
            auto journal = io.OpenJournal(context);
            (void)journal.Scan(io.ReadJournalInventory(empty.journal_inventory).value);
            for (const auto& record : earlier_records) start = journal.Append(record);
            end = journal.Append(raw);
            journal.Sync();
        }
        const CommitJournalCut cut{end, kRecoveryGroup, CommitRecordKind::kDecision,
            crypto::Sha256Of(LoadFile(Leaf(root, context)))};
        selected.journal_inventory = io.StageJournalInventory({context, 2U, cut}).reference;
        selected.reference_replay = cut;

        group.scope = kScope;
        group.generation = selected.generation;
        group.group_id = kRecoveryGroup;
        group.decision_sha256 = crypto::Sha256Of(raw);
        group.source = CommitOwnerJournalRecord{context, CommitRecordKind::kDecision, start,
            raw.size(), group.decision_sha256};
        for (std::size_t i = 0U; i < members.size(); ++i) {
            members[i] = {kScope, selected.generation, kRecoveryGroup, group.decision_sha256, i, members.size(),
                {kRecoveryEpoch, 2U, kRecoveryCoords[i]}, CommitGroupMemberKind::kObserved, 12U, 34U, 1U};
            capsules[i] = {kScope, selected.generation, members[i], CommitOwnerNativeRef{CommitOwnerNativeKind::kImage, 1024U, {9U}}};
            if (i == 0U && first_image) capsules[i].source = *first_image;
            member_refs[i] = SaveObject(CommitOwnerObjectKind::kMemberValue, SerializeCommitOwnerMember(members[i]));
            capsule_refs[i] = SaveObject(CommitOwnerObjectKind::kObservation, SerializeCommitOwnerObservation(capsules[i]));
        }
        group.members = Set(io, CommitOwnerTreeKind::kMembers, member_refs);
        group.owners = Set(io, CommitOwnerTreeKind::kOwnerEdges, {});
        group.observations = Set(io, CommitOwnerTreeKind::kObservations, capsule_refs);
        selected.group_tree = GroupPage(io, group);
    }

    Path ObjectPath(const crypto::Sha256Digest& sha256) const {
        constexpr char digits[] = "0123456789abcdef";
        std::string name;
        for (const auto byte : sha256) { name.push_back(digits[byte >> 4U]); name.push_back(digits[byte & 15U]); }
        return root_path / kObjects / name;
    }

    CommitOwnerObjectRef SaveObject(CommitOwnerObjectKind kind, std::span<const std::uint8_t> bytes) const {
        const CommitOwnerObjectRef ref{kind, bytes.size(), crypto::Sha256Of(bytes)};
        AtomicWrite(ObjectPath(ref.sha256), Bytes(bytes.begin(), bytes.end()), true, true);
        return ref;
    }

    CommitOwnerPage LeafPage(CommitOwnerTreeKind tree, std::span<const std::uint8_t> key, const CommitOwnerObjectRef& ref) const {
        CommitOwnerPage page;
        page.scope = kScope;
        page.generation = selected.generation;
        page.tree = tree;
        page.node = CommitOwnerNodeKind::kLeaf;
        page.prefix.assign(key.begin(), key.end());
        page.subtree_keys = 1U;
        page.subtree_bytes = kCommitOwnerEmptyPageBytes + key.size() + kCommitOwnerReferenceBytes + ref.bytes;
        page.value = ref;
        return page;
    }

    CommitOwnerSet Set(CommitOwnerArtifactIo& io, CommitOwnerTreeKind tree, std::span<const CommitOwnerObjectRef> values) const {
        if (values.size() == 2U) {
            return SetTwo(io, LeafPage(tree, EncodeCommitOwnerMemberKey({kRecoveryGroup, 0U}), values[0]),
                LeafPage(tree, EncodeCommitOwnerMemberKey({kRecoveryGroup, 1U}), values[1]));
        }
        assert(values.empty());
        CommitOwnerPage page;
        page.scope = kScope;
        page.generation = selected.generation;
        page.tree = tree;
        return {io.StagePage(page).reference, page.subtree_keys, page.subtree_bytes, CommitOwnerSetHasher(tree).Finish()};
    }

    CommitOwnerSet SetOne(CommitOwnerArtifactIo& io, const CommitOwnerPage& leaf) const {
        CommitOwnerSetHasher hash(leaf.tree);
        hash.Add(leaf.prefix, *leaf.value);
        return {io.StagePage(leaf).reference, leaf.subtree_keys, leaf.subtree_bytes, hash.Finish()};
    }

    CommitOwnerSet SetTwo(CommitOwnerArtifactIo& io, const CommitOwnerPage& first, const CommitOwnerPage& second) const {
        const auto tree = first.tree;
        CommitOwnerSetHasher hash(tree);
        CommitOwnerPage page;
        page.scope = kScope;
        page.generation = std::max(first.generation, second.generation);
        page.tree = tree;
        page.node = CommitOwnerNodeKind::kBranch;
        const auto split = std::mismatch(first.prefix.begin(), first.prefix.end(), second.prefix.begin(), second.prefix.end());
        page.prefix.assign(first.prefix.begin(), split.first);
        page.subtree_bytes += page.prefix.size() + 2U * 72U;
        for (const auto* leaf : {&first, &second}) {
            const auto ref = io.StagePage(*leaf).reference;
            page.children.push_back({leaf->prefix[page.prefix.size()], leaf->subtree_keys, leaf->subtree_bytes, ref});
            page.subtree_keys += leaf->subtree_keys;
            page.subtree_bytes += leaf->subtree_bytes;
            hash.Add(leaf->prefix, *leaf->value);
        }
        return {io.StagePage(page).reference, page.subtree_keys, page.subtree_bytes, hash.Finish()};
    }

    CommitOwnerObjectRef GroupPage(CommitOwnerArtifactIo& io, const CommitOwnerGroupValue& value) const {
        const auto ref = SaveObject(CommitOwnerObjectKind::kGroupValue, SerializeCommitOwnerGroup(value));
        const auto key = EncodeCommitOwnerGroupKey(value.group_id);
        auto page = LeafPage(CommitOwnerTreeKind::kGroups, key, ref);
        page.generation = value.generation;
        return io.StagePage(page).reference;
    }

    CommitOwnerObservation SelectFirstSource(CommitOwnerArtifactIo& io, const CommitOwnerObservationSource& source) const {
        auto capsule = capsules[0];
        capsule.source = source;
        auto refs = capsule_refs;
        refs[0] = SaveObject(CommitOwnerObjectKind::kObservation, SerializeCommitOwnerObservation(capsule));
        auto value = group;
        value.observations = Set(io, CommitOwnerTreeKind::kObservations, refs);
        auto root = selected;
        root.group_tree = GroupPage(io, value);
        Save(root_path / kRoot, SerializeCommitOwnerRoot(root));
        return capsule;
    }
};

std::pair<CommitOwnerRetainedProof, Bytes> RecoveryRetainedProof(const Geometry& geometry,
    const LargeChunkCoord& shard, const Bytes& record) {
    const auto header = SerializeChunkIndexHeader({kRecoveryEpoch, geometry.dims(), shard});
    const std::array entries{IndexInventoryEntry{.coord = shard, .committed_bytes = header.size() + record.size()}};
    auto inventory = RecoveryIndexInventory({.table_id = kRecoveryEpoch, .dims = geometry.dims()}, entries);
    CommitOwnerRetainedProof proof;
    proof.inventory_bytes = inventory.size();
    proof.inventory_sha256 = crypto::Sha256Of(inventory);
    proof.record_offset = header.size();
    std::copy_n(inventory.begin(), 60U, proof.inventory_header.begin());
    std::copy_n(inventory.begin() + 60, 48U + 8U * geometry.dims(), proof.inventory_entry.begin());
    std::copy(header.begin(), header.end(), proof.log_header.begin());
    std::copy(record.begin(), record.end(), proof.record.begin());
    return {proof, std::move(inventory)};
}

void RecoveryCheckpointCoverage() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const RecoveryObservationFixture files(f.root, PrepareRecoveryFixture(f.root, owner), io);
    const auto table = f.root / "tables" / "alpha";
    const EmptyAnchorFiles native(table);
    const auto& geometry = native.geometry;
    const auto& image_path = native.native.image_path;
    const auto& deletion = native.deletion;
    const CommitOwnerCoverageKey key{kRecoveryEpoch, geometry.dims(), deletion.coord};
    const auto encoded_key = EncodeCommitOwnerCoverageKey(key);
    const auto verify = [&] { return owner.VerifyRecoveryCoverage("alpha", key); };
    auto root = files.selected;
    CommitOwnerCoverageValue coverage;
    coverage.scope = kScope;
    coverage.generation = root.generation;
    coverage.key = key;
    coverage.covered = files.Set(io, CommitOwnerTreeKind::kMembers, {});
    const auto select = [&] {
        const auto ref = files.SaveObject(CommitOwnerObjectKind::kCoverageValue, SerializeCommitOwnerCoverage(coverage));
        root.coverage_tree = io.StagePage(files.LeafPage(CommitOwnerTreeKind::kCoverage, encoded_key, ref)).reference;
        Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
        return ref;
    };

    Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
    assert(!verify());
    const CommitGroupCoordinator reader(f.root, kScope);
    RejectWith("requires the exclusive writer", [&] { (void)reader.VerifyRecoveryCoverage("alpha", key); });
    const auto unwritten_leaf = select();
    RejectWith("missing rollback coordinate inventory", [&] { (void)verify(); });
    Save(native.inventory_path, native.Inventory());
    assert(verify() == coverage);
    const CommitOwnerCoverageKey other{kRecoveryEpoch, geometry.dims(), kRecoveryCoords[1U]};
    assert(!owner.VerifyRecoveryCoverage("alpha", other));
    auto substituted = coverage;
    --substituted.generation;
    Save(files.ObjectPath(unwritten_leaf.sha256), SerializeCommitOwnerCoverage(substituted));
    RejectWith("object raw digest mismatch", [&] { (void)verify(); });
    Save(files.ObjectPath(unwritten_leaf.sha256), SerializeCommitOwnerCoverage(coverage));

    std::filesystem::create_directories(image_path.parent_path());
    Save(native.log_path, native.log);
    assert(verify() == coverage);  // The unlisted log supplies no boundary.
    Save(native.inventory_path, native.Inventory(native.log.size()));
    RejectWith("never-written coverage conflicts", [&] { (void)verify(); });
    const auto record = SerializeChunkIndexRecord(deletion, geometry, native.large);
    const auto retained = RecoveryRetainedProof(geometry, native.large, record).first;
    const auto image_at = [&](std::uint64_t revision, std::uint64_t time, bool populated) {
        return SerializeChunkImage(geometry, deletion.coord, Bytes(geometry.ChunkPayloadBytes(), populated ? 7U : 0U),
            populated ? FullPresenceBitmap(geometry) : Bytes(ChunkPresenceBitmapBytes(geometry)),
            CheckpointCompression::kNone, revision, time, kRecoveryEpoch);
    };
    const auto newer = image_at(3U, 30U, true);
    Save(image_path, newer);
    coverage.state = CommitOwnerCoverageState::kImage;
    coverage.identity = {3U, 30U, 1U};
    coverage.image = CommitOwnerNativeRef{CommitOwnerNativeKind::kImage, newer.size(), crypto::Sha256Of(newer)};
    (void)select();
    assert(verify() == coverage);  // The older retained boundary loses to the image.
    const auto older = image_at(1U, 10U, true);
    Save(image_path, older);
    RejectWith("coverage image digest differs", [&] { (void)verify(); });
    coverage.identity = {1U, 10U, 1U};
    coverage.image = CommitOwnerNativeRef{CommitOwnerNativeKind::kImage, older.size(), crypto::Sha256Of(older)};
    (void)select();
    RejectWith("coverage image is superseded", [&] { (void)verify(); });

    coverage.state = CommitOwnerCoverageState::kRetainedEmpty;
    coverage.identity = {deletion.revision, deletion.commit_time_ms, deletion.schema_version};
    coverage.image.reset();
    coverage.retained = retained;
    (void)select();
    assert(verify() == coverage && LoadFile(image_path) == older);  // Collection may leave an older image.
    const auto empty = image_at(deletion.revision, deletion.commit_time_ms, false);
    Save(image_path, empty);
    assert(verify() == coverage && LoadFile(image_path) == empty);
    Save(image_path, image_at(deletion.revision, deletion.commit_time_ms, true));
    RejectWith("populated equal-version image", [&] { (void)verify(); });
    Save(image_path, image_at(deletion.revision, deletion.commit_time_ms + 1U, false));
    RejectWith("equal-version producing time", [&] { (void)verify(); });
    Save(image_path, newer);
    RejectWith("newer canonical image", [&] { (void)verify(); });
    std::filesystem::remove(image_path);
    assert(verify() == coverage);
    Save(native.inventory_path, native.Inventory());
    RejectWith("differs from its owned deletion", [&] { (void)verify(); });

    auto forget = deletion;
    forget.kind = ChunkIndexKind::kForget;
    Append(native.log_path, SerializeChunkIndexRecord(forget, geometry, native.large));
    const auto log_size = std::filesystem::file_size(native.log_path);
    const auto floor = native.Inventory(log_size, deletion.revision);
    coverage.state = CommitOwnerCoverageState::kForgottenEmpty;
    coverage.identity = {};
    coverage.floor = CommitOwnerFloorProof{floor.size(), crypto::Sha256Of(floor), {}};
    std::copy_n(floor.begin(), coverage.floor->inventory_header.size(), coverage.floor->inventory_header.begin());
    (void)select();
    Save(native.inventory_path, floor);
    assert(verify() == coverage);
    Save(image_path, empty);
    assert(verify() == coverage && LoadFile(image_path) == empty);
    std::filesystem::remove(image_path);
    Save(native.inventory_path, native.Inventory(log_size, deletion.revision + 1U));
    RejectWith("differs at the certified deletion floor generation", [&] { (void)verify(); });
    Save(native.inventory_path, native.Inventory(log_size, deletion.revision - 1U));
    RejectWith("forget record exceeds the retained deletion floor", [&] { (void)verify(); });
    Save(native.inventory_path, native.Inventory(0U, deletion.revision));
    RejectWith("inventory generation regressed", [&] { (void)verify(); });
    IndexInventoryHeader successor{.table_id = kRecoveryEpoch, .dims = geometry.dims(), .generation = 3U};
    Save(native.inventory_path, RecoveryIndexInventory(successor));
    RejectWith("deletion floor or inventory generation regressed", [&] { (void)verify(); });
    successor.retained_deletion_floor = deletion.revision;
    const auto compacted = RecoveryIndexInventory(successor);
    Save(native.inventory_path, compacted);
    std::filesystem::remove(native.log_path);
    assert(verify() == coverage && LoadFile(native.inventory_path) == compacted && !std::filesystem::exists(image_path));
    auto pending = successor;
    pending.compaction_pending = true;
    pending.compaction_through = deletion.revision;
    const auto pending_inventory = RecoveryIndexInventory(pending);
    Save(native.inventory_path, pending_inventory);
    RejectWith("pending coordinate compaction", [&] { (void)verify(); });
    assert(LoadFile(native.inventory_path) == pending_inventory);
    Save(native.inventory_path, compacted);
    Save(image_path, older);
    RejectWith("without a committed forget boundary", [&] { (void)verify(); });
    f.Sentinel();
}

void RecoveryCheckpointOwners() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const RecoveryObservationFixture files(f.root, PrepareRecoveryFixture(f.root, owner), io);
    const auto table = f.root / "tables" / "alpha";
    const auto manifest = RecoveryTable();
    const Geometry geometry(manifest.geometry, manifest.schema);
    const CommitOwnerCoverageKey key{kRecoveryEpoch, geometry.dims(), kRecoveryCoords[0U]};
    const auto path = ChunkDataPath(table, geometry, key.coord);
    Save(table / "chunkdb.index", RecoveryIndexInventory({.table_id = kRecoveryEpoch, .dims = geometry.dims()}));
    std::filesystem::create_directories(path.parent_path());

    const RecoveryRecords records(f.root);
    const auto decision = ParseCommitGroupDecision(records.decision, kScope.directory_id);
    const auto digest = crypto::Sha256Of(records.decision);
    auto root = files.selected;
    const auto context = root.reference_context;
    const auto journal_path = Leaf(f.root, context);
    Save(journal_path, SerializeCommitJournalHeader(context));
    Append(journal_path, records.decision);
    const CommitJournalCut cut{kCommitJournalHeaderBytes + records.decision.size(), decision.id, CommitRecordKind::kDecision,
        crypto::Sha256Of(LoadFile(journal_path))};
    root.reference_replay = cut;
    root.journal_inventory = io.StageJournalInventory({context, 2U, cut}).reference;

    auto group = files.group;
    const CommitOwnerJournalRecord journal_source{context, CommitRecordKind::kDecision, kCommitJournalHeaderBytes,
        records.decision.size(), digest};
    group.source = journal_source;
    group.decision_sha256 = digest;
    group.observations = files.Set(io, CommitOwnerTreeKind::kObservations, {});
    auto members = files.members;
    for (auto& member : members) {
        member.decision_sha256 = digest;
        member.kind = CommitGroupMemberKind::kChanged;
    }
    const auto save_member = [&](const CommitOwnerMemberValue& member) {
        return files.SaveObject(CommitOwnerObjectKind::kMemberValue, SerializeCommitOwnerMember(member));
    };
    const auto select_group_members = [&] {
        const std::array refs{save_member(members[0]), save_member(members[1])};
        group.members = files.Set(io, CommitOwnerTreeKind::kMembers, refs);
    };
    select_group_members();

    CommitOwnerCoverageValue coverage;
    coverage.scope = kScope;
    coverage.generation = root.generation;
    coverage.key = key;
    coverage.state = CommitOwnerCoverageState::kImage;
    const auto save_image = [&](std::uint64_t revision) {
        coverage.identity = {revision, 34U, 1U};
        const auto bytes = SerializeChunkImage(geometry, key.coord, Bytes(geometry.ChunkPayloadBytes(), 7U),
            FullPresenceBitmap(geometry), CheckpointCompression::kNone, revision, 34U, kRecoveryEpoch);
        Save(path, bytes);
        coverage.image = CommitOwnerNativeRef{CommitOwnerNativeKind::kImage, bytes.size(), crypto::Sha256Of(bytes)};
    };
    save_image(12U);
    const auto member_key = EncodeCommitOwnerMemberKey({decision.id, 0U});
    const auto cover_member = [&](const CommitOwnerMemberValue& member) {
        coverage.covered = files.SetOne(io, files.LeafPage(CommitOwnerTreeKind::kMembers, member_key, save_member(member)));
    };
    cover_member(members[0]);
    coverage.producer = members[0];
    const auto save_coverage = [&] {
        const auto ref = files.SaveObject(CommitOwnerObjectKind::kCoverageValue, SerializeCommitOwnerCoverage(coverage));
        root.coverage_tree = io.StagePage(files.LeafPage(CommitOwnerTreeKind::kCoverage, EncodeCommitOwnerCoverageKey(key), ref)).reference;
        return ref;
    };
    const auto edge_leaf = [&](const CommitOwnerEdgeSource& source) {
        const CommitOwnerEdge edge{kScope, root.generation, decision.id, digest, source};
        const auto ref = files.SaveObject(CommitOwnerObjectKind::kOwnerEdge, SerializeCommitOwnerEdge(edge));
        return files.LeafPage(CommitOwnerTreeKind::kOwnerEdges, EncodeCommitOwnerEdgeKey(source), ref);
    };
    const auto publish_root = [&] { Save(f.root / kRoot, SerializeCommitOwnerRoot(root)); };
    const auto publish_group = [&] {
        root.group_tree = files.GroupPage(io, group);
        publish_root();
    };
    const auto ref = save_coverage();
    const auto covered = edge_leaf(CommitOwnerCoveredEdge{key, ref, 0U});
    const auto producer = edge_leaf(CommitOwnerProducerEdge{key, ref, 0U});
    const auto both = files.SetTwo(io, producer, covered);
    const auto verify = [&] { return owner.VerifyRecoveryCoverage("alpha", key); };
    root.group_tree = files.empty.group_tree;
    publish_root();
    RejectWith("coverage member has no matching selected group", [&] { (void)verify(); });
    group.owners = files.SetOne(io, covered);
    publish_group();
    RejectWith("missing its selected owner edge", [&] { (void)verify(); });
    group.owners = both;
    publish_group();
    assert(verify() == coverage);
    owner.VerifyRecoveryCoverageOwnership();

    auto bad = coverage.covered;
    bad.sha256[0] ^= 1U;
    coverage.covered = bad;
    const auto bad_ref = save_coverage();
    group.owners = files.SetTwo(io, edge_leaf(CommitOwnerProducerEdge{key, bad_ref, 0U}),
        edge_leaf(CommitOwnerCoveredEdge{key, bad_ref, 0U}));
    publish_group();
    RejectWith("set digest or count differs", [&] { (void)verify(); });
    cover_member(members[0]);
    (void)save_coverage();
    group.owners = both;
    publish_group();

    auto wrong_source = journal_source;
    ++wrong_source.offset;
    group.source = wrong_source;
    publish_group();
    RejectWith("differs from the certified journal decision", [&] { (void)verify(); });
    group.source = journal_source;
    root.reference_replay = files.empty.reference_replay;
    publish_group();
    RejectWith("past the selected reference replay cut", [&] { (void)verify(); });
    root.reference_replay = cut;

    coverage.producer.reset();
    save_image(11U);
    const auto older = save_coverage();
    group.owners = files.SetOne(io, edge_leaf(CommitOwnerCoveredEdge{key, older, 0U}));
    publish_group();
    RejectWith("covered member is newer than the checkpoint", [&] { (void)verify(); });
    RejectWith("covered member is newer than the checkpoint", [&] { owner.VerifyRecoveryCoverageOwnership(); });

    save_image(13U);
    const auto historical = save_coverage();
    publish_group();
    RejectWith("covered source incarnation", [&] { (void)verify(); });
    group.owners = files.SetOne(io, edge_leaf(CommitOwnerCoveredEdge{key, historical, 0U}));
    publish_group();
    assert(verify() == coverage);  // Preserve the explicitly covered old identity.
    owner.VerifyRecoveryCoverageOwnership();

    auto wrong = members[0];
    ++wrong.commit_time_ms;
    cover_member(wrong);
    const auto wrong_ref = save_coverage();
    group.owners = files.SetOne(io, edge_leaf(CommitOwnerCoveredEdge{key, wrong_ref, 0U}));
    publish_group();
    RejectWith("differs from the selected group member", [&] { (void)verify(); });
    members[0] = wrong;
    select_group_members();
    publish_group();
    RejectWith("covered member producing binding", [&] { (void)verify(); });
    --members[0].commit_time_ms;
    select_group_members();
    cover_member(members[0]);
    (void)save_coverage();
    group.owners = files.SetOne(io, edge_leaf(CommitOwnerCoveredEdge{key, historical, 0U}));

    const auto seal = SerializeCommitGroupSeal({decision, digest});
    const CommitOwnerSealSource sealed{seal.size(), crypto::Sha256Of(seal)};
    Save(files.ObjectPath(sealed.sha256), seal);
    group.source = sealed;
    group.durability = CommitOwnerDurabilityProof::kCompleteCoverage;
    ++root.reference_context.generation;
    (void)io.CreateJournal(root.reference_context);
    const auto header = SerializeCommitJournalHeader(root.reference_context);
    root.reference_replay = {header.size(), {}, CommitRecordKind::kNone, crypto::Sha256Of(header)};
    root.journal_inventory = io.StageJournalInventory({root.reference_context, 3U, root.reference_replay}).reference;
    root.id_inventory = io.StageIdInventory({root.reference_context, 2U, root.reference_replay, {}}).reference;
    std::filesystem::remove(journal_path);
    publish_group();
    assert(verify() == coverage);
    const auto verify_all = [&] { owner.VerifyRecoveryCheckpointCoverage(); };
    RejectWith("complete checkpoint coverage is missing a member proof", verify_all);

    // A newer native image in the peer coordinate does not prove membership.
    const auto peer_key = members[1].coverage;
    const auto peer_path = ChunkDataPath(table, geometry, peer_key.coord);
    const auto peer_image = [&](std::uint64_t revision, std::uint8_t value) {
        return SerializeChunkImage(geometry, peer_key.coord, Bytes(geometry.ChunkPayloadBytes(), value),
            FullPresenceBitmap(geometry), CheckpointCompression::kNone, revision, 34U, kRecoveryEpoch);
    };
    auto peer = coverage;
    peer.key = peer_key;
    peer.covered = files.Set(io, CommitOwnerTreeKind::kMembers, {});
    const auto first_leaf = files.LeafPage(CommitOwnerTreeKind::kCoverage, EncodeCommitOwnerCoverageKey(key), historical);
    const auto select_peer = [&](const Bytes& bytes, std::uint64_t revision) {
        std::filesystem::create_directories(peer_path.parent_path());
        Save(peer_path, bytes);
        peer.identity.revision = revision;
        peer.image = CommitOwnerNativeRef{CommitOwnerNativeKind::kImage, bytes.size(), crypto::Sha256Of(bytes)};
        const auto peer_ref = files.SaveObject(CommitOwnerObjectKind::kCoverageValue, SerializeCommitOwnerCoverage(peer));
        root.coverage_tree = files.SetTwo(io, first_leaf,
            files.LeafPage(CommitOwnerTreeKind::kCoverage, EncodeCommitOwnerCoverageKey(peer_key), peer_ref)).root;
        return peer_ref;
    };
    (void)select_peer(peer_image(14U, 8U), 14U);
    publish_group();
    RejectWith("complete checkpoint coverage is missing a member proof", verify_all);

    // An exact current producer can supply this member's checkpoint proof.
    peer.producer = members[1];
    const auto peer_bytes = peer_image(12U, 8U);
    const auto peer_ref = select_peer(peer_bytes, 12U);
    const auto complete_edges = files.SetTwo(io, edge_leaf(CommitOwnerProducerEdge{peer_key, peer_ref, 1U}),
        edge_leaf(CommitOwnerCoveredEdge{key, historical, 0U}));
    group.owners = complete_edges;
    publish_group();
    verify_all();
    const auto selected_root = LoadFile(f.root / kRoot);
    const auto first_bytes = LoadFile(path);
    const auto next_journal = Leaf(f.root, root.reference_context);
    const auto selected_journal = LoadFile(next_journal);
    const auto substituted = peer_image(12U, 9U);
    assert(substituted.size() == peer_bytes.size());
    Save(peer_path, substituted);
    assert(verify() == coverage);
    RejectWith("coverage image digest differs", verify_all);
    assert(LoadFile(peer_path) == substituted && LoadFile(path) == first_bytes);
    assert(LoadFile(f.root / kRoot) == selected_root && LoadFile(next_journal) == selected_journal);
    Save(peer_path, peer_bytes);
    verify_all();

    // The original decision's table label is historical.
    std::filesystem::rename(table, table.parent_path() / "renamed_alpha");
    verify_all();
    auto conflicting = decision;
    ++conflicting.created_ms;
    Append(next_journal, SerializeCommitGroupDecision(conflicting));
    RejectWith("selected seal conflicts with a live journal decision", verify_all);
    assert(LoadFile(files.ObjectPath(sealed.sha256)) == seal);
    f.Sentinel();
}

void RecoveryDirectoryCoverageOwnership() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const RecoveryObservationFixture files(f.root, PrepareRecoveryFixture(f.root, owner), io);
    const auto verify = [&] { owner.VerifyRecoveryCoverageOwnership(); };
    RejectWith("requires an ACTIVE owner", verify);
    const CommitGroupCoordinator reader(f.root, kScope);
    RejectWith("requires the exclusive writer", [&] { reader.VerifyRecoveryCoverageOwnership(); });
    Save(f.root / kRoot, SerializeCommitOwnerRoot(files.empty));
    verify();

    auto root = files.selected;
    auto group = files.group;
    const auto save_coverage = [&](const CommitOwnerCoverageValue& coverage) {
        const auto raw = SerializeCommitOwnerCoverage(coverage);
        const auto ref = files.SaveObject(CommitOwnerObjectKind::kCoverageValue, raw);
        return files.LeafPage(CommitOwnerTreeKind::kCoverage, EncodeCommitOwnerCoverageKey(coverage.key), ref);
    };
    const auto coverage_for = [&](std::size_t ordinal) {
        const auto& member = files.members[ordinal];
        CommitOwnerCoverageValue value;
        value.scope = kScope;
        value.generation = root.generation;
        value.key = member.coverage;
        value.state = CommitOwnerCoverageState::kImage;
        value.identity = {member.revision, member.commit_time_ms, member.schema_version};
        value.image = CommitOwnerNativeRef{CommitOwnerNativeKind::kImage, 1024U, {9U}};
        const auto key = EncodeCommitOwnerMemberKey({member.group_id, member.ordinal});
        auto copy = member;
        --copy.generation;
        const auto ref = files.SaveObject(CommitOwnerObjectKind::kMemberValue, SerializeCommitOwnerMember(copy));
        value.covered = files.SetOne(io, files.LeafPage(CommitOwnerTreeKind::kMembers, key, ref));
        return value;
    };
    const auto first = coverage_for(0U);
    auto second = coverage_for(1U);
    const auto first_page = save_coverage(first);
    const auto second_page = save_coverage(second);
    const auto both_coverage = files.SetTwo(io, first_page, second_page).root;
    const auto publish = [&] {
        root.group_tree = files.GroupPage(io, group);
        Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
    };
    const auto edge_page = [&](const CommitOwnerCoverageValue& coverage, const CommitOwnerObjectRef& ref, std::uint64_t ordinal) {
        const CommitOwnerEdge edge{kScope, root.generation, group.group_id, group.decision_sha256,
            CommitOwnerCoveredEdge{coverage.key, ref, ordinal}};
        const auto raw = SerializeCommitOwnerEdge(edge);
        return files.LeafPage(CommitOwnerTreeKind::kOwnerEdges, EncodeCommitOwnerEdgeKey(edge.source),
            files.SaveObject(CommitOwnerObjectKind::kOwnerEdge, raw));
    };
    const auto first_edge = edge_page(first, *first_page.value, 0U);
    const auto second_edge = edge_page(second, *second_page.value, 1U);
    const auto both_edges = files.SetTwo(io, first_edge, second_edge);
    root.coverage_tree = both_coverage;
    group.owners = both_edges;
    publish();
    verify();

    group.owners = files.SetOne(io, first_edge);
    publish();
    RejectWith("coverage source has no selected owner edge", verify);
    group.owners = both_edges;

    root.coverage_tree = io.StagePage(first_page).reference;
    publish();
    RejectWith("selected coverage owner edge has no source membership", verify);

    // A selected coverage leaf alone does not authorize a reverse edge.
    second.covered = files.Set(io, CommitOwnerTreeKind::kMembers, {});
    const auto uncovered = save_coverage(second);
    root.coverage_tree = files.SetTwo(io, first_page, uncovered).root;
    group.owners = files.SetTwo(io, first_edge, edge_page(second, *uncovered.value, 1U));
    publish();
    RejectWith("selected coverage owner edge has no source membership", verify);

    second = coverage_for(1U);
    second.image->sha256[0] ^= 1U;
    root.coverage_tree = files.SetTwo(io, first_page, save_coverage(second)).root;
    group.owners = both_edges;
    publish();
    RejectWith("selected coverage owner edge names a different coverage source", verify);

    root.coverage_tree = both_coverage;
    auto wrong = files.members[1];
    ++wrong.commit_time_ms;
    const std::array refs{files.member_refs[0],
        files.SaveObject(CommitOwnerObjectKind::kMemberValue, SerializeCommitOwnerMember(wrong))};
    group.members = files.Set(io, CommitOwnerTreeKind::kMembers, refs);
    publish();
    RejectWith("coverage source differs from the selected group member", verify);
    group.members = files.group.members;
    publish();
    const auto selected = LoadFile(f.root / kRoot);
    verify();
    assert(LoadFile(f.root / kRoot) == selected);

    const auto verify_all = [&] { owner.VerifyRecoveryCheckpointCoverage(); };
    RejectWith("requires the exclusive writer", [&] { reader.VerifyRecoveryCheckpointCoverage(); });
    const auto table = f.root / "tables" / "alpha";
    const auto manifest = RecoveryTable();
    const Geometry geometry(manifest.geometry, manifest.schema);
    Save(table / "chunkdb.index", RecoveryIndexInventory({.table_id = kRecoveryEpoch, .dims = geometry.dims()}));
    const auto native_leaf = [&](std::size_t ordinal) {
        auto value = coverage_for(ordinal);
        const auto path = ChunkDataPath(table, geometry, value.key.coord);
        std::filesystem::create_directories(path.parent_path());
        const auto bytes = SerializeChunkImage(geometry, value.key.coord, Bytes(geometry.ChunkPayloadBytes(), 7U),
            FullPresenceBitmap(geometry), CheckpointCompression::kNone, value.identity.revision,
            value.identity.commit_time_ms, kRecoveryEpoch);
        Save(path, bytes);
        value.image = CommitOwnerNativeRef{CommitOwnerNativeKind::kImage, bytes.size(), crypto::Sha256Of(bytes)};
        auto page = save_coverage(value);
        auto edge = edge_page(value, *page.value, ordinal);
        return std::pair{std::move(page), std::move(edge)};
    };
    const auto [native_first, edge_first] = native_leaf(0U);
    const auto [native_second, edge_second] = native_leaf(1U);
    root.coverage_tree = files.SetTwo(io, native_first, native_second).root;
    group.durability = CommitOwnerDurabilityProof::kCompleteCoverage;
    group.owners = files.SetTwo(io, edge_first, edge_second);
    publish();
    verify_all();

    auto wrong_capsule = files.capsules[1];
    ++wrong_capsule.member.commit_time_ms;
    const std::array capsules{files.capsule_refs[0],
        files.SaveObject(CommitOwnerObjectKind::kObservation, SerializeCommitOwnerObservation(wrong_capsule))};
    group.observations = files.Set(io, CommitOwnerTreeKind::kObservations, capsules);
    publish();
    RejectWith("covered member producing binding", verify_all);
    group.observations = files.group.observations;

    const auto journal_path = Leaf(f.root, root.reference_context);
    const auto prefix = LoadFile(journal_path);
    const auto& decision_record = std::get<CommitOwnerJournalRecord>(group.source);
    const auto receipt = Receipt(group.group_id, std::span(prefix).subspan(
        static_cast<std::size_t>(decision_record.offset), static_cast<std::size_t>(decision_record.bytes)));
    Append(journal_path, receipt);
    const auto journal = LoadFile(journal_path);
    root.journal_inventory = io.StageJournalInventory({root.reference_context, 3U,
        {journal.size(), group.group_id, CommitRecordKind::kReceipt, crypto::Sha256Of(journal)}}).reference;
    group.durability = CommitOwnerDurabilityProof::kReceipt;
    group.receipt = CommitOwnerJournalRecord{root.reference_context, CommitRecordKind::kReceipt,
        prefix.size(), receipt.size(), crypto::Sha256Of(receipt)};
    publish();
    verify_all();
    group.receipt->sha256[0] ^= 1U;
    publish();
    RejectWith("coverage receipt differs from the certified journal receipt", verify_all);
    group.receipt.reset();

    const CommitOwnerEdge transition{kScope, root.generation, group.group_id, group.decision_sha256,
        CommitOwnerTransitionEdge{{CommitOwnerObjectKind::kReplacementPlan, 68U, {9U}}, 1U, 0U}};
    const auto transition_page = files.LeafPage(CommitOwnerTreeKind::kOwnerEdges, EncodeCommitOwnerEdgeKey(transition.source),
        files.SaveObject(CommitOwnerObjectKind::kOwnerEdge, SerializeCommitOwnerEdge(transition)));
    // Use just one covered member so the fixture can build a two-leaf owner set.
    root.coverage_tree = io.StagePage(native_first).reference;
    group.durability = files.group.durability;
    group.owners = files.SetTwo(io, edge_first, transition_page);
    publish();
    verify();
    RejectWith("selected transition owner has no matching native participant", verify_all);
    f.Sentinel();
}

std::map<Path, std::optional<Bytes>> RecoveryArtifactSnapshot(const Path& root) {
    std::map<Path, std::optional<Bytes>> contents;
    const auto lock = root / kProcessLockDirName;
    for (auto it = std::filesystem::recursive_directory_iterator(root);
        it != std::filesystem::recursive_directory_iterator{}; ++it) {
        if (it->path() == lock) {
            // The independent writer heartbeat can create or replace entries here.
            it.disable_recursion_pending();
            continue;
        }
        std::optional<Bytes> bytes;
        if (it->is_regular_file()) bytes = LoadFile(it->path());
        contents.emplace(it->path(), std::move(bytes));
    }
    return contents;
}

void RecoveryWholeGroupClassification() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    auto root = PrepareRecoveryFixture(f.root, owner);
    const auto manifest = RecoveryTable();
    const Geometry geometry(manifest.geometry, manifest.schema);
    const auto table = f.root / "tables" / "alpha";
    Save(table / "chunkdb.index", RecoveryIndexInventory({.table_id = kRecoveryEpoch}));
    const auto journal_path = Leaf(f.root, root.reference_context);
    Save(f.root / kRoot, SerializeCommitOwnerRoot(root));

    std::array<Bytes, 5U> wals;
    std::array<Path, 5U> paths;
    for (std::size_t i = 0U; i < wals.size(); ++i) {
        const ChunkCoord coord{static_cast<std::int64_t>(i), 0};
        wals[i] = BuildWalHeader(coord, kRecoveryEpoch, manifest.features);
        paths[i] = ChunkWalPath(table, geometry, coord);
        std::filesystem::create_directories(paths[i].parent_path());
    }
    const auto append_group = [&](const CommitGroupId& id, std::uint64_t revision, std::initializer_list<std::size_t> chunks,
        std::optional<std::size_t> certified_chunk = {}) {
        CommitGroupDecision decision;
        decision.directory_id = kScope.directory_id;
        decision.id = id;
        decision.versions.push_back({kRecoveryEpoch, revision, "alpha"});
        for (const auto i : chunks) {
            auto& wal = wals[i];
            CommitGroupMember member;
            member.table_epoch = kRecoveryEpoch;
            member.coord = {static_cast<std::int64_t>(i), 0};
            member.revision = revision;
            member.commit_time_ms = 34U;
            member.schema_version = 1U;
            member.frame_offset = wal.size();
            if (certified_chunk == i) {
                member.wal_before_bytes = member.frame_offset;
                member.certified_prefix = {member.frame_offset, crypto::Sha256Of(wal)};
            } else if (member.frame_offset > ChunkWalHeaderBytes(geometry.dims())) {
                member.wal_before_bytes = member.frame_offset;
            }
            AppendRecoveryFrame(wal, {id, chunks.size(), decision.members.size()}, 7U, revision);
            member.frame_bytes = wal.size() - member.frame_offset;
            member.frame_sha256 = crypto::Sha256Of(std::span(wal).subspan(static_cast<std::size_t>(member.frame_offset)));
            decision.members.push_back(member);
        }
        Append(journal_path, SerializeCommitGroupDecision(decision));
        return decision;
    };
    const auto first = append_group({4U}, 12U, {0U, 1U});
    // The earlier member of WAL 2 supplies a certificate even though its
    // group ID sorts after the group at the end of that WAL.
    const auto second = append_group({6U}, 13U, {1U, 2U}, 2U);
    const auto third = append_group({5U}, 14U, {2U, 3U});
    const auto independent = append_group({7U}, 15U, {4U});
    for (std::size_t i = 0U; i < wals.size(); ++i) Save(paths[i], wals[i]);
    auto journal = LoadFile(journal_path);
    std::map<CommitGroupId, CommitGroupRecoveryOutcome> outcomes;
    std::vector<CommitGroupRecoveryCut> cuts;
    std::vector<CommitGroupId> replay;
    const auto admit = [&] {
        outcomes.clear(); cuts.clear(); replay.clear();
        const auto result = owner.AdmitRecoveryPlan({
            .group = [&](const auto& value) { outcomes.emplace(value.id, value.outcome); },
            .member = [&](const auto& member) { if (member.replay) replay.push_back(member.group); },
            .undecided_frame = [](const auto&) {},
            .wal = [](const auto&) {},
            .cut = [&](const auto& cut) { cuts.push_back(cut); },
        });
        owner.ValidateRecoveryInputs(result);
    };
    admit();
    assert(cuts.empty() && replay.size() == 7U && outcomes.at(first.id) == CommitGroupRecoveryOutcome::kComplete);
    Save(paths[0], std::span(wals[0]).first(wals[0].size() - 1U));
    const auto before = RecoveryArtifactSnapshot(f.root);
    admit();
    assert(outcomes.at(first.id) == CommitGroupRecoveryOutcome::kIncomplete);
    assert(outcomes.at(second.id) == CommitGroupRecoveryOutcome::kIncomplete);
    assert(outcomes.at(third.id) == CommitGroupRecoveryOutcome::kIncomplete);
    assert(outcomes.at(independent.id) == CommitGroupRecoveryOutcome::kComplete);
    assert(replay == std::vector<CommitGroupId>{independent.id} && cuts.size() == 4U);
    // WAL 0 loses only the torn tail. Each dependent cut removes a complete frame.
    constexpr std::array<std::uint64_t, 4U> first_removed{0U, 12U, 13U, 14U};
    for (std::size_t i = 0U; i < cuts.size(); ++i) {
        assert(cuts[i].coordinate.coord.x == static_cast<std::int64_t>(i));
        assert(cuts[i].keep_bytes == ChunkWalHeaderBytes(geometry.dims()));
        assert(cuts[i].first_removed_revision == first_removed[i]);
    }
    assert(RecoveryArtifactSnapshot(f.root) == before);

    auto certified = journal;
    const auto first_bytes = SerializeCommitGroupDecision(first);
    const auto receipt = Receipt(first.id, first_bytes);
    certified.insert(certified.end(), receipt.begin(), receipt.end());
    Save(journal_path, certified);
    root.journal_inventory = io.StageJournalInventory({root.reference_context, 2U,
        {certified.size(), first.id, CommitRecordKind::kReceipt, crypto::Sha256Of(certified)}}).reference;
    Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
    const auto conflicting = RecoveryArtifactSnapshot(f.root);
    RejectWith("conflicting whole-group recovery outcome", admit);
    assert(outcomes.empty() && cuts.empty() && replay.empty());
    assert(RecoveryArtifactSnapshot(f.root) == conflicting);

    auto second_with_prefix = second;
    auto& member = second_with_prefix.members.front();
    member.certified_prefix = {member.frame_offset,
        crypto::Sha256Of(std::span(wals[1]).first(static_cast<std::size_t>(member.frame_offset)))};
    journal.resize(kCommitJournalHeaderBytes + first_bytes.size());
    Save(journal_path, journal);
    for (const auto* decision : std::array<const CommitGroupDecision*, 3U>{&second_with_prefix, &third, &independent})
        Append(journal_path, SerializeCommitGroupDecision(*decision));
    root.journal_inventory = io.StageJournalInventory({root.reference_context, 3U, root.reference_replay}).reference;
    Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
    const auto protected_cut = RecoveryArtifactSnapshot(f.root);
    RejectWith("dependent rollback cut crosses a certified WAL prefix", admit);
    assert(outcomes.empty() && cuts.empty() && replay.empty());
    assert(RecoveryArtifactSnapshot(f.root) == protected_cut);
}

void RecoveryPlanDecisionAndObservationSources() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const RecoveryObservationFixture files(f.root, PrepareRecoveryFixture(f.root, owner), io);
    auto root = files.empty;
    root.generation = files.selected.generation;
    const auto journal_path = Leaf(f.root, root.reference_context);
    const auto header = SerializeCommitJournalHeader(root.reference_context);
    const auto certify_journal = [&](const Bytes& bytes, const CommitGroupId& id) {
        const CommitJournalCut cut{bytes.size(), id, CommitRecordKind::kDecision, crypto::Sha256Of(bytes)};
        root.journal_inventory = io.StageJournalInventory({root.reference_context, 2U, cut}).reference;
        return cut;
    };
    const auto publish = [&] { Save(f.root / kRoot, SerializeCommitOwnerRoot(root)); };
    const auto plan = [&] {
        MembershipFacts facts;
        std::vector<CommitGroupRecoveryCut> cuts;
        const auto inputs = owner.AdmitRecoveryPlan({
            .group = [&](const auto& group) { facts.groups.push_back(group); },
            .member = [&](const auto& member) { facts.members.push_back(member); },
            .undecided_frame = [](const auto&) { assert(false); },
            .wal = [](const auto&) {},
            .cut = [&](const auto& cut) { cuts.push_back(cut); },
        });
        owner.ValidateRecoveryInputs(inputs);
        return std::pair{facts, cuts};
    };
    const auto reject = [&](std::string_view reason) {
        const auto before = RecoveryArtifactSnapshot(f.root);
        RejectWith(reason, [&] { (void)plan(); });
        assert(RecoveryArtifactSnapshot(f.root) == before);
    };

    CommitGroupDecision noop;
    noop.directory_id = kScope.directory_id;
    noop.id = {6U};
    noop.durability = CommitGroupDurability::kSynced;
    noop.versions.push_back({kRecoveryEpoch, 12U, "alpha"});
    Save(journal_path, header);
    Append(journal_path, SerializeCommitGroupDecision(noop));
    (void)certify_journal(LoadFile(journal_path), noop.id);
    noop.id = {7U};
    noop.durability = CommitGroupDurability::kRelaxed;
    Append(journal_path, SerializeCommitGroupDecision(noop));
    publish();
    const auto [noops, noop_cuts] = plan();
    assert(noops.groups.size() == 2U && noops.members.empty() && noop_cuts.empty());
    for (const auto& group : noops.groups) assert(group.outcome == CommitGroupRecoveryOutcome::kComplete);
    assert(noops.groups.front().decision_certified && !noops.groups.back().decision_certified);

    const auto manifest = RecoveryTable();
    const auto table = f.root / "tables" / "alpha";
    Save(table / "chunkdb.index", RecoveryIndexInventory({.table_id = kRecoveryEpoch}));
    const RecoveryRecords records(f.root);
    auto decision = ParseCommitGroupDecision(records.decision, kScope.directory_id);
    decision.durability = CommitGroupDurability::kSynced;
    const auto selected_group = [&](const CommitGroupDecision& current) {
        auto group = files.group;
        group.decision_sha256 = crypto::Sha256Of(SerializeCommitGroupDecision(current));
        std::array<CommitOwnerObjectRef, 2U> refs{};
        for (std::size_t i = 0U; i < refs.size(); ++i) {
            const auto& member = current.members[i];
            auto value = files.members[i];
            value.decision_sha256 = group.decision_sha256;
            value.kind = member.kind;
            refs[i] = files.SaveObject(CommitOwnerObjectKind::kMemberValue, SerializeCommitOwnerMember(value));
        }
        group.members = files.Set(io, CommitOwnerTreeKind::kMembers, refs);
        group.observations = files.Set(io, CommitOwnerTreeKind::kObservations, {});
        return group;
    };
    auto sealed_group = selected_group(decision);
    const auto seal = SerializeCommitGroupSeal({decision, sealed_group.decision_sha256});
    const auto seal_digest = crypto::Sha256Of(seal);
    Save(files.ObjectPath(seal_digest), seal);
    sealed_group.source = CommitOwnerSealSource{seal.size(), seal_digest};
    sealed_group.durability = CommitOwnerDurabilityProof::kSyncedDecision;
    Save(journal_path, header);
    root.journal_inventory = files.empty.journal_inventory;
    root.group_tree = files.GroupPage(io, sealed_group);
    records.SaveWal(0U);
    records.SaveWal(1U);
    publish();
    reject("conflicting whole-group recovery outcome");
    std::filesystem::remove(records.paths[1]);
    reject("conflicting whole-group recovery outcome");

    auto& observed = decision.members.back();
    observed.kind = CommitGroupMemberKind::kObserved;
    observed.frame_offset = observed.frame_bytes = 0U;
    observed.frame_sha256 = {};
    const auto observation_wal = [&](std::uint8_t byte, bool corrupt_interior = false) {
        auto bytes = BuildWalHeader(observed.coord, kRecoveryEpoch, manifest.features);
        {
            WalFrameBuilder first(&bytes, 1U);
            const std::uint8_t previous = 4U;
            first.AppendSpan(0U, &previous, 1U);
            (void)first.Finish(observed.revision - 1U, observed.commit_time_ms);
        }
        if (corrupt_interior) bytes.back() ^= 1U;
        WalFrameBuilder frame(&bytes, 1U);
        frame.AppendSpan(0U, &byte, 1U);
        (void)frame.Finish(observed.revision, observed.commit_time_ms);
        return bytes;
    };
    const auto observed_bytes = observation_wal(6U);
    Save(records.paths[1], observed_bytes);
    auto capsule = files.capsules[1];
    capsule.source = CommitOwnerObservationWal{CommitOwnerNeverWrittenBase{},
        {CommitOwnerNativeKind::kWalPrefix, observed_bytes.size(), crypto::Sha256Of(observed_bytes)}};
    auto raw = SerializeCommitGroupDecision(decision);
    capsule.member.decision_sha256 = crypto::Sha256Of(raw);
    Save(journal_path, header);
    Append(journal_path, raw);
    (void)certify_journal(LoadFile(journal_path), decision.id);
    root.group_tree = files.empty.group_tree;
    publish();
    reject("conflicting whole-group recovery outcome");
    auto named = files.ObjectPath(capsule.member.decision_sha256);
    named += "-1.observation";
    auto wrong_capsule = capsule;
    wrong_capsule.member.decision_sha256.front() ^= 1U;
    Save(named, SerializeCommitOwnerObservation(wrong_capsule));
    reject("original observation membership binding");
    Save(named, SerializeCommitOwnerObservation(capsule));
    const auto [synced, synced_cuts] = plan();
    assert(synced.groups.size() == 1U && synced.groups[0].outcome == CommitGroupRecoveryOutcome::kComplete &&
        synced.members[0].replay && synced.members[1].native_observation && synced_cuts.empty());
    Save(records.paths[1], std::span(observed_bytes).first(observed_bytes.size() - 1U));
    reject("conflicting whole-group recovery outcome");
    Save(records.paths[1], observation_wal(5U));
    reject("observation WAL prefix digest differs");

    decision.durability = CommitGroupDurability::kRelaxed;
    raw = SerializeCommitGroupDecision(decision);
    Save(journal_path, header);
    Append(journal_path, raw);
    root.reference_replay = certify_journal(LoadFile(journal_path), decision.id);
    auto selected = selected_group(decision);
    selected.source = CommitOwnerJournalRecord{root.reference_context, CommitRecordKind::kDecision,
        header.size(), raw.size(), selected.decision_sha256};
    capsule.member.decision_sha256 = selected.decision_sha256;
    const auto capsule_ref = files.SaveObject(CommitOwnerObjectKind::kObservation, SerializeCommitOwnerObservation(capsule));
    selected.observations = files.SetOne(io, files.LeafPage(CommitOwnerTreeKind::kObservations,
        EncodeCommitOwnerMemberKey({decision.id, 1U}), capsule_ref));
    root.group_tree = files.GroupPage(io, selected);
    publish();
    Save(records.paths[1], observation_wal(6U, true));
    reject("frame_crc_mismatch");
    Save(records.paths[1], std::span(observed_bytes).first(observed_bytes.size() - 1U));
    const auto before = RecoveryArtifactSnapshot(f.root);
    const auto [relaxed, relaxed_cuts] = plan();
    assert(relaxed.groups.size() == 1U && relaxed.groups[0].outcome == CommitGroupRecoveryOutcome::kIncomplete &&
        !relaxed.members[0].replay && !relaxed.members[1].native_observation && relaxed_cuts.size() == 2U);
    assert(RecoveryArtifactSnapshot(f.root) == before);
}

void RecoveryUndecidedCutBase() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    const auto root = PrepareRecoveryFixture(f.root, owner);
    Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
    const auto manifest = RecoveryTable();
    const Geometry geometry(manifest.geometry, manifest.schema);
    const auto table = f.root / "tables" / "alpha";
    const auto coord = kRecoveryCoords.front();
    const auto wal_path = ChunkWalPath(table, geometry, coord);
    const auto image_path = ChunkDataPath(table, geometry, coord);
    Save(table / "chunkdb.index", RecoveryIndexInventory({.table_id = kRecoveryEpoch}));
    std::filesystem::create_directories(wal_path.parent_path());
    auto wal = BuildWalHeader(coord, kRecoveryEpoch, manifest.features);
    const std::uint8_t kept_value = 5U;
    WalFrameBuilder prior(&wal, 1U);
    prior.AppendSpan(0U, &kept_value, 1U);
    (void)prior.Finish(5U, 34U);
    const auto keep_bytes = wal.size();
    // The peer append never reached disk and the directory has no decision.
    AppendRecoveryFrame(wal, {kRecoveryGroup, 2U, 0U}, 6U, 6U);
    Save(wal_path, wal);
    const auto write_image = [&](std::uint64_t revision, std::uint8_t value) {
        auto payload = Bytes(geometry.ChunkPayloadBytes(), kept_value);
        payload.front() = value;
        Save(image_path, SerializeChunkImage(geometry, coord, payload, FullPresenceBitmap(geometry),
            CheckpointCompression::kNone, revision, 34U, kRecoveryEpoch));
    };

    RecoveryPlanFacts facts;
    write_image(5U, kept_value);
    const auto before = RecoveryArtifactSnapshot(f.root);
    CollectRecoveryPlan(owner, facts);
    assert(facts.membership.groups.size() == 1U && facts.membership.undecided.size() == 1U);
    const auto& group = facts.membership.groups.front();
    assert(group.id == kRecoveryGroup && group.decision_offset == 0U && group.member_count == 2U && group.live_frames == 1U);
    assert(group.outcome == CommitGroupRecoveryOutcome::kIncomplete && facts.membership.members.empty());
    assert(facts.cuts.size() == 1U && facts.cuts[0].coordinate.coord == coord && facts.cuts[0].keep_bytes == keep_bytes &&
        !facts.cuts[0].remove && facts.cuts[0].first_removed_revision == 6U);
    assert(RecoveryArtifactSnapshot(f.root) == before);

    const auto conversion = table / kNativeWalConversionFileName;
    Save(conversion, SerializeStoreManifest(manifest));
    const auto pending = RecoveryArtifactSnapshot(f.root);
    RejectWith("pending metadata requires completed writer recovery", [&] { CollectRecoveryPlan(owner, facts); });
    assert(facts.membership.groups.empty() && facts.membership.members.empty() && facts.cuts.empty());
    assert(RecoveryArtifactSnapshot(f.root) == pending);
    std::filesystem::remove(conversion);

    for (const auto revision : {6U, 7U}) {
        write_image(revision, 6U);
        const auto checkpointed = RecoveryArtifactSnapshot(f.root);
        RejectWith("recovery cut would leave a durable base at or beyond the first removed WAL revision",
            [&] { CollectRecoveryPlan(owner, facts); });
        assert(facts.membership.groups.empty() && facts.membership.members.empty() && facts.cuts.empty());
        assert(RecoveryArtifactSnapshot(f.root) == checkpointed);
    }

    std::filesystem::remove(image_path);
    const auto large = geometry.ChunkToLarge(coord);
    auto log = SerializeChunkIndexHeader({kRecoveryEpoch, geometry.dims(), large});
    const auto record = SerializeChunkIndexRecord({ChunkIndexKind::kDeleted, coord, 6U, 34U, 1U}, geometry, large);
    log.insert(log.end(), record.begin(), record.end());
    Save(wal_path.parent_path() / "chunkdb.index", log);
    const std::array entries{IndexInventoryEntry{.coord = large, .committed_bytes = log.size()}};
    Save(table / "chunkdb.index", RecoveryIndexInventory({.table_id = kRecoveryEpoch}, entries));
    const auto deleted = RecoveryArtifactSnapshot(f.root);
    RejectWith("recovery cut would leave a durable base at or beyond the first removed WAL revision",
        [&] { CollectRecoveryPlan(owner, facts); });
    assert(facts.membership.groups.empty() && facts.membership.members.empty() && facts.cuts.empty());
    assert(RecoveryArtifactSnapshot(f.root) == deleted);
}

void RecoveryUndecidedDependencyOrder() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    Save(f.root / kRoot, SerializeCommitOwnerRoot(PrepareRecoveryFixture(f.root, owner)));
    const std::array epochs{kRecoveryEpoch, StoreId{9U}};
    const CommitGroupId first{5U}, second{6U};
    const auto publish = [&](std::size_t ordinal, bool reverse) {
        auto manifest = RecoveryTable();
        manifest.store_id = epochs[ordinal];
        const Geometry geometry(manifest.geometry, manifest.schema);
        const auto table = f.root / "tables" / (ordinal == 0U ? "alpha" : "beta");
        const auto path = ChunkWalPath(table, geometry, {0, 0});
        std::filesystem::create_directories(path.parent_path());
        Save(StoreManifestPath(table), SerializeStoreManifest(manifest));
        Save(table / "chunkdb.index", RecoveryIndexInventory({.table_id = manifest.store_id}));
        auto wal = BuildWalHeader({0, 0}, manifest.store_id, manifest.features);
        AppendRecoveryFrame(wal, {reverse ? second : first, 2U, ordinal}, 7U, 11U);
        AppendRecoveryFrame(wal, {reverse ? first : second, 2U, ordinal}, 8U, 12U);
        Save(path, wal);
    };
    publish(0U, false);
    publish(1U, false);
    RecoveryPlanFacts facts;
    CollectRecoveryPlan(owner, facts);
    assert(facts.membership.groups.size() == 2U && facts.cuts.size() == 2U);
    publish(1U, true);
    RejectWith("dependency cycle", [&] { CollectRecoveryPlan(owner, facts); });
    assert(facts.membership.undecided.size() == 4U && facts.membership.groups.empty() && facts.cuts.empty());
}

void RecoveryPlanObservationRollback() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const RecoveryObservationFixture files(f.root, PrepareRecoveryFixture(f.root, owner), io);
    auto root = files.empty;
    root.generation = files.selected.generation;
    const auto manifest = RecoveryTable();
    const Geometry geometry(manifest.geometry, manifest.schema);
    const auto table = f.root / "tables" / "alpha";
    Save(table / "chunkdb.index", RecoveryIndexInventory({.table_id = kRecoveryEpoch}));
    const RecoveryRecords earlier(f.root);
    earlier.SaveWal(0U);
    earlier.SaveWal(1U);

    CommitGroupDecision later;
    later.directory_id = kScope.directory_id;
    later.id = {5U};
    later.versions.push_back({kRecoveryEpoch, 13U, "alpha"});
    CommitGroupMember observed;
    observed.table_epoch = kRecoveryEpoch;
    observed.coord = kRecoveryCoords.front();
    observed.kind = CommitGroupMemberKind::kObserved;
    observed.revision = 12U;
    observed.commit_time_ms = 34U;
    observed.schema_version = 1U;
    later.members.push_back(observed);
    CommitGroupMember changed;
    changed.table_epoch = kRecoveryEpoch;
    changed.coord = {2, 0};
    changed.revision = 13U;
    changed.commit_time_ms = 34U;
    changed.schema_version = 1U;
    auto wal = BuildWalHeader(changed.coord, kRecoveryEpoch, manifest.features);
    changed.frame_offset = wal.size();
    AppendRecoveryFrame(wal, {later.id, 2U, 1U}, 8U, changed.revision);
    changed.frame_bytes = wal.size() - changed.frame_offset;
    changed.frame_sha256 = crypto::Sha256Of(std::span(wal).subspan(static_cast<std::size_t>(changed.frame_offset)));
    later.members.push_back(changed);
    const auto changed_path = ChunkWalPath(table, geometry, changed.coord);
    std::filesystem::create_directories(changed_path.parent_path());
    Save(changed_path, wal);

    const auto decision = SerializeCommitGroupDecision(later);
    const auto digest = crypto::Sha256Of(decision);
    const auto journal = Leaf(f.root, root.reference_context);
    Save(journal, SerializeCommitJournalHeader(root.reference_context));
    Append(journal, earlier.decision);
    Append(journal, decision);
    const CommitOwnerMemberValue member{kScope, root.generation, later.id, digest, 0U, 2U,
        {kRecoveryEpoch, geometry.dims(), observed.coord}, observed.kind, observed.revision, observed.commit_time_ms, observed.schema_version};
    const CommitOwnerObservation capsule{kScope, root.generation, member, CommitOwnerObservationWal{CommitOwnerNeverWrittenBase{},
        {CommitOwnerNativeKind::kWalPrefix, earlier.wals[0].size(), crypto::Sha256Of(earlier.wals[0])}}};
    auto capsule_path = files.ObjectPath(digest);
    capsule_path += "-0.observation";
    Save(capsule_path, SerializeCommitOwnerObservation(capsule));
    Save(f.root / kRoot, SerializeCommitOwnerRoot(root));

    RecoveryPlanFacts facts;
    CollectRecoveryPlan(owner, facts);
    assert(facts.membership.groups.size() == 2U && facts.cuts.empty());
    for (const auto& group : facts.membership.groups) assert(group.outcome == CommitGroupRecoveryOutcome::kComplete);
    assert(facts.membership.members.size() == 4U && facts.membership.members[2].native_observation && facts.membership.members[3].replay);

    // Only the observed group's other WAL is lost. The capsule and the
    // dependent's own WAL still have complete native evidence.
    std::filesystem::remove(earlier.paths[1]);
    const auto before = RecoveryArtifactSnapshot(f.root);
    CollectRecoveryPlan(owner, facts);
    assert(facts.membership.groups.size() == 2U && facts.membership.members.size() == 4U);
    assert(facts.membership.groups[0].id == kRecoveryGroup && facts.membership.groups[1].id == later.id);
    for (const auto& group : facts.membership.groups) assert(group.outcome == CommitGroupRecoveryOutcome::kIncomplete);
    assert(facts.membership.members[2].native_observation);
    for (const auto& value : facts.membership.members) assert(!value.replay);
    assert(facts.cuts.size() == 2U);
    assert(facts.cuts[0].coordinate.coord == observed.coord && facts.cuts[0].first_removed_revision == observed.revision);
    assert(facts.cuts[1].coordinate.coord == changed.coord && facts.cuts[1].first_removed_revision == changed.revision);
    for (const auto& cut : facts.cuts) assert(cut.keep_bytes == ChunkWalHeaderBytes(geometry.dims()));
    assert(RecoveryArtifactSnapshot(f.root) == before);
}

void RecoveryPlanCutConflictsWithSupersededGroup() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const RecoveryObservationFixture files(f.root, PrepareRecoveryFixture(f.root, owner), io);
    auto root = files.selected;
    const auto manifest = RecoveryTable();
    const Geometry geometry(manifest.geometry, manifest.schema);
    const auto table = f.root / "tables" / "alpha";
    const auto coord = kRecoveryCoords.front();
    const CommitOwnerCoverageKey key{kRecoveryEpoch, geometry.dims(), coord};
    const auto wal_path = ChunkWalPath(table, geometry, coord);
    std::filesystem::create_directories(wal_path.parent_path());
    Save(table / "chunkdb.index", RecoveryIndexInventory({.table_id = kRecoveryEpoch}));
    const auto image = SerializeChunkImage(geometry, coord, Bytes(geometry.ChunkPayloadBytes(), 7U),
        FullPresenceBitmap(geometry), CheckpointCompression::kNone, 12U, 34U, kRecoveryEpoch);
    Save(ChunkDataPath(table, geometry, coord), image);

    const CommitGroupId undecided{6U};
    const auto publish = [&](bool prepend_undecided) {
        auto wal = BuildWalHeader(coord, kRecoveryEpoch, manifest.features);
        if (prepend_undecided) AppendRecoveryFrame(wal, {undecided, 2U, 0U}, 6U, 11U);
        CommitGroupMember changed;
        changed.table_epoch = kRecoveryEpoch;
        changed.coord = coord;
        changed.revision = 12U;
        changed.commit_time_ms = 34U;
        changed.schema_version = 1U;
        changed.frame_offset = wal.size();
        if (prepend_undecided) changed.wal_before_bytes = changed.frame_offset;
        AppendRecoveryFrame(wal, {kRecoveryGroup, 1U, 0U});
        changed.frame_bytes = wal.size() - changed.frame_offset;
        changed.frame_sha256 = crypto::Sha256Of(std::span(wal).subspan(static_cast<std::size_t>(changed.frame_offset)));
        Save(wal_path, wal);
        CommitGroupDecision decision;
        decision.directory_id = kScope.directory_id;
        decision.id = kRecoveryGroup;
        decision.members.push_back(changed);
        decision.versions.push_back({kRecoveryEpoch, changed.revision, "alpha"});
        const auto raw = SerializeCommitGroupDecision(decision);
        const auto digest = crypto::Sha256Of(raw);
        const auto journal = Leaf(f.root, root.reference_context);
        Save(journal, SerializeCommitJournalHeader(root.reference_context));
        Append(journal, raw);
        root.reference_replay = {kCommitJournalHeaderBytes + raw.size(), decision.id,
            CommitRecordKind::kDecision, crypto::Sha256Of(LoadFile(journal))};
        root.journal_inventory = io.StageJournalInventory({root.reference_context, 2U, root.reference_replay}).reference;

        const CommitOwnerMemberValue member{kScope, root.generation, decision.id, digest, 0U, 1U, key,
            changed.kind, changed.revision, changed.commit_time_ms, changed.schema_version};
        const auto members = files.SetOne(io, files.LeafPage(CommitOwnerTreeKind::kMembers, EncodeCommitOwnerMemberKey({decision.id, 0U}),
            files.SaveObject(CommitOwnerObjectKind::kMemberValue, SerializeCommitOwnerMember(member))));
        const CommitOwnerCoverageValue coverage{kScope, root.generation, key, CommitOwnerCoverageState::kImage,
            {changed.revision, changed.commit_time_ms, changed.schema_version},
            CommitOwnerNativeRef{CommitOwnerNativeKind::kImage, image.size(), crypto::Sha256Of(image)},
            {}, {}, members, {}};
        const auto ref = files.SaveObject(CommitOwnerObjectKind::kCoverageValue, SerializeCommitOwnerCoverage(coverage));
        root.coverage_tree = io.StagePage(files.LeafPage(CommitOwnerTreeKind::kCoverage, EncodeCommitOwnerCoverageKey(key), ref)).reference;
        const CommitOwnerEdge edge{kScope, root.generation, decision.id, digest, CommitOwnerCoveredEdge{key, ref, 0U}};
        auto group = files.group;
        group.decision_sha256 = digest;
        group.source = CommitOwnerJournalRecord{root.reference_context, CommitRecordKind::kDecision,
            kCommitJournalHeaderBytes, raw.size(), digest};
        group.durability = CommitOwnerDurabilityProof::kCompleteCoverage;
        group.members = members;
        group.observations = files.Set(io, CommitOwnerTreeKind::kObservations, {});
        group.owners = files.SetOne(io, files.LeafPage(CommitOwnerTreeKind::kOwnerEdges, EncodeCommitOwnerEdgeKey(edge.source),
            files.SaveObject(CommitOwnerObjectKind::kOwnerEdge, SerializeCommitOwnerEdge(edge))));
        root.group_tree = files.GroupPage(io, group);
        Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
    };
    RecoveryPlanFacts facts;
    publish(false);
    CollectRecoveryPlan(owner, facts);
    assert(facts.membership.groups.size() == 1U && facts.membership.groups[0].outcome == CommitGroupRecoveryOutcome::kSuperseded);
    assert(facts.membership.members.size() == 1U && facts.membership.members[0].live_frame &&
        facts.membership.members[0].checkpoint && !facts.membership.members[0].replay && facts.cuts.empty());

    publish(true);
    const auto before = RecoveryArtifactSnapshot(f.root);
    RejectWith("conflicting whole-group recovery outcome", [&] { CollectRecoveryPlan(owner, facts); });
    assert(facts.membership.undecided.size() == 1U && facts.membership.undecided[0].group.id == undecided);
    assert(facts.membership.groups.empty() && facts.membership.members.empty() && facts.cuts.empty());
    assert(RecoveryArtifactSnapshot(f.root) == before);
}

void RecoveryRollbackAndFeedOwners() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const RecoveryObservationFixture files(f.root, PrepareRecoveryFixture(f.root, owner), io);
    auto root = files.selected;
    auto manifest = RecoveryTable();
    manifest.features.incompat |= kFeatureFeedSlots;
    manifest.schema = RenameColumn(manifest.schema, "bits", "renamed_bits");
    const Geometry geometry(manifest.geometry, manifest.schema);
    const auto table = f.root / "tables" / "alpha";
    Save(StoreManifestPath(table), SerializeStoreManifest(manifest));
    Save(table / "chunkdb.index", RecoveryIndexInventory({.table_id = kRecoveryEpoch}));
    const auto& coord = kRecoveryCoords.front();
    const CommitOwnerCoverageKey key{kRecoveryEpoch, 2U, coord};
    const auto live_path = ChunkWalPath(table, geometry, coord);
    std::filesystem::create_directories(live_path.parent_path());
    const auto image = SerializeChunkImage(geometry, coord, Bytes(geometry.ChunkPayloadBytes(), 7U),
        FullPresenceBitmap(geometry), CheckpointCompression::kNone, 12U, 34U, kRecoveryEpoch);
    const auto image_path = ChunkDataPath(table, geometry, coord);
    Save(image_path, image);
    const CommitOwnerNativeRef image_ref{CommitOwnerNativeKind::kImage, image.size(), crypto::Sha256Of(image)};
    const auto make_decision = [&](const CommitGroupId& id, std::uint64_t revision, Bytes& wal, const CommitRollbackBase& base) {
        CommitGroupDecision decision;
        decision.directory_id = kScope.directory_id;
        decision.id = id;
        decision.versions.push_back({kRecoveryEpoch, revision, "alpha"});
        CommitGroupMember member;
        member.table_epoch = kRecoveryEpoch;
        member.coord = coord;
        member.revision = revision;
        member.commit_time_ms = 34U;
        member.schema_version = 2U;
        member.frame_offset = wal.size();
        member.rollback_base = base;
        if (wal.size() > ChunkWalHeaderBytes(geometry.dims())) {
            member.wal_before_bytes = wal.size();
            member.certified_prefix = {wal.size(), crypto::Sha256Of(wal)};
        }
        const std::uint8_t value = 7U;
        WalFrameBuilder frame(&wal, member.schema_version, {}, {}, false, WalGroupRef{id, 1U, 0U});
        frame.AppendSpan(0U, &value, 1U);
        (void)frame.Finish(revision, 34U);
        member.frame_bytes = wal.size() - member.frame_offset;
        member.frame_sha256 = crypto::Sha256Of(std::span(wal).subspan(static_cast<std::size_t>(member.frame_offset)));
        decision.members.push_back(member);
        return decision;
    };
    const auto ordinary_prefix = [&](std::uint8_t value, std::uint64_t revision, std::uint64_t schema = 1U) {
        auto wal = BuildWalHeader(coord, kRecoveryEpoch, manifest.features);
        WalFrameBuilder frame(&wal, schema);
        frame.AppendSpan(0U, &value, 1U);
        (void)frame.Finish(revision, 34U);
        return wal;
    };
    auto archive = ordinary_prefix(7U, 8U);
    const auto target = make_decision({6U}, 12U, archive, {});
    auto live = ordinary_prefix(7U, 16U, 2U);
    const auto dependent = make_decision({7U}, 20U, live,
        {CommitRollbackBaseKind::kImage, 12U, 34U, 2U, image_ref.bytes, image_ref.sha256});
    Save(live_path, live);
    const auto journal_path = Leaf(f.root, root.reference_context);
    Save(journal_path, SerializeCommitJournalHeader(root.reference_context));
    const auto select_group = [&](const CommitGroupDecision& decision, std::uint64_t offset) {
        const auto bytes = SerializeCommitGroupDecision(decision);
        Append(journal_path, bytes);
        auto group = files.group;
        group.group_id = decision.id;
        group.decision_sha256 = crypto::Sha256Of(bytes);
        group.source = CommitOwnerJournalRecord{root.reference_context, CommitRecordKind::kDecision, offset,
            bytes.size(), group.decision_sha256};
        const auto& member = decision.members.front();
        const CommitOwnerMemberValue value{kScope, root.generation, group.group_id, group.decision_sha256, 0U, 1U,
            key, member.kind, member.revision, member.commit_time_ms, member.schema_version};
        group.members = files.SetOne(io, files.LeafPage(CommitOwnerTreeKind::kMembers,
            EncodeCommitOwnerMemberKey({group.group_id, 0U}),
            files.SaveObject(CommitOwnerObjectKind::kMemberValue, SerializeCommitOwnerMember(value))));
        group.owners = files.Set(io, CommitOwnerTreeKind::kOwnerEdges, {});
        group.observations = files.Set(io, CommitOwnerTreeKind::kObservations, {});
        return std::pair{group, value};
    };
    auto [target_group, producer] = select_group(target, kCommitJournalHeaderBytes);
    const auto [dependent_group, dependent_member] = select_group(dependent, std::filesystem::file_size(journal_path));
    assert(dependent_member.revision == 20U);
    const auto journal = LoadFile(journal_path);
    root.reference_replay = {journal.size(), dependent.id, CommitRecordKind::kDecision, crypto::Sha256Of(journal)};
    root.journal_inventory = io.StageJournalInventory({root.reference_context, 3U, root.reference_replay}).reference;
    const auto groups_leaf = [&](const CommitOwnerGroupValue& group) {
        return files.LeafPage(CommitOwnerTreeKind::kGroups, EncodeCommitOwnerGroupKey(group.group_id),
            files.SaveObject(CommitOwnerObjectKind::kGroupValue, SerializeCommitOwnerGroup(group)));
    };
    auto dependent_leaf = groups_leaf(dependent_group);
    const CommitOwnerCoverageValue coverage{kScope, root.generation, key, CommitOwnerCoverageState::kImage,
        {12U, 34U, 2U}, image_ref, {}, {}, files.Set(io, CommitOwnerTreeKind::kMembers, {}), producer};
    const auto coverage_ref = files.SaveObject(CommitOwnerObjectKind::kCoverageValue, SerializeCommitOwnerCoverage(coverage));
    root.coverage_tree = io.StagePage(files.LeafPage(CommitOwnerTreeKind::kCoverage, EncodeCommitOwnerCoverageKey(key),
        coverage_ref)).reference;
    const auto edge_leaf = [&](const CommitOwnerEdgeSource& source) {
        const CommitOwnerEdge edge{kScope, root.generation, target.id, target_group.decision_sha256, source};
        return files.LeafPage(CommitOwnerTreeKind::kOwnerEdges, EncodeCommitOwnerEdgeKey(source),
            files.SaveObject(CommitOwnerObjectKind::kOwnerEdge, SerializeCommitOwnerEdge(edge)));
    };
    const auto producer_leaf = edge_leaf(CommitOwnerProducerEdge{key, coverage_ref, 0U});
    const auto publish = [&](const CommitOwnerEdgeSource& source) {
        target_group.owners = files.SetTwo(io, producer_leaf, edge_leaf(source));
        root.group_tree = files.SetTwo(io, groups_leaf(target_group), dependent_leaf).root;
        Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
    };
    const auto reject = [&](std::string_view reason) {
        const auto before = RecoveryArtifactSnapshot(f.root);
        RejectWith(reason, [&] { (void)DiscoverEvidence(owner); });
        assert(RecoveryArtifactSnapshot(f.root) == before);
    };
    const CommitOwnerRollbackEdge rollback{dependent.id, dependent_group.decision_sha256, *dependent_leaf.value,
        0U, 0U, key, {12U, 34U, 2U}};
    publish(rollback);
    const auto before = RecoveryArtifactSnapshot(f.root);
    const auto evidence = DiscoverEvidence(owner);
    assert(evidence.members.size() == 2U);
    assert(evidence.members[0].checkpoint && !evidence.members[0].live_frame);
    assert(evidence.members[1].native_rollback && evidence.members[1].live_frame);
    assert(RecoveryArtifactSnapshot(f.root) == before);

    const auto full_root = root;
    const auto full_target = target_group;
    const auto dependent_offset = std::get<CommitOwnerJournalRecord>(dependent_group.source).offset;
    root.reference_replay = {dependent_offset, target.id, CommitRecordKind::kDecision,
        crypto::Sha256Of(std::span(journal).first(static_cast<std::size_t>(dependent_offset)))};
    target_group.owners = files.SetOne(io, producer_leaf);
    root.group_tree = io.StagePage(groups_leaf(target_group)).reference;
    Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
    FeedSlotRecords suffix_slots;
    suffix_slots.epoch = kRecoveryEpoch;
    suffix_slots.durable_watermark = dependent.members.front().revision;
    FeedSlotRecord suffix_slot;
    suffix_slot.name = "suffix";
    suffix_slot.written = target.members.front().revision;
    suffix_slots.slots.push_back(suffix_slot);
    const auto suffix_slots_path = table / kFeedSlotsFileName;
    Save(suffix_slots_path, SerializeFeedSlotRecords(suffix_slots));
    const auto suffix_before = RecoveryArtifactSnapshot(f.root);
    const auto suffix = DiscoverEvidence(owner);
    assert(suffix.members[1].implicit_rollback_owner == target.id && suffix.members[1].implicit_feed_owner);
    assert(RecoveryArtifactSnapshot(f.root) == suffix_before);
    const auto& suffix_member = dependent.members.front();
    Save(live_path, std::span(live).first(static_cast<std::size_t>(suffix_member.frame_offset)));
    reject("implicit feed owner lacks its live or archived GROUP frame");
    Save(live_path, live);
    std::filesystem::remove(suffix_slots_path);
    root = full_root;
    target_group = full_target;
    Save(f.root / kRoot, SerializeCommitOwnerRoot(root));

    const auto alternate_image = SerializeChunkImage(geometry, coord, Bytes(geometry.ChunkPayloadBytes(), 8U),
        FullPresenceBitmap(geometry), CheckpointCompression::kNone, 12U, 34U, kRecoveryEpoch);
    assert(alternate_image.size() == image.size());
    auto mutated = RecoveryArtifactSnapshot(f.root);
    mutated.at(image_path) = alternate_image;
    std::size_t delivered = 0U;
    const CommitGroupRecoveryVisitors visitors{
        .group = [](const auto&) {},
        .member = [&](const auto&) { ++delivered; },
        .undecided_frame = [](const auto&) {},
        .wal = [](const auto&) {},
    };
    {
        struct ResetObserver {
            ~ResetObserver() { SetRecoveryIdInventoryRecheckObserverForTests({}); }
        } reset;
        SetRecoveryIdInventoryRecheckObserverForTests([&] { RewritePreservingWriteTime(image_path, alternate_image); });
        RejectWith("native recovery proof binding changed", [&] { (void)owner.DiscoverRecoveryEvidence(visitors); });
        assert(delivered == 0U && RecoveryArtifactSnapshot(f.root) == mutated);
    }
    Save(image_path, image);
    const auto bound = owner.DiscoverRecoveryEvidence(visitors);
    assert(delivered == 2U);
    RewritePreservingWriteTime(image_path, alternate_image);
    RejectWith("native recovery proof binding changed", [&] { owner.ValidateRecoveryInputs(bound); });
    assert(RecoveryArtifactSnapshot(f.root) == mutated);
    Save(image_path, image);

    const auto dependent_bytes = SerializeCommitGroupDecision(dependent);
    const auto target_bytes = SerializeCommitGroupDecision(target);
    const auto header = SerializeCommitJournalHeader(root.reference_context);
    Save(journal_path, header);
    Append(journal_path, dependent_bytes);
    const auto dependent_only = LoadFile(journal_path);
    auto unowned = root;
    unowned.group_tree = files.empty.group_tree;
    unowned.coverage_tree = files.empty.coverage_tree;
    unowned.reference_replay = {dependent_only.size(), dependent.id, CommitRecordKind::kDecision, crypto::Sha256Of(dependent_only)};
    unowned.journal_inventory = io.StageJournalInventory({root.reference_context, 4U, unowned.reference_replay}).reference;
    Save(f.root / kRoot, SerializeCommitOwnerRoot(unowned));
    const auto large = geometry.ChunkToLarge(coord);
    auto log = SerializeChunkIndexHeader({kRecoveryEpoch, geometry.dims(), large});
    const ChunkIndexRecord deletion{.kind = ChunkIndexKind::kDeleted, .coord = coord, .revision = 16U,
        .commit_time_ms = 34U, .schema_version = 2U};
    const auto deletion_bytes = SerializeChunkIndexRecord(deletion, geometry, large);
    log.insert(log.end(), deletion_bytes.begin(), deletion_bytes.end());
    const auto index_path = table / "chunkdb.index";
    const auto empty_index = LoadFile(index_path);
    const auto log_path = live_path.parent_path() / "chunkdb.index";
    Save(log_path, log);
    const std::array entries{IndexInventoryEntry{.coord = large, .committed_bytes = log.size()}};
    Save(index_path, RecoveryIndexInventory({.table_id = kRecoveryEpoch}, entries));
    reject("rollback image anchor is superseded by the committed empty boundary");
    const std::array pending_entries{IndexInventoryEntry{.coord = large, .committed_bytes = log.size() - deletion_bytes.size()}};
    Save(index_path, RecoveryIndexInventory({.table_id = kRecoveryEpoch}, pending_entries));
    assert(DiscoverEvidence(owner).members.front().native_rollback);
    Save(index_path, empty_index);
    std::filesystem::remove(log_path);
    Save(journal_path, journal);

    auto wrong_rollback = rollback;
    wrong_rollback.source_value.sha256.front() ^= 1U;
    publish(wrong_rollback);
    reject("different selected source group value");
    wrong_rollback = rollback;
    ++wrong_rollback.source_ordinal;
    publish(wrong_rollback);
    reject("rollback owner source ordinal differs");
    wrong_rollback = rollback;
    ++wrong_rollback.anchor.commit_time_ms;
    publish(wrong_rollback);
    reject("rollback owner target identity differs");
    const auto covered = root.coverage_tree;
    root.coverage_tree = files.empty.coverage_tree;
    target_group.owners = files.SetOne(io, edge_leaf(rollback));
    root.group_tree = files.SetTwo(io, groups_leaf(target_group), dependent_leaf).root;
    Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
    reject("rollback owner target lacks a matching checkpoint producer");
    root.coverage_tree = covered;
    publish(rollback);
    auto different_prefix = ordinary_prefix(8U, 16U, 2U);
    const auto offset = static_cast<std::size_t>(dependent.members.front().frame_offset);
    assert(different_prefix.size() == offset);
    different_prefix.insert(different_prefix.end(), live.begin() + static_cast<std::ptrdiff_t>(offset), live.end());
    Save(live_path, different_prefix);
    reject("certified pre-group WAL prefix digest differs");
    Save(live_path, live);

    FeedSlotRecords records;
    records.epoch = kRecoveryEpoch;
    records.durable_watermark = 12U;
    FeedSlotRecord slot;
    slot.name = "keep";
    records.slots.push_back(slot);
    auto other_slot = slot;
    other_slot.name = "other";
    records.slots.push_back(other_slot);
    const auto slots_path = table / kFeedSlotsFileName;
    const auto slot_bytes = SerializeFeedSlotRecords(records);
    Save(slots_path, slot_bytes);
    CommitOwnerFeedEdge feed;
    feed.coverage = key;
    feed.slots = {CommitOwnerNativeKind::kFeedSlots, slot_bytes.size(), crypto::Sha256Of(slot_bytes)};
    std::copy(slot.name.begin(), slot.name.end(), feed.slot_name.begin());
    feed.slot_name_bytes = static_cast<std::uint8_t>(slot.name.size());
    feed.frame_offset = target.members.front().frame_offset;
    feed.frame_bytes = target.members.front().frame_bytes;
    feed.frame_sha256 = target.members.front().frame_sha256;
    feed.archive = {CommitOwnerNativeKind::kWalPrefix, archive.size(), crypto::Sha256Of(archive)};
    const auto archive_dir = table / kFeedArchiveDirName;
    std::filesystem::create_directories(archive_dir);
    const auto stem = ChunkFileStem(coord, geometry.dims());
    const auto archive_path = archive_dir / (stem + ".8-12.wal");
    const auto descriptor_path = archive_dir / ArchiveBaseFileName(coord, geometry.dims(), 8U);
    const ArchiveBaseDescriptor descriptor{.dims = geometry.dims(), .epoch = kRecoveryEpoch, .coord = coord,
        .first = 8U, .base_schema = 1U};
    const auto descriptor_bytes = SerializeArchiveBaseDescriptor(descriptor, kMaxChunkImageFileBytes);
    Save(archive_path, archive);
    publish(feed);
    reject("feed owner archive base descriptor is missing");
    Save(descriptor_path, descriptor_bytes);
    const auto retained = RecoveryArtifactSnapshot(f.root);
    (void)DiscoverEvidence(owner);
    assert(RecoveryArtifactSnapshot(f.root) == retained);
    auto wrong_feed = feed;
    wrong_feed.source_ordinal = 5U;
    publish(wrong_feed);
    reject("feed owner slot ordinal is outside the native slot file");
    wrong_feed.source_ordinal = 1U;
    publish(wrong_feed);
    reject("feed owner slot name differs at the selected ordinal");
    publish(feed);

    auto wrong_descriptor = descriptor;
    wrong_descriptor.kind = ArchiveBaseKind::kRetainedEmpty;
    wrong_descriptor.base_revision = 1U;
    Save(descriptor_path, SerializeArchiveBaseDescriptor(wrong_descriptor, kMaxChunkImageFileBytes));
    reject("archive base differs from the decision anchor");
    wrong_descriptor = descriptor;
    wrong_descriptor.base_schema = 2U;
    Save(descriptor_path, SerializeArchiveBaseDescriptor(wrong_descriptor, kMaxChunkImageFileBytes));
    reject("archive base schema exceeds the first frame");
    Save(descriptor_path, descriptor_bytes);

    records.slots.front().written = 12U;
    const auto acknowledged = SerializeFeedSlotRecords(records);
    Save(slots_path, acknowledged);
    reject("feed owner slot file digest differs");
    wrong_feed = feed;
    wrong_feed.slots.sha256 = crypto::Sha256Of(acknowledged);
    publish(wrong_feed);
    reject("feed owner slot does not retain the member revision");
    Save(slots_path, slot_bytes);
    publish(feed);
    const auto wrong_range = archive_dir / (stem + ".8-13.wal");
    std::filesystem::rename(archive_path, wrong_range);
    reject("feed owner archive bytes or revision range differ");
    std::filesystem::rename(wrong_range, archive_path);
    auto duplicate = archive;
    const std::uint8_t value = 7U;
    WalFrameBuilder extra(&duplicate, 2U, {}, {}, false, WalGroupRef{target.id, 1U, 0U});
    extra.AppendSpan(0U, &value, 1U);
    (void)extra.Finish(13U, 34U);
    std::filesystem::remove(archive_path);
    Save(wrong_range, duplicate);
    wrong_feed = feed;
    wrong_feed.archive = {CommitOwnerNativeKind::kWalPrefix, duplicate.size(), crypto::Sha256Of(duplicate)};
    publish(wrong_feed);
    reject("exact frame differs from decision");
    std::filesystem::remove(wrong_range);
    Save(archive_path, archive);
    wrong_feed = feed;
    wrong_feed.frame_sha256.front() ^= 1U;
    publish(wrong_feed);
    reject("feed owner archive frame differs from the selected edge");
    auto different_archive = ordinary_prefix(8U, 8U);
    const auto archive_offset = static_cast<std::size_t>(feed.frame_offset);
    assert(different_archive.size() == archive_offset);
    different_archive.insert(different_archive.end(), archive.begin() + static_cast<std::ptrdiff_t>(archive_offset), archive.end());
    Save(archive_path, different_archive);
    wrong_feed = feed;
    wrong_feed.archive.sha256 = crypto::Sha256Of(different_archive);
    publish(wrong_feed);
    reject("native proof bytes changed during admission");

    Save(journal_path, dependent_only);
    Append(journal_path, target_bytes);
    const auto reversed = LoadFile(journal_path);
    root.reference_replay = {reversed.size(), target.id, CommitRecordKind::kDecision, crypto::Sha256Of(reversed)};
    root.journal_inventory = io.StageJournalInventory({root.reference_context, 5U, root.reference_replay}).reference;
    auto reversed_dependent = dependent_group;
    std::get<CommitOwnerJournalRecord>(reversed_dependent.source).offset = header.size();
    dependent_leaf = groups_leaf(reversed_dependent);
    const auto seal = SerializeCommitGroupSeal({target, target_group.decision_sha256});
    const CommitOwnerSealSource sealed{seal.size(), crypto::Sha256Of(seal)};
    Save(files.ObjectPath(sealed.sha256), seal);
    target_group.source = sealed;
    wrong_rollback = rollback;
    wrong_rollback.source_value = *dependent_leaf.value;
    publish(wrong_rollback);
    reject("rollback owner target is not earlier than its source");
    f.Sentinel();
}

void RecoveryRollbackAndFeedOwnersAcrossTables() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const RecoveryObservationFixture files(f.root, PrepareRecoveryFixture(f.root, owner), io);
    auto root = files.selected;
    const std::array epochs{kRecoveryEpoch, StoreId{9U}};
    constexpr std::array labels{"alpha", "beta"};
    const ChunkCoord coord{0, 0};
    const auto make_group = [&](const CommitGroupId& id, std::uint64_t revision, std::uint64_t txn) {
        CommitGroupDecision group;
        group.directory_id = kScope.directory_id;
        group.id = id;
        group.txn = txn;
        for (std::size_t i = 0U; i < epochs.size(); ++i) group.versions.push_back({epochs[i], revision, labels[i]});
        return group;
    };
    auto producer = make_group({6U}, 12U, 1U);
    auto dependent = make_group({7U}, 20U, 2U);
    std::array<CommitOwnerImageBase, epochs.size()> images{};
    std::array<CommitOwnerFeedEdge, epochs.size()> feeds{};
    for (std::size_t i = 0U; i < epochs.size(); ++i) {
        auto manifest = RecoveryTable();
        manifest.store_id = epochs[i];
        manifest.features.incompat |= kFeatureFeedSlots;
        const Geometry geometry(manifest.geometry, manifest.schema);
        const auto table = f.root / "tables" / labels[i];
        const auto live = ChunkWalPath(table, geometry, coord);
        const auto archive = table / kFeedArchiveDirName;
        std::filesystem::create_directories(live.parent_path());
        std::filesystem::create_directories(archive);
        Save(StoreManifestPath(table), SerializeStoreManifest(manifest));
        Save(table / "chunkdb.index", RecoveryIndexInventory({.table_id = epochs[i]}));

        const auto image = SerializeChunkImage(geometry, coord, Bytes(geometry.ChunkPayloadBytes(), 7U),
            FullPresenceBitmap(geometry), CheckpointCompression::kNone, 12U, 34U, epochs[i]);
        Save(ChunkDataPath(table, geometry, coord), image);
        images[i] = {{12U, 34U, 1U}, {CommitOwnerNativeKind::kImage, image.size(), crypto::Sha256Of(image)}};
        const auto append_member = [&](CommitGroupDecision& group, std::uint64_t revision, const CommitRollbackBase& base) {
            auto wal = BuildWalHeader(coord, epochs[i], manifest.features);
            const auto offset = wal.size();
            AppendRecoveryFrame(wal, {group.id, epochs.size(), i}, 7U, revision);
            const auto frame = std::span(wal).subspan(offset);
            CommitGroupMember member;
            member.table_epoch = epochs[i];
            member.coord = coord;
            member.revision = revision;
            member.commit_time_ms = 34U;
            member.schema_version = 1U;
            member.frame_offset = offset;
            member.frame_bytes = frame.size();
            member.frame_sha256 = crypto::Sha256Of(frame);
            member.rollback_base = base;
            group.members.push_back(member);
            return wal;
        };
        const auto retained = append_member(producer, 12U, {});
        Save(archive / (ChunkFileStem(coord, geometry.dims()) + ".12-12.wal"), retained);
        const ArchiveBaseDescriptor descriptor{.dims = geometry.dims(), .epoch = epochs[i], .coord = coord,
            .first = 12U, .base_schema = 1U};
        Save(archive / ArchiveBaseFileName(coord, geometry.dims(), 12U),
            SerializeArchiveBaseDescriptor(descriptor, kMaxChunkImageFileBytes));
        Save(live, append_member(dependent, 20U,
            {CommitRollbackBaseKind::kImage, 12U, 34U, 1U, image.size(), images[i].image.sha256}));

        FeedSlotRecords slots;
        slots.epoch = epochs[i];
        slots.durable_watermark = 12U;
        if (i == 0U) slots.slots.push_back({.name = "other"});
        const auto slot_ordinal = slots.slots.size();
        slots.slots.push_back({.name = "keep"});
        const auto slot_bytes = SerializeFeedSlotRecords(slots);
        Save(table / kFeedSlotsFileName, slot_bytes);
        auto& feed = feeds[i];
        feed.coverage = {epochs[i], geometry.dims(), coord};
        feed.slots = {CommitOwnerNativeKind::kFeedSlots, slot_bytes.size(), crypto::Sha256Of(slot_bytes)};
        const auto& name = slots.slots[slot_ordinal].name;
        std::copy(name.begin(), name.end(), feed.slot_name.begin());
        feed.slot_name_bytes = static_cast<std::uint8_t>(name.size());
        feed.source_ordinal = slot_ordinal;
        const auto& member = producer.members.back();
        feed.frame_offset = member.frame_offset;
        feed.frame_bytes = member.frame_bytes;
        feed.frame_sha256 = member.frame_sha256;
        feed.archive = {CommitOwnerNativeKind::kWalPrefix, retained.size(), crypto::Sha256Of(retained)};
    }

    const CommitCounterRecord counter{kScope, {10U}, 2U, 3U};
    root.counter_owner = counter.counter_owner;
    root.counter_ceiling = counter.exclusive_ceiling;
    Save(f.root / kCommitCounterName, SerializeCommitCounter(counter));
    const auto journal_path = Leaf(f.root, root.reference_context);
    Save(journal_path, SerializeCommitJournalHeader(root.reference_context));
    std::array<CommitOwnerMemberValue, epochs.size()> producers{};
    const auto select_group = [&](const CommitGroupDecision& decision, auto& members) {
        auto group = files.group;
        const auto bytes = SerializeCommitGroupDecision(decision);
        const auto offset = std::filesystem::file_size(journal_path);
        Append(journal_path, bytes);
        group.group_id = decision.id;
        group.decision_sha256 = crypto::Sha256Of(bytes);
        group.source = CommitOwnerJournalRecord{root.reference_context, CommitRecordKind::kDecision, offset,
            bytes.size(), group.decision_sha256};
        std::array<CommitOwnerPage, epochs.size()> leaves{};
        for (std::size_t i = 0U; i < epochs.size(); ++i) {
            const auto& member = decision.members[i];
            members[i] = {kScope, root.generation, decision.id, group.decision_sha256, i, epochs.size(),
                feeds[i].coverage, member.kind, member.revision, member.commit_time_ms, member.schema_version};
            leaves[i] = files.LeafPage(CommitOwnerTreeKind::kMembers, EncodeCommitOwnerMemberKey({decision.id, i}),
                files.SaveObject(CommitOwnerObjectKind::kMemberValue, SerializeCommitOwnerMember(members[i])));
        }
        group.members = files.SetTwo(io, leaves[0], leaves[1]);
        group.observations = files.Set(io, CommitOwnerTreeKind::kObservations, {});
        return group;
    };
    auto producer_group = select_group(producer, producers);
    std::array<CommitOwnerMemberValue, epochs.size()> dependents{};
    const auto dependent_group = select_group(dependent, dependents);
    const auto journal = LoadFile(journal_path);
    root.reference_replay = {journal.size(), dependent.id, CommitRecordKind::kDecision, crypto::Sha256Of(journal)};
    root.journal_inventory = io.StageJournalInventory({root.reference_context, 3U, root.reference_replay}).reference;
    const auto group_leaf = [&](const CommitOwnerGroupValue& group) {
        return files.LeafPage(CommitOwnerTreeKind::kGroups, EncodeCommitOwnerGroupKey(group.group_id),
            files.SaveObject(CommitOwnerObjectKind::kGroupValue, SerializeCommitOwnerGroup(group)));
    };
    const auto dependent_leaf = group_leaf(dependent_group);
    const auto edge_leaf = [&](const CommitOwnerEdgeSource& source) {
        const CommitOwnerEdge edge{kScope, root.generation, producer.id, producer_group.decision_sha256, source};
        return files.LeafPage(CommitOwnerTreeKind::kOwnerEdges, EncodeCommitOwnerEdgeKey(source),
            files.SaveObject(CommitOwnerObjectKind::kOwnerEdge, SerializeCommitOwnerEdge(edge)));
    };
    std::array<CommitOwnerPage, epochs.size()> checkpoints{};
    std::array<std::array<CommitOwnerPage, epochs.size()>, 3U> edges{};
    for (std::size_t i = 0U; i < epochs.size(); ++i) {
        const auto& key = feeds[i].coverage;
        const CommitOwnerCoverageValue coverage{kScope, root.generation, key, CommitOwnerCoverageState::kImage,
            images[i].identity, images[i].image, {}, {}, files.Set(io, CommitOwnerTreeKind::kMembers, {}), producers[i]};
        const auto ref = files.SaveObject(CommitOwnerObjectKind::kCoverageValue, SerializeCommitOwnerCoverage(coverage));
        checkpoints[i] = files.LeafPage(CommitOwnerTreeKind::kCoverage, EncodeCommitOwnerCoverageKey(key), ref);
        edges[0][i] = edge_leaf(CommitOwnerProducerEdge{key, ref, i});
        edges[1][i] = edge_leaf(CommitOwnerRollbackEdge{dependent.id, dependent_group.decision_sha256, *dependent_leaf.value,
            i, i, key, images[i].identity});
        edges[2][i] = edge_leaf(feeds[i]);
    }
    root.coverage_tree = files.SetTwo(io, checkpoints[0], checkpoints[1]).root;
    CommitOwnerPage owners;
    owners.scope = kScope;
    owners.generation = root.generation;
    owners.tree = CommitOwnerTreeKind::kOwnerEdges;
    owners.node = CommitOwnerNodeKind::kBranch;
    CommitOwnerSetHasher hash(owners.tree);
    for (auto& pair : edges) {
        if (pair[1].prefix < pair[0].prefix) std::swap(pair[0], pair[1]);
        const auto branch = files.SetTwo(io, pair[0], pair[1]);
        owners.children.push_back({pair[0].prefix.front(), branch.count, branch.owned_bytes, branch.root});
        owners.subtree_keys += branch.count;
        owners.subtree_bytes += 72U + branch.owned_bytes;
        for (const auto& edge : pair) hash.Add(edge.prefix, *edge.value);
    }
    producer_group.owners = {io.StagePage(owners).reference, owners.subtree_keys, owners.subtree_bytes, hash.Finish()};
    root.group_tree = files.SetTwo(io, group_leaf(producer_group), dependent_leaf).root;
    Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
    const auto before = RecoveryArtifactSnapshot(f.root);
    const auto facts = DiscoverEvidence(owner);
    assert(facts.groups.size() == 2U && facts.members.size() == 4U);
    for (std::size_t i = 0U; i < epochs.size(); ++i) {
        const auto& checkpoint = facts.members[i];
        const auto& rollback = facts.members[i + epochs.size()];
        assert(checkpoint.group == producer.id && checkpoint.expected.table_epoch == epochs[i]);
        assert(checkpoint.checkpoint && !checkpoint.live_frame);
        assert(rollback.group == dependent.id && rollback.expected.table_epoch == epochs[i]);
        assert(rollback.native_rollback && rollback.live_frame);
    }
    assert(RecoveryArtifactSnapshot(f.root) == before);
    f.Sentinel();
}

CommitOwnerIdEdge SelectRecoveryId(CommitOwnerArtifactIo& io, CommitOwnerRoot& root, const CommitIdEntry& entry,
    const CommitJournalCut& cut) {
    const CommitIdInventory inventory{root.reference_context, 2U, cut, {entry}};
    const auto bytes = SerializeCommitIdInventory(inventory);
    root.id_inventory = io.StageIdInventory(inventory).reference;
    const auto entry_bytes = std::span(bytes).subspan(kCommitIdInventoryHeaderBytes,
        bytes.size() - kCommitIdInventoryHeaderBytes - 4U);
    return {root.id_inventory, inventory.generation, kCommitIdInventoryHeaderBytes,
        entry_bytes.size(), crypto::Sha256Of(entry_bytes), CommitOwnerIdKey(entry.user, entry.id)};
}

void RecoveryRetainedIdReplayCut() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const RecoveryObservationFixture files(f.root, PrepareRecoveryFixture(f.root, owner), io);
    auto root = files.selected;
    auto group = files.group;
    const auto& context = root.reference_context;
    const auto path = Leaf(f.root, context);

    CommitGroupDecision first;
    first.directory_id = kScope.directory_id;
    first.id = kRecoveryGroup;
    first.durability = CommitGroupDurability::kSynced;
    first.txn = 1U;
    first.created_ms = 10U;
    first.request = CommitRequestBinding{"user", {0U, 0xffU}, {8U}};
    first.versions.push_back({kRecoveryEpoch, 12U, "alpha"});
    auto next = first;
    next.id = {7U};
    ++next.txn;
    ++next.created_ms;
    next.request->fingerprint = {9U};
    const auto first_bytes = SerializeCommitGroupDecision(first);
    const auto next_bytes = SerializeCommitGroupDecision(next);
    Save(path, SerializeCommitJournalHeader(context));
    Append(path, first_bytes);
    const CommitJournalCut first_cut{kCommitJournalHeaderBytes + first_bytes.size(), first.id,
        CommitRecordKind::kDecision, crypto::Sha256Of(LoadFile(path))};
    Append(path, next_bytes);
    const CommitJournalCut next_cut{first_cut.bytes + next_bytes.size(), next.id,
        CommitRecordKind::kDecision, crypto::Sha256Of(LoadFile(path))};
    root.reference_replay = next_cut;
    root.journal_inventory = io.StageJournalInventory({context, 2U, next_cut}).reference;
    const CommitCounterRecord counter{kScope, {11U}, 2U, next.txn + 1U};
    root.counter_owner = counter.counter_owner;
    root.counter_ceiling = counter.exclusive_ceiling;
    Save(f.root / kCommitCounterName, SerializeCommitCounter(counter));

    group.decision_sha256 = crypto::Sha256Of(first_bytes);
    group.source = CommitOwnerJournalRecord{context, CommitRecordKind::kDecision, kCommitJournalHeaderBytes,
        first_bytes.size(), group.decision_sha256};
    group.durability = CommitOwnerDurabilityProof::kSyncedDecision;
    group.members = files.Set(io, CommitOwnerTreeKind::kMembers, {});
    group.observations = files.Set(io, CommitOwnerTreeKind::kObservations, {});
    const CommitIdEntry entry{first.request->user, first.request->id, first.id, group.decision_sha256,
        first.request->fingerprint, first.created_ms};
    const auto publish = [&](const CommitJournalCut& id_cut) {
        const CommitOwnerEdge edge{kScope, group.generation, group.group_id, group.decision_sha256,
            SelectRecoveryId(io, root, entry, id_cut)};
        const auto ref = files.SaveObject(CommitOwnerObjectKind::kOwnerEdge, SerializeCommitOwnerEdge(edge));
        group.owners = files.SetOne(io, files.LeafPage(CommitOwnerTreeKind::kOwnerEdges, EncodeCommitOwnerEdgeKey(edge.source), ref));
        root.group_tree = files.GroupPage(io, group);
        Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
    };
    const auto reject = [&](std::string_view reason) {
        const auto before = RecoveryArtifactSnapshot(f.root);
        RejectWith(reason, [&] { owner.VerifyRecoveryCheckpointCoverage(); });
        assert(RecoveryArtifactSnapshot(f.root) == before);
    };
    publish(first_cut);
    owner.VerifyRecoveryCheckpointCoverage();  // The certified later result is still above the ID cut.
    publish(next_cut);
    reject("retained ID decision is superseded within the ID replay cut");

    const auto seal = SerializeCommitGroupSeal({first, group.decision_sha256});
    const CommitOwnerSealSource sealed{seal.size(), crypto::Sha256Of(seal)};
    Save(files.ObjectPath(sealed.sha256), seal);
    group.source = sealed;

    // The seal agrees with the certified decision, which is outside the ID cut.
    publish(files.empty.reference_replay);
    reject("retained ID decision is past the ID replay cut");
    publish(first_cut);
    owner.VerifyRecoveryCheckpointCoverage();

    // In the replacement generation the first decision exists only as a seal.
    ++root.reference_context.generation;
    (void)io.CreateJournal(context);
    std::filesystem::remove(path);
    const auto replacement = Leaf(f.root, context);
    const auto header = SerializeCommitJournalHeader(context);
    const CommitJournalCut empty_cut{header.size(), {}, CommitRecordKind::kNone, crypto::Sha256Of(header)};
    Append(replacement, next_bytes);
    root.reference_replay = {header.size() + next_bytes.size(), next.id, CommitRecordKind::kDecision,
        crypto::Sha256Of(LoadFile(replacement))};
    root.journal_inventory = io.StageJournalInventory({context, 3U, root.reference_replay}).reference;
    publish(empty_cut);
    owner.VerifyRecoveryCheckpointCoverage();
    publish(root.reference_replay);
    reject("retained ID decision is superseded within the ID replay cut");
    f.Sentinel();
}

void RecoveryRetainedIdOwnership() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const RecoveryObservationFixture files(f.root, PrepareRecoveryFixture(f.root, owner), io);
    auto root = files.selected;
    auto group = files.group;
    const auto journal_path = Leaf(f.root, root.reference_context);
    const auto prior = LoadFile(journal_path);
    auto decision = ParseCommitGroupDecision(std::span(prior).subspan(kCommitJournalHeaderBytes), kScope.directory_id);
    auto peer = RecoveryTable();
    peer.store_id = StoreId{9U};
    auto& changed = decision.members[1];
    changed.table_epoch = peer.store_id;
    changed.kind = CommitGroupMemberKind::kChanged;
    auto wal = BuildWalHeader(changed.coord, peer.store_id, peer.features, changed.dims);
    changed.frame_offset = wal.size();
    AppendRecoveryFrame(wal, {decision.id, decision.members.size(), 1U});
    changed.frame_bytes = wal.size() - changed.frame_offset;
    changed.frame_sha256 = crypto::Sha256Of(std::span(wal).subspan(static_cast<std::size_t>(changed.frame_offset)));
    decision.versions.push_back({peer.store_id, 12U, "beta"});
    decision.txn = 7U;
    decision.request = CommitRequestBinding{"user", {}, {8U}};  // A present empty ID is a key.
    const auto raw = SerializeCommitGroupDecision(decision);
    Save(journal_path, SerializeCommitJournalHeader(root.reference_context));
    Append(journal_path, raw);
    root.reference_replay = {kCommitJournalHeaderBytes + raw.size(), decision.id, CommitRecordKind::kDecision,
        crypto::Sha256Of(LoadFile(journal_path))};
    root.journal_inventory = io.StageJournalInventory({root.reference_context, 2U, root.reference_replay}).reference;
    const CommitCounterRecord counter{kScope, {11U}, 2U, decision.txn + 1U};
    root.counter_owner = counter.counter_owner;
    root.counter_ceiling = counter.exclusive_ceiling;
    Save(f.root / kCommitCounterName, SerializeCommitCounter(counter));

    group.decision_sha256 = crypto::Sha256Of(raw);
    group.source = CommitOwnerJournalRecord{root.reference_context, CommitRecordKind::kDecision,
        kCommitJournalHeaderBytes, raw.size(), group.decision_sha256};
    group.durability = CommitOwnerDurabilityProof::kCompleteCoverage;
    std::array<CommitOwnerObjectRef, 2U> member_refs{};
    std::array<CommitOwnerPage, 2U> coverage_pages{}, coverage_edges{};
    const auto object_leaf = [&](CommitOwnerTreeKind tree, std::span<const std::uint8_t> key,
        CommitOwnerObjectKind kind, std::span<const std::uint8_t> bytes) {
        return files.LeafPage(tree, key, files.SaveObject(kind, bytes));
    };
    const auto edge_page = [&](const CommitOwnerEdgeSource& source) {
        const CommitOwnerEdge edge{kScope, root.generation, group.group_id, group.decision_sha256, source};
        return object_leaf(CommitOwnerTreeKind::kOwnerEdges, EncodeCommitOwnerEdgeKey(source),
            CommitOwnerObjectKind::kOwnerEdge, SerializeCommitOwnerEdge(edge));
    };
    const std::array manifests{RecoveryTable(), peer};
    for (std::size_t ordinal = 0U; ordinal < manifests.size(); ++ordinal) {
        const auto& manifest = manifests[ordinal];
        const auto table = f.root / "tables" / decision.versions[ordinal].table_name;
        std::filesystem::create_directories(table);
        Save(StoreManifestPath(table), SerializeStoreManifest(manifest));
        const Geometry geometry(manifest.geometry, manifest.schema);
        Save(table / "chunkdb.index", RecoveryIndexInventory({.table_id = manifest.store_id, .dims = geometry.dims()}));
        auto member = files.members[ordinal];
        member.decision_sha256 = group.decision_sha256;
        member.coverage.table_epoch = manifest.store_id;
        member.kind = decision.members[ordinal].kind;
        const auto image_path = ChunkDataPath(table, geometry, member.coverage.coord);
        std::filesystem::create_directories(image_path.parent_path());
        const auto image = SerializeChunkImage(geometry, member.coverage.coord, Bytes(geometry.ChunkPayloadBytes(), 7U),
            FullPresenceBitmap(geometry), CheckpointCompression::kNone, member.revision, member.commit_time_ms, manifest.store_id);
        Save(image_path, image);
        const CommitOwnerNativeRef image_ref{CommitOwnerNativeKind::kImage, image.size(), crypto::Sha256Of(image)};
        member_refs[ordinal] = files.SaveObject(CommitOwnerObjectKind::kMemberValue, SerializeCommitOwnerMember(member));
        const auto member_key = EncodeCommitOwnerMemberKey({member.group_id, member.ordinal});
        if (member.kind == CommitGroupMemberKind::kObserved) {
            const auto capsule = SerializeCommitOwnerObservation({kScope, root.generation, member, image_ref});
            group.observations = files.SetOne(io, object_leaf(CommitOwnerTreeKind::kObservations, member_key,
                CommitOwnerObjectKind::kObservation, capsule));
        }
        const auto covered = files.SetOne(io, files.LeafPage(CommitOwnerTreeKind::kMembers, member_key, member_refs[ordinal]));
        const CommitOwnerCoverageValue coverage{kScope, root.generation, member.coverage, CommitOwnerCoverageState::kImage,
            {member.revision, member.commit_time_ms, member.schema_version}, image_ref, {}, {}, covered, {}};
        coverage_pages[ordinal] = object_leaf(CommitOwnerTreeKind::kCoverage, EncodeCommitOwnerCoverageKey(coverage.key),
            CommitOwnerObjectKind::kCoverageValue, SerializeCommitOwnerCoverage(coverage));
        coverage_edges[ordinal] = edge_page(CommitOwnerCoveredEdge{coverage.key, *coverage_pages[ordinal].value, ordinal});
    }
    group.members = files.Set(io, CommitOwnerTreeKind::kMembers, member_refs);
    root.coverage_tree = files.SetTwo(io, coverage_pages[0], coverage_pages[1]).root;
    auto covered_edges = files.SetTwo(io, coverage_edges[0], coverage_edges[1]);
    const auto with_id_edge = [&](const CommitOwnerIdEdge& source) {
        const auto id = edge_page(source);
        CommitOwnerPage page;
        page.scope = kScope;
        page.generation = root.generation;
        page.tree = CommitOwnerTreeKind::kOwnerEdges;
        page.node = CommitOwnerNodeKind::kBranch;
        page.children = {{coverage_edges[0].prefix.front(), covered_edges.count, covered_edges.owned_bytes, covered_edges.root},
            {id.prefix.front(), id.subtree_keys, id.subtree_bytes, io.StagePage(id).reference}};
        page.subtree_keys = covered_edges.count + id.subtree_keys;
        page.subtree_bytes += 2U * 72U + covered_edges.owned_bytes + id.subtree_bytes;
        CommitOwnerSetHasher hash(page.tree);
        for (const auto& edge : coverage_edges) hash.Add(edge.prefix, *edge.value);
        hash.Add(id.prefix, *id.value);
        group.owners = {io.StagePage(page).reference, page.subtree_keys, page.subtree_bytes, hash.Finish()};
    };
    const CommitIdEntry entry{decision.request->user, decision.request->id, decision.id, group.decision_sha256,
        decision.request->fingerprint, decision.created_ms};
    const auto select_entry = [&](const CommitIdEntry& value, const CommitJournalCut& cut) {
        return SelectRecoveryId(io, root, value, cut);
    };
    const auto publish = [&] {
        root.group_tree = files.GroupPage(io, group);
        Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
    };
    const auto snapshot = [&] { return RecoveryArtifactSnapshot(f.root); };
    const auto reject = [&](std::string_view reason) {
        const auto before = snapshot();
        RejectWith(reason, [&] { owner.VerifyRecoveryCheckpointCoverage(); });
        assert(snapshot() == before);
    };
    const auto during_recheck = [](std::function<void()> mutate, const auto& check) {
        struct ResetObserver {
            ~ResetObserver() { SetRecoveryIdInventoryRecheckObserverForTests({}); }
        } reset;
        SetRecoveryIdInventoryRecheckObserverForTests(std::move(mutate));
        check();
    };

    const auto source = select_entry(entry, root.reference_replay);
    with_id_edge(source);
    publish();
    std::vector<CommitIdEntry> retained_entries;
    const auto certified = DiscoverEvidence(owner, &retained_entries);
    assert(certified.groups.size() == 1U && certified.groups.front().complete_checkpoint);
    assert(certified.members.size() == 2U && certified.members[0].checkpoint && certified.members[1].checkpoint);
    assert(retained_entries.size() == 1U && retained_entries.front() == entry);
    const auto before = snapshot();
    const auto heartbeat_temp = f.root / kProcessLockDirName / "test-heartbeat-temporary";
    during_recheck([&] { Save(heartbeat_temp, Bytes{'h'}); }, [&] { owner.VerifyRecoveryCheckpointCoverage(); });
    assert(LoadFile(heartbeat_temp) == Bytes{'h'});
    assert(snapshot() == before);
    std::filesystem::remove(heartbeat_temp);
    RejectWith("retained ID entries are not admitted by this build", [&] {
        (void)owner.VerifyRecoveryCoverage("alpha", {kRecoveryEpoch, 2U, kRecoveryCoords[0]});
    });
    RejectWith("retained ID entries are not admitted by this build", [&] {
        (void)owner.FindRecoveryObservation({group.group_id, 0U});
    });

    root.group_tree = files.empty.group_tree;
    Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
    reject("retained ID has no selected group");
    group.owners = covered_edges;
    publish();
    reject("retained ID has no selected owner edge");
    with_id_edge(source);
    root.id_inventory = io.StageIdInventory({root.reference_context, 2U, root.reference_replay, {}}).reference;
    publish();
    reject("retained ID owner edge has no inventory entry");

    root.id_inventory = source.inventory;
    auto wrong = source;
    ++wrong.entry_offset;
    --wrong.entry_bytes;
    with_id_edge(wrong);
    publish();
    reject("retained ID edge names a different entry boundary");
    wrong = source;
    ++wrong.generation;
    with_id_edge(wrong);
    publish();
    reject("ID source incarnation or key collision");
    wrong = source;
    wrong.entry_sha256.front() ^= 1U;
    with_id_edge(wrong);
    publish();
    reject("ID source incarnation or key collision");
    wrong = source;
    wrong.inventory.sha256.front() ^= 1U;
    with_id_edge(wrong);
    publish();
    reject("ID source incarnation or key collision");
    wrong = source;
    wrong.key_sha256.front() ^= 1U;
    with_id_edge(wrong);
    publish();
    reject("retained ID has no selected owner edge");

    auto different = entry;
    different.fingerprint.front() ^= 1U;
    with_id_edge(select_entry(different, root.reference_replay));
    publish();
    reject("retained ID decision binding");
    auto other_incarnation = entry;
    other_incarnation.decision_sha256.front() ^= 1U;
    with_id_edge(select_entry(other_incarnation, root.reference_replay));
    publish();
    reject("ID source incarnation or key collision");
    with_id_edge(select_entry(entry, files.empty.reference_replay));
    publish();
    reject("retained ID decision is past the ID replay cut");
    auto interior_cut = root.reference_replay;
    --interior_cut.bytes;
    with_id_edge(select_entry(entry, interior_cut));
    publish();
    reject("is not a complete record boundary within the certified cut");

    root.id_inventory = source.inventory;
    with_id_edge(source);
    publish();
    const auto inventory_path = files.ObjectPath(source.inventory.sha256);
    const auto old_inventory = LoadFile(inventory_path);
    const auto replacement = SerializeCommitIdInventory({root.reference_context, 2U, root.reference_replay, {different}});
    assert(replacement.size() == old_inventory.size());
    Save(inventory_path, replacement);
    reject("object raw digest mismatch");
    Save(inventory_path, old_inventory);

    auto expected_after_mutation = snapshot();
    expected_after_mutation.at(inventory_path) = replacement;
    during_recheck([&] { RewritePreservingWriteTime(inventory_path, replacement); }, [&] {
        RejectWith("native proof bytes changed during admission", [&] { (void)DiscoverEvidence(owner); });
    });
    assert(snapshot() == expected_after_mutation);
    Save(inventory_path, old_inventory);

    const auto displaced = f.root / "displaced-id-inventory";
    expected_after_mutation = snapshot();
    expected_after_mutation.emplace(displaced, old_inventory);
    during_recheck([&] {
        std::filesystem::rename(inventory_path, displaced);
        Save(inventory_path, old_inventory);
    }, [&] {
        RejectWith("path generation changed during recovery admission", [&] { owner.VerifyRecoveryCheckpointCoverage(); });
    });
    assert(snapshot() == expected_after_mutation);
    owner.VerifyRecoveryCheckpointCoverage();

    const auto seal = SerializeCommitGroupSeal({decision, group.decision_sha256});
    const CommitOwnerSealSource sealed{seal.size(), crypto::Sha256Of(seal)};
    Save(files.ObjectPath(sealed.sha256), seal);
    group.source = sealed;
    ++root.reference_context.generation;
    (void)io.CreateJournal(root.reference_context);
    const auto header = SerializeCommitJournalHeader(root.reference_context);
    root.reference_replay = {header.size(), {}, CommitRecordKind::kNone, crypto::Sha256Of(header)};
    root.journal_inventory = io.StageJournalInventory({root.reference_context, 3U, root.reference_replay}).reference;
    std::filesystem::remove(journal_path);
    const auto sealed_id = select_entry(entry, root.reference_replay);
    with_id_edge(sealed_id);
    publish();
    std::filesystem::rename(f.root / "tables" / "beta", f.root / "tables" / "renamed_beta");
    owner.VerifyRecoveryCheckpointCoverage();
    const Geometry peer_geometry(peer.geometry, peer.schema);
    const auto peer_wal = ChunkWalPath(f.root / "tables" / "renamed_beta", peer_geometry, changed.coord);
    Save(peer_wal, wal);
    retained_entries.clear();
    const auto sealed_facts = DiscoverEvidence(owner, &retained_entries);
    assert(sealed_facts.groups.size() == 1U && sealed_facts.groups.front().selected_seal &&
        sealed_facts.groups.front().live_frames == 1U && sealed_facts.undecided.empty());
    assert(sealed_facts.members[0].checkpoint && sealed_facts.members[1].live_frame && sealed_facts.members[1].checkpoint);
    assert(retained_entries.size() == 1U && retained_entries.front() == entry);

    const auto historical_root = f.root / "chunkdb.groups.history";
    const auto historical_peer = historical_root / "09000000000000000000000000000000";
    std::filesystem::create_directory(historical_root);
    std::filesystem::rename(f.root / "tables" / "renamed_beta", historical_peer);
    const auto historical_manifest = LoadFile(StoreManifestPath(historical_peer));
    const CommitOwnerHistoryEpoch epoch{peer.store_id, historical_manifest.size(), crypto::Sha256Of(historical_manifest)};
    const auto saved_root = root;
    const auto saved_group = group;
    const auto save_inventory = [&](const std::vector<CommitOwnerObjectRef>& transitions) {
        root.recovery_inventory = files.SaveObject(CommitOwnerObjectKind::kRecoveryInventory,
            SerializeCommitOwnerRecoveryInventory({kScope, root.generation, {epoch}, transitions}));
        publish();
    };
    reject("unclaimed history epoch entry");
    save_inventory({});
    const auto historical = DiscoverEvidence(owner);
    assert(historical.members[1].checkpoint && historical.members[1].live_frame &&
        historical.wals.size() == 1U && historical.wals[0].history_only);
    auto wrong_schema = peer;
    wrong_schema.schema = RenameColumn(wrong_schema.schema, "bits", "different");
    Save(StoreManifestPath(historical_peer), SerializeStoreManifest(wrong_schema));
    reject("history manifest");
    Save(StoreManifestPath(historical_peer), historical_manifest);
    const auto history_image_path = ChunkDataPath(historical_peer, peer_geometry, changed.coord);
    const auto history_image = LoadFile(history_image_path);
    auto corrupt_image = history_image;
    corrupt_image.back() ^= 1U;
    Save(history_image_path, corrupt_image);
    reject("image");
    Save(history_image_path, history_image);

    // A completed replacement retains the exact previous and final leaves.
    auto previous = root;
    auto final = root;
    final.generation += 2U;
    const auto historical_key = CommitOwnerCoverageKey{peer.store_id, peer_geometry.dims(), changed.coord};
    const auto prior_image = SerializeChunkImage(peer_geometry, changed.coord, Bytes(peer_geometry.ChunkPayloadBytes(), 5U),
        FullPresenceBitmap(peer_geometry), CheckpointCompression::kNone, 11U, 33U, peer.store_id);
    const CommitOwnerNativeRef prior_ref{CommitOwnerNativeKind::kImage, prior_image.size(), crypto::Sha256Of(prior_image)};
    Save(files.ObjectPath(prior_ref.sha256), prior_image);
    Save(files.ObjectPath(crypto::Sha256Of(history_image)), history_image);
    const CommitOwnerCoverageValue old_leaf{kScope, root.generation, historical_key, CommitOwnerCoverageState::kImage,
        {11U, 33U, 1U}, prior_ref, {}, {}, files.Set(io, CommitOwnerTreeKind::kMembers, {}), {}};
    const auto old_page = object_leaf(CommitOwnerTreeKind::kCoverage, EncodeCommitOwnerCoverageKey(historical_key),
        CommitOwnerObjectKind::kCoverageValue, SerializeCommitOwnerCoverage(old_leaf));
    previous.coverage_tree = files.SetTwo(io, coverage_pages[0], old_page).root;
    CommitOwnerReplacementPlan plan{kScope, previous.generation + 1U,
        files.SaveObject(CommitOwnerObjectKind::kRoot, SerializeCommitOwnerRoot(previous)),
        files.SaveObject(CommitOwnerObjectKind::kRoot, SerializeCommitOwnerRoot(final)),
        {{group.group_id, group.decision_sha256, 1U, historical_key, *old_page.value, *coverage_pages[1].value}}};
    auto plan_ref = files.SaveObject(CommitOwnerObjectKind::kReplacementPlan, SerializeCommitOwnerReplacementPlan(plan));
    root.generation = final.generation + 1U;
    root.id_inventory = io.StageIdInventory({root.reference_context, 4U, root.reference_replay, {}}).reference;
    group.generation = root.generation;
    const auto select_transition_edges = [&](const std::vector<CommitOwnerPage>& transition_pages) {
        if (transition_pages.empty()) {
            group.owners = covered_edges;
            return;
        }
        CommitOwnerPage page;
        page.scope = kScope;
        page.generation = root.generation;
        page.tree = CommitOwnerTreeKind::kOwnerEdges;
        page.node = CommitOwnerNodeKind::kBranch;
        const auto transitions = transition_pages.size() == 1U ? files.SetOne(io, transition_pages[0]) :
            files.SetTwo(io, transition_pages[0], transition_pages[1]);
        page.children = {{coverage_edges[0].prefix.front(), covered_edges.count, covered_edges.owned_bytes, covered_edges.root},
            {transition_pages[0].prefix.front(), transitions.count, transitions.owned_bytes, transitions.root}};
        page.subtree_keys = covered_edges.count + transitions.count;
        page.subtree_bytes += 2U * 72U + covered_edges.owned_bytes + transitions.owned_bytes;
        CommitOwnerSetHasher hash(page.tree);
        for (const auto& edge : coverage_edges) hash.Add(edge.prefix, *edge.value);
        for (const auto& edge : transition_pages) hash.Add(edge.prefix, *edge.value);
        group.owners = {io.StagePage(page).reference, page.subtree_keys, page.subtree_bytes, hash.Finish()};
    };
    const auto transition_page = [&](const CommitOwnerObjectRef& ref, std::uint64_t generation, std::uint64_t ordinal) {
        auto page = edge_page(CommitOwnerTransitionEdge{ref, generation, ordinal});
        page.generation = root.generation;
        return page;
    };
    select_transition_edges({transition_page(plan_ref, plan.generation, 0U)});
    save_inventory({plan_ref});
    reject("selected coverage owner edge has no source membership");

    // The repaired predecessor owns only its two images. The final root
    // introduces the two coverage links and the retained group and ID.
    const auto& alpha = decision.members.front();
    const CommitOwnerCoverageKey alpha_key{alpha.table_epoch, alpha.dims, alpha.coord};
    const auto alpha_leaf = ParseCommitOwnerCoverage(LoadFile(files.ObjectPath(coverage_pages[0].value->sha256)),
        kScope, previous.generation, alpha_key);
    auto previous_alpha = alpha_leaf;
    previous_alpha.covered = files.Set(io, CommitOwnerTreeKind::kMembers, {});
    const auto prior_alpha_page = object_leaf(CommitOwnerTreeKind::kCoverage, EncodeCommitOwnerCoverageKey(alpha_key),
        CommitOwnerObjectKind::kCoverageValue, SerializeCommitOwnerCoverage(previous_alpha));
    const auto alpha_manifest = RecoveryTable();
    const Geometry alpha_geometry(alpha_manifest.geometry, alpha_manifest.schema);
    Save(files.ObjectPath(alpha_leaf.image->sha256),
        LoadFile(ChunkDataPath(f.root / "tables" / "alpha", alpha_geometry, alpha.coord)));
    previous.coverage_tree = files.SetTwo(io, prior_alpha_page, old_page).root;
    previous.group_tree = files.empty.group_tree;
    previous.id_inventory = root.id_inventory;
    plan.previous = files.SaveObject(CommitOwnerObjectKind::kRoot, SerializeCommitOwnerRoot(previous));
    plan.participants.insert(plan.participants.begin(),
        {group.group_id, group.decision_sha256, 0U, alpha_key, *prior_alpha_page.value, *coverage_pages[0].value});
    plan_ref = files.SaveObject(CommitOwnerObjectKind::kReplacementPlan, SerializeCommitOwnerReplacementPlan(plan));
    select_transition_edges({transition_page(plan_ref, plan.generation, 0U), transition_page(plan_ref, plan.generation, 1U)});
    save_inventory({plan_ref});
    assert(DiscoverEvidence(owner).groups.size() == 1U);
    auto wrong_image = prior_image;
    wrong_image.back() ^= 1U;
    Save(files.ObjectPath(prior_ref.sha256), wrong_image);
    reject("image digest differs");
    Save(files.ObjectPath(prior_ref.sha256), prior_image);
    select_transition_edges({});
    save_inventory({plan_ref});
    reject("missing its selected owner edge");

    auto metadata_final = final;
    auto metadata_group = saved_group;
    metadata_group.owners = covered_edges;
    metadata_final.group_tree = files.GroupPage(io, metadata_group);
    metadata_final.id_inventory = root.id_inventory;
    auto metadata_before = final;
    metadata_before.generation -= 2U;
    const CommitOwnerReplacementPlan metadata{kScope, plan.generation,
        files.SaveObject(CommitOwnerObjectKind::kRoot, SerializeCommitOwnerRoot(metadata_before)),
        files.SaveObject(CommitOwnerObjectKind::kRoot, SerializeCommitOwnerRoot(metadata_final)), {}};
    const auto metadata_ref = files.SaveObject(CommitOwnerObjectKind::kReplacementPlan, SerializeCommitOwnerReplacementPlan(metadata));
    save_inventory({metadata_ref});
    owner.VerifyRecoveryCheckpointCoverage();
    auto no_change = metadata_before;
    no_change.generation = metadata_final.generation;
    auto empty_plan = metadata;
    empty_plan.final = files.SaveObject(CommitOwnerObjectKind::kRoot, SerializeCommitOwnerRoot(no_change));
    save_inventory({files.SaveObject(CommitOwnerObjectKind::kReplacementPlan, SerializeCommitOwnerReplacementPlan(empty_plan))});
    reject("metadata-only replacement must change a journal, ID or reference selection");

    auto source_decision = decision;
    source_decision.directory_id = {31U};
    source_decision.id = {32U};
    source_decision.txn = 8U;
    source_decision.members[0].table_epoch = {33U};
    source_decision.members[1].table_epoch = {34U};
    source_decision.versions[0].table_epoch = source_decision.members[0].table_epoch;
    source_decision.versions[1].table_epoch = source_decision.members[1].table_epoch;
    const auto full_pages = coverage_pages;
    const auto full_edges = coverage_edges;
    const auto full_covered_edges = covered_edges;
    for (const bool split : {false, true}) {
        if (split) {
            auto omitted = source_decision.members.front();
            omitted.table_epoch = {36U};
            source_decision.members.push_back(omitted);
            source_decision.versions.push_back({omitted.table_epoch, omitted.revision, "omitted"});
            auto destination = decision;
            destination.request.reset();
            group.decision_sha256 = crypto::Sha256Of(SerializeCommitGroupDecision(destination));
            const auto rewritten = SerializeCommitGroupSeal({destination, group.decision_sha256});
            const auto digest = crypto::Sha256Of(rewritten);
            Save(files.ObjectPath(digest), rewritten);
            group.source = CommitOwnerSealSource{rewritten.size(), digest};
            for (std::size_t i = 0U; i < destination.members.size(); ++i) {
                const auto& member = destination.members[i];
                const CommitOwnerCoverageKey key{member.table_epoch, member.dims, member.coord};
                auto coverage = ParseCommitOwnerCoverage(LoadFile(files.ObjectPath(full_pages[i].value->sha256)),
                    kScope, root.generation, key);
                const CommitOwnerMemberKey member_key{group.group_id, i};
                const CommitOwnerMemberValue value{kScope, files.selected.generation, group.group_id, group.decision_sha256,
                    i, destination.members.size(), key, member.kind, member.revision, member.commit_time_ms, member.schema_version};
                member_refs[i] = files.SaveObject(CommitOwnerObjectKind::kMemberValue, SerializeCommitOwnerMember(value));
                coverage.covered = files.SetOne(io, files.LeafPage(CommitOwnerTreeKind::kMembers,
                    EncodeCommitOwnerMemberKey(member_key), member_refs[i]));
                coverage_pages[i] = object_leaf(CommitOwnerTreeKind::kCoverage, EncodeCommitOwnerCoverageKey(key),
                    CommitOwnerObjectKind::kCoverageValue, SerializeCommitOwnerCoverage(coverage));
                coverage_edges[i] = edge_page(CommitOwnerCoveredEdge{key, *coverage_pages[i].value, i});
                coverage_edges[i].generation = root.generation;
                if (member.kind == CommitGroupMemberKind::kObserved) {
                    const CommitOwnerObservation capsule{kScope, files.selected.generation, value, *coverage.image};
                    group.observations = files.SetOne(io, object_leaf(CommitOwnerTreeKind::kObservations,
                        EncodeCommitOwnerMemberKey(member_key), CommitOwnerObjectKind::kObservation, SerializeCommitOwnerObservation(capsule)));
                }
            }
            group.members = files.Set(io, CommitOwnerTreeKind::kMembers, member_refs);
            root.coverage_tree = files.SetTwo(io, coverage_pages[0], coverage_pages[1]).root;
            covered_edges = files.SetTwo(io, coverage_edges[0], coverage_edges[1]);
        }
        auto source_wal = BuildWalHeader(changed.coord, source_decision.members[1].table_epoch, peer.features, changed.dims);
        AppendRecoveryFrame(source_wal, {source_decision.id, source_decision.members.size(), 1U});
        source_decision.members[1].frame_sha256 = crypto::Sha256Of(std::span(source_wal).subspan(static_cast<std::size_t>(changed.frame_offset)));
        const auto source_decision_digest = crypto::Sha256Of(SerializeCommitGroupDecision(source_decision));
        const auto source_seal = SerializeCommitGroupSeal({source_decision, source_decision_digest});
        const auto source_seal_digest = crypto::Sha256Of(source_seal);
        Save(files.ObjectPath(source_seal_digest), source_seal);
        BackupRecord source_backup;
        for (std::size_t i = 0U; i < decision.versions.size(); ++i) {
            const auto& result = source_decision.versions[i];
            source_backup.tables.push_back({result.table_name, result.table_epoch, result.revision});
        }
        source_backup.files.push_back({Path(kObjects) / files.ObjectPath(source_seal_digest).filename(), source_seal.size(), Crc32(source_seal)});
        const auto seal_only = SerializeBackupRecord(source_backup);
        const CommitOwnerScope source_scope{source_decision.directory_id, {35U}, CommitOwnerRole::kCatalog};
        std::vector<CommitOwnerRestoreWitness> witnesses(source_decision.members.size());
        for (std::size_t i = 0U; i < witnesses.size(); ++i) {
            const auto& from = source_decision.members[i];
            auto source_manifest = RecoveryTable();
            source_manifest.commit_owner = source_scope;
            source_manifest.store_id = from.table_epoch;
            const auto manifest = SerializeStoreManifest(source_manifest);
            const auto manifest_digest = crypto::Sha256Of(manifest);
            Save(files.ObjectPath(manifest_digest), manifest);
            const bool omitted = i >= decision.members.size();
            const auto manifest_path = omitted ? Path("chunkdb.groups.history") / "24000000000000000000000000000000" / kStoreManifestFileName :
                Path("tables") / source_decision.versions[i].table_name / kStoreManifestFileName;
            source_backup.files.push_back({manifest_path, manifest.size(), Crc32(manifest)});
            const Geometry geometry(source_manifest.geometry, source_manifest.schema);
            const auto image = SerializeChunkImage(geometry, from.coord, Bytes(geometry.ChunkPayloadBytes(), 7U),
                FullPresenceBitmap(geometry), CheckpointCompression::kNone, from.revision, from.commit_time_ms, from.table_epoch);
            const CommitOwnerNativeRef image_ref{CommitOwnerNativeKind::kImage, image.size(), crypto::Sha256Of(image)};
            const auto save_proof = [&](CommitOwnerObjectKind kind, const Bytes& bytes) {
                const auto measured = files.SaveObject(kind, bytes);
                source_backup.files.push_back({Path(kObjects) / files.ObjectPath(measured.sha256).filename(), bytes.size(), Crc32(bytes)});
                return measured;
            };
            Save(files.ObjectPath(image_ref.sha256), image);
            source_backup.files.push_back({Path(kObjects) / files.ObjectPath(image_ref.sha256).filename(), image.size(), Crc32(image)});
            const CommitOwnerCoverageKey key{from.table_epoch, from.dims, from.coord};
            const CommitOwnerMemberValue original{source_scope, 1U, source_decision.id, source_decision_digest, i, source_decision.members.size(),
                key, from.kind, from.revision, from.commit_time_ms, from.schema_version};
            const auto raw_member = SerializeCommitOwnerMember(original);
            const auto member_ref = save_proof(CommitOwnerObjectKind::kMemberValue, Bytes(raw_member.begin(), raw_member.end()));
            const auto member_key = EncodeCommitOwnerMemberKey({source_decision.id, i});
            auto page = files.LeafPage(CommitOwnerTreeKind::kMembers, member_key, member_ref);
            page.scope = source_scope;
            page.generation = 1U;
            CommitOwnerSetHasher hasher(page.tree);
            hasher.Add(member_key, member_ref);
            const CommitOwnerSet covered{save_proof(CommitOwnerObjectKind::kPage, SerializeCommitOwnerPage(page)),
                1U, page.subtree_bytes, hasher.Finish()};
            const CommitOwnerCoverageValue coverage{source_scope, 1U, key, CommitOwnerCoverageState::kImage,
                {from.revision, from.commit_time_ms, from.schema_version}, image_ref, {}, {}, covered, {}};
            witnesses[i] = {omitted ? kOmittedRestoreOrdinal : i, manifest.size(), manifest_digest,
                save_proof(CommitOwnerObjectKind::kCoverageValue, SerializeCommitOwnerCoverage(coverage))};
        }
        const auto backup = SerializeBackupRecord(source_backup);
        const auto backup_digest = crypto::Sha256Of(backup);
        Save(files.ObjectPath(backup_digest), backup);
        CommitOwnerRestoreProvenance provenance{kScope, plan.generation, backup.size(), backup_digest,
            source_decision.directory_id, source_decision.id, decision.id, {source_seal.size(), source_seal_digest},
            group.decision_sha256, source_decision.txn, decision.txn, {}};
        const auto select_provenance = [&] {
            const auto page = [&](std::size_t ordinal, const CommitOwnerObjectRef& next) {
                return files.SaveObject(CommitOwnerObjectKind::kRestoreWitnessPage, SerializeCommitOwnerRestoreWitnessPage(
                    {kScope, provenance.generation, ordinal, next, {witnesses[ordinal]}}));
            };
            provenance.witnesses = {};
            for (std::size_t i = witnesses.size(); i != 0U; --i) provenance.witnesses = page(i - 1U, provenance.witnesses);
            const auto ref = files.SaveObject(CommitOwnerObjectKind::kRestoreProvenance, SerializeCommitOwnerRestoreProvenance(provenance));
            select_transition_edges({transition_page(ref, provenance.generation, 0U), transition_page(ref, provenance.generation, 1U)});
            save_inventory({ref});
        };
        provenance.backup_bytes = seal_only.size();
        provenance.backup_sha256 = crypto::Sha256Of(seal_only);
        Save(files.ObjectPath(provenance.backup_sha256), seal_only);
        select_provenance();
        reject("restore witness is absent from or differs from the backup inventory");
        provenance.backup_bytes = backup.size();
        provenance.backup_sha256 = backup_digest;
        select_provenance();
        std::size_t superseded = 0U;
        const auto admitted = owner.AdmitRecoveryPlan({
            .group = [&](const auto& value) { superseded += value.outcome == CommitGroupRecoveryOutcome::kSuperseded ? 1U : 0U; },
            .member = [](const auto& member) { assert(member.checkpoint && !member.replay); },
            .undecided_frame = [](const auto&) { assert(false); },
            .wal = [](const auto&) {},
            .cut = [](const auto&) { assert(false); },
        });
        owner.ValidateRecoveryInputs(admitted);
        assert(superseded == 1U);
        auto wrong_backup = backup;
        wrong_backup.back() ^= 1U;
        Save(files.ObjectPath(backup_digest), wrong_backup);
        reject("restore backup inventory raw digest differs");
        Save(files.ObjectPath(backup_digest), backup);
        if (split) {
            witnesses.back().coverage = {};
            select_provenance();
            reject("restore source member lacks a coverage witness");
        } else {
            std::swap(witnesses[0].destination_ordinal, witnesses[1].destination_ordinal);
            select_provenance();
            reject("restore provenance member or epoch mapping differs");
        }
    }

    coverage_pages = full_pages;
    coverage_edges = full_edges;
    covered_edges = full_covered_edges;
    group = saved_group;
    root = saved_root;
    publish();
    std::filesystem::rename(historical_peer, f.root / "tables" / "renamed_beta");
    std::filesystem::remove(historical_root);

    auto conflicting_frame = BuildWalHeader(changed.coord, peer.store_id, peer.features, changed.dims);
    AppendRecoveryFrame(conflicting_frame, {decision.id, decision.members.size(), 1U}, 8U);
    Save(peer_wal, conflicting_frame);
    const auto conflict = snapshot();
    RejectWith("identity or exact frame differs", [&] { (void)DiscoverEvidence(owner); });
    assert(snapshot() == conflict);
    Save(peer_wal, wal);
    const auto history = f.root / "historical-beta";
    std::filesystem::rename(f.root / "tables" / "renamed_beta", history);
    const auto missing_epoch = snapshot();
    RejectWith("epoch has no admitted managed table", [&] { (void)DiscoverEvidence(owner); });
    assert(snapshot() == missing_epoch);
    std::filesystem::rename(history, f.root / "tables" / "renamed_beta");

    const auto full_coverage = root.coverage_tree;
    const auto id_page = edge_page(sealed_id);
    root.coverage_tree = files.empty.coverage_tree;
    group.durability = CommitOwnerDurabilityProof::kUnsettled;
    group.owners = files.SetOne(io, id_page);
    publish();
    reject("complete checkpoint coverage is missing a member proof");

    // The observed member's capsule alone cannot replace its checkpoint link.
    group.durability = CommitOwnerDurabilityProof::kCompleteCoverage;
    root.coverage_tree = io.StagePage(coverage_pages[1]).reference;
    group.owners = files.SetTwo(io, coverage_edges[1], id_page);
    publish();
    reject("complete checkpoint coverage is missing a member proof");

    root.coverage_tree = full_coverage;
    with_id_edge(select_entry(different, root.reference_replay));
    publish();
    reject("retained ID decision binding");

    // Without the ID edge or a complete-coverage claim, the observed member
    // can use its capsule while the changed member uses checkpoint coverage.
    root.id_inventory = io.StageIdInventory({root.reference_context, 3U, root.reference_replay, {}}).reference;
    root.coverage_tree = io.StagePage(coverage_pages[1]).reference;
    group.owners = files.SetOne(io, coverage_edges[1]);
    group.durability = CommitOwnerDurabilityProof::kUnsettled;
    publish();
    const auto retired = snapshot();
    owner.VerifyRecoveryCheckpointCoverage();
    const auto capsule = owner.VerifyRecoveryObservation("alpha", {group.group_id, 0U});
    assert(capsule && capsule->member.revision == decision.members[0].revision);
    const auto observed = DiscoverEvidence(owner);
    assert(observed.members[0].native_observation && observed.members[1].checkpoint);
    assert(snapshot() == retired);
    f.Sentinel();
}

void RecoverySelectedObservations() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const RecoveryObservationFixture files(f.root, PrepareRecoveryFixture(f.root, owner), io);
    const CommitOwnerMemberKey key{kRecoveryGroup, 0U};
    const auto find = [&] { return owner.FindRecoveryObservation(key); };
    RejectWith("requires an ACTIVE owner", [&] { (void)find(); });
    Save(f.root / kRoot, SerializeCommitOwnerRoot(files.empty));
    assert(!find());
    const auto select = [&](const CommitOwnerRoot& root) { Save(f.root / kRoot, SerializeCommitOwnerRoot(root)); };
    select(files.selected);
    assert(find() == files.capsules[0]);
    assert(owner.FindRecoveryObservation({kRecoveryGroup, 1U}) == files.capsules[1]);
    assert(!owner.FindRecoveryObservation({{7U}, 0U}));
    RejectWith("outside the selected member set", [&] { (void)owner.FindRecoveryObservation({kRecoveryGroup, 2U}); });
    const CommitGroupCoordinator reader(f.root, kScope);
    RejectWith("requires the exclusive writer", [&] { (void)reader.FindRecoveryObservation(key); });
    RejectWith("nonempty owner trees", [&] { (void)owner.AdmitSelection(files.selected); });

    auto bad = files.selected;
    bad.reference_replay = files.empty.reference_replay;
    select(bad);
    RejectWith("past the selected reference replay cut", [&] { (void)find(); });
    bad.journal_inventory = files.empty.journal_inventory;
    select(bad);
    RejectWith("differs from the certified decision", [&] { (void)find(); });
    auto group = files.group;
    const auto source = std::get<CommitOwnerJournalRecord>(group.source);
    group.source = CommitOwnerSealSource{source.bytes + 108U, {0xABU}};
    bad = files.selected;
    bad.group_tree = files.GroupPage(io, group);
    select(bad);
    RejectWith("missing selected commit group seal", [&] { (void)find(); });

    group = files.group;
    group.observations.sha256.front() ^= 1U;
    bad.group_tree = files.GroupPage(io, group);
    select(bad);
    RejectWith("set digest or count differs", [&] { (void)find(); });

    group = files.group;
    group.observations = files.Set(io, CommitOwnerTreeKind::kObservations, {});
    bad.group_tree = files.GroupPage(io, group);
    select(bad);
    RejectWith("selected observation capsule is missing", [&] { (void)find(); });

    group = files.group;
    auto page = io.ReadPage(group.members.root, CommitOwnerTreeKind::kMembers, group.generation).value;
    page.children.back().page = page.children.front().page;
    group.members.root = io.StagePage(page).reference;
    bad.group_tree = files.GroupPage(io, group);
    select(bad);
    RejectWith("child prefix, context or digest binding", [&] { (void)find(); });

    auto capsule = files.capsules[0];
    ++capsule.member.commit_time_ms;
    auto refs = files.capsule_refs;
    refs[0] = files.SaveObject(CommitOwnerObjectKind::kObservation, SerializeCommitOwnerObservation(capsule));
    group = files.group;
    group.observations = files.Set(io, CommitOwnerTreeKind::kObservations, refs);
    bad.group_tree = files.GroupPage(io, group);
    select(bad);
    RejectWith("original observation membership binding", [&] { (void)find(); });

    auto member_refs = files.member_refs;
    member_refs[0] = files.SaveObject(CommitOwnerObjectKind::kMemberValue, SerializeCommitOwnerMember(capsule.member));
    group.members = files.Set(io, CommitOwnerTreeKind::kMembers, member_refs);
    bad.group_tree = files.GroupPage(io, group);
    select(bad);
    RejectWith("covered member producing binding", [&] { (void)find(); });

    select(files.selected);
    const auto path = files.ObjectPath(files.capsule_refs[0].sha256);
    const auto capsule_bytes = LoadFile(path);
    auto damaged = capsule_bytes;
    damaged.back() ^= 1U;
    Save(path, damaged);
    RejectWith("object raw digest mismatch", [&] { (void)find(); });
    assert(LoadFile(path) == damaged);
    Save(path, capsule_bytes);
    assert(find() == files.capsules[0]);
    f.Sentinel();
}

void RecoverySealedObservation() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const auto table_path = f.root / "tables" / "alpha";
    const auto table = RecoveryTable();
    const Geometry geometry(table.geometry, table.schema);
    const auto coord = kRecoveryCoords[0];
    const auto image = SerializeChunkImage(geometry, coord, Bytes(geometry.ChunkPayloadBytes(), 7U),
        FullPresenceBitmap(geometry), CheckpointCompression::kNone, 12U, 34U, kRecoveryEpoch);
    const CommitOwnerNativeRef image_ref{CommitOwnerNativeKind::kImage, image.size(), crypto::Sha256Of(image)};
    const RecoveryObservationFixture files(f.root, PrepareRecoveryFixture(f.root, owner), io, image_ref);
    const auto old_source = std::get<CommitOwnerJournalRecord>(files.group.source);
    const auto old_journal_path = Leaf(f.root, old_source.context);
    const auto old_journal = LoadFile(old_journal_path);
    const auto decision = ParseCommitGroupDecision(std::span(old_journal).subspan(static_cast<std::size_t>(old_source.offset),
        static_cast<std::size_t>(old_source.bytes)), kScope.directory_id);
    const auto seal = SerializeCommitGroupSeal({decision, old_source.sha256});
    const CommitOwnerSealSource source{seal.size(), crypto::Sha256Of(seal)};
    const auto seal_path = files.ObjectPath(source.sha256);

    auto root = files.selected;
    ++root.reference_context.generation;
    (void)io.CreateJournal(root.reference_context);
    const auto journal = SerializeCommitJournalHeader(root.reference_context);
    root.reference_replay = {journal.size(), {}, CommitRecordKind::kNone, crypto::Sha256Of(journal)};
    root.journal_inventory = io.StageJournalInventory({root.reference_context, 3U, root.reference_replay}).reference;
    root.id_inventory = io.StageIdInventory({root.reference_context, 2U, root.reference_replay, {}}).reference;
    std::filesystem::remove(old_journal_path);
    auto group = files.group;
    group.source = source;
    group.durability = CommitOwnerDurabilityProof::kCompleteCoverage;
    const auto select = [&] {
        root.group_tree = files.GroupPage(io, group);
        Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
    };
    select();
    const CommitOwnerMemberKey key{kRecoveryGroup, 0U};
    const auto find = [&] { return owner.FindRecoveryObservation(key); };
    const auto verify = [&] { return owner.VerifyRecoveryObservation("alpha", key); };
    RejectWith("missing selected commit group seal", [&] { (void)find(); });
    Save(seal_path, std::span(seal).first(seal.size() - 1U));
    RejectWith("seal measured extent mismatch", [&] { (void)find(); });
    Save(seal_path, seal);
    assert(find() == files.capsules[0]);
    const auto image_path = ChunkDataPath(table_path, geometry, coord);
    RejectWith("missing observation image", [&] { (void)verify(); });
    std::filesystem::create_directories(image_path.parent_path());
    Save(image_path, image);
    assert(verify() == files.capsules[0] && !std::filesystem::exists(old_journal_path));

    auto other = decision;
    ++other.created_ms;
    const auto other_decision = SerializeCommitGroupDecision(other);
    const auto other_seal = SerializeCommitGroupSeal({other, crypto::Sha256Of(other_decision)});
    assert(other_seal.size() == seal.size());
    Save(seal_path, other_seal);
    RejectWith("seal raw digest mismatch", [&] { (void)find(); });
    Save(seal_path, seal);
    group.source = CommitOwnerSealSource{other_seal.size(), crypto::Sha256Of(other_seal)};
    Save(files.ObjectPath(std::get<CommitOwnerSealSource>(group.source).sha256), other_seal);
    select();
    RejectWith("complete decision/member/observation binding", [&] { (void)find(); });
    group.source = source;
    select();

    const auto journal_path = Leaf(f.root, root.reference_context);
    Append(journal_path, std::span(old_journal).subspan(static_cast<std::size_t>(old_source.offset),
        static_cast<std::size_t>(old_source.bytes)));
    assert(verify() == files.capsules[0]);
    Save(journal_path, journal);
    Append(journal_path, other_decision);
    RejectWith("seal conflicts with a live journal decision", [&] { (void)find(); });
    Save(journal_path, journal);
#ifndef _WIN32
    {
        const auto displaced = f.root / "displaced-seal";
        struct ResetObserver {
            ~ResetObserver() { SetRecoveryObservationJournalRecheckObserverForTests({}); }
        } reset;
        SetRecoveryObservationJournalRecheckObserverForTests([&] {
            std::filesystem::rename(seal_path, displaced);
            Save(seal_path, seal);
        });
        RejectWith("path generation changed", [&] { (void)verify(); });
        assert(LoadFile(displaced) == seal && LoadFile(seal_path) == seal);
    }
#endif

    // A seal supplies membership for an ordinary observation prefix, but the
    // retired record's journal position cannot order a GROUP dependency.
    const auto wal_path = ChunkWalPath(table_path, geometry, coord);
    const auto base_image = SerializeChunkImage(geometry, coord, Bytes(geometry.ChunkPayloadBytes(), 3U),
        FullPresenceBitmap(geometry), CheckpointCompression::kNone, 11U, 33U, kRecoveryEpoch);
    const CommitOwnerImageBase image_base{{11U, 33U, 1U},
        {CommitOwnerNativeKind::kImage, base_image.size(), crypto::Sha256Of(base_image)}};
    Save(image_path, base_image);
    const auto select_wal = [&](const Bytes& wal) {
        Save(wal_path, wal);
        auto capsule = files.capsules[0];
        capsule.source = CommitOwnerObservationWal{image_base,
            {CommitOwnerNativeKind::kWalPrefix, wal.size(), crypto::Sha256Of(wal)}};
        auto refs = files.capsule_refs;
        refs[0] = files.SaveObject(CommitOwnerObjectKind::kObservation, SerializeCommitOwnerObservation(capsule));
        group.observations = files.Set(io, CommitOwnerTreeKind::kObservations, refs);
        select();
        return capsule;
    };
    auto wal = BuildWalHeader(coord, kRecoveryEpoch, table.features);
    {
        WalFrameBuilder frame(&wal, 1U);
        const std::uint8_t value = 7U;
        frame.AppendSpan(0U, &value, 1U);
        (void)frame.Finish(12U, 34U);
    }
    const auto ordinary = select_wal(wal);
    assert(verify() == ordinary);
    const auto header_bytes = ChunkWalHeaderBytes(geometry.dims());
    auto grouped = BuildWalHeader(coord, kRecoveryEpoch, table.features);
    AppendRecoveryFrame(grouped, {{5U}, 1U, 0U}, 7U, 10U);
    grouped.insert(grouped.end(), wal.begin() + static_cast<std::ptrdiff_t>(header_bytes), wal.end());
    (void)select_wal(grouped);
    RejectWith("sealed observation WAL needs ordered GROUP dependency admission", [&] { (void)verify(); });
    assert(LoadFile(wal_path) == grouped && LoadFile(image_path) == base_image && LoadFile(seal_path) == seal);
    f.Sentinel();
}

void RecoveryObservationNativeSources() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const RecoveryObservationFixture files(f.root, PrepareRecoveryFixture(f.root, owner), io);
    const auto table_path = f.root / "tables" / "alpha";
    const auto table = RecoveryTable();
    const Geometry geometry(table.geometry, table.schema);
    const auto& member = files.members[0];
    const auto coord = member.coverage.coord;
    const auto key = CommitOwnerMemberKey{kRecoveryGroup, 0U};
    const auto image_path = ChunkDataPath(table_path, geometry, coord);
    const auto find = [&] { return owner.VerifyRecoveryObservation("alpha", key); };
    const auto select_source = [&](const CommitOwnerObservationSource& source) { return files.SelectFirstSource(io, source); };
    const auto serialize_image = [&](std::uint64_t revision) {
        return SerializeChunkImage(geometry, coord, Bytes(geometry.ChunkPayloadBytes(), 7U), FullPresenceBitmap(geometry),
            CheckpointCompression::kNone, revision, member.commit_time_ms, kRecoveryEpoch);
    };
    const auto image_ref = [](const Bytes& image) {
        return CommitOwnerNativeRef{CommitOwnerNativeKind::kImage, image.size(), crypto::Sha256Of(image)};
    };
    const auto image = serialize_image(member.revision);
    const auto observed_image = select_source(image_ref(image));
    RejectWith("missing observation image", [&] { (void)find(); });
    std::filesystem::create_directories(image_path.parent_path());
    Save(image_path, image);
    assert(find() == observed_image);

    auto other = table;
    other.store_id[0] ^= 1U;
    const auto other_path = table_path.parent_path() / "beta";
    std::filesystem::create_directory(other_path);
    Save(StoreManifestPath(other_path), SerializeStoreManifest(other));
    RejectWith("scope, epoch or dimensions differ", [&] { (void)owner.VerifyRecoveryObservation("beta", key); });

    const auto newer = serialize_image(member.revision + 1U);
    assert(newer.size() == image.size());
    Save(image_path, newer);
    RejectWith("observation image digest differs", [&] { (void)find(); });
    (void)select_source(image_ref(newer));
    RejectWith("observation image producing identity differs", [&] { (void)find(); });
    auto damaged = image;
    damaged.back() ^= 1U;
    Save(image_path, damaged);
    (void)select_source(image_ref(damaged));
    RejectWith("checksum mismatch", [&] { (void)find(); });
    assert(LoadFile(image_path) == damaged);
    std::filesystem::remove(image_path);

    const auto large = geometry.ChunkToLarge(coord);
    const auto copied_record = SerializeChunkIndexRecord({.kind = ChunkIndexKind::kDeleted, .coord = coord,
        .revision = member.revision, .commit_time_ms = member.commit_time_ms, .schema_version = member.schema_version},
        geometry, large);
    const auto [proof, original_inventory] = RecoveryRetainedProof(geometry, large, copied_record);
    const auto inventory_path = table_path / "chunkdb.index";
    const auto log_path = image_path.parent_path() / "chunkdb.index";
    Save(inventory_path, original_inventory);
    Save(log_path, std::span(proof.log_header).first(static_cast<std::size_t>(proof.record_offset)));
    Append(log_path, copied_record);
    const auto observed_empty = select_source(proof);
    assert(find() == observed_empty);

    // Replace the live cut and remove its retired shard. The copy survives.
    const auto replacement = RecoveryIndexInventory({.table_id = kRecoveryEpoch, .dims = geometry.dims(), .generation = 2U});
    Save(inventory_path, replacement);
    std::filesystem::remove(log_path);
    assert(find() == observed_empty);
    assert(LoadFile(inventory_path) == replacement && !std::filesystem::exists(image_path) && !std::filesystem::exists(log_path));
    auto wrong_shard = large;
    ++wrong_shard.x;
    (void)select_source(RecoveryRetainedProof(geometry, wrong_shard, copied_record).first);
    RejectWith("index belongs to another large chunk", [&] { (void)find(); });
    f.Sentinel();
}

void RecoveryObservationWalSources() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const RecoveryObservationFixture files(f.root, PrepareRecoveryFixture(f.root, owner), io);
    const auto table_path = f.root / "tables" / "alpha";
    auto table = RecoveryTable();
    table.features.incompat |= kFeatureFeedSlots;
    Save(StoreManifestPath(table_path), SerializeStoreManifest(table));
    const Geometry geometry(table.geometry, table.schema);
    const auto& member = files.members[0];
    const auto coord = member.coverage.coord;
    const CommitOwnerMemberKey key{kRecoveryGroup, 0U};
    const auto wal_path = ChunkWalPath(table_path, geometry, coord);
    const auto image_path = ChunkDataPath(table_path, geometry, coord);
    const auto inventory_path = table_path / "chunkdb.index";
    const auto find = [&] { return owner.VerifyRecoveryObservation("alpha", key); };
    const auto choose = [&](std::span<const std::uint8_t> prefix, const CommitOwnerObservationBase& base = CommitOwnerNeverWrittenBase{}) {
        return files.SelectFirstSource(io, CommitOwnerObservationWal{base,
            {CommitOwnerNativeKind::kWalPrefix, prefix.size(), crypto::Sha256Of(prefix)}});
    };
    const auto make_wal = [&](std::uint64_t revision, std::uint64_t time, std::uint8_t value) {
        auto bytes = BuildWalHeader(coord, kRecoveryEpoch, table.features);
        WalFrameBuilder frame(&bytes, member.schema_version);
        frame.AppendSpan(0U, &value, 1U);
        const std::uint8_t present = 1U;
        frame.AppendSpan(static_cast<std::uint32_t>(geometry.ChunkPayloadBytes()), &present, 1U);
        (void)frame.Finish(revision, time);
        return bytes;
    };
    const auto prefix = make_wal(member.revision, member.commit_time_ms, 7U);
    const auto ordinary = choose(prefix);
    assert(owner.FindRecoveryObservation(key) == ordinary);
    RejectWith("missing observation WAL", [&] { (void)find(); });
    std::filesystem::create_directories(wal_path.parent_path());
    const auto inventory = RecoveryIndexInventory({.table_id = kRecoveryEpoch, .dims = geometry.dims()});
    Save(inventory_path, inventory);
    const auto short_prefix = std::span(prefix).first(prefix.size() - 1U);
    Save(wal_path, short_prefix);
    RejectWith("shorter than its prefix", [&] { (void)find(); });
    Save(wal_path, prefix);
    const Bytes suffix{'x'};
    Append(wal_path, suffix);
    const auto original = LoadFile(wal_path);
    assert(find() == ordinary && LoadFile(wal_path) == original);
    (void)choose(short_prefix);
    RejectWith("invalid frame extent", [&] { (void)find(); });
    (void)choose(std::span(prefix).first(ChunkWalHeaderBytes(geometry.dims())));
    RejectWith("producing identity differs", [&] { (void)find(); });

    const auto changed = make_wal(member.revision, member.commit_time_ms, 8U);
    assert(changed.size() == prefix.size());
    (void)choose(prefix);
    Save(wal_path, changed);
    RejectWith("prefix digest differs", [&] { (void)find(); });
    const auto wrong_identity = make_wal(member.revision, member.commit_time_ms + 1U, 7U);
    Save(wal_path, wrong_identity);
    (void)choose(wrong_identity);
    RejectWith("producing identity differs", [&] { (void)find(); });

    const CommitOwnerIdentity older{member.revision - 1U, member.commit_time_ms - 1U, member.schema_version};
    const auto image = SerializeChunkImage(geometry, coord, Bytes(geometry.ChunkPayloadBytes(), 3U), FullPresenceBitmap(geometry),
        CheckpointCompression::kNone, older.revision, older.commit_time_ms, kRecoveryEpoch);
    const CommitOwnerImageBase image_base{older, {CommitOwnerNativeKind::kImage, image.size(), crypto::Sha256Of(image)}};
    Save(wal_path, prefix);
    const auto with_image = choose(prefix, image_base);
    RejectWith("missing observation WAL base image", [&] { (void)find(); });
    Save(image_path, image);
    assert(find() == with_image);
    (void)choose(prefix);
    RejectWith("base conflicts with a canonical image", [&] { (void)find(); });

    // A structurally valid GC reset cannot produce a state from a populated image.
    auto gc = BuildWalHeader(coord, kRecoveryEpoch, table.features);
    WalFrameBuilder reset(&gc, member.schema_version, {}, {}, true);
    const Bytes empty(geometry.ChunkPayloadBytes());
    const Bytes absent(ChunkPresenceBitmapBytes(geometry));
    reset.AppendSpan(0U, empty.data(), empty.size());
    reset.AppendSpan(static_cast<std::uint32_t>(empty.size()), absent.data(), absent.size());
    (void)reset.Finish(member.revision, member.commit_time_ms);
    Save(wal_path, gc);
    (void)choose(gc, image_base);
    RejectWith("frame_gc_present_state", [&] { (void)find(); });
    auto grouped = BuildWalHeader(coord, kRecoveryEpoch, table.features);
    AppendRecoveryFrame(grouped, {{5U}, 1U, 0U}, 7U, older.revision - 1U);
    grouped.insert(grouped.end(), prefix.begin() + static_cast<std::ptrdiff_t>(ChunkWalHeaderBytes(geometry.dims())), prefix.end());
    (void)choose(grouped, image_base);
    Save(wal_path, grouped);
    RejectWith("WAL group frame requires directory admission", [&] { (void)find(); });
    const auto header_bytes = ChunkWalHeaderBytes(geometry.dims());
    grouped.resize(header_bytes);
    AppendRecoveryFrame(grouped, {kRecoveryGroup, files.members.size(), 0U}, 7U, older.revision - 1U);
    grouped.insert(grouped.end(), prefix.begin() + static_cast<std::ptrdiff_t>(header_bytes), prefix.end());
    (void)choose(grouped, image_base);
    Save(wal_path, grouped);
    RejectWith("group decision is not earlier than the observation", [&] { (void)find(); });

    std::filesystem::remove(image_path);
    Save(wal_path, prefix);
    const auto shard = geometry.ChunkToLarge(coord);
    const auto record = SerializeChunkIndexRecord({.kind = ChunkIndexKind::kDeleted, .coord = coord,
        .revision = older.revision, .commit_time_ms = older.commit_time_ms, .schema_version = older.schema_version}, geometry, shard);
    const auto [retained, retained_inventory] = RecoveryRetainedProof(geometry, shard, record);
    const auto with_retained = choose(prefix, retained);
    assert(find() == with_retained && LoadFile(inventory_path) == inventory);
    const auto shard_log = image_path.parent_path() / "chunkdb.index";
    Save(inventory_path, retained_inventory);
    Save(shard_log, std::span(retained.log_header).first(static_cast<std::size_t>(retained.record_offset)));
    Append(shard_log, record);
    (void)choose(prefix);
    RejectWith("base conflicts with a committed empty boundary", [&] { (void)find(); });

    const auto intent = ConditionalIntentPath(table_path, geometry, coord);
    std::filesystem::create_directories(intent.parent_path());
    Save(intent, Bytes{1U});
    (void)choose(prefix, retained);
    RejectWith("conditional intent needs recovery", [&] { (void)find(); });
    std::filesystem::remove(intent);
    const auto txn_path = TxnIntentPath(table_path, member.revision);
    Save(txn_path, SerializeTxnIntent({.state = TxnIntentState::kRollback, .version = member.revision,
        .entries = {{coord, ChunkWalHeaderBytes(geometry.dims())}}}, geometry.dims(), kRecoveryEpoch));
    RejectWith("transaction intent needs recovery", [&] { (void)find(); });
    std::filesystem::remove(txn_path);
    assert(find() == with_retained && LoadFile(wal_path) == prefix);
    f.Sentinel();
}

void RecoveryObservationGroupedWal() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const auto staged = PrepareRecoveryFixture(f.root, owner);
    const auto table_path = f.root / "tables" / "alpha";
    const auto table = RecoveryTable();
    const Geometry geometry(table.geometry, table.schema);
    const auto inventory_path = table_path / "chunkdb.index";
    Save(inventory_path, RecoveryIndexInventory({.table_id = kRecoveryEpoch, .dims = geometry.dims()}));

    CommitGroupDecision dependency;
    dependency.directory_id = kScope.directory_id;
    dependency.id = {5U};
    dependency.durability = CommitGroupDurability::kSynced;
    dependency.versions.push_back({kRecoveryEpoch, 12U, "old_alpha"});
    const auto ordinary = [&](const ChunkCoord& coord, std::uint8_t value) {
        auto bytes = BuildWalHeader(coord, kRecoveryEpoch, table.features);
        WalFrameBuilder prior(&bytes, 1U);
        prior.AppendSpan(0U, &value, 1U);
        const std::uint8_t present = 1U;
        prior.AppendSpan(static_cast<std::uint32_t>(geometry.ChunkPayloadBytes()), &present, 1U);
        (void)prior.Finish(10U, 30U);
        return bytes;
    };
    std::array<Path, kRecoveryCoords.size()> paths{};
    std::array<Bytes, kRecoveryCoords.size()> wals{};
    for (std::size_t i = 0U; i < kRecoveryCoords.size(); ++i) {
        const auto coord = kRecoveryCoords[i];
        auto& wal = wals[i];
        wal = ordinary(coord, 3U);
        CommitGroupMember member;
        member.table_epoch = kRecoveryEpoch;
        member.coord = coord;
        member.revision = 12U;
        member.commit_time_ms = 34U;
        member.schema_version = 1U;
        member.frame_offset = wal.size();
        member.wal_before_bytes = member.frame_offset;
        member.certified_prefix = {wal.size(), crypto::Sha256Of(wal)};
        AppendRecoveryFrame(wal, {dependency.id, kRecoveryCoords.size(), i});
        member.frame_bytes = wal.size() - member.frame_offset;
        member.frame_sha256 = crypto::Sha256Of(std::span(wal).subspan(static_cast<std::size_t>(member.frame_offset)));
        dependency.members.push_back(member);
        paths[i] = ChunkWalPath(table_path, geometry, coord);
        std::filesystem::create_directories(paths[i].parent_path());
        Save(paths[i], wal);
    }
    const std::array earlier{SerializeCommitGroupDecision(dependency)};
    const RecoveryObservationFixture files(f.root, staged, io, {}, earlier);
    const auto capsule = files.SelectFirstSource(io, CommitOwnerObservationWal{CommitOwnerNeverWrittenBase{},
        {CommitOwnerNativeKind::kWalPrefix, wals[0].size(), crypto::Sha256Of(wals[0])}});
    const auto find = [&] { return owner.VerifyRecoveryObservation("alpha", {kRecoveryGroup, 0U}); };
    assert(find() == capsule);

    std::filesystem::remove(paths[1]);
    RejectWith("missing live members", [&] { (void)find(); });
    assert(!std::filesystem::exists(paths[1]));
    const auto peer_offset = static_cast<std::size_t>(dependency.members[1].frame_offset);
    auto wrong_peer = wals[1];
    wrong_peer.resize(peer_offset);
    AppendRecoveryFrame(wrong_peer, {dependency.id, kRecoveryCoords.size(), 1U}, 8U);
    Save(paths[1], wrong_peer);
    RejectWith("exact frame differs from decision", [&] { (void)find(); });

    auto wrong_prefix = ordinary(kRecoveryCoords[1], 8U);
    assert(wrong_prefix.size() == peer_offset);
    const auto& peer = wals[1];
    wrong_prefix.insert(wrong_prefix.end(), peer.begin() + static_cast<std::ptrdiff_t>(peer_offset), peer.end());
    Save(paths[1], wrong_prefix);
    RejectWith("certified WAL prefix digest differs during replay", [&] { (void)find(); });
    assert(LoadFile(paths[0]) == wals[0] && LoadFile(paths[1]) == wrong_prefix);

    Save(paths[1], peer);
    const auto image_path = ChunkDataPath(table_path, geometry, kRecoveryCoords[1]);
    const auto image = SerializeChunkImage(geometry, kRecoveryCoords[1], Bytes(geometry.ChunkPayloadBytes(), 3U),
        FullPresenceBitmap(geometry), CheckpointCompression::kNone, 10U, 30U, kRecoveryEpoch);
    Save(image_path, image);
    RejectWith("empty rollback anchor conflicts with a canonical image", [&] { (void)find(); });
    assert(LoadFile(image_path) == image && LoadFile(paths[1]) == peer);
    std::filesystem::remove(image_path);
    assert(find() == capsule);

    const auto original_root = owner.ReadOwner()->value;
    const auto journal_path = Leaf(f.root, original_root.reference_context);
    auto relaxed_journal = LoadFile(journal_path);
    dependency.durability = CommitGroupDurability::kRelaxed;
    const auto relaxed_decision = SerializeCommitGroupDecision(dependency);
    assert(kCommitJournalHeaderBytes + relaxed_decision.size() == std::get<CommitOwnerJournalRecord>(files.group.source).offset);
    std::copy(relaxed_decision.begin(), relaxed_decision.end(), relaxed_journal.begin() + kCommitJournalHeaderBytes);
    Save(journal_path, relaxed_journal);
    auto relaxed_root = original_root;
    relaxed_root.reference_replay.sha256 = crypto::Sha256Of(relaxed_journal);
    relaxed_root.journal_inventory = io.StageJournalInventory({relaxed_root.reference_context, 3U, relaxed_root.reference_replay}).reference;
    Save(f.root / kRoot, SerializeCommitOwnerRoot(relaxed_root));
    assert(find() == capsule);
    assert(LoadFile(journal_path) == relaxed_journal && LoadFile(paths[0]) == wals[0] && LoadFile(paths[1]) == peer);

    const auto observed_record = std::get<CommitOwnerJournalRecord>(files.group.source);
    Append(journal_path, Receipt(kRecoveryGroup, std::span(relaxed_journal).subspan(static_cast<std::size_t>(observed_record.offset))));
    const auto settled_journal = LoadFile(journal_path);
    const CommitJournalCut settled_cut{settled_journal.size(), kRecoveryGroup, CommitRecordKind::kReceipt,
        crypto::Sha256Of(settled_journal)};
    relaxed_root.journal_inventory = io.StageJournalInventory({relaxed_root.reference_context, 4U, settled_cut}).reference;
    Save(f.root / kRoot, SerializeCommitOwnerRoot(relaxed_root));
    RejectWith("dependency lacks earlier certified durability", [&] { (void)find(); });
    assert(LoadFile(journal_path) == settled_journal && LoadFile(paths[0]) == wals[0] && LoadFile(paths[1]) == peer);
    f.Sentinel();
}

void RecoveryObservationDependencyChain() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const auto staged = PrepareRecoveryFixture(f.root, owner);
    const auto table_path = f.root / "tables" / "alpha";
    const auto table = RecoveryTable();
    const Geometry geometry(table.geometry, table.schema);
    constexpr std::array<ChunkCoord, 3U> coords{{kRecoveryCoords[0], kRecoveryCoords[1], {2, 0}}};
    std::array<Bytes, coords.size()> wals;
    std::array<Path, coords.size()> paths;
    for (std::size_t i = 0U; i < coords.size(); ++i) {
        paths[i] = ChunkWalPath(table_path, geometry, coords[i]);
        wals[i] = BuildWalHeader(coords[i], kRecoveryEpoch, table.features);
    }
    const auto add_group = [&](const CommitGroupId& id, CommitGroupDurability mode,
                               std::uint64_t revision, const std::array<std::size_t, 2U>& members) {
        CommitGroupDecision decision;
        decision.directory_id = kScope.directory_id;
        decision.id = id;
        decision.durability = mode;
        decision.versions.push_back({kRecoveryEpoch, revision, "alpha"});
        for (std::size_t ordinal = 0U; ordinal < members.size(); ++ordinal) {
            const auto i = members[ordinal];
            auto& wal = wals[i];
            CommitGroupMember member;
            member.table_epoch = kRecoveryEpoch;
            member.coord = coords[i];
            member.revision = revision;
            member.commit_time_ms = 34U;
            member.schema_version = 1U;
            member.frame_offset = wal.size();
            if (wal.size() > ChunkWalHeaderBytes(geometry.dims())) {
                member.wal_before_bytes = wal.size();
                member.certified_prefix = {wal.size(), crypto::Sha256Of(wal)};
            }
            AppendRecoveryFrame(wal, {id, members.size(), ordinal}, 7U, revision);
            member.frame_bytes = wal.size() - member.frame_offset;
            member.frame_sha256 = crypto::Sha256Of(std::span(wal).subspan(static_cast<std::size_t>(member.frame_offset)));
            decision.members.push_back(member);
        }
        return decision;
    };

    // The observed WAL contains only the successor. Its peer depends on the
    // preceding group's other member. Group IDs run opposite to journal order.
    const auto early = add_group({9U}, CommitGroupDurability::kRelaxed, 8U, {1U, 2U});
    const auto late = add_group({5U}, CommitGroupDurability::kSynced, 12U, {0U, 1U});
    auto unrelated = early;
    unrelated.id = {6U};
    const auto early_bytes = SerializeCommitGroupDecision(early);
    const auto receipt = Receipt(early.id, early_bytes);
    const auto late_bytes = SerializeCommitGroupDecision(late);
    const auto unrelated_bytes = SerializeCommitGroupDecision(unrelated);
    const std::array records{early_bytes, receipt, unrelated_bytes, late_bytes};
    const RecoveryObservationFixture files(f.root, staged, io, {}, records);
    const auto capsule = files.SelectFirstSource(io, CommitOwnerObservationWal{CommitOwnerNeverWrittenBase{},
        {CommitOwnerNativeKind::kWalPrefix, wals[0].size(), crypto::Sha256Of(wals[0])}});
    Save(table_path / "chunkdb.index", RecoveryIndexInventory({.table_id = kRecoveryEpoch, .dims = geometry.dims()}));
    for (std::size_t i = 0U; i < paths.size(); ++i) {
        std::filesystem::create_directories(paths[i].parent_path());
        Save(paths[i], wals[i]);
    }
    const auto find = [&] { return owner.VerifyRecoveryObservation("alpha", {kRecoveryGroup, 0U}); };
    assert(find() == capsule);

    // The early group is required transitively through the later group's peer.
    // Its explicit selection must agree with the journal even though the
    // observation's own WAL has no frame from this group.
    {
        auto root = owner.ReadOwner()->value;
        const auto canonical = LoadFile(f.root / kRoot);
        const auto journal_path = Leaf(f.root, root.reference_context);
        const auto journal = LoadFile(journal_path);
        const auto observation = io.ReadPage(root.group_tree, CommitOwnerTreeKind::kGroups, root.generation).value;
        const auto early_digest = crypto::Sha256Of(early_bytes);
        auto selected = files.group;
        selected.group_id = early.id;
        selected.decision_sha256 = early_digest;
        selected.source = CommitOwnerJournalRecord{root.reference_context, CommitRecordKind::kDecision,
            kCommitJournalHeaderBytes, early_bytes.size(), early_digest};
        selected.durability = CommitOwnerDurabilityProof::kReceipt;
        selected.receipt = CommitOwnerJournalRecord{root.reference_context, CommitRecordKind::kReceipt,
            kCommitJournalHeaderBytes + early_bytes.size(), receipt.size(), crypto::Sha256Of(receipt)};
        selected.observations = files.Set(io, CommitOwnerTreeKind::kObservations, {});
        const auto select = [&] {
            std::array<CommitOwnerPage, 2U> leaves;
            for (std::size_t i = 0U; i < leaves.size(); ++i) {
                const auto& member = early.members[i];
                const CommitOwnerMemberValue value{kScope, root.generation, early.id, selected.decision_sha256,
                    i, early.members.size(), {member.table_epoch, member.dims, member.coord}, member.kind,
                    member.revision, member.commit_time_ms, member.schema_version};
                const auto ref = files.SaveObject(CommitOwnerObjectKind::kMemberValue, SerializeCommitOwnerMember(value));
                leaves[i] = files.LeafPage(CommitOwnerTreeKind::kMembers, EncodeCommitOwnerMemberKey({early.id, i}), ref);
            }
            selected.members = files.SetTwo(io, leaves[0], leaves[1]);
            const auto ref = files.SaveObject(CommitOwnerObjectKind::kGroupValue, SerializeCommitOwnerGroup(selected));
            root.group_tree = files.SetTwo(io, observation,
                files.LeafPage(CommitOwnerTreeKind::kGroups, EncodeCommitOwnerGroupKey(early.id), ref)).root;
            const auto raw = SerializeCommitOwnerRoot(root);
            Save(f.root / kRoot, raw);
            return raw;
        };
        const auto reject = [&](std::string_view reason) {
            const auto raw = select();
            RejectWith(reason, [&] { (void)find(); });
            assert(LoadFile(f.root / kRoot) == Bytes(raw.begin(), raw.end()) && LoadFile(journal_path) == journal);
            for (std::size_t i = 0U; i < paths.size(); ++i) assert(LoadFile(paths[i]) == wals[i]);
        };
        (void)select();
        assert(find() == capsule);
        auto& source = std::get<CommitOwnerJournalRecord>(selected.source);
        ++source.offset;
        reject("selected dependency source differs from the certified journal decision");
        --source.offset;
        selected.receipt->sha256[0] ^= 1U;
        reject("selected dependency receipt differs from the certified journal");

        selected.durability = CommitOwnerDurabilityProof::kCompleteCoverage;
        selected.receipt.reset();
        reject("selected dependency needs checkpoint durability admission");
        const auto seal = [&](const CommitGroupDecision& decision) {
            selected.decision_sha256 = crypto::Sha256Of(SerializeCommitGroupDecision(decision));
            const auto bytes = SerializeCommitGroupSeal({decision, selected.decision_sha256});
            const auto digest = crypto::Sha256Of(bytes);
            Save(files.ObjectPath(digest), bytes);
            selected.source = CommitOwnerSealSource{bytes.size(), digest};
        };
        seal(early);
        reject("selected dependency source needs journal decision admission");
        auto conflicting = early;
        ++conflicting.created_ms;
        seal(conflicting);
        reject("selected dependency conflicts with the certified journal decision");
        Save(f.root / kRoot, canonical);
    }

    std::filesystem::remove(paths[2]);
    RejectWith("missing live members", [&] { (void)find(); });
    assert(!std::filesystem::exists(paths[2]));
    Save(paths[2], wals[2]);

    auto root = owner.ReadOwner()->value;
    const auto journal_path = Leaf(f.root, root.reference_context);
    const auto reorder = [&](std::initializer_list<const Bytes*> prior, std::uint64_t generation, std::string_view reason) {
        auto journal = LoadFile(journal_path);
        auto at = journal.begin() + kCommitJournalHeaderBytes;
        for (const auto* record : prior) at = std::copy(record->begin(), record->end(), at);
        assert(static_cast<std::uint64_t>(at - journal.begin()) == std::get<CommitOwnerJournalRecord>(files.group.source).offset);
        Save(journal_path, journal);
        root.reference_replay.sha256 = crypto::Sha256Of(journal);
        root.journal_inventory = io.StageJournalInventory({root.reference_context, generation, root.reference_replay}).reference;
        Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
        RejectWith(reason, [&] { (void)find(); });
        assert(LoadFile(journal_path) == journal);
        for (std::size_t i = 0U; i < paths.size(); ++i) assert(LoadFile(paths[i]) == wals[i]);
    };
    reorder({&early_bytes, &unrelated_bytes, &late_bytes, &receipt}, 3U, "dependency lacks earlier certified durability");
    reorder({&unrelated_bytes, &late_bytes, &early_bytes, &receipt}, 4U, "group decision is not earlier than the observation or dependent group");
    f.Sentinel();
}

void RecoveryJoinedObservationDependencies() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const auto staged = PrepareRecoveryFixture(f.root, owner);
    const auto table = f.root / "tables" / "alpha";
    const auto manifest = RecoveryTable();
    const Geometry geometry(manifest.geometry, manifest.schema);
    Save(table / "chunkdb.index", RecoveryIndexInventory({.table_id = kRecoveryEpoch}));
    const auto wal_path = ChunkWalPath(table, geometry, kRecoveryCoords[0]);
    const auto observed_path = ChunkDataPath(table, geometry, kRecoveryCoords[1]);
    std::filesystem::create_directories(wal_path.parent_path());
    std::filesystem::create_directories(observed_path.parent_path());
    const auto image = SerializeChunkImage(geometry, kRecoveryCoords[1], Bytes(geometry.ChunkPayloadBytes(), 7U),
        FullPresenceBitmap(geometry), CheckpointCompression::kNone, 12U, 34U, kRecoveryEpoch);
    Save(observed_path, image);
    const CommitOwnerNativeRef image_ref{CommitOwnerNativeKind::kImage, image.size(), crypto::Sha256Of(image)};
    auto wal = BuildWalHeader(kRecoveryCoords[0], kRecoveryEpoch, manifest.features);
    CommitGroupDecision earlier;
    earlier.directory_id = kScope.directory_id;
    earlier.id = {2U};
    earlier.versions.push_back({kRecoveryEpoch, 12U, "alpha"});
    CommitGroupMember member;
    member.table_epoch = kRecoveryEpoch;
    member.coord = kRecoveryCoords[0];
    member.revision = 12U;
    member.commit_time_ms = 34U;
    member.schema_version = 1U;
    member.frame_offset = wal.size();
    AppendRecoveryFrame(wal, {earlier.id, 2U, 0U});
    member.frame_bytes = wal.size() - member.frame_offset;
    member.frame_sha256 = crypto::Sha256Of(std::span(wal).subspan(static_cast<std::size_t>(member.frame_offset)));
    earlier.members.push_back(member);
    CommitGroupMember observed;
    observed.kind = CommitGroupMemberKind::kObserved;
    observed.table_epoch = kRecoveryEpoch;
    observed.coord = kRecoveryCoords[1];
    observed.revision = 12U;
    observed.commit_time_ms = 34U;
    observed.schema_version = 1U;
    earlier.members.push_back(observed);
    Save(wal_path, wal);

    const std::array prior{SerializeCommitGroupDecision(earlier)};
    const RecoveryObservationFixture files(f.root, staged, io, {}, prior);
    auto root = files.selected;
    auto later_group = files.group;
    const auto save_capsule = [&](const CommitOwnerObservation& capsule) {
        return files.SaveObject(CommitOwnerObjectKind::kObservation, SerializeCommitOwnerObservation(capsule));
    };
    auto first = files.capsules[0];
    first.source = CommitOwnerObservationWal{CommitOwnerNeverWrittenBase{},
        {CommitOwnerNativeKind::kWalPrefix, wal.size(), crypto::Sha256Of(wal)}};
    auto second = files.capsules[1];
    second.source = image_ref;
    const std::array capsules{save_capsule(first), save_capsule(second)};
    later_group.observations = files.Set(io, CommitOwnerTreeKind::kObservations, capsules);
    const auto group_leaf = [&](const CommitOwnerGroupValue& group) {
        return files.LeafPage(CommitOwnerTreeKind::kGroups, EncodeCommitOwnerGroupKey(group.group_id),
            files.SaveObject(CommitOwnerObjectKind::kGroupValue, SerializeCommitOwnerGroup(group)));
    };
    const auto later_leaf = group_leaf(later_group);
    const auto reject = [&](std::string_view reason) {
        const auto before = RecoveryArtifactSnapshot(f.root);
        RejectWith(reason, [&] { (void)DiscoverEvidence(owner); });
        assert(RecoveryArtifactSnapshot(f.root) == before);
    };
    root.group_tree = io.StagePage(later_leaf).reference;
    Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
    reject("dependency has no selected proof for its observed member");

    auto earlier_group = files.group;
    earlier_group.group_id = earlier.id;
    earlier_group.decision_sha256 = crypto::Sha256Of(prior.front());
    earlier_group.source = CommitOwnerJournalRecord{root.reference_context, CommitRecordKind::kDecision,
        kCommitJournalHeaderBytes, prior.front().size(), earlier_group.decision_sha256};
    std::array<CommitOwnerPage, 2U> member_leaves;
    std::array<CommitOwnerMemberValue, 2U> values = files.members;
    for (std::size_t i = 0U; i < values.size(); ++i) {
        auto& value = values[i];
        value.group_id = earlier.id;
        value.decision_sha256 = earlier_group.decision_sha256;
        value.kind = earlier.members[i].kind;
        member_leaves[i] = files.LeafPage(CommitOwnerTreeKind::kMembers, EncodeCommitOwnerMemberKey({earlier.id, i}),
            files.SaveObject(CommitOwnerObjectKind::kMemberValue, SerializeCommitOwnerMember(value)));
    }
    earlier_group.members = files.SetTwo(io, member_leaves[0], member_leaves[1]);
    const auto publish = [&](const CommitOwnerNativeRef& source) {
        earlier_group.observations = files.SetOne(io, files.LeafPage(CommitOwnerTreeKind::kObservations,
            EncodeCommitOwnerMemberKey({earlier.id, 1U}), save_capsule({kScope, root.generation, values[1], source})));
        root.group_tree = files.SetTwo(io, group_leaf(earlier_group), later_leaf).root;
        Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
    };
    auto wrong_image = image_ref;
    wrong_image.sha256.front() ^= 1U;
    publish(wrong_image);
    reject("observation image digest differs");
    publish(image_ref);
    const auto before = RecoveryArtifactSnapshot(f.root);
    const auto facts = DiscoverEvidence(owner);
    assert(facts.members.size() == 4U && facts.members[0].native_rollback && facts.members[0].live_frame);
    assert(facts.members[1].native_observation && facts.members[2].native_observation && facts.members[3].native_observation);
    assert(RecoveryArtifactSnapshot(f.root) == before);

    const auto checkpoint_path = ChunkDataPath(table, geometry, member.coord);
    const auto checkpoint = SerializeChunkImage(geometry, member.coord, Bytes(geometry.ChunkPayloadBytes(), 7U),
        FullPresenceBitmap(geometry), CheckpointCompression::kNone, 12U, 34U, kRecoveryEpoch);
    Save(checkpoint_path, checkpoint);
    const CommitOwnerNativeRef checkpoint_ref{CommitOwnerNativeKind::kImage, checkpoint.size(), crypto::Sha256Of(checkpoint)};
    std::array<CommitOwnerPage, 2U> checkpoints, edges;
    for (std::size_t i = 0U; i < values.size(); ++i) {
        const auto& value = values[i];
        const CommitOwnerCoverageValue coverage{kScope, root.generation, value.coverage, CommitOwnerCoverageState::kImage,
            {value.revision, value.commit_time_ms, value.schema_version}, i == 0U ? checkpoint_ref : image_ref,
            {}, {}, files.SetOne(io, member_leaves[i]), {}};
        const auto coverage_ref = files.SaveObject(CommitOwnerObjectKind::kCoverageValue, SerializeCommitOwnerCoverage(coverage));
        checkpoints[i] = files.LeafPage(CommitOwnerTreeKind::kCoverage, EncodeCommitOwnerCoverageKey(coverage.key), coverage_ref);
        const CommitOwnerEdge edge{kScope, root.generation, earlier.id, earlier_group.decision_sha256,
            CommitOwnerCoveredEdge{coverage.key, coverage_ref, i}};
        edges[i] = files.LeafPage(CommitOwnerTreeKind::kOwnerEdges, EncodeCommitOwnerEdgeKey(edge.source),
            files.SaveObject(CommitOwnerObjectKind::kOwnerEdge, SerializeCommitOwnerEdge(edge)));
    }
    root.coverage_tree = files.SetTwo(io, checkpoints[0], checkpoints[1]).root;
    earlier_group.owners = files.SetTwo(io, edges[0], edges[1]);
    earlier_group.durability = CommitOwnerDurabilityProof::kCompleteCoverage;
    first.source = CommitOwnerObservationWal{CommitOwnerImageBase{{12U, 34U, 1U}, checkpoint_ref},
        {CommitOwnerNativeKind::kWalPrefix, wal.size(), crypto::Sha256Of(wal)}};
    const std::array after_checkpoint{save_capsule(first), capsules[1]};
    later_group.observations = files.Set(io, CommitOwnerTreeKind::kObservations, after_checkpoint);
    const auto select = [&] {
        root.group_tree = files.SetTwo(io, group_leaf(earlier_group), group_leaf(later_group)).root;
        Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
    };
    select();
    const auto covered = DiscoverEvidence(owner);
    assert(covered.members[0].checkpoint && covered.members[1].checkpoint && covered.members[2].native_observation);

    const auto journal = LoadFile(Leaf(f.root, root.reference_context));
    const auto later_decision = ParseCommitGroupDecision(std::span(journal).subspan(kCommitJournalHeaderBytes + prior.front().size()),
        kScope.directory_id);
    const auto seal = [&](const CommitGroupDecision& decision, const crypto::Sha256Digest& digest) {
        const auto bytes = SerializeCommitGroupSeal({decision, digest});
        const CommitOwnerSealSource source{bytes.size(), crypto::Sha256Of(bytes)};
        Save(files.ObjectPath(source.sha256), bytes);
        return source;
    };
    earlier_group.source = seal(earlier, earlier_group.decision_sha256);
    {
        const auto ordered = root;
        const auto path = Leaf(f.root, root.reference_context);
        const auto observer_bytes = SerializeCommitGroupDecision(later_decision);
        Save(path, SerializeCommitJournalHeader(root.reference_context));
        Append(path, observer_bytes);
        const auto certified = LoadFile(path);
        Append(path, prior.front());
        root.reference_replay = {certified.size(), later_decision.id, CommitRecordKind::kDecision, crypto::Sha256Of(certified)};
        root.journal_inventory = io.StageJournalInventory({root.reference_context, 3U, root.reference_replay}).reference;
        std::get<CommitOwnerJournalRecord>(later_group.source).offset = kCommitJournalHeaderBytes;
        select();
        reject("WAL group decision is not earlier than the observation or dependent group");
        Save(path, journal);
        root = ordered;
    }
    later_group.source = seal(later_decision, later_group.decision_sha256);
    ++root.reference_context.generation;
    (void)io.CreateJournal(root.reference_context);
    const auto header = SerializeCommitJournalHeader(root.reference_context);
    root.reference_replay = {header.size(), {}, CommitRecordKind::kNone, crypto::Sha256Of(header)};
    root.journal_inventory = io.StageJournalInventory({root.reference_context, 3U, root.reference_replay}).reference;
    root.id_inventory = io.StageIdInventory({root.reference_context, 3U, root.reference_replay, {}}).reference;
    select();
    const auto retired = DiscoverEvidence(owner);
    assert(retired.groups.size() == 2U && retired.groups[0].selected_seal && retired.groups[1].selected_seal);
    assert(retired.groups[0].decision_offset == 0U && retired.groups[0].complete_checkpoint);
    assert(retired.members[2].native_observation);
    earlier_group.durability = CommitOwnerDurabilityProof::kUnsettled;
    select();
    reject("sealed observation dependency lacks complete checkpoint coverage");
    f.Sentinel();
}

void RecoveryObservationReplayCursors(bool cross_table) {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const auto staged = PrepareRecoveryFixture(f.root, owner);
    constexpr std::size_t peer_count = 2U;
    const std::array<StoreId, peer_count> epochs{kRecoveryEpoch, cross_table ? StoreId{10U} : kRecoveryEpoch};
    const auto tables = f.root / "tables";
    const std::array table_paths{tables / "alpha", tables / (cross_table ? "renamed_beta" : "alpha")};
    auto table = RecoveryTable();
    const Geometry geometry(table.geometry, table.schema);
    const auto coords = cross_table ? std::array{kRecoveryCoords[0], kRecoveryCoords[0]} : kRecoveryCoords;
    std::array<Bytes, peer_count> wals;
    std::array<Path, peer_count> paths;
    for (std::size_t i = 0U; i < epochs.size(); ++i) {
        table.store_id = epochs[i];
        paths[i] = ChunkWalPath(table_paths[i], geometry, coords[i]);
        std::filesystem::create_directories(paths[i].parent_path());
        Save(StoreManifestPath(table_paths[i]), SerializeStoreManifest(table));
        Save(table_paths[i] / "chunkdb.index", RecoveryIndexInventory({.table_id = epochs[i], .dims = geometry.dims()}));
        wals[i] = BuildWalHeader(coords[i], epochs[i], table.features);
    }

    constexpr std::size_t group_count = 9U;
    std::array<CommitGroupDecision, group_count> decisions;
    std::array<Bytes, group_count> records;
    std::array<std::size_t, peer_count> first_end{};
    for (std::size_t i = 0U; i < group_count; ++i) {
        auto& decision = decisions[i];
        decision.directory_id = kScope.directory_id;
        decision.id = {static_cast<std::uint8_t>(100U - i)};
        decision.durability = CommitGroupDurability::kSynced;
        const auto revision = 4U + i;
        decision.versions.push_back({epochs[0], revision, "alpha"});
        if (cross_table) {
            decision.txn = i + 1U;
            decision.versions.push_back({epochs[1], revision, "beta"});
        }
        for (std::size_t ordinal = 0U; ordinal < epochs.size(); ++ordinal) {
            auto& wal = wals[ordinal];
            CommitGroupMember member;
            member.table_epoch = epochs[ordinal];
            member.coord = coords[ordinal];
            member.revision = revision;
            member.commit_time_ms = 34U;
            member.schema_version = 1U;
            member.frame_offset = wal.size();
            if (i != 0U) {
                member.wal_before_bytes = wal.size();
                // Some decisions certify an older cut, including a repeated
                // cut needed well after the replay cursor has passed it.
                const auto cut = i % 3U == 2U ? first_end[ordinal] : wal.size();
                member.certified_prefix = {cut, crypto::Sha256Of(std::span(wal).first(cut))};
            }
            AppendRecoveryFrame(wal, {decision.id, epochs.size(), ordinal}, 7U, revision);
            if (i == 0U) first_end[ordinal] = wal.size();
            member.frame_bytes = wal.size() - member.frame_offset;
            member.frame_sha256 = crypto::Sha256Of(std::span(wal).subspan(static_cast<std::size_t>(member.frame_offset)));
            decision.members.push_back(member);
        }
        records[i] = SerializeCommitGroupDecision(decision);
    }
    for (std::size_t i = 0U; i < paths.size(); ++i) Save(paths[i], wals[i]);

    const RecoveryObservationFixture files(f.root, staged, io, {}, records);
    const auto capsule = files.SelectFirstSource(io, CommitOwnerObservationWal{CommitOwnerNeverWrittenBase{},
        {CommitOwnerNativeKind::kWalPrefix, wals[0].size(), crypto::Sha256Of(wals[0])}});
    const auto verify = [&] { return owner.VerifyRecoveryObservation("alpha", {kRecoveryGroup, 0U}); };
    auto root = owner.ReadOwner()->value;
    const auto journal_path = Leaf(f.root, root.reference_context);
    const auto original = LoadFile(journal_path);
    if (cross_table) {
        assert(root.counter_owner == CommitGroupId{} && root.counter_ceiling == 0U);
        const CommitCounterRecord counter{kScope, {11U}, 2U, decisions.back().txn + 1U};
        const auto counter_path = f.root / kCommitCounterName;
        const auto raw = SerializeCommitCounter(counter);
        const auto reject = [&](std::string_view reason) {
            const auto canonical = LoadFile(f.root / kRoot);
            RejectWith(reason, [&] { (void)verify(); });
            assert(LoadFile(journal_path) == original && LoadFile(f.root / kRoot) == canonical);
            for (std::size_t i = 0U; i < paths.size(); ++i) assert(LoadFile(paths[i]) == wals[i]);
        };
        reject("needs native transaction counter admission");
        Save(counter_path, raw);
        reject("needs native transaction counter admission");  // An unselected file grants no reservation.
        root.counter_owner = counter.counter_owner;
        root.counter_ceiling = 4U;
        Save(f.root / kRoot, SerializeCommitOwnerRoot(root));
        assert(verify() == capsule);

        std::filesystem::remove(counter_path);
        reject("missing selected commit group counter");
        Save(counter_path, std::span(raw).first(raw.size() - 1U));
        reject("commit group counter measured extent mismatch");
        auto bad_bytes = raw;
        bad_bytes.back() ^= 1U;
        Save(counter_path, bad_bytes);
        reject("checksum");
        auto wrong = counter;
        wrong.scope.owner_id = {13U};
        Save(counter_path, SerializeCommitCounter(wrong));
        reject("counter scope binding");
        wrong = counter;
        wrong.counter_owner = {14U};
        Save(counter_path, SerializeCommitCounter(wrong));
        reject("native counter ownership");
        wrong = counter;
        wrong.exclusive_ceiling = root.counter_ceiling - 1U;
        Save(counter_path, SerializeCommitCounter(wrong));
        reject("native counter ownership");
        wrong.exclusive_ceiling = decisions.back().txn;
        Save(counter_path, SerializeCommitCounter(wrong));
        reject("transaction ID is outside the counter reservation");

        // Read-only selection uses the same range check even without a recovery visitor.
        auto empty_tree_root = root;
        empty_tree_root.group_tree = files.empty.group_tree;
        const CommitGroupCoordinator reader(f.root, kScope);
        RejectWith("transaction ID is outside the counter reservation", [&] { (void)reader.AdmitSelection(empty_tree_root); });
        Save(counter_path, raw);
        assert(reader.AdmitSelection(empty_tree_root).counter.exclusive_ceiling == counter.exclusive_ceiling);
        auto suffix = decisions.back();
        suffix.id = {15U};
        suffix.txn = counter.exclusive_ceiling;
        Append(journal_path, SerializeCommitGroupDecision(suffix));
        RejectWith("transaction ID is outside the counter reservation", [&] { (void)reader.AdmitSelection(empty_tree_root); });
        Save(journal_path, original);

        {
            auto next = counter;
            ++next.generation;
            ++next.exclusive_ceiling;
            const auto replacement = SerializeCommitCounter(next);
            struct ResetObserver {
                ~ResetObserver() { SetRecoveryObservationJournalRecheckObserverForTests({}); }
            } reset;
            SetRecoveryObservationJournalRecheckObserverForTests([&] { RewritePreservingWriteTime(counter_path, replacement); });
            reject("selected counter changed");
            assert(LoadFile(counter_path) == Bytes(replacement.begin(), replacement.end()));
        }
    }
    const auto canonical = LoadFile(f.root / kRoot);

    if (!cross_table) {
        auto without_capsules = root;
        without_capsules.group_tree = files.empty.group_tree;
        Save(f.root / kRoot, SerializeCommitOwnerRoot(without_capsules));
        const auto before = RecoveryArtifactSnapshot(f.root);
        struct ResetAnchors {
            ~ResetAnchors() { SetRecoveryRollbackAnchorObserverForTests({}); }
        } reset;
        std::array<std::size_t, peer_count> anchors{};
        SetRecoveryRollbackAnchorObserverForTests([&](const CommitGroupMember& member) {
            const auto i = static_cast<std::size_t>(member.coord == coords[1]);
            assert(member.coord == coords[i]);
            assert(member.certified_prefix == CommitWalPrefixCertificate{});
            ++anchors[i];
        });
        const auto facts = DiscoverEvidence(owner);
        const auto proved = std::count_if(facts.members.begin(), facts.members.end(),
            [](const CommitGroupRecoveryMember& member) { return member.native_rollback; });
        assert(proved == static_cast<std::ptrdiff_t>(peer_count * group_count));
        assert((anchors == std::array<std::size_t, peer_count>{1U, 1U}));
        assert(RecoveryArtifactSnapshot(f.root) == before);
        Save(f.root / kRoot, canonical);
    }

    {
        struct ResetObserver {
            ~ResetObserver() { SetRecoveryCoordinateReplayObserverForTests({}); }
        } reset;
        std::array<std::size_t, peer_count> replays{};
        SetRecoveryCoordinateReplayObserverForTests([&](const CommitGroupMember& last) {
            const auto i = cross_table ? static_cast<std::size_t>(last.table_epoch == epochs[1]) :
                static_cast<std::size_t>(last.coord == coords[1]);
            assert(last.table_epoch == epochs[i] && last.coord == coords[i] && last.revision == 12U);
            assert(last.frame_offset + last.frame_bytes == wals[i].size());
            ++replays[i];
        });
        assert(verify() == capsule);
        assert((replays == std::array<std::size_t, peer_count>{1U, 1U}));
    }

    std::filesystem::remove(paths[1]);
    RejectWith("missing live members", [&] { (void)verify(); });
    assert(!std::filesystem::exists(paths[1]) && LoadFile(paths[0]) == wals[0]);
    assert(LoadFile(journal_path) == original && LoadFile(f.root / kRoot) == canonical);
    Save(paths[1], wals[1]);

    std::uint64_t generation = 2U;
    const auto reject_member = [&](std::size_t index, const CommitGroupMember& changed, std::string_view reason) {
        auto decision = decisions[index];
        decision.members[1] = changed;
        const auto bytes = SerializeCommitGroupDecision(decision);
        assert(bytes.size() == records[index].size());
        auto journal = original;
        auto at = journal.begin() + kCommitJournalHeaderBytes;
        for (std::size_t i = 0U; i < index; ++i) at += static_cast<std::ptrdiff_t>(records[i].size());
        std::copy(bytes.begin(), bytes.end(), at);
        Save(journal_path, journal);
        root.reference_replay.sha256 = crypto::Sha256Of(journal);
        root.journal_inventory = io.StageJournalInventory({root.reference_context, ++generation, root.reference_replay}).reference;
        const auto selected = SerializeCommitOwnerRoot(root);
        Save(f.root / kRoot, selected);
        RejectWith(reason, [&] { (void)verify(); });
        assert(LoadFile(journal_path) == journal && LoadFile(f.root / kRoot) == Bytes(selected.begin(), selected.end()));
        for (std::size_t i = 0U; i < paths.size(); ++i) assert(LoadFile(paths[i]) == wals[i]);
    };

    auto member = decisions[2].members[1];
    member.certified_prefix.sha256[0] ^= 1U;
    reject_member(2U, member, "conflicting certificates for one WAL prefix");
    member = decisions[2].members[1];
    const auto inside = first_end[1] - 1U;
    member.certified_prefix = {inside, crypto::Sha256Of(std::span(wals[1]).first(inside))};
    reject_member(2U, member, "certified WAL prefix ends inside a frame");
    // This valid boundary is certified by just one intermediate decision.
    // Only comparing the running replay hash can detect the modified digest.
    member = decisions[3].members[1];
    member.certified_prefix.sha256[0] ^= 1U;
    reject_member(3U, member, "certified WAL prefix digest differs during replay");
    member = decisions[2].members[1];
    member.rollback_base = {CommitRollbackBaseKind::kRetainedEmpty, 1U, 34U, 1U};
    reject_member(2U, member, "disagree on the rollback anchor");
    f.Sentinel();
}

void RecoveryObservationJournalReplacement() {
    Fixture f;
    CommitGroupCoordinator owner(f.root, kScope, f.lock, false);
    CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
    const RecoveryObservationFixture files(f.root, PrepareRecoveryFixture(f.root, owner), io);
    const auto owner_bytes = SerializeCommitOwnerRoot(files.selected);
    Save(f.root / kRoot, owner_bytes);
    const auto& context = files.selected.reference_context;
    const auto journal = Leaf(f.root, context);
    const auto original = LoadFile(journal);
    const auto replacement = f.root / "replacement-journal";
    const auto displaced = f.root / "displaced-journal";
    Save(replacement, original);
    struct ResetObserver {
        ~ResetObserver() { SetRecoveryObservationJournalRecheckObserverForTests({}); }
    } reset;
    SetRecoveryObservationJournalRecheckObserverForTests([&] {
        std::filesystem::rename(journal, displaced);
        std::filesystem::rename(replacement, journal);
    });
    RejectWith("selected journal changed during recovery observation", [&] {
        (void)owner.FindRecoveryObservation({kRecoveryGroup, 0U});
    });
    assert(LoadFile(displaced) == original && LoadFile(journal) == original);
    assert(LoadFile(f.root / kRoot) == Bytes(owner_bytes.begin(), owner_bytes.end()));
}

void RecoveryMembership() {
    Fixture f;
    CommitGroupCoordinator writer(f.root, kScope, f.lock, false);
    auto owner = PrepareRecoveryFixture(f.root, writer);
    const RecoveryRecords records(f.root);
    const auto leaf = Leaf(f.root, owner.reference_context);
    const CommitGroupId undecided{5U}, observed{7U};
    const auto read = [&] { return DiscoverMembership(writer); };

    Append(leaf, records.decision);
    const auto prefix = LoadFile(leaf);
    const CommitJournalCut cut{prefix.size(), kRecoveryGroup, CommitRecordKind::kDecision, crypto::Sha256Of(prefix)};
    const auto set_cut = [&](const CommitJournalCut& selected) {
        CommitOwnerArtifactIo io(f.root, kScope, f.lock, false);
        ++owner.generation;
        owner.journal_inventory = io.StageJournalInventory({owner.reference_context, owner.generation - 1U, selected}).reference;
        Save(f.root / kRoot, SerializeCommitOwnerRoot(owner));
    };
    set_cut(cut);
    Append(leaf, records.receipt);
    const auto certified_receipt = LoadFile(leaf);
    CommitGroupDecision observation;
    observation.id = observed;
    observation.directory_id = kScope.directory_id;
    observation.durability = CommitGroupDurability::kSynced;
    observation.versions.push_back({kRecoveryEpoch, 12U, "alpha"});
    CommitGroupMember member;
    member.table_epoch = kRecoveryEpoch;
    member.coord = {2, 0};
    member.kind = CommitGroupMemberKind::kObserved;
    member.revision = 9U;
    member.schema_version = 1U;
    observation.members.push_back(member);
    Append(leaf, SerializeCommitGroupDecision(observation));
    records.SaveWal(0U);

    const auto table = RecoveryTable();
    const auto header = [&](std::size_t index) { return BuildWalHeader(kRecoveryCoords[index], kRecoveryEpoch, table.features); };
    constexpr auto claimed = std::numeric_limits<std::uint64_t>::max();
    auto orphan = header(1U);
    AppendRecoveryFrame(orphan, {undecided, claimed, 41U});
    Save(records.paths[1], orphan);

    const auto facts = read();
    assert(facts.groups.size() == 3U && facts.members.size() == 3U && facts.undecided.size() == 1U && facts.wals.size() == 2U);
    const auto& group = facts.groups[0];
    assert(group.id == kRecoveryGroup && group.decision_offset == kCommitJournalHeaderBytes);
    assert(group.decision_sha256 == crypto::Sha256Of(records.decision) && group.decision_certified);
    assert(group.receipt_offset == cut.bytes && !group.receipt_certified);
    assert(group.member_count == 2U && group.changed_count == 2U && group.live_frames == 1U);
    const auto expected = ParseCommitGroupDecision(records.decision, kScope.directory_id);
    assert(facts.members[0].ordinal == 0U && facts.members[0].expected == expected.members[0] && facts.members[0].live_frame);
    assert(facts.members[1].ordinal == 1U && facts.members[1].expected == expected.members[1] && !facts.members[1].live_frame);
    assert(facts.groups[1].id == undecided && facts.groups[1].decision_offset == 0U);
    assert(facts.groups[1].member_count == claimed && facts.groups[1].live_frames == 1U);
    assert(facts.undecided[0].group.member_ordinal == 41U && facts.undecided[0].coord == kRecoveryCoords[1]);
    assert(facts.groups[2].id == observed && facts.groups[2].durability == CommitGroupDurability::kSynced);
    assert(facts.groups[2].changed_count == 0U && facts.groups[2].live_frames == 0U);
    assert(facts.members[2].group == observed && facts.members[2].expected == member && !facts.members[2].live_frame);

    set_cut({certified_receipt.size(), kRecoveryGroup, CommitRecordKind::kReceipt, crypto::Sha256Of(certified_receipt)});
    assert(read().groups[0].receipt_certified);
    const auto refuse_wal = [&](const Bytes& bytes, std::string_view reason) {
        Save(records.paths[0], bytes);
        RejectWith(reason, [&] { (void)read(); });
        assert(LoadFile(records.paths[0]) == bytes && LoadFile(records.paths[1]) == orphan);
    };
    auto wrong = header(0U);
    AppendRecoveryFrame(wrong, {kRecoveryGroup, 2U, 0U}, 8U);
    refuse_wal(wrong, "identity or exact frame differs");
    auto repeated = records.wals[0];
    AppendRecoveryFrame(repeated, {kRecoveryGroup, 2U, 0U}, 7U, 13U);
    refuse_wal(repeated, "duplicate live WAL member ordinal");
    auto conflicting_count = header(0U);
    AppendRecoveryFrame(conflicting_count, {undecided, claimed - 1U, 40U});
    refuse_wal(conflicting_count, "member count or ordinal differs");
    auto duplicate_ordinal = header(0U);
    AppendRecoveryFrame(duplicate_ordinal, {undecided, claimed, 41U});
    refuse_wal(duplicate_ordinal, "duplicate undecided WAL member ordinal");
    auto duplicate_coord = header(0U);
    AppendRecoveryFrame(duplicate_coord, {undecided, claimed, 39U});
    AppendRecoveryFrame(duplicate_coord, {undecided, claimed, 40U}, 7U, 13U);
    refuse_wal(duplicate_coord, "duplicate undecided WAL member coordinate");
}

// Crash points in one fresh InstallInactiveOwner then StageActivation run. Each
// child stops after the real sync with the given label and ordinal, so the
// children check outcome shapes after a process crash; sync order is checked by
// the observer counts of the artifact I/O tests.
struct CrashPoint {
    const char* name;
    bool directory;
    std::function<bool(const Path& root, const Path& path)> match;
    unsigned ordinal;
};
bool Starts(const Path& path, std::string_view prefix) { return path.filename().string().starts_with(prefix); }
const std::vector<CrashPoint>& CrashPoints() {
    static const std::vector<CrashPoint> points{
        {"I0 root temporary", false, [](const Path&, const Path& p) { return Starts(p, ".owner-root-"); }, 1U},
        {"I1 root file", false, [](const Path& r, const Path& p) { return p == r / kRoot; }, 1U},
        {"I2 root directory", true, [](const Path& r, const Path& p) { return p == r; }, 1U},
        // Ordinal 2 of each is the activation's own re-sync of the INACTIVE root.
        {"J0 root directory", true, [](const Path& r, const Path& p) { return p == r; }, 3U},
        {"J1 journal temporary", false, [](const Path&, const Path& p) { return Starts(p, ".journal-stage-"); }, 1U},
        {"J2 journal leaf", false, [](const Path& r, const Path& p) { return p.parent_path() == r / kJournals && !Starts(p, "."); }, 1U},
        {"J3 journal directory", true, [](const Path& r, const Path& p) { return p == r / kJournals; }, 1U},
        {"N0 root directory", true, [](const Path& r, const Path& p) { return p == r; }, 4U},
        {"N1 marker temporary", false, [](const Path&, const Path& p) { return Starts(p, ".owner-marker-"); }, 1U},
        {"N2 objects directory", true, [](const Path& r, const Path& p) { return p == r / kObjects; }, 1U},
        // Two pages and two inventories precede the root object.
        {"R0 root object temporary", false, [](const Path&, const Path& p) { return Starts(p, ".owner-stage-"); }, 5U},
    };
    return points;
}
// The index of the crash point whose name starts with `prefix`.
std::size_t PointIndex(std::string_view prefix) {
    const auto& points = CrashPoints();
    for (std::size_t i = 0U; i < points.size(); ++i) if (std::string_view(points[i].name).starts_with(prefix)) return i;
    std::abort();
}
// Published journal generations; a stage name kept by a hard-link fallback is not one.
std::vector<Path> JournalLeaves(const Path& root) {
    std::vector<Path> leaves;
    if (!std::filesystem::exists(root / kJournals)) return leaves;
    for (const auto& entry : std::filesystem::directory_iterator(root / kJournals))
        if (!Starts(entry.path(), ".")) leaves.push_back(entry.path());
    return leaves;
}
[[noreturn]] void Crash(std::size_t index, const Path& root) {
    ProcessLock lock(root, ProcessLock::PinRootForArtifacts{});
    CommitGroupCoordinator writer(root, kScope, lock, false);
    const auto& point = CrashPoints().at(index);
    unsigned seen = 0U;
    const auto observe = [&](bool directory, const Path& path) {
        if (directory == point.directory && point.match(root, path) && ++seen == point.ordinal) ExitAbruptly(86);
    };
    SetFileSyncObserverForTests([&](const auto& path) { observe(false, path); });
    SetDirectorySyncObserverForTests([&](const auto& path) { observe(true, path); });
    (void)writer.InstallInactiveOwner();
    (void)writer.StageActivation();
    ExitAbruptly(87);
}
#ifdef _WIN32
std::wstring Quote(const std::wstring& input) {
    std::wstring result = L"\""; std::size_t slashes = 0U;
    for (const auto ch : input) {
        if (ch == L'\\') { ++slashes; continue; }
        result.append(ch == L'"' ? slashes * 2U + 1U : slashes, L'\\'); result += ch; slashes = 0U;
    }
    result.append(slashes * 2U, L'\\'); return result + L'"';
}
#endif
int CrashChild(const Path& executable, const Path& root, std::size_t point, const char* mode = "--crash") {
#ifdef _WIN32
    auto command = Quote(executable.wstring()) + L" " + Path(mode).wstring() + L" " + Quote(root.wstring()) + L" " + std::to_wstring(point);
    STARTUPINFOW startup{}; startup.cb = sizeof(startup); PROCESS_INFORMATION process{};
    assert(CreateProcessW(executable.c_str(), command.data(), nullptr, nullptr, FALSE, 0U, nullptr, nullptr,
        &startup, &process) != 0);
    const auto waited = WaitForSingleObject(process.hProcess, 60'000U);
    if (waited != WAIT_OBJECT_0) {
        (void)TerminateProcess(process.hProcess, 124U); (void)WaitForSingleObject(process.hProcess, INFINITE);
    }
    DWORD result = 0U; assert(GetExitCodeProcess(process.hProcess, &result) != 0);
    assert(CloseHandle(process.hThread) != 0 && CloseHandle(process.hProcess) != 0);
    assert(waited == WAIT_OBJECT_0); return static_cast<int>(result);
#else
    const auto number = std::to_string(point);
    const auto pid = ::fork(); assert(pid >= 0);
    if (pid == 0) { ::execl(executable.c_str(), executable.c_str(), mode, root.c_str(), number.c_str(), nullptr); std::_Exit(127); }
    int status = 0; assert(::waitpid(pid, &status, 0) == pid && WIFEXITED(status)); return WEXITSTATUS(status);
#endif
}
void CrashBoundaries(const Path& executable) {
    const auto inactive = InactiveBytes();
    for (std::size_t index = 0U; index < CrashPoints().size(); ++index) {
        test::ScopedTempDir temporary("chunkdb-group-coordinator-crash");
        const auto root = std::filesystem::canonical(temporary.path());
        Save(root / "sentinel", Bytes{'s'});
        const auto status = CrashChild(executable, root, index);
        if (status != 86) std::fprintf(stderr, "crash point %s exited %d\n", CrashPoints()[index].name, status);
        assert(status == 86);
        // Before I1 the canonical name is absent; from I1 it is exactly INACTIVE.
        if (index == 0U) assert(!std::filesystem::exists(root / kRoot));
        else assert(LoadFile(root / kRoot) == inactive);
        // The journal leaf exists from its file sync (J2) on, holding only its header, and the
        // object directory exists from the root-directory sync that follows its creation (N0) on.
        const auto leaves = JournalLeaves(root);
        if (index < PointIndex("J2")) assert(leaves.empty());
        else assert(leaves.size() == 1U && LoadFile(leaves.front()).size() == kCommitJournalHeaderBytes);
        assert(std::filesystem::is_directory(root / kObjects) == (index >= PointIndex("N0")));
        ProcessLock lock(root, ProcessLock::PinRootForArtifacts{});
        {
            CommitGroupCoordinator writer(root, kScope, lock, false);
            assert(writer.InstallInactiveOwner().installed == (index == 0U));
            const auto candidate = writer.StageActivation();
            CommitGroupCoordinator(root, kScope).ValidateActivation(candidate);
        }
        assert(LoadFile(root / kRoot) == inactive);
        assert(LoadFile(root / "sentinel") == Bytes{'s'});
    }
}

enum class RecoveryCrashPoint : unsigned {
    kFirstMember, kTornMember, kMembers, kTornDecision, kDecision, kTornReceipt, kReceipt, kDecisionWithTornMember,
};

bool TornMember(RecoveryCrashPoint point) {
    return point == RecoveryCrashPoint::kTornMember || point == RecoveryCrashPoint::kDecisionWithTornMember;
}

[[noreturn]] void CrashRecoveryInputs(const Path& root, RecoveryCrashPoint point) {
    ProcessLock lock(root, ProcessLock::PinRootForArtifacts{});
    CommitGroupCoordinator coordinator(root, kScope, lock, false);
    const auto owner = coordinator.ReadOwner();
    assert(owner && owner->value.state == CommitOwnerState::kActive);
    const auto& selected = owner->value;
    const auto leaf = Leaf(root, selected.reference_context);
    const RecoveryRecords records(root);
    records.SaveWal(0U);
    if (point == RecoveryCrashPoint::kFirstMember) ExitAbruptly(86);
    records.SaveWal(1U, TornMember(point));
    if (point <= RecoveryCrashPoint::kMembers) ExitAbruptly(86);

    // Deliberately materialize torn bytes for the partial append shapes. The
    // complete records use the native journal append implementation.
    if (point == RecoveryCrashPoint::kTornDecision) {
        Append(leaf, std::span(records.decision).first(records.decision.size() - 1U));
        ExitAbruptly(86);
    }
    {
        CommitOwnerArtifactIo io(root, kScope, lock, false);
        auto journal = io.OpenJournal(selected.reference_context);
        (void)journal.Scan(io.ReadJournalInventory(selected.journal_inventory).value);
        (void)journal.Append(records.decision);
        if (point == RecoveryCrashPoint::kDecision || point == RecoveryCrashPoint::kDecisionWithTornMember) ExitAbruptly(86);
        if (point == RecoveryCrashPoint::kReceipt) {
            (void)journal.Append(records.receipt);
            ExitAbruptly(86);
        }
    }
    Append(leaf, std::span(records.receipt).first(records.receipt.size() - 1U));
    ExitAbruptly(86);
}

void RecoveryInputCrashBoundaries(const Path& executable) {
    constexpr std::array points{RecoveryCrashPoint::kFirstMember, RecoveryCrashPoint::kTornMember,
        RecoveryCrashPoint::kMembers, RecoveryCrashPoint::kTornDecision, RecoveryCrashPoint::kDecision,
        RecoveryCrashPoint::kTornReceipt, RecoveryCrashPoint::kReceipt, RecoveryCrashPoint::kDecisionWithTornMember};
    for (const auto point : points) {
        test::ScopedTempDir temporary("chunkdb-group-recovery-input-crash");
        const auto root = std::filesystem::canonical(temporary.path());
        CommitOwnerRoot owner;
        {
            ProcessLock lock(root, ProcessLock::PinRootForArtifacts{});
            CommitGroupCoordinator writer(root, kScope, lock, false);
            owner = PrepareRecoveryFixture(root, writer);
            // The checked ACTIVE root is selected by the fixture only.
            Save(root / kRoot, SerializeCommitOwnerRoot(owner));
        }
        const auto status = CrashChild(executable, root, static_cast<unsigned>(point), "--recovery-input-crash");
        if (status != 86) std::fprintf(stderr, "recovery input crash point %u exited %d\n", static_cast<unsigned>(point), status);
        assert(status == 86);

        const RecoveryRecords records(root);
        const auto leaf = Leaf(root, owner.reference_context);
        const auto journal = LoadFile(leaf);
        const auto owner_bytes = LoadFile(root / kRoot);
        const auto has_second = point != RecoveryCrashPoint::kFirstMember;
        const auto has_decision = point >= RecoveryCrashPoint::kDecision;
        const auto has_receipt = point == RecoveryCrashPoint::kReceipt;
        const auto torn_journal = point == RecoveryCrashPoint::kTornDecision || point == RecoveryCrashPoint::kTornReceipt;
        std::optional<CommitGroupDecision> decision;
        std::optional<CommitGroupReceipt> receipt;
        std::size_t frame_count = 0U;
        std::size_t wal_count = 0U;
        ProcessLock lock(root, ProcessLock::PinRootForArtifacts{});
        CommitGroupCoordinator writer(root, kScope, lock, false);
        const auto inputs = writer.DiscoverRecoveryInputs([&](const auto& record, bool certified, const auto& value) {
            assert(!certified && record.group == kRecoveryGroup);
            if (record.kind == CommitRecordKind::kDecision) {
                assert(!decision && record.sha256 == crypto::Sha256Of(records.decision));
                decision = std::get<CommitGroupDecision>(value);
            } else {
                assert(record.kind == CommitRecordKind::kReceipt && decision && !receipt);
                receipt = std::get<CommitGroupReceipt>(value);
                assert(receipt->decision_sha256 == crypto::Sha256Of(records.decision));
            }
        }, [&](const auto& frame) {
            assert(decision.has_value() == has_decision && frame.group.member_count == 2U);
            if (decision) ValidateCommitGroupWalMember(*decision, frame);
            ++frame_count;
        }, [&](const auto& wal) {
            const auto torn = TornMember(point) && wal.coord == kRecoveryCoords[1];
            assert(wal.scan.end == (torn ? CommitGroupWalEnd::kCrashTail : CommitGroupWalEnd::kComplete));
            ++wal_count;
        });
        const auto complete = kCommitJournalHeaderBytes + (has_decision ? records.decision.size() : 0U) +
            (has_receipt ? records.receipt.size() : 0U);
        assert(decision.has_value() == has_decision && receipt.has_value() == has_receipt);
        assert(wal_count == (has_second ? 2U : 1U) && frame_count == (has_second && !TornMember(point) ? 2U : 1U));
        assert(inputs.journal_certified == owner.reference_replay && inputs.journal_complete_bytes == complete);
        assert(inputs.journal_measured_bytes == journal.size() && (inputs.journal_measured_bytes > complete) == torn_journal);
        writer.ValidateRecoveryInputs(inputs);
        const auto membership = DiscoverMembership(writer);
        assert(membership.groups.size() == 1U && membership.wals.size() == wal_count);
        const auto& group = membership.groups.front();
        assert(group.id == kRecoveryGroup && group.member_count == 2U && group.live_frames == frame_count);
        assert((group.decision_offset != 0U) == has_decision && (group.receipt_offset != 0U) == has_receipt);
        assert(!group.decision_certified && !group.receipt_certified);
        assert(membership.members.size() == (has_decision ? 2U : 0U));
        assert(membership.undecided.size() == (has_decision ? 0U : frame_count));
        if (has_decision) {
            assert(group.changed_count == 2U && membership.members.front().live_frame);
            assert(membership.members.back().live_frame == !TornMember(point));
        }
        assert(LoadFile(leaf) == journal && LoadFile(root / kRoot) == owner_bytes);
        assert(LoadFile(records.paths[0]) == records.wals[0]);
        if (has_second) {
            auto expected = records.wals[1];
            if (TornMember(point)) expected.pop_back();
            assert(LoadFile(records.paths[1]) == expected);
        } else {
            assert(!std::filesystem::exists(records.paths[1]));
        }
    }
}

// Only this fixture selects an ACTIVE root. It joins the retained journal's
// recovery plan with index recovery. A server COMMIT over several tables
// decides through chunkdb.transactions, and secondary_index_tests crash it.
constexpr std::array kIndexedTables{"alpha", "beta"};

[[noreturn]] void CrashIndexedGroup(const Path& root) {
    ProcessLock lock(root, ProcessLock::PinRootForArtifacts{});
    CommitGroupCoordinator writer(root, kScope, lock, false);
    auto selected = PrepareRecoveryFixture(root, writer);
    auto catalog = ReadDataDirManifest(root).value();
    catalog.features.incompat |= kFeatureSecondaryIndexes;
    Save(DataDirManifestPath(root), SerializeDataDirManifest(catalog));
    const CommitCounterRecord counter{kScope, {10U}, 2U, 2U};
    selected.counter_owner = counter.counter_owner;
    selected.counter_ceiling = counter.exclusive_ceiling;
    Save(root / kCommitCounterName, SerializeCommitCounter(counter));
    Save(root / kRoot, SerializeCommitOwnerRoot(selected));

    CommitGroupDecision decision;
    decision.directory_id = kScope.directory_id;
    decision.id = kRecoveryGroup;
    decision.txn = 1U;
    const std::array epochs{kRecoveryEpoch, StoreId{9U}};
    auto manifest = RecoveryTable();
    manifest.features.incompat |= kFeatureSecondaryIndexes;
    manifest.indexes.push_back({"by_bits", 1U, 1U});
    const Geometry geometry(manifest.geometry, manifest.schema);
    std::array<TableSecondaryIndexes::Index, kIndexedTables.size()> indexes;
    std::array<SecondaryIndex::PreparedChunk, kIndexedTables.size()> staged;
    for (std::size_t i = 0U; i < indexes.size(); ++i) {
        const auto table = root / "tables" / kIndexedTables[i];
        manifest.store_id = epochs[i];
        CommitGroupMember member;
        member.table_epoch = epochs[i];
        member.coord = {0, 0};
        member.revision = 12U + i;
        member.commit_time_ms = 34U;
        member.schema_version = 1U;
        const auto path = ChunkWalPath(table, geometry, member.coord);
        std::filesystem::create_directories(path.parent_path());
        Save(StoreManifestPath(table), SerializeStoreManifest(manifest));
        Save(table / "chunkdb.index", RecoveryIndexInventory({.table_id = epochs[i]}));
        TableIndexBuild build;
        build.definition = manifest.indexes.front();
        indexes[i] = PrepareTableIndexBuild(table, manifest, geometry.layout(), build);
        indexes[i].layers->Rebuild({.for_each = [](const auto&) {}});
        Bytes payload(geometry.ChunkPayloadBytes()), presence(ChunkPresenceBitmapBytes(geometry));
        payload.front() = static_cast<std::uint8_t>(7U + i);
        presence.front() = 1U;
        staged[i] = indexes[i].layers->PrepareChunk(member.coord, member.revision,
            ChunkIndexEntries(geometry.layout(), 0U, 0U, member.coord, presence, payload, {}));
        auto wal = BuildWalHeader(member.coord, epochs[i], manifest.features);
        const auto offset = wal.size();
        WalFrameBuilder frame(&wal, 1U, {}, {}, false, WalGroupRef{decision.id, epochs.size(), i});
        frame.AppendSpan(0U, payload.data(), 1U);
        frame.AppendSpan(static_cast<std::uint32_t>(payload.size()), presence.data(), 1U);
        (void)frame.Finish(member.revision, member.commit_time_ms);
        member.frame_offset = offset;
        member.frame_bytes = wal.size() - offset;
        member.frame_sha256 = crypto::Sha256Of(std::span(wal).subspan(offset));
        decision.members.push_back(member);
        decision.versions.push_back({epochs[i], member.revision, kIndexedTables[i]});
        Save(path, wal);
    }
    CommitOwnerArtifactIo io(root, kScope, lock, false);
    auto journal = io.OpenJournal(selected.reference_context);
    (void)journal.Scan(io.ReadJournalInventory(selected.journal_inventory).value);
    (void)journal.Append(SerializeCommitGroupDecision(decision));
    for (auto& replacement : staged) replacement.Publish();
    indexes.front().layers->Flush();
    ExitAbruptly(86);
}

void IndexedGroupCrashBoundaries(const Path& executable) {
    for (const bool torn : {false, true}) {
        test::ScopedTempDir temporary("chunkdb-indexed-group-crash");
        const auto root = std::filesystem::canonical(temporary.path());
        assert(CrashChild(executable, root, 0U, "--indexed-group-crash") == 86);
        ProcessLock lock(root, ProcessLock::PinRootForArtifacts{});
        const auto table = RecoveryTable();
        const Geometry geometry(table.geometry, table.schema);
        if (torn) {
            // A relaxed group can lose the last bytes of the second WAL.
            const auto path = ChunkWalPath(root / "tables" / kIndexedTables.back(), geometry, {0, 0});
            std::filesystem::resize_file(path, std::filesystem::file_size(path) - 1U);
        }
        CommitGroupCoordinator writer(root, kScope, lock, false);
        RecoveryPlanFacts plan;
        CollectRecoveryPlan(writer, plan);
        assert(plan.membership.groups.size() == 1U && plan.membership.members.size() == kIndexedTables.size());
        assert(plan.membership.groups.front().outcome ==
            (torn ? CommitGroupRecoveryOutcome::kIncomplete : CommitGroupRecoveryOutcome::kComplete));
        for (const auto& fact : plan.membership.members) {
            const auto path = root / "tables" / kIndexedTables.at(fact.ordinal);
            const auto manifest = ReadStoreManifest(path).value();
            const auto& member = fact.expected;
            assert(member.table_epoch == manifest.store_id && fact.replay == !torn);
            ChunkState state;
            if (fact.replay) {
                const auto wal = LoadFile(ChunkWalPath(path, geometry, member.coord));
                assert(wal.size() == member.frame_offset + member.frame_bytes);
                const Bytes frame(wal.begin() + static_cast<std::ptrdiff_t>(member.frame_offset), wal.end());
                assert(crypto::Sha256Of(frame) == member.frame_sha256);
                state.payload.resize(geometry.ChunkPayloadBytes());
                state.presence_bitmap.resize(ChunkPresenceBitmapBytes(geometry));
                wal_detail::ReplayPrefixFrame(frame, geometry, manifest.features, state,
                    [&](auto revision, auto time, auto schema, const auto& ref) {
                        assert(revision == member.revision && time == member.commit_time_ms && schema == member.schema_version);
                        assert((ref == WalGroupRef{fact.group, kIndexedTables.size(), fact.ordinal}));
                        return true;
                    });
            }
            const IndexChunkSource source{
                .for_each = [&](const auto& visit) { if (state.written) visit(member.coord, state.version, true); },
                .read = [&](const auto&) { return state; },
            };
            const auto slot = TableIndexDirectory(path, manifest.store_id, 1U);
            SecondaryIndex index(slot, geometry.layout(), 0U, TableIndexIdentity(manifest, manifest.indexes.front()));
            // The first index leads a lost group. The second lags a complete one.
            const auto report = index.Open(source);
            assert(report.rebuilt.empty() && report.recomputed == ((fact.ordinal == 0U) == torn ? 1U : 0U));
            index.Flush();
            assert(index.Verify(source).empty());
            std::size_t count = 0U;
            index.ForEach([&](const auto& entry) {
                assert(entry.key == Bytes{static_cast<std::uint8_t>(7U + fact.ordinal)});
                ++count;
                return true;
            });
            assert(count == (torn ? 0U : 1U));
        }
    }
}

enum class NativeProofCrashPoint : unsigned { kTornGroupedFrame, kTornVolatilePrefix, kShortCertifiedPrefix };

[[noreturn]] void CrashNativeProof(const Path& root, NativeProofCrashPoint point) {
    ProcessLock lock(root, ProcessLock::PinRootForArtifacts{});
    const NativeProofFiles files(root / "tables" / "alpha");
    const std::array ends{static_cast<std::uint64_t>(files.wal.size()), files.member.wal_before_bytes,
        files.member.certified_prefix.bytes};
    const auto end = ends.at(static_cast<std::size_t>(point));
    Save(files.wal_path, std::span(files.wal).first(static_cast<std::size_t>(end) - 1U));
    ExitAbruptly(86);
}

void NativeProofCrashBoundaries(const Path& executable) {
    for (const auto point : {NativeProofCrashPoint::kTornGroupedFrame, NativeProofCrashPoint::kTornVolatilePrefix,
            NativeProofCrashPoint::kShortCertifiedPrefix}) {
        test::ScopedTempDir temporary("chunkdb-group-native-proof-crash");
        const auto root = std::filesystem::canonical(temporary.path());
        const NativeProofFiles files(root / "tables" / "alpha");
        Path journal;
        {
            ProcessLock lock(root, ProcessLock::PinRootForArtifacts{});
            CommitGroupCoordinator owner(root, kScope, lock, false);
            const auto selected = PrepareRecoveryFixture(root, owner);
            Save(root / kRoot, SerializeCommitOwnerRoot(selected));
            files.SaveImage();
            const RecoveryRecords records(root);
            records.SaveWal(1U);
            journal = Leaf(root, selected.reference_context);
            auto decision = ParseCommitGroupDecision(records.decision, kScope.directory_id);
            decision.members.front() = files.member;
            Append(journal, SerializeCommitGroupDecision(decision));
        }
        assert(CrashChild(executable, root, static_cast<unsigned>(point), "--native-proof-crash") == 86);
        const auto previous = LoadFile(files.wal_path);
        const auto previous_journal = LoadFile(journal);
        const auto previous_owner = LoadFile(root / kRoot);
        ProcessLock lock(root, ProcessLock::PinRootForArtifacts{});
        CommitGroupCoordinator owner(root, kScope, lock, false);
        const auto facts = DiscoverMembership(owner);
        assert(facts.members.size() == 2U && !facts.members.front().live_frame && facts.members.back().live_frame);
        const auto& member = facts.members.front().expected;
        if (point != NativeProofCrashPoint::kShortCertifiedPrefix) {
            const auto proofs = owner.VerifyRecoveryNativeProofs("alpha", member);
            assert(proofs.rollback_anchor == member.rollback_base && proofs.wal_prefix == member.certified_prefix);
        } else {
            RejectWith("shorter than its certified pre-group prefix", [&] { (void)owner.VerifyRecoveryNativeProofs("alpha", member); });
        }
        assert(LoadFile(files.wal_path) == previous && LoadFile(files.image_path) == files.image);
        assert(LoadFile(journal) == previous_journal && LoadFile(root / kRoot) == previous_owner);
    }
}

enum class EmptyAnchorCrashPoint : unsigned { kUnpublishedLog, kSelectedLog, kTornSuffix };

[[noreturn]] void CrashEmptyAnchor(const Path& root, EmptyAnchorCrashPoint point) {
    ProcessLock lock(root, ProcessLock::PinRootForArtifacts{});
    const EmptyAnchorFiles files(root / "tables" / "alpha");
    EnsureDirectoryPathExists(files.log_path.parent_path(), true);
    AtomicWrite(files.log_path, files.log, true, true);
    if (point == EmptyAnchorCrashPoint::kUnpublishedLog) ExitAbruptly(86);
    AtomicWrite(files.inventory_path, files.Inventory(files.log.size()), true, true);
    if (point == EmptyAnchorCrashPoint::kSelectedLog) ExitAbruptly(86);
    auto next = files.deletion;
    ++next.revision;
    const auto bytes = SerializeChunkIndexRecord(next, files.geometry, files.large);
    Append(files.log_path, std::span(bytes).first(bytes.size() - 1U));
    ExitAbruptly(86);
}

void EmptyAnchorCrashBoundaries(const Path& executable) {
    for (const auto point : {EmptyAnchorCrashPoint::kUnpublishedLog, EmptyAnchorCrashPoint::kSelectedLog,
            EmptyAnchorCrashPoint::kTornSuffix}) {
        test::ScopedTempDir temporary("chunkdb-group-empty-anchor-crash");
        const auto root = std::filesystem::canonical(temporary.path());
        const EmptyAnchorFiles files(root / "tables" / "alpha");
        {
            ProcessLock lock(root, ProcessLock::PinRootForArtifacts{});
            CommitGroupCoordinator owner(root, kScope, lock, false);
            Save(root / kRoot, SerializeCommitOwnerRoot(PrepareRecoveryFixture(root, owner)));
            AtomicWrite(files.inventory_path, files.Inventory(), true, true);
        }
        assert(CrashChild(executable, root, static_cast<unsigned>(point), "--empty-anchor-crash") == 86);
        const auto log = LoadFile(files.log_path);
        const auto inventory = LoadFile(files.inventory_path);
        const auto torn_bytes = files.log.size() - files.header.size() - 1U;
        assert(log.size() == files.log.size() + (point == EmptyAnchorCrashPoint::kTornSuffix ? torn_bytes : 0U));
        const auto cut = point == EmptyAnchorCrashPoint::kUnpublishedLog ? 0U : files.log.size();
        assert(inventory == files.Inventory(cut));

        ProcessLock lock(root, ProcessLock::PinRootForArtifacts{});
        CommitGroupCoordinator owner(root, kScope, lock, false);
        const auto verify = [&](const auto& member) { return owner.VerifyRecoveryNativeProofs("alpha", member); };
        if (point == EmptyAnchorCrashPoint::kUnpublishedLog) {
            assert(verify(files.unwritten).rollback_anchor == CommitRollbackBase{});
            RejectWith("missing committed retained-empty rollback anchor", [&] { (void)verify(files.retained); });
        } else {
            assert(verify(files.retained).rollback_anchor == files.retained.rollback_base);
            RejectWith("conflicts with a committed empty boundary", [&] { (void)verify(files.unwritten); });
        }
        assert(LoadFile(files.log_path) == log && LoadFile(files.inventory_path) == inventory);
        assert(!std::filesystem::exists(files.native.image_path) && !std::filesystem::exists(files.native.wal_path));
    }
}

[[noreturn]] void CrashObservationSelection(const Path& root, bool publish) {
    ProcessLock lock(root, ProcessLock::PinRootForArtifacts{});
    CommitGroupCoordinator owner(root, kScope, lock, false);
    CommitOwnerArtifactIo io(root, kScope, lock, false);
    // The fixture selects an ACTIVE root only to exercise the reader.
    const auto select = [&](const CommitOwnerRoot& value) {
        const auto bytes = SerializeCommitOwnerRoot(value);
        AtomicWrite(root / kRoot, Bytes(bytes.begin(), bytes.end()), true, true);
    };
    const auto empty = PrepareRecoveryFixture(root, owner);
    select(empty);
    const auto table = RecoveryTable();
    const Geometry geometry(table.geometry, table.schema);
    const auto coord = kRecoveryCoords[0];
    const auto path = ChunkDataPath(root / "tables" / "alpha", geometry, coord);
    const auto image = SerializeChunkImage(geometry, coord, Bytes(geometry.ChunkPayloadBytes(), 7U), FullPresenceBitmap(geometry),
        CheckpointCompression::kNone, 12U, 34U, kRecoveryEpoch);
    EnsureDirectoryPathExists(path.parent_path(), true);
    AtomicWrite(path, image, true, true);
    const CommitOwnerNativeRef proof{CommitOwnerNativeKind::kImage, image.size(), crypto::Sha256Of(image)};
    const RecoveryObservationFixture files(root, empty, io, proof);
    if (publish) select(files.selected);
    ExitAbruptly(86);
}

void ObservationCrashBoundaries(const Path& executable) {
    for (const bool publish : {false, true}) {
        test::ScopedTempDir temporary("chunkdb-group-observation-crash");
        const auto root = std::filesystem::canonical(temporary.path());
        assert(CrashChild(executable, root, publish ? 1U : 0U, "--observation-proof-crash") == 86);
        const auto canonical = LoadFile(root / kRoot);
        ProcessLock lock(root, ProcessLock::PinRootForArtifacts{});
        CommitGroupCoordinator owner(root, kScope, lock, false);
        const auto selected = owner.ReadOwner();
        assert(selected && selected->value.state == CommitOwnerState::kActive);
        const auto journal_path = Leaf(root, selected->value.reference_context);
        const auto journal = LoadFile(journal_path);
        assert(journal.size() > kCommitJournalHeaderBytes);
        const auto table = RecoveryTable();
        const Geometry geometry(table.geometry, table.schema);
        const auto image_path = ChunkDataPath(root / "tables" / "alpha", geometry, kRecoveryCoords[0]);
        const auto image = LoadFile(image_path);
        const auto capsule = owner.VerifyRecoveryObservation("alpha", {kRecoveryGroup, 0U});
        assert(capsule.has_value() == publish);
        if (capsule) assert(capsule->member.coverage.coord == kRecoveryCoords[0] && capsule->member.revision == 12U);
        assert(LoadFile(root / kRoot) == canonical && LoadFile(journal_path) == journal);
        assert(LoadFile(image_path) == image);
    }
}
}  // namespace

int main(int argc, char** argv) {
    if (argc == 4 && std::string_view(argv[1]) == "--crash") Crash(std::stoul(argv[3]), argv[2]);
    if (argc == 4 && std::string_view(argv[1]) == "--recovery-input-crash")
        CrashRecoveryInputs(argv[2], static_cast<RecoveryCrashPoint>(std::stoul(argv[3])));
    if (argc == 4 && std::string_view(argv[1]) == "--indexed-group-crash") CrashIndexedGroup(argv[2]);
    if (argc == 4 && std::string_view(argv[1]) == "--native-proof-crash")
        CrashNativeProof(argv[2], static_cast<NativeProofCrashPoint>(std::stoul(argv[3])));
    if (argc == 4 && std::string_view(argv[1]) == "--empty-anchor-crash")
        CrashEmptyAnchor(argv[2], static_cast<EmptyAnchorCrashPoint>(std::stoul(argv[3])));
    if (argc == 4 && std::string_view(argv[1]) == "--observation-proof-crash")
        CrashObservationSelection(argv[2], std::stoul(argv[3]) != 0U);
    using Case = std::pair<std::string_view, void (*)()>;
    const std::array cases{Case{"absent", Absent}, Case{"bootstrap", Bootstrap}, Case{"inactive-generation", InactiveGeneration},
        Case{"activation", Activation}, Case{"activation-binding", ActivationBinding}, Case{"admit-selection", AdmitSelection},
        Case{"recovery-input-binding", RecoveryInputBinding}, Case{"recovery-content-binding", RecoveryInputContentBinding},
        Case{"recovery-scratch-write-failure", RecoveryScratchWriteFailure},
        Case{"recovery-membership", RecoveryMembership}, Case{"recovery-native-proofs", RecoveryNativeProofs},
        Case{"recovery-empty-anchors", RecoveryEmptyAnchors},
        Case{"recovery-selected-observations", RecoverySelectedObservations},
        Case{"recovery-checkpoint-coverage", RecoveryCheckpointCoverage},
        Case{"recovery-checkpoint-owners", RecoveryCheckpointOwners},
        Case{"recovery-directory-coverage-ownership", RecoveryDirectoryCoverageOwnership},
        Case{"recovery-whole-group-classification", RecoveryWholeGroupClassification},
        Case{"recovery-plan-decision-and-observation-sources", RecoveryPlanDecisionAndObservationSources},
        Case{"recovery-undecided-cut-base", RecoveryUndecidedCutBase},
        Case{"recovery-undecided-dependency-order", RecoveryUndecidedDependencyOrder},
        Case{"recovery-plan-observation-rollback", RecoveryPlanObservationRollback},
        Case{"recovery-plan-cut-conflicts-with-superseded-group", RecoveryPlanCutConflictsWithSupersededGroup},
        Case{"recovery-rollback-and-feed-owners", RecoveryRollbackAndFeedOwners},
        Case{"recovery-rollback-and-feed-owners-across-tables", RecoveryRollbackAndFeedOwnersAcrossTables},
        Case{"recovery-retained-id-replay-cut", RecoveryRetainedIdReplayCut},
        Case{"recovery-retained-id-ownership", RecoveryRetainedIdOwnership},
        Case{"recovery-sealed-observation", RecoverySealedObservation},
        Case{"recovery-observation-native-sources", RecoveryObservationNativeSources},
        Case{"recovery-observation-wal-sources", RecoveryObservationWalSources},
        Case{"recovery-observation-grouped-wal", RecoveryObservationGroupedWal},
        Case{"recovery-observation-dependency-chain", RecoveryObservationDependencyChain},
        Case{"recovery-joined-observation-dependencies", RecoveryJoinedObservationDependencies},
        Case{"recovery-observation-replay-cursors", [] { RecoveryObservationReplayCursors(false); }},
        Case{"recovery-observation-counter", [] { RecoveryObservationReplayCursors(true); }},
        Case{"recovery-observation-journal-replacement", RecoveryObservationJournalReplacement},
        Case{"standalone-recovery-native-proofs", StandaloneRecoveryNativeProofs}};
    if (argc == 3 && std::string_view(argv[1]) == "--case") {
        for (const auto& [name, run] : cases) if (name == argv[2]) { run(); return 0; }
        if (std::string_view(argv[2]) == "crash") { CrashBoundaries(std::filesystem::absolute(argv[0])); return 0; }
        if (std::string_view(argv[2]) == "recovery-input-crash") {
            RecoveryInputCrashBoundaries(std::filesystem::absolute(argv[0]));
            IndexedGroupCrashBoundaries(std::filesystem::absolute(argv[0]));
            return 0;
        }
        if (std::string_view(argv[2]) == "native-proof-crash") {
            const auto executable = std::filesystem::absolute(argv[0]);
            NativeProofCrashBoundaries(executable);
            EmptyAnchorCrashBoundaries(executable);
            ObservationCrashBoundaries(executable);
            return 0;
        }
        return 2;
    }
    if (argc != 1) return 2;
    for (const auto& [name, run] : cases) { (void)name; run(); }
}
