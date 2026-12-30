#include "commit_fuzz_common.hpp"
#include "backup.hpp"
#include "catalog_revision.hpp"
#include "chunkdb/change_feed.hpp"
#include "chunk_store_internal.hpp"
#include "crypto.hpp"
#include "feature_activation_records.hpp"
#include "feature_flags.hpp"
#include "feed_slot_records.hpp"
#include "migrations_records.hpp"
#include "populated_index_format.hpp"
#include "range_change.hpp"
#include "range_records.hpp"
#include "replication_members.hpp"
#include "secondary_index.hpp"
#include "store_manifest.hpp"
#include "txn_intent_format.hpp"
#include "typed_chunk_form.hpp"
#include "users.hpp"
#include "wal_archive.hpp"
#include "wal_writer.hpp"

#include <algorithm>
#include <array>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <span>
#include <sstream>
#include <string>
#include <utility>

namespace {
using chunkdb::fuzz::Bytes;
std::filesystem::path root;
void Save(std::string_view target, const std::string& name, const Bytes& bytes) {
    const auto dir = root / target;
    std::filesystem::create_directories(dir);
    std::ofstream out(dir / name, std::ios::binary | std::ios::trunc);
    out.exceptions(std::ios::failbit | std::ios::badbit);
    if (!bytes.empty()) out.write(reinterpret_cast<const char*>(bytes.data()), bytes.size());
}
Bytes Text(std::string_view text) { return {text.begin(), text.end()}; }
void Fixture(std::string_view target, const std::string& name, const Bytes& bytes) {
    Save(target, name, bytes);
    if (bytes.size() > 1U) {
        auto partial = bytes; partial.pop_back();
        Save(target, name + "-partial", partial);
        auto corrupt = bytes; corrupt.back() ^= 1U;
        Save(target, name + "-corrupt", corrupt);
    }
}
void ModelFixture(std::string_view target, const std::string& name, unsigned model, Bytes bytes) {
    bytes.insert(bytes.begin(), static_cast<std::uint8_t>(model));
    Fixture(target, name, bytes);
}
template <typename Range> Bytes Raw(const Range& range) { return {range.begin(), range.end()}; }
chunkdb::crypto::Sha256Digest Digest(std::uint8_t value) {
    chunkdb::crypto::Sha256Digest digest{};
    digest.front() = value;
    return digest;
}
chunkdb::CommitOwnerObjectRef Ref(chunkdb::CommitOwnerObjectKind kind, const Bytes& bytes) {
    return {kind, bytes.size(), chunkdb::crypto::Sha256Of(bytes)};
}
chunkdb::CommitOwnerPage EmptyPage(chunkdb::CommitOwnerTreeKind tree) {
    chunkdb::CommitOwnerPage page;
    page.scope = chunkdb::fuzz::kScope;
    page.tree = tree;
    return page;
}
chunkdb::CommitOwnerSet EmptySet(chunkdb::CommitOwnerTreeKind tree) {
    using namespace chunkdb;
    return {Ref(CommitOwnerObjectKind::kPage, SerializeCommitOwnerPage(EmptyPage(tree))), 0U,
        kCommitOwnerEmptyPageBytes, CommitOwnerSetHasher(tree).Finish()};
}
// A RESP3 bulk string.
std::string Bulk(std::string_view text) {
    return "$" + std::to_string(text.size()) + "\r\n" + std::string(text) + "\r\n";
}

void WalSeeds() {
    using namespace chunkdb;
    // Frames with the optional TLVs: MESSAGE and WRITE_TAG, then GROUP.
    const auto& geometry = fuzz::Model(1U);
    const Bytes payload(geometry.ChunkPayloadBytes(), 0U);
    const auto state = BuildChunkStateBytes(geometry, payload, FullPresenceBitmap(geometry));
    const FeedMessage message{"events", "payload"};
    const std::string write_tag = "tag-1";
    // A header without a feature makes the field of that feature a refusal.
    const auto header = [](std::uint32_t lacking) {
        auto features = kKnownFeatures;
        features.incompat &= ~lacking;
        return BuildWalHeader(fuzz::kCoord, fuzz::kId, features);
    };
    const auto tagged = [&](Bytes& wal, std::uint64_t revision) {
        WalFrameBuilder frame(&wal, 1U, Bytes{}, "admin", false, &message, &write_tag);
        frame.AppendSpan(0U, state.data(), state.size());
        (void)frame.Finish(revision, 10U);
    };
    const auto grouped = [&](Bytes& wal, std::uint64_t revision) {
        WalFrameBuilder frame(&wal, 1U, Text("fixture"), "admin", false, WalGroupRef{fuzz::kGroupId, 2U, 1U});
        frame.AppendSpan(0U, state.data(), state.size());
        (void)frame.Finish(revision, 11U);
    };
    auto wal = header(0U);
    tagged(wal, 1U);
    ModelFixture("wal", "message-write-tag", 1U, wal);
    grouped(wal, 2U);
    ModelFixture("wal", "group", 1U, wal);
    for (const auto& [name, lacking] : {std::pair{"write-tag-without-feature", kFeatureWriteTags},
             std::pair{"message-without-feature", kFeatureMessages}}) {
        auto off = header(lacking);
        tagged(off, 1U);
        ModelFixture("wal", name, 1U, off);
    }
    auto off = header(kFeatureCommitGroups);
    grouped(off, 1U);
    ModelFixture("wal", "group-without-feature", 1U, off);
}

void DirectorySeeds() {
    using namespace chunkdb;
    Fixture("manifest", "catalog-revision", EncodeCatalogRevision({fuzz::kId, 42U, true, {1U, 2U, 3U}}));
    Fixture("migrations", "feature-decision", EncodeFeatureActivationJournal(
        {fuzz::kId, kFeatureFeedSlots, {{"default", fuzz::kOtherId}, {"world", StoreId{9U}}}, {}}));
    Fixture("migrations", "feature-decision-groups", EncodeFeatureActivationJournal(
        {fuzz::kId, kFeatureCommitGroups, {{"default", fuzz::kOtherId}}, fuzz::kScope}));

    Users users;
    users.secret.fill(7U);
    scram::Verifier verifier;
    verifier.iterations = scram::kMinIterations;
    verifier.salt.assign(scram::kMinSaltBytes, 5U);
    verifier.stored_key = Digest(1U);
    verifier.server_key = Digest(2U);
    User admin;
    admin.verifier = verifier;
    admin.manages_users = true;
    admin.grants = {{kEveryTable, Right::kAdmin}};
    admin.server_rights = kKnownServerRights;
    User bot;
    bot.verifier = verifier;
    bot.added_verifier = verifier;
    bot.added_verifier->stored_key = Digest(3U);
    bot.added_verifier->server_key = Digest(4U);
    bot.requires_channel_binding = true;
    bot.grants = {{"default", Right::kWrite}};
    bot.prefix_grants = {{"world_", Right::kRead}};
    bot.max_connections = 4U;
    bot.statements_per_sec = 100U;
    users.users = {{"admin", admin}, {"bot", bot}};
    Fixture("users", "users", EncodeUsers(users));

    IndexManifest index;
    index.identity = {fuzz::kId, 2U, 5U, 16U, 3U, 4U};
    Fixture("index_manifest", "building", SerializeIndexManifest(index));
    index.state = IndexState::kReady;
    index.generation = 9U;
    index.runs = {{9U, 100U, Digest(1U)}, {4U, 50U, Digest(2U)}};
    Fixture("index_manifest", "ready", SerializeIndexManifest(index));

    Fixture("txn_intent", "rollback-2d", SerializeCheckedTxnIntent(
        {TxnIntentState::kRollback, 9U, {{{-1, 2}, 64U}, {{3, 4}, 0U}}}, 2U, fuzz::kId, 16U));
    Fixture("txn_intent", "committed-3d", SerializeCheckedTxnIntent(
        {TxnIntentState::kCommitted, 9U, {{{-1, 2, 3}, 72U}}}, 3U, fuzz::kId, 16U));
}

void ArchiveSeeds() {
    using namespace chunkdb;
    WalArchiveRecord record{fuzz::kId, 42U, 41U, WalArchiveContentName("users", {1U}), "", {}};
    record.chain = fuzz::kOtherId;
    const auto manifest = WalArchiveContentName("table.2", {2U}) + ".manifest";
    record.tables.push_back({"world", {3U}, 9U, 40U, 2U, manifest,
        {{"C_0_0.5-9.wal", 100U, 7U}, {"C_0_0.5.base", 80U, 8U}, {manifest, 10U, 9U}}, WalArchiveTableState::kSealed});
    record.tables.push_back({"", {4U}, std::nullopt, 0U, 0U, "", {{"C_1_0.3-4.wal", 10U, 9U}},
        WalArchiveTableState::kDetached});
    record.tables.push_back({"frozen", {5U}, 5U, 32U, 1U, WalArchiveContentName("table.1", {3U}) + ".manifest", {},
        WalArchiveTableState::kFenced, "lost durability"});
    record.tables.push_back({"busy", {6U}, std::nullopt, 0U, 0U, "", {}, WalArchiveTableState::kBusy});
    record.commits = {7U, 0U, 600'000U, 1U << 26U, {}};
    record.tables.front().deletion_floor = 3U;
    for (auto& table : record.tables)
        for (auto& file : table.files) file.digest = crypto::Sha256Of(Text(file.name));
    SetWalArchiveCoverage(record);
    Fixture("wal_archive", "record", SerializeWalArchiveRecord(record));
    const Bytes results{1U, 2U};
    record.commits.request_txn = 6U;
    record.commits.request_files = {{WalArchiveContentName("requests", results), results.size(), 3U, crypto::Sha256Of(results)}};
    SetWalArchiveCoverage(record);
    Fixture("wal_archive", "id-files", SerializeWalArchiveRecord(record));
    record.certified_time_bounds = true;
    SetWalArchiveCoverage(record);
    Fixture("wal_archive", "timed", SerializeWalArchiveRecord(record));
    Fixture("wal_archive", "chain", SerializeWalArchiveChain(fuzz::kId, 42U));
    Fixture("wal_archive", "timed-chain", SerializeWalArchiveChain(fuzz::kId, 42U, 40U));
}

void CoordinateIndexSeeds() {
    using namespace chunkdb;
    for (unsigned model = 0; model < fuzz::kIndexModelCount; ++model) {
        const auto& geometry = fuzz::IndexModel(model);
        const auto coord = fuzz::IndexCoord(model);
        const auto large = geometry.ChunkToLarge(coord);
        const auto name = std::to_string(model);
        const auto header = SerializeChunkIndexHeader({fuzz::kId, geometry.dims(), large});
        const auto append = [&](Bytes& out, const ChunkIndexRecord& record) {
            const auto bytes = SerializeChunkIndexRecord(record, geometry, large);
            out.insert(out.end(), bytes.begin(), bytes.end());
        };
        // The count file of a chunk: the header and one live record with its count.
        auto count = header;
        append(count, {ChunkIndexKind::kLive, coord, 7U, 11U, 1U, 3U});
        ModelFixture("coordinate_index", "count-" + name, model, count);
        auto log = count;
        append(log, {ChunkIndexKind::kDeleted, coord, 8U, 12U, 1U});
        append(log, {ChunkIndexKind::kForget, coord, 8U, 12U, 1U});
        ModelFixture("coordinate_index", "log-" + name, model, log);
        // The log with a committed extent selected after the model bit: two
        // whole records, and one byte into the second record.
        ModelFixture("coordinate_index", "log-" + name + "-cut-aligned", model + fuzz::kIndexModelCount * 4U, log);
        ModelFixture("coordinate_index", "log-" + name + "-cut-misaligned", model + fuzz::kIndexModelCount * 3U, log);
        const auto inventory = [&](const IndexInventoryHeader& fixed, const IndexInventoryEntry& entry) {
            std::ostringstream output(std::ios::binary);
            WriteIndexInventory(output, fixed, std::span(&entry, 1U));
            return Text(output.str());
        };
        ModelFixture("coordinate_index", "inventory-" + name, model,
            inventory({fuzz::kId, geometry.dims(), false, 0U, 0U, 1U, 1U}, {large, log.size(), 0U, {}}));
        ModelFixture("coordinate_index", "inventory-pending-" + name, model,
            inventory({fuzz::kId, geometry.dims(), true, 5U, 5U, 1U, 2U}, {large, log.size(), header.size(), Digest(1U)}));
    }
}

void CommitGroupSeeds() {
    using namespace chunkdb;
    CommitGroupDecision observed;
    observed.directory_id = fuzz::kId;
    observed.id = fuzz::kGroupId;
    observed.durability = CommitGroupDurability::kSynced;
    observed.created_ms = 123U;
    observed.tag.emplace();
    CommitGroupMember member;
    member.table_epoch = fuzz::kTableEpoch;
    member.dims = 3U;
    member.kind = CommitGroupMemberKind::kObserved;
    member.coord = {-1, 2, -3};
    member.revision = 42U;
    member.commit_time_ms = 9U;
    member.schema_version = 7U;
    observed.members.push_back(member);
    observed.versions.push_back({fuzz::kTableEpoch, 42U, "old-name"});
    Fixture("commit_group", "decision-observed", SerializeCommitGroupDecision(observed));

    auto changed = observed;
    changed.txn = 77U;
    changed.request = CommitRequestBinding{"alice", {0U, 0xFFU}, Digest(0x61U)};
    changed.tag = Bytes{1U, 2U};
    auto& written = changed.members.front();
    written.kind = CommitGroupMemberKind::kChanged;
    written.wal_before_bytes = 72U;
    written.frame_offset = 72U;
    written.frame_bytes = 128U;
    written.frame_sha256 = Digest(0x62U);
    written.rollback_base = {CommitRollbackBaseKind::kImage, 11U, 8U, 6U, 512U, Digest(0x63U)};
    written.certified_prefix = {72U, Digest(0x64U)};
    const auto decision = SerializeCommitGroupDecision(changed);
    const auto digest = crypto::Sha256Of(decision);
    Fixture("commit_group", "decision-changed", decision);
    Fixture("commit_group", "receipt", Raw(SerializeCommitGroupReceipt({fuzz::kId, fuzz::kGroupId, digest})));
    Fixture("commit_group", "seal", SerializeCommitGroupSeal({changed, digest}));

    const auto header = Raw(SerializeCommitJournalHeader(fuzz::kJournal));
    Fixture("commit_group", "journal-header", header);
    auto journal = header;
    journal.insert(journal.end(), decision.begin(), decision.end());
    const CommitJournalCut cut{journal.size(), fuzz::kGroupId, CommitRecordKind::kDecision, crypto::Sha256Of(journal)};
    Fixture("commit_group", "journal-inventory", Raw(SerializeCommitJournalInventory({fuzz::kJournal, 3U, cut})));
    const CommitIdEntry entry{changed.request->user, changed.request->id, fuzz::kGroupId, digest,
        changed.request->fingerprint, changed.created_ms};
    Fixture("commit_group", "id-inventory", SerializeCommitIdInventory({fuzz::kJournal, 4U, cut, {entry}}));
    Fixture("commit_group", "id-inventory-empty", SerializeCommitIdInventory({fuzz::kJournal, 1U,
        {kCommitJournalHeaderBytes, {}, CommitRecordKind::kNone, crypto::Sha256Of(header)}, {}}));
}

void CommitOwnerSeeds() {
    using namespace chunkdb;
    const auto& scope = fuzz::kScope;
    const auto& key = fuzz::kCoverageKey;
    Fixture("commit_owner", "scope", Raw(SerializeCommitOwnerScope(scope)));
    Fixture("commit_owner", "coverage-key", Raw(EncodeCommitOwnerCoverageKey(key)));
    Fixture("commit_owner", "group-key", Raw(EncodeCommitOwnerGroupKey(fuzz::kGroupId)));
    Fixture("commit_owner", "member-key", Raw(EncodeCommitOwnerMemberKey(fuzz::kMemberKey)));
    Fixture("commit_owner", "counter", Raw(SerializeCommitCounter({scope, {6U}, 1U, 1U})));

    unsigned index = 0U;
    for (const auto tree : {CommitOwnerTreeKind::kCoverage, CommitOwnerTreeKind::kGroups, CommitOwnerTreeKind::kMembers,
             CommitOwnerTreeKind::kOwnerEdges, CommitOwnerTreeKind::kObservations})
        Fixture("commit_owner", "page-empty-" + std::to_string(index++), SerializeCommitOwnerPage(EmptyPage(tree)));

    const CommitOwnerMemberValue member{scope, 1U, fuzz::kGroupId, Digest(5U), 0U, 1U, key,
        CommitGroupMemberKind::kChanged, 7U, 11U, 1U};
    const auto member_bytes = Raw(SerializeCommitOwnerMember(member));
    Fixture("commit_owner", "member", member_bytes);
    auto leaf = EmptyPage(CommitOwnerTreeKind::kMembers);
    leaf.node = CommitOwnerNodeKind::kLeaf;
    leaf.prefix = Raw(EncodeCommitOwnerMemberKey(fuzz::kMemberKey));
    leaf.value = Ref(CommitOwnerObjectKind::kMemberValue, member_bytes);
    leaf.subtree_keys = 1U;
    leaf.subtree_bytes = kCommitOwnerEmptyPageBytes + leaf.prefix.size() + kCommitOwnerReferenceBytes + member_bytes.size();
    const auto leaf_bytes = SerializeCommitOwnerPage(leaf);
    Fixture("commit_owner", "page-leaf", leaf_bytes);
    auto other = leaf;
    other.prefix.back() = 1U;
    auto branch = EmptyPage(CommitOwnerTreeKind::kMembers);
    branch.node = CommitOwnerNodeKind::kBranch;
    branch.prefix.assign(leaf.prefix.begin(), leaf.prefix.end() - 1);
    for (const auto& child : {leaf, other})
        branch.children.push_back({child.prefix.back(), 1U, child.subtree_bytes,
            Ref(CommitOwnerObjectKind::kPage, SerializeCommitOwnerPage(child))});
    branch.subtree_keys = 2U;
    branch.subtree_bytes = kCommitOwnerEmptyPageBytes + branch.prefix.size() + 72U * 2U + 2U * leaf.subtree_bytes;
    Fixture("commit_owner", "page-branch", SerializeCommitOwnerPage(branch));

    // Roots: the initial inactive one and an active one selecting empty trees.
    CommitOwnerRoot owner_root;
    owner_root.scope = scope;
    Fixture("commit_owner", "root-inactive", Raw(SerializeCommitOwnerRoot(owner_root)));
    owner_root.generation = 2U;
    owner_root.state = CommitOwnerState::kActive;
    owner_root.coverage_tree = Ref(CommitOwnerObjectKind::kPage, SerializeCommitOwnerPage(EmptyPage(CommitOwnerTreeKind::kCoverage)));
    owner_root.group_tree = Ref(CommitOwnerObjectKind::kPage, SerializeCommitOwnerPage(EmptyPage(CommitOwnerTreeKind::kGroups)));
    const CommitJournalCut start{kCommitJournalHeaderBytes, {}, CommitRecordKind::kNone,
        crypto::Sha256Of(SerializeCommitJournalHeader(fuzz::kJournal))};
    owner_root.journal_inventory = Ref(CommitOwnerObjectKind::kJournalInventory,
        Raw(SerializeCommitJournalInventory({fuzz::kJournal, 1U, start})));
    owner_root.id_inventory = Ref(CommitOwnerObjectKind::kIdInventory, SerializeCommitIdInventory({fuzz::kJournal, 1U, start, {}}));
    owner_root.reference_context = fuzz::kJournal;
    owner_root.reference_replay = start;
    Fixture("commit_owner", "root-active", Raw(SerializeCommitOwnerRoot(owner_root)));

    // Coverage values: never written, an image with its producer, and a retained deletion.
    CommitOwnerCoverageValue coverage;
    coverage.scope = scope;
    coverage.key = key;
    coverage.covered = EmptySet(CommitOwnerTreeKind::kMembers);
    Fixture("commit_owner", "coverage-never-written", SerializeCommitOwnerCoverage(coverage));
    coverage.state = CommitOwnerCoverageState::kImage;
    coverage.identity = {7U, 11U, 1U};
    coverage.image = CommitOwnerNativeRef{CommitOwnerNativeKind::kImage, 1024U, Digest(9U)};
    coverage.producer = member;
    Fixture("commit_owner", "coverage-image", SerializeCommitOwnerCoverage(coverage));
    const Geometry shape({1U, 1U, 2U, 2U, 8U});
    const auto large = shape.ChunkToLarge(key.coord);
    const auto log_header = SerializeChunkIndexHeader({key.table_epoch, key.dims, large});
    const auto deleted = SerializeChunkIndexRecord({ChunkIndexKind::kDeleted, key.coord, 7U, 11U, 1U}, shape, large);
    const IndexInventoryEntry shard{large, log_header.size() + deleted.size(), 0U, {}};
    std::ostringstream output(std::ios::binary);
    WriteIndexInventory(output, {key.table_epoch, key.dims, false, 0U, 0U, 1U, 1U}, std::span(&shard, 1U));
    const auto inventory = Text(output.str());
    CommitOwnerRetainedProof retained;
    retained.inventory_bytes = inventory.size();
    retained.record_offset = log_header.size();
    retained.inventory_sha256 = crypto::Sha256Of(inventory);
    std::copy_n(inventory.begin(), 60U, retained.inventory_header.begin());
    std::copy_n(inventory.begin() + 60, 48U + 8U * key.dims, retained.inventory_entry.begin());
    std::copy(log_header.begin(), log_header.end(), retained.log_header.begin());
    std::copy(deleted.begin(), deleted.end(), retained.record.begin());
    coverage.producer.reset();
    coverage.image.reset();
    coverage.state = CommitOwnerCoverageState::kRetainedEmpty;
    coverage.retained = retained;
    Fixture("commit_owner", "coverage-retained", SerializeCommitOwnerCoverage(coverage));

    CommitOwnerGroupValue group;
    group.scope = scope;
    group.generation = 2U;
    group.group_id = fuzz::kGroupId;
    group.decision_sha256 = Digest(5U);
    group.source = CommitOwnerJournalRecord{fuzz::kJournal, CommitRecordKind::kDecision, 64U, 156U, Digest(5U)};
    group.members = EmptySet(CommitOwnerTreeKind::kMembers);
    group.owners = EmptySet(CommitOwnerTreeKind::kOwnerEdges);
    group.observations = EmptySet(CommitOwnerTreeKind::kObservations);
    Fixture("commit_owner", "group-journal", SerializeCommitOwnerGroup(group));
    group.source = CommitOwnerSealSource{608U, Digest(7U)};
    group.durability = CommitOwnerDurabilityProof::kReceipt;
    group.receipt = CommitOwnerJournalRecord{fuzz::kJournal, CommitRecordKind::kReceipt, 220U, 100U, Digest(8U)};
    Fixture("commit_owner", "group-seal-receipt", SerializeCommitOwnerGroup(group));

    auto seen = member;
    seen.kind = CommitGroupMemberKind::kObserved;
    CommitOwnerObservation observation{scope, 2U, seen, CommitOwnerNativeRef{CommitOwnerNativeKind::kImage, 1024U, Digest(9U)}};
    Fixture("commit_owner", "observation-image", SerializeCommitOwnerObservation(observation));
    observation.source = retained;
    Fixture("commit_owner", "observation-retained", SerializeCommitOwnerObservation(observation));
    observation.source = CommitOwnerObservationWal{CommitOwnerImageBase{{6U, 10U, 1U},
        {CommitOwnerNativeKind::kImage, 1024U, Digest(9U)}}, {CommitOwnerNativeKind::kWalPrefix, 200U, Digest(8U)}};
    Fixture("commit_owner", "observation-wal", SerializeCommitOwnerObservation(observation));

    const CommitOwnerObjectRef coverage_ref{CommitOwnerObjectKind::kCoverageValue, 240U, Digest(9U)};
    CommitOwnerFeedEdge feed;
    feed.coverage = key;
    feed.slots = {CommitOwnerNativeKind::kFeedSlots, 40U, Digest(7U)};
    feed.slot_name[0U] = 's';
    feed.slot_name_bytes = 1U;
    feed.archive = {CommitOwnerNativeKind::kWalPrefix, 200U, Digest(8U)};
    feed.frame_offset = 64U;
    feed.frame_bytes = 100U;
    feed.frame_sha256 = Digest(9U);
    const std::array<CommitOwnerEdgeSource, 6U> sources{
        CommitOwnerProducerEdge{key, coverage_ref, 0U},
        CommitOwnerCoveredEdge{key, coverage_ref, 0U},
        CommitOwnerRollbackEdge{{6U}, Digest(7U), {CommitOwnerObjectKind::kGroupValue, 509U, Digest(8U)}, 256U, 0U, key, {6U, 10U, 1U}},
        feed,
        CommitOwnerIdEdge{{CommitOwnerObjectKind::kIdInventory, 400U, Digest(9U)}, 1U, 160U, 113U, Digest(8U), Digest(7U)},
        CommitOwnerTransitionEdge{{CommitOwnerObjectKind::kReplacementPlan, 68U, Digest(9U)}, 1U, 256U}};
    static constexpr std::array<std::string_view, 6U> names{"producer", "covered", "rollback", "feed", "id", "transition"};
    // Each edge after the key it is stored under; the ID edge also alone, under the harness key.
    for (std::size_t i = 0; i < sources.size(); ++i) {
        const auto key = EncodeCommitOwnerEdgeKey(sources[i]);
        const auto value = SerializeCommitOwnerEdge({scope, 2U, fuzz::kGroupId, Digest(5U), sources[i]});
        Fixture("commit_owner", "edge-" + std::string(names[i]), fuzz::JoinEdgeInput(key, value));
        Fixture("commit_owner", "edge-key-" + std::string(names[i]), Raw(key));
        if (names[i] == "id") Fixture("commit_owner", "edge-value-id", value);
    }
}

void ReplicationSeeds() {
    // Pushes of WATCH t REPLICATION as APPLY takes them: a chunk form, changed
    // rows, a deletion, a table list and a progress push.
    const std::string epoch = Bulk("0102030405060708090a0b0c0d0e0f10");
    const std::string head = Bulk("replication") + epoch + ":5\r\n:1727786400123\r\n";
    Fixture("replication", "form", Text(">9\r\n" + head + Bulk("admin") + ":1\r\n*1\r\n*5\r\n:-3\r\n:7\r\n:5\r\n" +
        Bulk("form") + Bulk("abc") + "_\r\n_\r\n"));
    Fixture("replication", "rows", Text(">10\r\n" + head + "_\r\n(2\r\n*1\r\n*5\r\n:0\r\n:0\r\n:5\r\n" + Bulk("rows") +
        "*2\r\n*2\r\n*3\r\n:1\r\n:2\r\n*2\r\n" + Bulk("7") + "_\r\n*3\r\n:3\r\n:0\r\n_\r\n*1\r\n" + Bulk("label") +
        "_\r\n_\r\n*1\r\n" + Bulk("default")));
    Fixture("replication", "deleted-3d", Text(">9\r\n" + head + "+bot\r\n:1\r\n*1\r\n*6\r\n:-3\r\n:7\r\n:2\r\n:5\r\n" +
        Bulk("form") + "_\r\n_\r\n_\r\n"));
    Fixture("replication", "rows-3d", Text(">9\r\n" + head + "_\r\n:1\r\n*1\r\n*6\r\n:0\r\n:0\r\n:0\r\n:5\r\n" + Bulk("rows") +
        "*2\r\n*1\r\n*4\r\n:1\r\n:2\r\n:3\r\n*1\r\n" + Bulk("7") + "_\r\n_\r\n_\r\n"));
    Fixture("replication", "progress", Text(">3\r\n" + Bulk("progress") + epoch + ":9\r\n"));

    using namespace chunkdb;
    // A member record as JOIN sends it, and election records of a group in
    // which a new member takes the vote of a lost one.
    const auto member = [](const StoreId& identity, std::string name, bool voter) {
        return MemberRecord{.identity = identity, .voter = voter, .admitted = 1U, .name = name,
            .endpoint = "chunks://" + name + ".example:4242"};
    };
    auto joining = member(fuzz::kId, "chunkdb-0", false);
    joining.admitted = 0U;
    joining.wants_vote = true;
    joining.extensions = {{.type = 9U, .bytes = {1U, 2U}}};
    Fixture("replication", "member", EncodeMemberRecord(joining));
    using Kind = MembersEntry::Kind;
    MembersEntry record{.kind = Kind::kTermStart, .users = Digest(1U), .catalog = Digest(2U),
        .members = {.index = 1U, .members = {member(fuzz::kId, "chunkdb-0", true), member(fuzz::kOtherId, "chunkdb-1", true)}}};
    Fixture("replication", "members-term-start", EncodeMembersEntry(record));
    auto replacement = member(StoreId{8U}, "chunkdb-1", false);
    replacement.admitted = 7U;
    replacement.wants_vote = true;
    replacement.replaces = fuzz::kOtherId;
    record.kind = Kind::kLearners;
    record.members.index = 7U;
    record.members.members.insert(record.members.members.begin() + 1, replacement);
    Fixture("replication", "members-learners", EncodeMembersEntry(record));
    record.kind = Kind::kJoint;
    record.members.index = 8U;
    record.members.members[0].incoming = record.members.members[1].incoming = true;
    Fixture("replication", "members-joint", EncodeMembersEntry(record));
    record.kind = Kind::kFinal;
    record.members = record.members.Final(9U);
    Fixture("replication", "members-final", EncodeMembersEntry(record));
}

void RangeSeeds() {
    using namespace chunkdb;
    // A map group that divides its only range between itself and another group.
    RangeRecords records;
    ClusterRecord cluster;
    cluster.id = StoreId{7U};
    cluster.map_group = cluster.group = fuzz::kId;
    cluster.version = cluster.last_range = 1U;
    records.cluster = cluster;
    GroupRecord group;
    group.name = "a";
    group.endpoints.push_back("chunks://a.example:4242");
    records.groups.emplace(fuzz::kId, group);
    group.name = "b";
    records.groups.emplace(fuzz::kOtherId, group);
    records.maps.emplace("terrain", MapRecord{RangeMap(2U, 1U, fuzz::kId), {}});
    TableRecord table;
    table.map = "terrain";
    table.id = StoreId{8U};
    StoreManifest definition;
    definition.schema = SingleBitsColumnSchema(definition.geometry.block_bits);
    table.definition = SharedDefinition(table.id, definition, {});
    records.tables.emplace("world", table);
    LocalRange range;
    range.map = "terrain";
    records.ranges.emplace(1U, range);
    const auto file = [](const RangeRecords& value) {
        RangeFile result;
        result.directory = StoreId{9U};
        result.applied = {3U, 41U};
        result.records = value;
        return EncodeRangeFile(result);
    };
    Fixture("ranges", "file", file(records));
    auto changed = PlanSplit(records, 1U, 0U, -5, fuzz::kOtherId);
    const auto plan = changed.changes.at(1U);
    changed = AcceptPlan(changed, 1U, plan).value();
    changed = BeginImport(changed, 2U, 1U, plan, AnswerAbout(changed, 1U, 1U)).value();
    RangeEnd end;
    end.table = "world";
    end.epoch = fuzz::kId;
    end.revision = 77U;
    const std::vector<RangeEnd> ends{end};
    changed = FreezeRange(changed, 1U, 1U, ends).value();
    changed = CompleteImport(changed, 2U, AnswerAbout(changed, 1U, 1U), ends).value();
    Fixture("ranges", "file-split", file(changed));
    Fixture("ranges", "entry", EncodeRangeEntry(MakeRangeEntry(records, changed)));
    Fixture("ranges", "entry-removal", EncodeRangeEntry(MakeRangeEntry(changed, records)));

    RangeImportEntry copy;
    copy.change = 1U;
    copy.epoch = fuzz::kOtherId;
    copy.cut = 77U;
    ImportChunk chunk;
    chunk.coord = fuzz::kCoord;
    chunk.revision = 70U;
    chunk.commit_time_ms = 1727786400123U;
    chunk.frame = {1U, 2U, 3U};
    copy.chunks.push_back(chunk);
    copy.deletion_floor = 5U;
    Fixture("ranges", "import", EncodeRangeImportEntry(copy));
}

void MoreSeeds() {
    RangeSeeds();
    WalSeeds();
    DirectorySeeds();
    ArchiveSeeds();
    CoordinateIndexSeeds();
    CommitGroupSeeds();
    CommitOwnerSeeds();
    ReplicationSeeds();
}
}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) { std::cerr << "usage: chunkdb_fuzz_seeds CORPUS_DIRECTORY\n"; return 2; }
    root = argv[1];
    using namespace chunkdb;
    // Shapes and mutations used by wal_format/chunk_image/typed_columns tests.
    for (unsigned model = 0; model < fuzz::kModelCount; ++model) {
        const auto& geometry = fuzz::Model(model);
        Bytes payload(geometry.ChunkPayloadBytes(), 0U);
        Bytes presence = FullPresenceBitmap(geometry);
        const auto name = "model-" + std::to_string(model);
        for (auto compression : {CheckpointCompression::kNone, CheckpointCompression::kZrle}) {
            ModelFixture("image", name + (compression == CheckpointCompression::kNone ? "-raw" : "-zrle"),
                model, SerializeChunkImage(geometry, fuzz::kCoord, payload, presence,
                    compression, 42U, 1727786400123ULL, fuzz::kId));
        }
        auto wal = BuildWalHeader(fuzz::kCoord, fuzz::kId, kTableBaselineFeatures);
        ModelFixture("wal", name + "-header", model, wal);
        auto state = BuildChunkStateBytes(geometry, payload, presence);
        WalFrameBuilder frame(&wal, 1U, Text("fixture"), "admin");
        frame.AppendSpan(0U, state.data(), state.size());
        (void)frame.Finish(1U, 10U);
        ModelFixture("wal", name + "-span", model, wal);
        // The production encoder keeps this seed in the current SET CHUNK form.
        ChunkState form{.version = 42U, .payload = payload, .presence_bitmap = presence,
            .commit_time_ms = 1727786400123ULL, .chunk_columns = geometry.default_chunk_columns()};
        const auto& columns = geometry.layout().schema().columns;
        for (std::size_t index = 0; index < columns.size(); ++index)
            if (geometry.layout().FixedColumnAt(index) == nullptr)  // text and bytes values
                form.vars.Assign({columns[index].id, 0U}, Text(columns[index].name));
        ModelFixture("chunk_form", name, model,
            EncodeSectionedChunkState(geometry, form, kVarMaxChunkBytesLimit));
    }
    // Equivalent to manifest, slot-record and migration-record unit fixtures.
    const auto& geometry = fuzz::Model(1U);
    StoreManifest manifest{kTableBaselineFeatures, geometry.config(), fuzz::kId,
        EncodeTableOptions(TableOptions{}), geometry.layout().schema()};
    // The commit_groups bit requires the owner scope it binds.
    const CommitOwnerScope owner{fuzz::kId, {17U}, CommitOwnerRole::kCatalog};
    manifest.commit_owner = owner;
    const auto before = SerializeStoreManifest(manifest);
    Fixture("manifest", "table", before);
    Fixture("manifest", "directory", SerializeDataDirManifest({kDefaultFeatures, fuzz::kId, {}, owner}));
    auto indexed = manifest;
    indexed.features.incompat |= kFeatureSecondaryIndexes;
    indexed.indexes.push_back({.name = "by_value", .id = 1U, .column_id = manifest.schema.columns.front().id});
    Fixture("manifest", "indexed-table", SerializeStoreManifest(indexed));
    auto part = manifest;
    part.features.incompat |= kFeatureRangeParts;
    part.part = TablePart{.map = "terrain", .dims = 2U, .range = 7U, .box = {}, .parent_epoch = {5U}};
    Fixture("manifest", "part-table", SerializeStoreManifest(part));
    Fixture("slots", "active-lost", SerializeFeedSlotRecords(
        {fuzz::kId, 987U, {{"consumer_1", 123U, false}, {"lost", 456U, true}}}));
    Fixture("slots", "owned-filtered", SerializeFeedSlotRecords({fuzz::kId, 987U,
        {{"owned", 123U, false, {.areas = {FeedArea{{-1, -2}, {3, 4}}}, .column_ids = std::vector<std::uint32_t>{2U, 1U}}, false, "bot"},
         {"unowned", 456U, false}}}));
    Fixture("slots", "owned-space", SerializeFeedSlotRecords({fuzz::kId, 987U,
        {{"space", 123U, false, {.areas = {FeedArea{{-1, -2, -3}, {3, 4, 5}, 3U}}, .chunks = true}, false, "bot"}}, true, 3U}));
    Fixture("slots", "several-areas", SerializeFeedSlotRecords({fuzz::kId, 987U,
        {{"one", 123U, false, {.areas = {FeedArea{{5, 5}, {6, 6}}}}},
         {"several", 456U, false, {.areas = {FeedArea{{-4, -4}, {-3, -3}}, FeedArea{{0, 0}, {1, 1}}}}}}}));
    const MigrationRecord record{"set_options", 1234U, "admin", "ALTER TABLE default SET checkpoint_updates = 512"};
    const auto ledger = EncodeMigrationRecords(fuzz::kId, {record});
    Fixture("migrations", "ledger", ledger);
    manifest.options = EncodeTableOptions(TableOptions{.checkpoint_update_interval = 512U});
    MigrationJournal journal;
    journal.data_dir_id = fuzz::kId; journal.record = record;
    journal.table = "default"; journal.table_id = fuzz::kId;
    journal.files = {{"tables/default/table.manifest", before, SerializeStoreManifest(manifest)},
        {std::string(kMigrationsFileName), std::nullopt, ledger}};
    Fixture("migrations", "journal", EncodeMigrationJournal(journal));
    Fixture("backup", "marker", SerializeBackupRecord({123U,
        {{"default", fuzz::kId, 3U}}, {{"chunkdb.manifest", 44U, 0U}, {"chunkdb.users", 100U, 1U}}, {}}));
    Fixture("backup", "marker_skipped", SerializeBackupRecord({123U, {{"default", fuzz::kId, 3U}},
        {{"chunkdb.manifest", 44U, 0U}}, {{"default", 3U, ChunkCoord{-1, 2, 3}, "wal_damaged", {}, {}}}}));
    // Request examples from the parser and server's framing/login fixtures.
    unsigned index = 0U;
    // Statements from the CQL reference pages and the parser tests.
    for (std::string_view statement : {"PING", "GET BLOCK 0 0 FROM default", "SET BLOCK 0 0 IN default value = b'11111111'",
             "GET AREA 0 0 TO 3 3 FROM default", "GET AREA AROUND 0 0 RADIUS 1 FROM default", "WATCH default AREA 0 0 TO 1 1",
             "WATCH default SLOT 'consumer' AFTER 000102030405060708090a0b0c0d0e0f 2", "UNWATCH", "SHOW TABLES", "SHOW SLOTS ON default", "SHOW USERS",
             "SHOW MIGRATIONS", "DESCRIBE default", "BEGIN", "COMMIT", "ROLLBACK", "FLUSH WAL",
             "CREATE TABLE world (value u8) CHUNK 4 x 4", "CREATE TABLE IF NOT EXISTS w (kind u8, name text(16) NULL DEFAULT 'a') CHUNK 2 x 2",
             "ALTER TABLE world ADD COLUMN IF NOT EXISTS light u4 DEFAULT 15", "ALTER TABLE world ALTER COLUMN kind TYPE u16",
             "ALTER TABLE world RENAME COLUMN name TO label", "ALTER TABLE world SET var_max_chunk_bytes = 2097152",
             "DROP TABLE IF EXISTS world", "SET BLOCK 0 0 IN world kind = 1, name = 'grass' IF VERSION 3",
             "DELETE BLOCK 0 0 FROM world IF VERSION 3", "GET BLOCK 0 0 FROM world COLUMNS name",
             "SCAN CHUNKS FROM world AFTER 0 0 LIMIT 10", "CREATE SLOT 'consumer' ON world", "CREATE SLOT 'owned' ON world OWNER bot CHUNKS", "DROP SLOT IF EXISTS 'consumer' ON world",
             "CREATE USER bot VERIFIER  MANAGES USERS", "ALTER USER bot NO MANAGES USERS", "DROP USER IF EXISTS bot",
             "GRANT READ, WRITE ON world TO bot", "REVOKE WRITE ON world FROM bot",
             "MIGRATE 'label' ALTER TABLE world ADD COLUMN label text(16) NULL", "SET CHUNK 0 0 IN world $1",
             "BACKUP TO 'copy'", "COPY BLOCKS -1 0 TO 4 5 FROM world INTO copy AT 7 -8 CLEAR ABSENT WHERE kind > 1 RETURNING OLD kind TAG $1",
             "MOVE AREA AROUND 0 0 RADIUS 1 IN world AT 3 0",
             "EXPLAIN GET BLOCKS FROM world WHERE kind = 1 AND light > 2 ALLOW SCAN",
             "GET AREA AROUND 0 0 RADIUS 3 WITHIN -9223372036854775808 -9223372036854775808 TO 9223372036854775807 -1 FROM world AFTER 5 5 LIMIT 10",
             "SCAN CHUNKS FROM world AREA AROUND 1 2 3 RADIUS 4 WITHIN 0 0 0 TO 2 2 2 AFTER -1 0 0 WITH DATA",
             "AGGREGATE AREA AROUND 0 0 RADIUS 3 WITHIN 0 0 TO 3 3 FROM world COUNT(*) BY CHUNK",
             "SET AREA AROUND 0 0 RADIUS 3 WITHIN 0 0 TO 3 3 IN world kind = kind + 1 WHERE EXISTS",
             "COPY AREA AROUND 0 0 RADIUS 3 WITHIN 0 0 TO 3 3 FROM world INTO copy AT 0 0",
             "CHECK TABLE world AREA AROUND 0 0 RADIUS 3 WITHIN 0 0 TO 3 3"})
        Fixture("cql", "statement-" + std::to_string(index++), Text(statement));
    Fixture("request", "ping", Text("PING\r\n"));
    Fixture("request", "pipeline", Text("BEGIN\r\nPING\r\nROLLBACK\r\n"));
    Fixture("request", "hello", Text("HELLO 3 USER user $1\r\n$18\r\nn,,n=user,r=client\r\n"));
    Fixture("request", "proof", Text("AUTH $1\r\n$28\r\nc=biws,r=clientserver,p=AA==\r\n"));
    Fixture("request", "parameter", Text("SET BLOCK 0 0 IN default label = $1\r\n$8\r\n11111111\r\n"));
    Fixture("request", "null", Text("SET BLOCK 0 0 IN default label = $1\r\n$-1\r\n"));
    MoreSeeds();
    for (std::string_view target : {"cql", "request", "chunk_form", "wal", "image", "manifest", "slots", "migrations", "backup",
             "users", "index_manifest", "txn_intent", "wal_archive", "coordinate_index", "commit_group", "commit_owner",
             "replication", "ranges"})
        Save(target, "empty", {});
    return 0;
}
