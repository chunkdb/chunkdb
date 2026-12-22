#include <atomic>
#include <cassert>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <future>
#include <map>
#include <string>

#ifndef _WIN32
#include <sys/wait.h>
#endif

#include "chunk_store_internal.hpp"
#include "checkpoint.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/table_catalog.hpp"
#include "commit_owner_bootstrap.hpp"
#include "feature_activation_records.hpp"
#include "feature_flags.hpp"
#include "process_lock.hpp"
#include "shared_durability_log.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"
#include "txn_test_utils.hpp"

namespace chunkdb {
struct FeatureActivationTestAccess {
    static bool MaintenanceRunning(const Table& table) {
        return table.store_ && table.store_->maintenance_task_ != nullptr;
    }
    static bool MetadataExcluded(TableCatalog& catalog) {
        if (!catalog.feature_metadata_gate_.try_lock_shared()) return true;
        catalog.feature_metadata_gate_.unlock_shared(); return false;
    }
};
}

namespace {
using namespace chunkdb;
using Bytes = std::vector<std::uint8_t>;

void Save(const std::filesystem::path& path, const Bytes& bytes) {
    std::ofstream out(path, std::ios::binary | std::ios::trunc);
    out.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    assert(out.good());
}
template <typename Fn> void Reject(Fn&& fn, std::string_view reason) {
    try { fn(); }
    catch (const std::exception& error) {
        assert(std::string_view(error.what()).find(reason) != std::string_view::npos); return;
    }
    assert(false && "activation should have been refused");
}
Bytes Checksum(Bytes bytes) {
    const auto crc = Crc32(bytes.data(), bytes.size() - 4U);
    for (unsigned i = 0; i < 4U; ++i) bytes[bytes.size() - 4U + i] = static_cast<std::uint8_t>(crc >> (8U * i));
    return bytes;
}
std::map<std::string, Bytes> Tree(const std::filesystem::path& root) {
    std::map<std::string, Bytes> tree;
    for (const auto& entry : std::filesystem::recursive_directory_iterator(root)) {
        const auto relative = entry.path().lexically_relative(root).generic_string();
        // An open catalog's heartbeat thread rewrites writer.meta through
        // temporary files on its own schedule. It is not activation state,
        // so it is skipped before anything reads it.
        if (relative == ".chunkdb.lock/writer.meta" || relative.starts_with(".chunkdb.lock/writer.meta.tmp.")) continue;
        // Preserve empty lock files in the inventory. On Windows the
        // root writer lock denies sharing and snapshot leases lock a byte.
        const auto name = entry.path().filename();
        const bool lock_file = entry.path().parent_path().filename() == ".chunkdb.lock" &&
            (name == "writer.lock" || name == "snapshot.owner" || name == "snapshot.writer");
        if (lock_file)
            assert(entry.is_regular_file() && entry.file_size() == 0U);
        tree.emplace(relative, !lock_file && entry.is_regular_file()
            ? LoadFile(entry.path()) : Bytes{});
    }
    return tree;
}

FeatureActivationJournal Seed(const std::filesystem::path& root) {
    CatalogConfig config; config.data_dir = root;
    const GeometryConfig geometry{1U, 1U, 2U, 2U, 8U};
    {
        TableCatalog catalog(config);
        (void)catalog.Create("alpha", geometry, config.default_options);
        (void)catalog.Create("beta", geometry, config.default_options);
    }
    auto directory = *ReadDataDirManifest(root);
    directory.features = {.incompat = kFeatureActivation | kFeatureChunkModel, .compat = 1U << 30U};
    directory.commit_owner.reset();
    Save(DataDirManifestPath(root), SerializeDataDirManifest(directory));
    assert(std::filesystem::remove(root / "chunkdb.groups.owner"));
    FeatureActivationJournal journal{directory.data_dir_id, kFeatureSlotFilters, {}};
    for (const char* name : {"alpha", "beta"}) {
        auto manifest = *ReadStoreManifest(root / "tables" / name);
        manifest.features = {.incompat = kFeatureFeedSlots | kFeatureChunkModel, .compat = 1U << 29U};
        manifest.commit_owner.reset();
        manifest.options.insert(manifest.options.end(), {99, 0, 1, 0, 0xAC});
        Save(StoreManifestPath(root / "tables" / name), SerializeStoreManifest(manifest));
        journal.tables.push_back({name, manifest.store_id});
    }
    return journal;
}

void RuntimeActivation() {
    test::ScopedTempDir dir("chunkdb-feature-runtime");
    (void)Seed(dir.path());
    CatalogConfig config; config.data_dir = dir.path();
    {
        TableCatalog catalog(config);
        assert(catalog.EnableFeature("slot_filters"));
        assert(!ReadFeatureActivationJournal(dir.path()));
        const auto status = catalog.FeatureStatus();
        assert(!status.activation_pending && status.tables.size() == 2U);
        assert((status.directory.incompat & kFeatureSlotFilters) != 0U);
        for (const auto& entry : status.tables) {
            assert(entry.features && !entry.fence && !entry.frontier_frozen);
            const auto& flags = *entry.features;
            assert((flags.incompat & kFeatureSlotFilters) != 0U);
            assert((flags.compat & (1U << 29U)) != 0U);
            auto table = catalog.Find(entry.name);
            FeedSlotFilters filters; filters.no_before = true;
            assert(table->CreateFeedSlot("filtered", false, filters).filters == filters);
        }
        const auto before = Tree(dir.path());
        assert(!catalog.EnableFeature("slot_filters"));
        assert(Tree(dir.path()) == before);
        Reject([&] { (void)catalog.EnableFeature("missing"); }, "unknown feature");
        const auto table_flags = ReadStoreManifest(dir.path() / "tables/alpha")->features;
        assert(catalog.EnableFeature("migrations"));
        assert(DescribeFeatures(ReadStoreManifest(dir.path() / "tables/alpha")->features) == DescribeFeatures(table_flags));
        const auto new_table = catalog.Create("gamma", {1U, 1U, 2U, 2U, 8U}, config.default_options);
        const auto lease = new_table->Acquire();
        assert(lease->store().features().incompat == TableScopedFeatures(status.directory).incompat);
    }
    auto root = *ReadDataDirManifest(dir.path()); root.features.incompat &= ~kFeatureActivation;
    Save(DataDirManifestPath(dir.path()), SerializeDataDirManifest(root));
    {
        auto catalog = std::make_shared<TableCatalog>(config);
        try { (void)catalog->EnableFeature("table_lineage"); assert(false); }
        catch (const FeatureAdmissionError& error) {
            assert(error.reason() == "feature_required" && error.feature() == "feature_activation");
        }
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session;
        (void)engine.Execute(session, "HELLO 3\r\n");
        assert(engine.Execute(session, "ENABLE FEATURE 'shared_durability_log'\r\n").starts_with(
            "-ERR INVALID_ARGUMENT reason=feature_required feature=feature_activation "));
        assert(!ReadFeatureActivationJournal(dir.path()));
        assert(catalog->EnableFeature("feature_activation"));
        assert(catalog->EnableFeature("table_lineage"));
    }
    test::ScopedTempDir fresh("chunkdb-feature-baseline"); config.data_dir = fresh.path();
    {
        TableCatalog catalog(config);
        assert(DescribeFeatures(ReadDataDirManifest(fresh.path())->features) == DescribeFeatures(kDefaultFeatures));
        auto table = catalog.Create("world", {1U, 1U, 2U, 2U, 8U}, config.default_options);
        assert(DescribeFeatures(table->Acquire()->store().features()) == DescribeFeatures(kTableBaselineFeatures));
    }
}

// ENABLE FEATURE 'commit_groups' binds the directory and every table to one
// owner scope and preserves every other manifest field; new tables carry it.
void CommitGroupOwnership() {
    test::ScopedTempDir dir("chunkdb-commit-group-feature");
    (void)Seed(dir.path());
    const auto before_directory = *ReadDataDirManifest(dir.path());
    const auto before_alpha = *ReadStoreManifest(dir.path() / "tables/alpha");
    const auto before_beta = *ReadStoreManifest(dir.path() / "tables/beta");
    CatalogConfig config; config.data_dir = dir.path();
    {
        TableCatalog catalog(config);
        assert(catalog.EnableFeature("commit_groups"));
        assert(!catalog.EnableFeature("commit_groups"));
        for (const auto& name : {"alpha", "beta"}) {
            const auto lease = catalog.Find(name)->Acquire();
            assert((lease->store().features().incompat & kFeatureCommitGroups) != 0U);
        }
        const auto created = catalog.Create("gamma", {1U, 1U, 2U, 2U, 8U}, config.default_options);
        assert((created->Acquire()->store().features().incompat & kFeatureCommitGroups) != 0U);
    }
    const auto directory = *ReadDataDirManifest(dir.path());
    assert(directory.data_dir_id == before_directory.data_dir_id);
    assert(directory.features.incompat == (before_directory.features.incompat | kFeatureCommitGroups));
    assert(directory.features.compat == before_directory.features.compat);
    for (const auto& [name, before] : {std::pair{"alpha", before_alpha}, std::pair{"beta", before_beta}}) {
        const auto after = *ReadStoreManifest(dir.path() / "tables" / name);
        assert(after.store_id == before.store_id && after.options == before.options);
        assert(after.features.incompat == (before.features.incompat | kFeatureCommitGroups));
        assert(after.features.compat == before.features.compat);
    }
    assert(!ReadFeatureActivationJournal(dir.path()));
}

// COMMIT of several tables names the missing feature with and without an ID.
void CrossTableCommitNeedsCommitGroups() {
    test::ScopedTempDir dir("chunkdb-commit-group-disabled");
    (void)Seed(dir.path());
    CatalogConfig config; config.data_dir = dir.path();
    auto catalog = std::make_shared<TableCatalog>(config);
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    SessionState session;
    assert(engine.Execute(session, "HELLO 3\r\n").starts_with("%"));
    const std::vector<std::optional<std::string>> id{"request"};
    for (const bool with_id : {false, true}) {
        const auto begin = with_id ? engine.Execute(session, "BEGIN ID $1\r\n", id) : engine.Execute(session, "BEGIN\r\n");
        assert(begin == "+OK\r\n");
        assert(engine.Execute(session, "SET BLOCK 0 0 IN alpha bits=b'00000001'\r\n") == "_\r\n");
        assert(engine.Execute(session, "SET BLOCK 0 0 IN beta bits=b'00000001'\r\n") == "_\r\n");
        assert(engine.Execute(session, "COMMIT\r\n").starts_with(
            "-ERR INVALID_ARGUMENT reason=feature_disabled feature=commit_groups "));
    }
    assert(engine.Execute(session, "GET BLOCK 0 0 FROM alpha\r\n") == "_\r\n");
}

void RuntimeAdmissionAndRecovery() {
    test::ScopedTempDir dir("chunkdb-feature-admission");
    auto journal = Seed(dir.path());
    auto table = *ReadStoreManifest(dir.path() / "tables/alpha"); table.features.incompat = kFeatureChunkModel;
    Save(StoreManifestPath(dir.path() / "tables/alpha"), SerializeStoreManifest(table));
    CatalogConfig config; config.data_dir = dir.path();
    {
        auto catalog = std::make_shared<TableCatalog>(config);
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session; (void)engine.Execute(session, "HELLO 3\r\n");
        const auto before = Tree(dir.path());
        const auto disabled = engine.Execute(session, "CREATE SLOT 'slot' ON alpha\r\n");
        assert(disabled.find("INVALID_ARGUMENT") != std::string::npos);
        assert(disabled.find("reason=feature_disabled") != std::string::npos);
        assert(disabled.find("feature=feed_slots") != std::string::npos);
        assert(Tree(dir.path()) == before);
        const auto disabled_migration = engine.Execute(session, "MIGRATE 'step' CREATE TABLE blocked (bits bits(8)) CHUNK 2 x 2\r\n");
        assert(disabled_migration.find("reason=feature_disabled") != std::string::npos &&
            disabled_migration.find("feature=migrations") != std::string::npos);
        assert(Tree(dir.path()) == before);
        assert(engine.Execute(session, "ENABLE FEATURE 'feed_slots'\r\n") == "+OK\r\n");
        assert(engine.Execute(session, "CREATE SLOT 'slot' ON alpha\r\n") == "+OK\r\n");
        assert(engine.Execute(session, "SHOW STATUS\r\n").starts_with("%8\r\n"));
    }
    WriteFeatureActivationJournal(dir.path(), journal);
    config.access_mode = AccessMode::kReadOnly;
    const auto before = Tree(dir.path());
    Reject([&] { TableCatalog catalog(config); }, "read-write");
    assert(Tree(dir.path()) == before);
    config.access_mode = AccessMode::kReadWrite;
    {
        TableCatalog catalog(config);
        assert(!ReadFeatureActivationJournal(dir.path()));
        assert((catalog.Find("alpha")->Acquire()->store().features().incompat & kFeatureSlotFilters) != 0U);
    }
}

void RuntimePublishedFailure() {
    test::ScopedTempDir dir("chunkdb-feature-outcome");
    (void)Seed(dir.path()); CatalogConfig config; config.data_dir = dir.path(); config.background_maintenance = true;
    {
        auto catalog = std::make_shared<TableCatalog>(config);
        assert(FeatureActivationTestAccess::MaintenanceRunning(*catalog->Find("alpha")));
        auto subscriber = catalog->Find("alpha")->SubscribeFeed();
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_FEATURE_ROOT_SYNC_FAIL_ONCE", "1");
        try { (void)catalog->EnableFeature("slot_filters"); assert(false); }
        catch (const WriteOutcomeUnknownError& error) {
            assert(error.stage() == "feature_activation" && error.restart_required());
        }
        assert(ReadFeatureActivationJournal(dir.path()));
        assert(!FeatureActivationTestAccess::MaintenanceRunning(*catalog->Find("alpha")));
        Reject([&] { (void)subscriber->Next(std::chrono::milliseconds(0)); }, "feature activation completion");
        Reject([&] { (void)catalog->FeatureStatus(); }, "feature activation completion");
        Reject([&] { (void)catalog->Find("alpha")->Acquire(); }, "feature activation completion");
        // SHOW STATUS refuses too: it never reports features or activation_pending it cannot know.
        CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
        SessionState session; (void)engine.Execute(session, "HELLO 3\r\n");
        const auto status = engine.Execute(session, "SHOW STATUS\r\n");
        assert(status.starts_with("-ERR ") && status.find("feature activation completion failed; restart the server to recover") != std::string::npos);
    }
    TableCatalog catalog(config);
    assert(!ReadFeatureActivationJournal(dir.path()));
    assert((catalog.FeatureStatus().directory.incompat & kFeatureSlotFilters) != 0U);
}

void WriteTagsActivation() {
    test::ScopedTempDir dir("chunkdb-write-tags-activation");
    (void)Seed(dir.path());
    CatalogConfig config; config.data_dir = dir.path();
    auto catalog = std::make_shared<TableCatalog>(config);
    CommandEngine engine(EngineConfig{.require_auth = false}, catalog);
    constexpr std::string_view hello = "HELLO 3 WITH default_tag=x'00'\r\n";
    SessionState deferred, plain;
    const auto legacy = engine.Execute(deferred, hello);
    assert(legacy.find("$11\r\nnot_applied\r\n%1\r\n$11\r\ndefault_tag\r\n%1\r\n"
        "$6\r\nreason\r\n$16\r\nfeature_disabled\r\n") != std::string::npos);
    assert(!deferred.hello_options.default_tag);
    assert(engine.Execute(plain, "HELLO 3\r\n").starts_with("%"));
    const auto write = "SET BLOCK 0 0 IN alpha bits=b'00000001'\r\n";
    const std::vector<std::optional<std::string>> parameters{std::string("explicit")};
    const auto refused = engine.Execute(deferred, "SET BLOCK 0 0 IN alpha bits=b'00000001' TAG $1\r\n", parameters);
    assert(refused.starts_with("-ERR INVALID_ARGUMENT") &&
        refused.find("reason=feature_disabled") != std::string::npos &&
        refused.find("feature=write_tags") != std::string::npos);
    assert(engine.Execute(plain, "GET BLOCK 0 0 FROM alpha\r\n") == "_\r\n");
    assert(engine.Execute(deferred, write).starts_with(":"));
    const auto table = catalog->Find("alpha");
    auto feed = table->SubscribeFeed();
    assert(engine.Execute(plain, "ENABLE FEATURE 'write_tags'\r\n") == "+OK\r\n");
    assert(engine.Execute(deferred, "SET BLOCK 0 0 IN alpha bits=b'00000010'\r\n").starts_with(":"));
    const auto untagged = feed->Next(std::chrono::seconds(10));
    assert(untagged && untagged->kind == FeedEntry::Kind::kChange && !untagged->tag);
    SessionState tagged;
    const auto applied = engine.Execute(tagged, hello);
    assert(applied.find("$11\r\ndefault_tag\r\n$1\r\n" + std::string(1U, '\0') + "\r\n"
        "$11\r\nnot_applied\r\n%0\r\n") != std::string::npos);
    assert(engine.Execute(tagged, write).starts_with(":"));
    const auto change = feed->Next(std::chrono::seconds(10));
    assert(change && change->kind == FeedEntry::Kind::kChange && change->tag && *change->tag == std::string(1U, '\0'));
}

void MetadataAdmission() {
    test::ScopedTempDir dir("chunkdb-feature-admission-lock"); (void)Seed(dir.path());
    CatalogConfig config; config.data_dir = dir.path(); TableCatalog catalog(config);
    struct Hook : MigrationTestHook {
        std::promise<void> entered;
        std::shared_future<void> released;
        bool once = false;
        explicit Hook(std::shared_future<void> release) : released(std::move(release)) {}
        void Run(Point point, std::string_view) override {
            if (point != Point::kBeforeTableExclusive || once) return;
            once = true; entered.set_value();
            assert(released.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
        }
    };
    std::promise<void> release; Hook hook(release.get_future().share());
    auto entered = hook.entered.get_future(); catalog.SetMigrationTestHook(&hook);
    const auto table = catalog.Find("alpha"); auto held = table->Acquire();
    auto activation = std::async(std::launch::async, [&] { return catalog.EnableFeature("slot_filters"); });
    assert(entered.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    assert(FeatureActivationTestAccess::MetadataExcluded(catalog));
    std::promise<void> ddl_started; auto started = ddl_started.get_future();
    auto ddl = std::async(std::launch::async, [&] {
        ddl_started.set_value(); return catalog.Create("after", {1U, 1U, 2U, 2U, 8U}, config.default_options);
    });
    assert(started.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    assert(!ReadFeatureActivationJournal(dir.path()) && !std::filesystem::exists(dir.path() / "tables/after"));
    release.set_value(); held.reset();
    assert(activation.wait_for(std::chrono::seconds(10)) == std::future_status::ready && activation.get());
    assert(ddl.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    const auto created = ddl.get();
    assert((created->Acquire()->store().features().incompat & kFeatureSlotFilters) != 0U);
    catalog.SetMigrationTestHook(nullptr);
}

void Codec() {
    test::ScopedTempDir dir("chunkdb-feature-codec");
    const auto journal = Seed(dir.path());
    const auto good = EncodeFeatureActivationJournal(journal);
    assert(DecodeFeatureActivationJournal(good) == journal);
    auto bad = good; bad[0] ^= 1U; Reject([&] { (void)DecodeFeatureActivationJournal(Checksum(bad)); }, "magic");
    bad = good; bad[4] = 3; Reject([&] { (void)DecodeFeatureActivationJournal(Checksum(bad)); }, "version");
    bad = good; bad[6] = 1; Reject([&] { (void)DecodeFeatureActivationJournal(Checksum(bad)); }, "reserved");
    bad = good; bad[10] ^= 1U; Reject([&] { (void)DecodeFeatureActivationJournal(bad); }, "checksum");
    bad = good; bad.insert(bad.end() - 4, 0); Reject([&] { (void)DecodeFeatureActivationJournal(Checksum(bad)); }, "trailing");
    bad = good; bad.erase(bad.end() - 5); Reject([&] { (void)DecodeFeatureActivationJournal(Checksum(bad)); }, "truncated");
    bad = good; std::fill(bad.begin() + 28, bad.begin() + 32, 0xFF); Reject([&] { (void)DecodeFeatureActivationJournal(Checksum(bad)); }, "count");
    auto malformed = journal; malformed.data_dir_id = {}; Reject([&] { (void)EncodeFeatureActivationJournal(malformed); }, "zero data");
    for (const auto bit : {0U, kFeatureActivation, 3U, 1U << 31U}) {
        malformed = journal; malformed.feature = bit;
        Reject([&] { (void)EncodeFeatureActivationJournal(malformed); }, "feature");
    }
    malformed = journal; malformed.tables[1] = malformed.tables[0];
    Reject([&] { (void)EncodeFeatureActivationJournal(malformed); }, "duplicated");
    malformed = journal; std::swap(malformed.tables[0], malformed.tables[1]);
    Reject([&] { (void)EncodeFeatureActivationJournal(malformed); }, "unordered");
    malformed = journal; malformed.tables[0].name = "../escape";
    Reject([&] { (void)EncodeFeatureActivationJournal(malformed); }, "name");
    malformed = journal; malformed.tables[0].table_id = {};
    Reject([&] { (void)EncodeFeatureActivationJournal(malformed); }, "zero table");
    malformed = journal; malformed.tables.resize(kMaxFeatureJournalTables + 1U);
    Reject([&] { (void)EncodeFeatureActivationJournal(malformed); }, "too many");
    auto empty = journal; empty.tables.clear();
    assert(DecodeFeatureActivationJournal(EncodeFeatureActivationJournal(empty)) == empty);
}

void ValidationBeforePublication() {
    for (const char* damage : {"root_id", "table_id", "inventory", "owner", "unknown", "table_owner", "missing", "schema", "conflict", "inventory_type"}) {
        test::ScopedTempDir dir("chunkdb-feature-validate");
        auto journal = Seed(dir.path());
        const auto table_path = dir.path() / "tables" / "beta";
        if (std::string_view(damage) == "root_id") journal.data_dir_id = NewStoreId();
        else if (std::string_view(damage) == "table_id") journal.tables.back().table_id = NewStoreId();
        else if (std::string_view(damage) == "inventory") journal.tables.pop_back();
        else if (std::string_view(damage) == "owner") {
            auto root = *ReadDataDirManifest(dir.path()); root.features.incompat = kFeatureChunkModel;
            Save(DataDirManifestPath(dir.path()), SerializeDataDirManifest(root));
        } else if (std::string_view(damage) == "missing") std::filesystem::remove(StoreManifestPath(table_path));
        else if (std::string_view(damage) == "conflict") Save(dir.path() / "chunkdb.migration.pending", {1});
        else if (std::string_view(damage) == "inventory_type") {
            std::filesystem::rename(dir.path() / "tables", dir.path() / "saved_tables");
            Save(dir.path() / "tables", {1});
        }
        else {
            auto table = *ReadStoreManifest(table_path);
            if (std::string_view(damage) == "unknown") table.features.incompat |= 1U << 31U;
            else if (std::string_view(damage) == "table_owner") table.features.incompat |= kFeatureActivation;
            auto bytes = SerializeStoreManifest(table);
            if (std::string_view(damage) == "schema") bytes[bytes.size() - 5U] ^= 1U;
            Save(StoreManifestPath(table_path), bytes);
        }
        const auto before = Tree(dir.path());
        Reject([&] { WriteFeatureActivationJournal(dir.path(), journal); }, "");
        assert(Tree(dir.path()) == before);
        Save(dir.path() / kFeaturePendingFileName, EncodeFeatureActivationJournal(journal));
        const auto decided = Tree(dir.path());
        Reject([&] { CompleteFeatureActivationJournal(dir.path(), journal); }, "");
        assert(Tree(dir.path()) == decided);
    }
}

void RecoveryPreservesCurrentMetadata() {
    test::ScopedTempDir dir("chunkdb-feature-recover");
    const auto journal = Seed(dir.path());
    WriteFeatureActivationJournal(dir.path(), journal);
    Reject([&] { WriteFeatureActivationJournal(dir.path(), journal); }, "already pending");
    const auto before_read_only = Tree(dir.path());
    Reject([&] { RecoverFeatureActivation(dir.path(), AccessMode::kReadOnly); }, "read-write");
    assert(Tree(dir.path()) == before_read_only);
    auto table = *ReadStoreManifest(dir.path() / "tables" / "beta");
    auto options = DecodeTableOptions(table.options); options.checkpoint_update_interval = 17U;
    ReplaceTableOptions(&table, options);
    table.schema = RenameColumn(table.schema, table.schema.columns.front().name, "renamed");
    table.chunk_schema = AdvanceOtherDomain(*table.chunk_schema, ColumnDomain::kChunk);
    Save(StoreManifestPath(dir.path() / "tables" / "beta"), SerializeStoreManifest(table));
    RecoverFeatureActivation(dir.path(), AccessMode::kReadWrite);
    assert(!ReadFeatureActivationJournal(dir.path()));
    const auto root = *ReadDataDirManifest(dir.path());
    assert(root.features.incompat == (kFeatureActivation | kFeatureSlotFilters | kFeatureChunkModel));
    assert(root.features.compat == (1U << 30U));
    const auto restored = *ReadStoreManifest(dir.path() / "tables" / "beta");
    assert(restored.features.incompat == (kFeatureFeedSlots | kFeatureSlotFilters | kFeatureChunkModel));
    assert(restored.features.compat == table.features.compat);
    assert(restored.options == table.options && restored.schema == table.schema);
    const auto complete = Tree(dir.path());
    RecoverFeatureActivation(dir.path(), AccessMode::kReadWrite);
    assert(Tree(dir.path()) == complete);
    // Replaying an already-applied but retained decision is also idempotent.
    WriteFeatureActivationJournal(dir.path(), journal);
    RecoverFeatureActivation(dir.path(), AccessMode::kReadWrite);
    assert(Tree(dir.path()) == complete);
}

void DirectoryOnlyActivation() {
    test::ScopedTempDir dir("chunkdb-feature-root-only");
    auto journal = Seed(dir.path()); journal.feature = kFeatureMigrations;
    auto before = Tree(dir.path()); before.erase(std::string(kDataDirManifestFileName));
    WriteFeatureActivationJournal(dir.path(), journal);
    CompleteFeatureActivationJournal(dir.path(), journal);
    auto after = Tree(dir.path()); after.erase(std::string(kDataDirManifestFileName));
    assert(after == before);
    const auto directory = *ReadDataDirManifest(dir.path());
    assert(directory.features.incompat == (kFeatureActivation | kFeatureMigrations | kFeatureChunkModel));
    assert(directory.features.compat == (1U << 30U));
    // Root-only activation still refuses a missing target before any publication.
    journal.tables.pop_back();
    const auto complete = Tree(dir.path());
    Reject([&] { WriteFeatureActivationJournal(dir.path(), journal); }, "inventory");
    assert(Tree(dir.path()) == complete);
}

int RunChild(const std::string& executable, const std::filesystem::path& root, const char* point, bool recover, bool bootstrap = false) {
    std::string command = "\"" + executable + "\" \"" + (bootstrap ? "--bootstrap" : recover ? "--recover" : "--activate") +
        "\" \"" + root.string() + "\" \"" + point + "\"";
#ifdef _WIN32
    return std::system(("\"" + command + "\"").c_str());
#else
    const auto result = std::system(command.c_str());
    return WIFEXITED(result) ? WEXITSTATUS(result) : -1;
#endif
}

void SharedDurabilityActivation(const std::string& executable) {
    for (const auto* point : {"", "CHUNKDB_FAILPOINT_CRASH_FEATURE_AFTER_DECISION_ONCE",
             "CHUNKDB_FAILPOINT_FEATURE_TABLE_0_AFTER_PUBLISH_ONCE"}) {
        test::ScopedTempDir dir("chunkdb-shared-log-feature");
        CatalogConfig config;
        config.data_dir = dir.path();
        config.shared_durability_log_for_new_tables = false;
        const GeometryConfig geometry{1U, 1U, 2U, 2U, 8U};
        TableOptions synced;
        synced.durability_mode = DurabilityMode::kFsyncWal;
        {
            TableCatalog catalog(config);
            const auto alpha = catalog.Create("alpha", geometry, synced);
            (void)catalog.Create("beta", geometry, {});
            (void)catalog.Create("follower", [&] {
                return TableDefinition{.geometry = geometry, .options = synced,
                    .schema = std::nullopt, .follower_epoch = NewStoreId()};
            });
            {
                const auto lease = alpha->Acquire();
                assert((lease->store().features().incompat & kFeatureSharedDurabilityLog) == 0U);
                lease->store().SetBlockBits(0, 0, "10101010");
            }
            if (*point == '\0') {
                {
                    auto read_only = config;
                    read_only.access_mode = AccessMode::kReadOnly;
                    TableCatalog reader(read_only);
                    Reject([&] { (void)catalog.EnableFeature("shared_durability_log"); }, "serving lease");
                    assert(!ReadFeatureActivationJournal(dir.path()));
                }
                assert(catalog.EnableFeature("shared_durability_log"));
                assert(!catalog.EnableFeature("shared_durability_log"));
                const auto lease = alpha->Acquire();
                assert((lease->store().features().incompat & kFeatureSharedDurabilityLog) != 0U);
                lease->store().SetBlockBits(1, 0, "01010101");
                assert(lease->store().UnsyncedTrackedCountForTests() > 0U);
            }
        }
        if (*point != '\0') {
            const std::string command = "\"" + executable + "\" --shared-log \"" + dir.path().string() + "\" \"" + point + "\"";
#ifdef _WIN32
            assert(std::system(("\"" + command + "\"").c_str()) == 86);
#else
            const auto status = std::system(command.c_str());
            assert(WIFEXITED(status) && WEXITSTATUS(status) == 86);
#endif
            const auto pending = ReadFeatureActivationJournal(dir.path());
            assert(pending && pending->feature == kFeatureSharedDurabilityLog && pending->tables.size() == 3U);
            auto reader = config;
            reader.access_mode = AccessMode::kReadOnly;
            Reject([&] { TableCatalog catalog(reader); }, "feature activation recovery");
        }
        {
            TableCatalog catalog(config);
            assert(!ReadFeatureActivationJournal(dir.path()));
            const auto status = catalog.FeatureStatus();
            assert((status.directory.incompat & kFeatureSharedDurabilityLog) == 0U);
            for (const auto& entry : status.tables) {
                assert(entry.features);
                assert(((entry.features->incompat & kFeatureSharedDurabilityLog) != 0U) == (entry.name == "alpha"));
            }
            const auto lease = catalog.Require("alpha")->Acquire();
            assert(lease->store().GetBlockBits(0, 0) == "10101010");
            if (*point == '\0') assert(lease->store().GetBlockBits(1, 0) == "01010101");
        }
        if (*point == '\0') {
            const auto path = StoreManifestPath(dir.path() / "tables" / "follower");
            auto follower = ParseStoreManifest(LoadFile(path));
            follower.features.incompat |= kFeatureSharedDurabilityLog;
            Save(path, SerializeStoreManifest(follower));
            Reject([&] { TableCatalog catalog(config); }, "APPLY requires native WAL durability");
        }
    }
}

void SharedDurabilityPreparationAndDecisionSync(bool obstruct_preparation) {
    test::ScopedTempDir dir("chunkdb-shared-log-feature-preparation");
    CatalogConfig config;
    config.data_dir = std::filesystem::canonical(dir.path());
    config.shared_durability_log_for_new_tables = false;
    const auto alpha = config.data_dir / "tables" / "alpha";
    const auto beta = config.data_dir / "tables" / "beta";
    const auto decision = config.data_dir / kFeaturePendingFileName;
    const auto obstruction = beta / kSharedDurabilityDirectory;
    const GeometryConfig geometry{1U, 1U, 2U, 2U, 8U};
    TableOptions options;
    options.durability_mode = DurabilityMode::kFsyncWal;
    {
        TableCatalog catalog(config);
        const auto first = catalog.Create("alpha", geometry, options);
        const auto second = catalog.Create("beta", geometry, options);
        if (obstruct_preparation) {
            Save(obstruction, {1U});
            Reject([&] { (void)catalog.EnableFeature("shared_durability_log"); }, kSharedDurabilityDirectory);
            assert(!std::filesystem::exists(decision));
            assert(!std::filesystem::exists(alpha / kSharedDurabilityDirectory));
            assert((ReadStoreManifest(alpha)->features.incompat & kFeatureSharedDurabilityLog) == 0U);
            assert((ReadStoreManifest(beta)->features.incompat & kFeatureSharedDurabilityLog) == 0U);
            assert(std::filesystem::remove(obstruction));
        }
        for (const auto& table : {first, second}) {
            const auto lease = table->Acquire();
            assert((lease->store().features().incompat & kFeatureSharedDurabilityLog) == 0U);
            lease->store().SetBlockBits(0, 0, "10101010");
        }
        txn_test::ScopedEnv fault("CHUNKDB_FAILPOINT_FEATURE_DECISION_SYNC_FAIL_ONCE", "1");
        Reject([&] { (void)catalog.EnableFeature("shared_durability_log"); }, "feature activation may be applied");
        assert(std::filesystem::exists(decision));
        assert((ReadStoreManifest(alpha)->features.incompat & kFeatureSharedDurabilityLog) == 0U);
        assert((ReadStoreManifest(beta)->features.incompat & kFeatureSharedDurabilityLog) == 0U);
    }
    std::atomic<bool> file_synced{false};
    std::atomic<bool> decision_synced{false};
    struct ResetObservers {
        ~ResetObservers() {
            SetDirectorySyncObserverForTests({});
            SetFileSyncObserverForTests({});
        }
    } reset;
    SetFileSyncObserverForTests([&](const auto& path) {
        if (path == decision) file_synced = true;
    });
    SetDirectorySyncObserverForTests([&](const auto& path) {
        if (path == config.data_dir && file_synced) decision_synced = true;
        if ((path == alpha || path == beta) && (ReadStoreManifest(path)->features.incompat & kFeatureSharedDurabilityLog) != 0U)
            assert(decision_synced);
    });
    TableCatalog catalog(config);
    SetDirectorySyncObserverForTests({});
    SetFileSyncObserverForTests({});
    assert(decision_synced && !std::filesystem::exists(decision));
    for (const auto* name : {"alpha", "beta"}) {
        const auto lease = catalog.Require(name)->Acquire();
        assert((lease->store().features().incompat & kFeatureSharedDurabilityLog) != 0U);
        assert(lease->store().GetBlockBits(0, 0) == "10101010");
    }
}

void PendingSharedDurabilityRefusesDirectOpenOfUngroupedTable() {
    test::ScopedTempDir dir("chunkdb-shared-log-ungrouped-pending");
    auto journal = Seed(dir.path());
    journal.feature = kFeatureSharedDurabilityLog;
    CatalogConfig config;
    config.data_dir = dir.path();
    config.shared_durability_segment_bytes = kMinSharedDurabilitySegmentBytes;
    {
        TableCatalog catalog(config);
        TableOptionsUpdate update;
        update.durability_mode = DurabilityMode::kFsyncWal;
        catalog.SetOptions("alpha", update);
    }
    const auto alpha = dir.path() / "tables" / "alpha";
    const auto manifest = ReadStoreManifest(alpha);
    assert(manifest && !manifest->commit_owner);
    assert((manifest->features.incompat & (kFeatureCommitGroups | kFeatureSharedDurabilityLog)) == 0U);
    {
        const ProcessLock lock(dir.path());
        WriteFeatureActivationJournal(dir.path(), journal, nullptr, config.shared_durability_segment_bytes);
    }
    const auto segment = alpha / kSharedDurabilityDirectory / kSharedDurabilitySegment;
    assert(std::filesystem::file_size(segment) == config.shared_durability_segment_bytes);

    StoreConfig standalone;
    standalone.data_dir = alpha;
    standalone.geometry_fields = 0U;
    standalone.durability_mode = DurabilityMode::kFsyncWal;
    Reject([&] { ChunkStore store(standalone); }, "shared durability feature activation recovery requires a catalog writer open");
    assert(std::filesystem::file_size(segment) == config.shared_durability_segment_bytes);
    assert(ReadFeatureActivationJournal(dir.path()) == std::optional{journal});

    TableCatalog recovered(config);
    assert(!ReadFeatureActivationJournal(dir.path()));
    assert((recovered.Require("alpha")->Acquire()->store().features().incompat & kFeatureSharedDurabilityLog) != 0U);
    assert((recovered.Require("beta")->Acquire()->store().features().incompat & kFeatureSharedDurabilityLog) == 0U);
}

void BootstrapCrashRecovery(const std::string& executable) {
    for (const char* point : {"CHUNKDB_FAILPOINT_CRASH_FEATURE_ACTIVATION_BEFORE_PUBLISH_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_FEATURE_ACTIVATION_AFTER_PUBLISH_ONCE", "CHUNKDB_FAILPOINT_FEATURE_ACTIVATION_SYNC_FAIL_ONCE"}) {
        test::ScopedTempDir dir("chunkdb-feature-bootstrap-crash"); (void)Seed(dir.path());
        auto root = *ReadDataDirManifest(dir.path()); root.features.incompat = kFeatureChunkModel;
        Save(DataDirManifestPath(dir.path()), SerializeDataDirManifest(root));
        const auto table = LoadFile(StoreManifestPath(dir.path() / "tables/alpha"));
        assert(RunChild(executable, dir.path(), point, false, true) == 86);
        assert(!ReadFeatureActivationJournal(dir.path()));
        const bool applied = std::string_view(point).find("BEFORE") == std::string_view::npos;
        assert(((ReadDataDirManifest(dir.path())->features.incompat & kFeatureActivation) != 0U) == applied);
        CatalogConfig config; config.data_dir = dir.path(); TableCatalog catalog(config);
        assert(LoadFile(StoreManifestPath(dir.path() / "tables/alpha")) == table);
        assert(catalog.EnableFeature("feature_activation") != applied);
        assert(!catalog.EnableFeature("feature_activation"));
    }
}

void CrashRecovery(const std::string& executable) {
    const char* points[]{
        "CHUNKDB_FAILPOINT_CRASH_FEATURE_BEFORE_DECISION_ONCE", "CHUNKDB_FAILPOINT_CRASH_FEATURE_AFTER_DECISION_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_FEATURE_ROOT_BEFORE_PUBLISH_ONCE", "CHUNKDB_FAILPOINT_CRASH_FEATURE_ROOT_AFTER_PUBLISH_ONCE",
        "CHUNKDB_FAILPOINT_FEATURE_TABLE_0_BEFORE_PUBLISH_ONCE", "CHUNKDB_FAILPOINT_FEATURE_TABLE_0_AFTER_PUBLISH_ONCE",
        "CHUNKDB_FAILPOINT_FEATURE_TABLE_1_BEFORE_PUBLISH_ONCE", "CHUNKDB_FAILPOINT_FEATURE_TABLE_1_AFTER_PUBLISH_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_FEATURE_BEFORE_PENDING_REMOVE_ONCE", "CHUNKDB_FAILPOINT_CRASH_FEATURE_AFTER_PENDING_REMOVE_ONCE",
        "CHUNKDB_FAILPOINT_FEATURE_DECISION_SYNC_FAIL_ONCE", "CHUNKDB_FAILPOINT_FEATURE_ROOT_SYNC_FAIL_ONCE",
        "CHUNKDB_FAILPOINT_FEATURE_TABLE_0_SYNC_FAIL_ONCE", "CHUNKDB_FAILPOINT_FEATURE_TABLE_1_SYNC_FAIL_ONCE",
        "CHUNKDB_FAILPOINT_FEATURE_PENDING_REMOVE_SYNC_FAIL_ONCE"};
    for (const char* point : points) {
        test::ScopedTempDir dir("chunkdb-feature-crash");
        const auto journal = Seed(dir.path());
        assert(RunChild(executable, dir.path(), point, false) == 86);
        const bool applied = std::string_view(point) != points[0];
        RecoverFeatureActivation(dir.path(), AccessMode::kReadWrite);
        assert(!ReadFeatureActivationJournal(dir.path()));
        assert(((ReadDataDirManifest(dir.path())->features.incompat & kFeatureSlotFilters) != 0U) == applied);
        for (const auto& target : journal.tables)
            assert(((ReadStoreManifest(dir.path() / "tables" / target.name)->features.incompat & kFeatureSlotFilters) != 0U) == applied);
    }
    test::ScopedTempDir dir("chunkdb-feature-repeated-crash");
    const auto journal = Seed(dir.path()); WriteFeatureActivationJournal(dir.path(), journal);
    assert(RunChild(executable, dir.path(), points[5], true) == 86);
    assert(RunChild(executable, dir.path(), points[7], true) == 86);
    RecoverFeatureActivation(dir.path(), AccessMode::kReadWrite);
    assert(!ReadFeatureActivationJournal(dir.path()));
    assert(ReadDataDirManifest(dir.path())->features.incompat == (kFeatureActivation | kFeatureSlotFilters | kFeatureChunkModel));
}
// ENABLE FEATURE 'commit_groups' interrupted at each publication boundary:
// a pending decision refuses read-only opening, and writer startup finishes
// with the recorded owner on the directory, its root and every table.
void CommitGroupCrashRecovery(const std::string& executable) {
    const char* points[]{
        "CHUNKDB_FAILPOINT_CRASH_FEATURE_BEFORE_DECISION_ONCE", "CHUNKDB_FAILPOINT_CRASH_FEATURE_AFTER_DECISION_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_OWNER_FEATURE_AFTER_OWNER_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_FEATURE_ROOT_BEFORE_PUBLISH_ONCE", "CHUNKDB_FAILPOINT_CRASH_FEATURE_ROOT_AFTER_PUBLISH_ONCE",
        "CHUNKDB_FAILPOINT_FEATURE_TABLE_0_BEFORE_PUBLISH_ONCE", "CHUNKDB_FAILPOINT_FEATURE_TABLE_0_AFTER_PUBLISH_ONCE",
        "CHUNKDB_FAILPOINT_FEATURE_TABLE_1_BEFORE_PUBLISH_ONCE", "CHUNKDB_FAILPOINT_FEATURE_TABLE_1_AFTER_PUBLISH_ONCE",
        "CHUNKDB_FAILPOINT_CRASH_FEATURE_BEFORE_PENDING_REMOVE_ONCE", "CHUNKDB_FAILPOINT_CRASH_FEATURE_AFTER_PENDING_REMOVE_ONCE"};
    for (const char* point : points) {
        test::ScopedTempDir dir("chunkdb-commit-group-crash");
        const auto journal = Seed(dir.path());
        std::string command = "\"" + executable + "\" --groups \"" + dir.path().string() + "\" \"" + point + "\"";
#ifdef _WIN32
        assert(std::system(("\"" + command + "\"").c_str()) == 86);
#else
        const auto status = std::system(command.c_str()); assert(WIFEXITED(status) && WEXITSTATUS(status) == 86);
#endif
        const bool applied = std::string_view(point) != points[0];
        const auto pending = ReadFeatureActivationJournal(dir.path());
        if (pending) {
            assert(pending->feature == kFeatureCommitGroups && pending->commit_owner);
            assert(pending->commit_owner->directory_id == journal.data_dir_id && pending->commit_owner->role == CommitOwnerRole::kCatalog);
            CatalogConfig read_only; read_only.data_dir = dir.path(); read_only.access_mode = AccessMode::kReadOnly;
            Reject([&] { TableCatalog catalog(read_only); }, "");
            assert(ReadFeatureActivationJournal(dir.path()) == pending);
        }
        {
            CatalogConfig config; config.data_dir = dir.path(); TableCatalog catalog(config);
            for (const char* name : {"alpha", "beta"}) (void)catalog.Find(name)->Acquire();
        }
        assert(!ReadFeatureActivationJournal(dir.path()));
        const auto directory = *ReadDataDirManifest(dir.path());
        assert(((directory.features.incompat & kFeatureCommitGroups) != 0U) == applied);
        assert(directory.commit_owner.has_value() == applied);
        if (!applied) {
            assert(!std::filesystem::exists(dir.path() / "chunkdb.groups.owner"));
            continue;
        }
        if (pending) assert(directory.commit_owner == pending->commit_owner);
        (void)CommitOwnerBootstrap::ReadInactiveRoot(dir.path(), *directory.commit_owner);
        for (const auto& target : journal.tables) {
            const auto table = *ReadStoreManifest(dir.path() / "tables" / target.name);
            assert(table.store_id == target.table_id && table.commit_owner == directory.commit_owner);
            assert((table.features.incompat & kFeatureCommitGroups) != 0U);
        }
    }
}
}  // namespace

int main(int argc, char** argv) {
    if (argc == 4) {
        txn_test::ScopedEnv armed(argv[3], "1");
        try {
            if (std::string_view(argv[1]) == "--groups") {
                CatalogConfig config; config.data_dir = argv[2]; TableCatalog catalog(config);
                (void)catalog.EnableFeature("commit_groups");
            } else if (std::string_view(argv[1]) == "--shared-log") {
                CatalogConfig config; config.data_dir = argv[2]; TableCatalog catalog(config);
                (void)catalog.EnableFeature("shared_durability_log");
            } else if (std::string_view(argv[1]) == "--bootstrap") {
                CatalogConfig config; config.data_dir = argv[2]; TableCatalog catalog(config);
                try { (void)catalog.EnableFeature("feature_activation"); }
                catch (const WriteOutcomeUnknownError& error) {
                    assert(error.stage() == "feature_activation" && !ReadFeatureActivationJournal(argv[2]));
                    Reject([&] { (void)catalog.FeatureStatus(); }, "feature activation completion");
                    ExitAbruptly(86);
                }
            } else if (std::string_view(argv[1]) == "--recover") RecoverFeatureActivation(argv[2], AccessMode::kReadWrite);
            else {
                const auto root = *ReadDataDirManifest(argv[2]);
                FeatureActivationJournal journal{root.data_dir_id, kFeatureSlotFilters, {}};
                for (const char* name : {"alpha", "beta"})
                    journal.tables.push_back({name, ReadStoreManifest(std::filesystem::path(argv[2]) / "tables" / name)->store_id});
                WriteFeatureActivationJournal(argv[2], journal);
                CompleteFeatureActivationJournal(argv[2], journal);
            }
        } catch (const std::exception&) {
            if (std::string_view(argv[3]).find("SYNC_FAIL") == std::string_view::npos) throw;
            const bool removed = std::string_view(argv[3]).find("PENDING_REMOVE") != std::string_view::npos;
            assert(ReadFeatureActivationJournal(argv[2]).has_value() != removed);
            ExitAbruptly(86);
        }
        return 3;
    }
    assert(argc == 1);
    RuntimeActivation(); CommitGroupOwnership(); CrossTableCommitNeedsCommitGroups(); RuntimeAdmissionAndRecovery(); RuntimePublishedFailure(); WriteTagsActivation(); MetadataAdmission(); Codec(); ValidationBeforePublication(); RecoveryPreservesCurrentMetadata(); DirectoryOnlyActivation(); BootstrapCrashRecovery(argv[0]); CrashRecovery(argv[0]); CommitGroupCrashRecovery(argv[0]);
    SharedDurabilityActivation(argv[0]);
    SharedDurabilityPreparationAndDecisionSync(false);
    SharedDurabilityPreparationAndDecisionSync(true);
    PendingSharedDurabilityRefusesDirectOpenOfUngroupedTable();
}
