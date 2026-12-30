// ENABLE FEATURE in a replication group
// (docs/design/SYNCHRONOUS_WRITES.md, Features). The log entry has the bits and is
// the journal, so chunkdb.feature.pending of a standalone directory never exists
// here.

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "feature_flags.hpp"
#include "range_store.hpp"
#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "store_manifest.hpp"

namespace chunkdb {
namespace {

std::string FeatureNames(std::uint32_t features) {
    std::string names;
    for (const auto& feature : kFeatureRegistry) {
        if ((features & feature.incompat) == 0U) continue;
        if (!names.empty()) names += ", ";
        names += feature.name;
    }
    return names;
}

// Runs `fn` when the scope ends. `fn` must not throw.
template <typename Fn>
class ScopeExit {
  public:
    explicit ScopeExit(Fn fn) : fn_(std::move(fn)) {}
    ScopeExit(const ScopeExit&) = delete;
    ScopeExit& operator=(const ScopeExit&) = delete;
    ~ScopeExit() { fn_(); }

  private:
    Fn fn_;
};

}  // namespace

bool TableCatalog::EnableReplicatedFeature(const FeatureDefinition& feature) {
    // A member writes native WAL alone, and no archive can follow it to another
    // leader.
    constexpr auto kOnlyStandalone = kFeatureSharedDurabilityLog | kFeatureWalArchive | kFeatureWalArchiveTime;
    if ((feature.incompat & kOnlyStandalone) != 0U)
        throw FeatureAdmissionError("feature_unavailable", std::string(feature.name),
            "a replication group cannot use the feature '" + std::string(feature.name) + "'");
    ChangeEntry decision;
    decision.features = feature.incompat;
    return ChangeFeatures(decision, /*decided=*/false);
}

bool TableCatalog::ChangeFeatures(const ChangeEntry& entry, bool decided) {
    const auto features = entry.features;
    const auto table_features = features & kTableScopedFeatures.incompat;
    // Every other change of a definition holds this gate shared, so the tables
    // and their index builds stay as they are.
    const auto metadata = LockFeatureMetadata();
    migration_health_->Check();
    std::vector<std::shared_ptr<Table>> tables;
    std::vector<TableOptions> options;
    // Empty until all tables are closed.
    std::vector<std::shared_ptr<ChunkStore>> stores;
    const ScopeExit serving([&] {
        for (std::size_t i = 0U; i < stores.size(); ++i) {
            try {
                stores[i]->StartMaintenanceThread();
            } catch (const std::exception& error) {
                stores[i]->PoisonDurability("cannot resume maintenance: " + std::string(error.what()));
            }
            tables[i]->EndExclusive(std::move(stores[i]), options[i]);
        }
    });
    {
        const std::shared_lock lock(tables_mutex_);
        // A fenced table is out of the inventory and would miss the bits.
        if (const auto fenced = fenced_.begin(); fenced != fenced_.end())
            throw TableFencedError(FencedMessage(fenced->first, fenced->second.reason));
        // The other features are in the directory alone, so no table closes.
        if (table_features != 0U)
            for (const auto& [_, table] : tables_) tables.push_back(table);
    }
    if (!decided) {
        const auto directory = ReadDataDirManifest(config_.data_dir);
        if (!directory) throw std::runtime_error("data directory manifest disappeared");
        bool enabled = (features & ~directory->features.incompat) == 0U;
        for (const auto& table : tables) {
            const auto lease = table->Acquire();
            if (!lease) throw TableNotFoundError("table disappeared during feature activation");
            enabled = enabled && (table_features & ~lease->store().features().incompat) == 0U;
        }
        if (enabled) return false;
        if ((features & ~kReplicatedFeatures) != 0U)
            throw FeatureAdmissionError("feature_unavailable", FeatureNames(features),
                "a replication group cannot get the feature '" + FeatureNames(features) + "' after its start");
        // Asked again when the entry is staged. No table is closed yet.
        RequireMembersKnow(features);
    }
    for (const auto& table : tables) {
        options.push_back(table->Info().options);
        // Its pin would hold up the log until the scan ends. The leader refuses
        // the statement while it builds an index, and nothing has changed yet.
        StopIndexBuild(*table);
    }
    stores = Table::BeginExclusiveAll(tables);
    if (stores.size() != tables.size()) throw std::runtime_error("ENABLE FEATURE cancelled");
    for (const auto& store : stores) {
        store->ThrowIfDurabilityPoisoned();
        if (store->SecondaryIndexRecoveryRequired()) throw SecondaryIndexRecoveryRequiredError();
        store->StopMaintenanceThread();
        // A restart takes every write before the decision for durable.
        store->MakeAppliedDurable();
    }
    const std::lock_guard operations(operations_mutex_);
    migration_health_->Check();
    try {
        (void)ReplicationWrites::DecideDefinition({}, entry);
    } catch (const ReplicationWriteRefused& refused) {
        // A member came back with another program meanwhile. Say which one.
        if (refused.reason() == "member_feature") RequireMembersKnow(features);
        throw;
    }

    // The tables first: a directory never promises what a table lacks. A repeat
    // after a restart leaves finished manifests alone, but nothing may have
    // synced them.
    for (std::size_t i = 0U; i < tables.size(); ++i) {
        const auto& dir = tables[i]->dir_;
        const auto prefix = "CHUNKDB_FAILPOINT_FEATURE_TABLE_" + std::to_string(i);
        CrashAtFailpoint((prefix + "_BEFORE_PUBLISH_ONCE").c_str());
        auto manifest = ReadStoreManifest(dir);
        if (!manifest) throw std::runtime_error("table manifest of '" + tables[i]->name_ + "' disappeared");
        if ((table_features & ~manifest->features.incompat) == 0U) {
            SyncFilePath(StoreManifestPath(dir));
            SyncDirectoryPath(dir);
        } else {
            manifest->features.incompat |= table_features;
            AtomicWrite(StoreManifestPath(dir), SerializeStoreManifest(*manifest), true, true, nullptr, nullptr, false);
        }
        CrashAtFailpoint((prefix + "_AFTER_PUBLISH_ONCE").c_str());
    }
    // The file before the bit that says that it is there.
    if ((features & kFeatureRangeParts) != 0U) ranges_->Create();
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_FEATURE_ROOT_BEFORE_PUBLISH_ONCE");
    PublishDirectoryFeatures(features);
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_FEATURE_ROOT_AFTER_PUBLISH_ONCE");
    {
        // Eviction for another table reads them without a lease.
        const std::unique_lock eviction(resources_->stores_mutex_);
        for (const auto& store : stores) store->features_.incompat |= table_features;
    }
    if ((features & kFeatureWriteTags) != 0U) write_tags_enabled_.store(true, std::memory_order_release);
    LogMessage(LogLevel::kInfo, LogComponent::kStore, "replicated features enabled",
        {{"features", FeatureNames(features)}, {"tables", std::to_string(tables.size())}});
    return true;
}

void TableCatalog::RequireMembersKnow(std::uint32_t features) const {
    const auto lacking = replication_group_->election->MembersWithout(
        {.entry_version = kReplicationEntryVersion, .known_features = features});
    if (lacking.empty()) return;
    std::string names;
    for (const auto& name : lacking) names += (names.empty() ? "" : ", ") + name;
    throw FeatureAdmissionError("member_feature", FeatureNames(features),
        "these members have not said in this term that their program knows the feature '" + FeatureNames(features) +
            "': " + names + "; start or upgrade them, or remove them from the group");
}

void TableCatalog::PublishDirectoryFeatures(std::uint32_t features) {
    if (replication_group_) {
        // The same file holds this member's vote.
        replication_group_->election->EnableFeatures(features);
        return;
    }
    // The start repeats the change before it takes part in elections.
    const auto path = DataDirManifestPath(config_.data_dir);
    auto manifest = ReadDataDirManifest(config_.data_dir);
    if (!manifest) throw std::runtime_error("data directory manifest " + path.string() + " disappeared");
    if ((features & ~manifest->features.incompat) == 0U) {
        SyncFilePath(path);
        SyncDirectoryPath(config_.data_dir);
        return;
    }
    manifest->features.incompat |= features;
    AtomicWrite(path, SerializeDataDirManifest(*manifest), true, true, nullptr, nullptr, false);
}

}  // namespace chunkdb
