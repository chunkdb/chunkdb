#pragma once

#include <algorithm>
#include <array>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>

#include "chunkdb/chunk_store.hpp"

namespace chunkdb {

// Slot metadata, archived WALs, USER TLVs and collection frame flags.
inline constexpr std::uint32_t kFeatureFeedSlots = 1U;
// Data-directory migration ledger and redo journal; older writers must refuse.
inline constexpr std::uint32_t kFeatureMigrations = 2U;
// Immediate restore parent and the completed revision at its fork.
inline constexpr std::uint32_t kFeatureTableLineage = 4U;
// Persistent projection IDs, area/before/chunks filters and schema-filter loss.
inline constexpr std::uint32_t kFeatureSlotFilters = 8U;
// Checked multi-manifest activation decisions; belongs only to the directory.
inline constexpr std::uint32_t kFeatureActivation = 16U;
// Dimension-aware chunk files, chunk columns and retained empty identities.
inline constexpr std::uint32_t kFeatureChunkModel = 32U;
// Directory commit decisions and the grouped WAL metadata they authorize. A
// directory or table carrying it binds a checked owner scope and a canonical
// owner root; new directories and tables set it, and ENABLE FEATURE adds it.
// It covers the GROUP and TXN WAL TLVs and the synced cross-table decision.
// The owner journal stays INACTIVE: no relaxed group path exists yet.
// The WAL format code takes it as an explicit flag (InspectFeedFrame,
// ReplayFeedFrame).
inline constexpr std::uint32_t kFeatureCommitGroups = 64U;
// The durable catalog epoch and revision in chunkdb.catalog; belongs only to
// the directory. Older writers must refuse: they would change the catalog
// without recording it.
inline constexpr std::uint32_t kFeatureCatalogRevision = 128U;
// Partitioned slot records and their per-partition positions.
inline constexpr std::uint32_t kFeatureSlotPartitions = 256U;
// MESSAGE WAL TLVs: application messages a write or transaction publishes
// in its commit (docs/design/MESSAGES.md). Older writers must refuse: they
// would read the TLV as damage.
inline constexpr std::uint32_t kFeatureMessages = 512U;
// Directory-only. Explicit archive opt-in prevents older writers from
// checkpointing through a live archive chain.
inline constexpr std::uint32_t kFeatureWalArchive = 0x800U;
// Table-local incompatibility, installed and removed with index definitions.
inline constexpr std::uint32_t kFeatureSecondaryIndexes = 0x1000U;
// Directory-only. A writer continuing an archive must inherit its time floor.
inline constexpr std::uint32_t kFeatureWalArchiveTime = 0x4000U;
// WRITE_TAG WAL metadata. Older readers must refuse the feature at open.
inline constexpr std::uint32_t kFeatureWriteTags = 1024U;
// Directory-only. The upstream catalog position in chunkdb.follow.
inline constexpr std::uint32_t kFeatureCatalogApply = 0x2000U;
// Directory-only. A member with this bit must never serve standalone writes.
inline constexpr std::uint32_t kFeatureQuorumFailover = 0x8000U;
// Table-local redo records for ordinary writes acknowledged by a shared sync.
inline constexpr std::uint32_t kFeatureSharedDurabilityLog = 0x10000U;

// The ranges of a cluster in chunkdb.ranges and the log entries that change them.
// A table has it if it is a part of a sharded table (option 19).
inline constexpr std::uint32_t kFeatureRangeParts = 0x20000U;

struct FeatureDefinition {
    std::string_view name;
    std::uint32_t incompat;
    bool table_scoped;
    std::string_view ownership;
    bool enabled_by_default = true;
};
// Next free incompatibility bit is 0x40000.
inline constexpr auto kFeatureRegistry = [] {
    auto features = std::to_array<FeatureDefinition>({
        {"feed_slots", kFeatureFeedSlots, true, "slot records, feed archive and USER WAL metadata"},
        {"migrations", kFeatureMigrations, false, "migration ledger and redo decisions"},
        {"table_lineage", kFeatureTableLineage, true, "table parent-epoch and fork-revision TLVs"},
        {"slot_filters", kFeatureSlotFilters, true, "slot filter records and stable projection IDs"},
        {"feature_activation", kFeatureActivation, false, "directory feature activation decisions"},
        {"chunk_model", kFeatureChunkModel, true, "dimension-aware chunks, chunk metadata and coordinate indexes"},
        {"commit_groups", kFeatureCommitGroups, true, "directory commit decisions and grouped table artifacts"},
        {"catalog_revision", kFeatureCatalogRevision, false, "catalog epoch and revision of WATCH CATALOG in chunkdb.catalog"},
        {"slot_partitions", kFeatureSlotPartitions, true, "partitioned slot records and per-partition positions"},
        {"messages", kFeatureMessages, true, "MESSAGE WAL metadata of published application messages"},
        {"wal_archive", kFeatureWalArchive, false, "continuous WAL archive chains", false},
        {"secondary_indexes", kFeatureSecondaryIndexes, false, "admission of table index definitions and derived runs", false},
        {"wal_archive_time", kFeatureWalArchiveTime, false, "persisted WAL archive time bounds", false},
        {"write_tags", kFeatureWriteTags, true, "WRITE_TAG WAL metadata of data commits"},
        {"catalog_apply", kFeatureCatalogApply, false, "applied upstream catalog position in chunkdb.follow"},
        {"quorum_failover", kFeatureQuorumFailover, false, "fenced replication group membership", false},
        {"shared_durability_log", kFeatureSharedDurabilityLog, true, "table-local shared durability segments", false},
        {"range_parts", kFeatureRangeParts, false, "ranges of a cluster and the parts of sharded tables", false},
    });
    // SHOW STATUS and chunkdb_verify already report messages before slot_partitions.
    const auto partitions = std::ranges::find(features, kFeatureSlotPartitions, &FeatureDefinition::incompat);
    const auto messages = std::ranges::find(features, kFeatureMessages, &FeatureDefinition::incompat);
    std::iter_swap(partitions, messages);
    return features;
}();
template <typename Include>
[[nodiscard]] constexpr FeatureFlags RegisteredFeatures(Include include) noexcept {
    FeatureFlags flags;
    for (const auto& feature : kFeatureRegistry) {
        if (include(feature)) flags.incompat |= feature.incompat;
    }
    return flags;
}
inline constexpr FeatureFlags kKnownFeatures = RegisteredFeatures([](const FeatureDefinition&) { return true; });
// Common consumers have no shared redo or materialized-cut admission.
inline constexpr FeatureFlags kCommonOpenFeatures = RegisteredFeatures([](const FeatureDefinition& feature) {
    return feature.incompat != kFeatureSharedDurabilityLog;
});
inline constexpr FeatureFlags kDefaultFeatures =
    RegisteredFeatures([](const FeatureDefinition& feature) { return feature.enabled_by_default; });
inline constexpr FeatureFlags kTableBaselineFeatures =
    RegisteredFeatures([](const FeatureDefinition& feature) { return feature.table_scoped && feature.enabled_by_default; });
inline constexpr FeatureFlags kTableScopedFeatures =
    RegisteredFeatures([](const FeatureDefinition& feature) { return feature.table_scoped; });

[[nodiscard]] constexpr const FeatureDefinition* FindFeature(std::string_view name) noexcept {
    for (const auto& feature : kFeatureRegistry) {
        if (feature.name == name) return &feature;
    }
    return nullptr;
}

[[nodiscard]] constexpr FeatureFlags TableScopedFeatures(const FeatureFlags& flags) noexcept {
    return FeatureFlags{.incompat = flags.incompat & kTableScopedFeatures.incompat};
}

[[nodiscard]] constexpr FeatureFlags UnionFeatures(
    const FeatureFlags& lhs,
    const FeatureFlags& rhs) noexcept {
    return FeatureFlags{
        .incompat = lhs.incompat | rhs.incompat,
        .ro_compat = lhs.ro_compat | rhs.ro_compat,
        .compat = lhs.compat | rhs.compat,
    };
}

[[nodiscard]] constexpr FeatureFlags UnknownFeatures(
    const FeatureFlags& flags, const FeatureFlags& supported = kKnownFeatures) noexcept {
    return FeatureFlags{
        .incompat = flags.incompat & ~supported.incompat,
        .ro_compat = flags.ro_compat & ~supported.ro_compat,
        .compat = flags.compat & ~supported.compat,
    };
}

[[nodiscard]] constexpr bool IsSubsetOf(const FeatureFlags& lhs, const FeatureFlags& rhs) noexcept {
    return (lhs.incompat & ~rhs.incompat) == 0U && (lhs.ro_compat & ~rhs.ro_compat) == 0U &&
           (lhs.compat & ~rhs.compat) == 0U;
}

class FeatureAdmissionError : public std::invalid_argument {
  public:
    FeatureAdmissionError(std::string reason, std::string feature, std::string message)
        : std::invalid_argument(std::move(message)), reason_(std::move(reason)), feature_(std::move(feature)) {}
    [[nodiscard]] const std::string& reason() const noexcept { return reason_; }
    [[nodiscard]] const std::string& feature() const noexcept { return feature_; }
  private:
    std::string reason_;
    std::string feature_;
};

inline void RequireFeature(const FeatureFlags& flags, const FeatureDefinition& feature) {
    if ((flags.incompat & feature.incompat) == 0U)
        throw FeatureAdmissionError("feature_disabled", std::string(feature.name),
            "feature '" + std::string(feature.name) + "' is disabled; use ENABLE FEATURE '" + std::string(feature.name) + "'");
}

// Whether a reader may skip a type it does not know inside a structure with
// these flags: only when the structure uses a feature this build does not
// know, which then owns the type. Callers pass the flags of the file united
// with the store's: a WAL created before a feature was enabled keeps its
// header but may hold the feature's records. Opening rules (RequireOpenableFeatures)
// still refuse an unknown incompat feature and writing with an unknown
// ro_compat one.
[[nodiscard]] constexpr bool MaySkipUnknownTypes(const FeatureFlags& flags) noexcept {
    const auto unknown = UnknownFeatures(flags);
    return unknown.incompat != 0U || unknown.ro_compat != 0U || unknown.compat != 0U;
}

// "incompat=0x0 ro_compat=0x4 compat=0x0"
[[nodiscard]] std::string DescribeFeatures(const FeatureFlags& flags);

// Throws when a store with these flags may not be opened in `access_mode` by
// this build: any unknown incompat bit, or an unknown ro_compat bit for a
// read-write open. Unknown compat bits are allowed.
void RequireOpenableFeatures(const FeatureFlags& flags, AccessMode access_mode,
    const FeatureFlags& supported = kCommonOpenFeatures);

}  // namespace chunkdb
