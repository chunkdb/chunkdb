#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/geometry.hpp"
#include "chunkdb/schema.hpp"
#include "feature_flags.hpp"
#include "commit_group_owner_format.hpp"
#include "crypto.hpp"
#include "replication_group.hpp"
#include "replication_log_entry.hpp"
#include "table_part.hpp"

namespace chunkdb {

class EarlierDevelopmentFormatError : public std::runtime_error {
  public:
    EarlierDevelopmentFormatError()
        : std::runtime_error("written in an earlier format that this build does not read; recreate the data directory") {}
};

// `table.manifest` records what a table directory (a store) is: its feature
// flags, geometry, a random store id, options and columns. Direct creation
// publishes its checked empty inventory first; both precede chunk data.
// The manifest is replaced atomically for option or column changes.
// Little-endian (docs/storage-format/table-manifest.md):
//   [0, 4)    magic "CKMF"
//   [4, 6)    u16 manifest version (5)
//   [6, 8)    u16 reserved, zero
//   [8, 20)   u32 incompat, ro_compat, compat feature flags
//   [20, 24)  dims u8, three reserved zero bytes
//   [24, 48)  u32 large x/y/z sides, chunk x/y/z sides
//   [48, 64)  store id (16 random bytes, not all zero)
//   [64, 68)  u32 options_size
//   then      options: TLV entries (u16 type, u16 length, value)
//   then      u32 block_schema_size, block schema, u32 chunk_schema_size,
//             chunk schema (EncodeTableSchema / EncodeChunkSchema)
//   then      u32 CRC32 over every preceding byte
// A block's width is not a geometry field: it is the schema's fixed bits.
inline constexpr std::string_view kStoreManifestFileName = "table.manifest";
inline constexpr std::uint16_t kStoreManifestVersion = 5;
inline constexpr std::size_t kStoreManifestMinSize = 80;
inline constexpr std::size_t kStoreManifestMaxSize = 1024U * 1024U;
inline constexpr std::string_view kNativeWalConversionFileName = "chunkdb.native-wal.pending";

// Option TLV types of a table manifest. Each appears at most once; an absent
// one takes its TableOptions default.
inline constexpr std::uint16_t kOptionDurabilityMode = 1;          // u8
inline constexpr std::uint16_t kOptionCheckpointUpdates = 2;       // u64, > 0
inline constexpr std::uint16_t kOptionCheckpointWalBytes = 3;      // u64, > 0
inline constexpr std::uint16_t kOptionWalGroupCommitUpdates = 4;   // u64, > 0
inline constexpr std::uint16_t kOptionCheckpointCompression = 5;   // u8
inline constexpr std::uint16_t kOptionVarMaxChunkBytes = 6;        // u64, RequireValidVarLimit
// Type 7 is retired. Absent feed limits inherit the current catalog defaults.
inline constexpr std::uint16_t kOptionFeedBufferBytes = 8;         // u64, > 0
inline constexpr std::uint16_t kOptionSlotMaxBytes = 9;            // u64, > 0
inline constexpr std::uint16_t kOptionParentEpoch = 10;            // 16-byte store id
inline constexpr std::uint16_t kOptionForkRevision = 11;           // u64, then u8 1 for partial restore only
inline constexpr std::uint16_t kOptionCommitOwnerScope = 16;        // checked 40-byte immutable scope
inline constexpr std::uint16_t kOptionFollower = 14;               // u64 base revision, including zero
inline constexpr std::uint16_t kOptionExpireColumn = 13;           // u32 block column id, > 0
// The name floor of an ordinary table that took its name by SWAP TABLES, RENAME TO or
// RESTORE TABLE (ChunkStore::ReportedVersion); absent when zero.
inline constexpr std::uint16_t kOptionNameFloor = 15;              // u64, > 0
inline constexpr std::uint16_t kOptionMaxDiskBytes = 12;           // u64, > 0; absent for no limit

inline constexpr std::uint16_t kOptionSecondaryIndexes = 17;
inline constexpr std::uint16_t kOptionPrefixIndexes = 18;
inline constexpr std::uint16_t kOptionTablePart = 19;              // EncodeTablePart

[[nodiscard]] bool IsValidIndexName(std::string_view name) noexcept;
[[nodiscard]] std::size_t RequireIndexColumn(const TableSchema& schema, const TableIndexDefinition& index);

void RequireCompatibleIndexColumns(const std::vector<TableIndexDefinition>& indexes,
    const TableSchema& before, const TableSchema& after);

struct StoreManifest {
    FeatureFlags features{.incompat = kFeatureChunkModel};
    // block_bits is the schema's fixed bits per block; ParseStoreManifest
    // fills it in and SerializeStoreManifest requires it to match.
    GeometryConfig geometry;
    StoreId store_id{};
    // Raw TLV option entries (EncodeTableOptions).
    std::vector<std::uint8_t> options;
    TableSchema schema;
    // Owned metadata is separate from mutable options, so option replacements
    // cannot erase the restore relationship. Both TLVs are absent or present.
    std::optional<TableLineage> lineage{};
    // A follower table (docs/design/REPLICATION_APPLY.md): changed only by
    // APPLY, with its store id the primary's epoch. The value is the base
    // revision, below which the follower holds the primary's state.
    std::optional<std::uint64_t> follower{};
    // Omitted only by block-only construction APIs; the encoded envelope
    // always contains its complete companion domain and shared history.
    std::optional<TableSchema> chunk_schema{};
    std::optional<CommitOwnerScope> commit_owner{};
    // Owned like the lineage: option replacements keep it. 0 when absent.
    std::uint64_t name_floor = 0;
    std::vector<TableIndexDefinition> indexes{};
    // Only of a part of a sharded table. Owned like the lineage. It is there
    // exactly if the table has kFeatureRangeParts.
    std::optional<TablePart> part{};
};

// Options area holding every option of `options`.
[[nodiscard]] std::vector<std::uint8_t> EncodeTableOptions(const TableOptions& options);
// Replace mutable options while preserving extensions owned by other features.
void ReplaceTableOptions(StoreManifest* manifest, const TableOptions& options);
// Throws std::runtime_error for a malformed, repeated or out-of-range known
// option. Entries of unknown types are skipped;
// ParseStoreManifest has already checked that the manifest's features allow
// them.
[[nodiscard]] TableOptions DecodeTableOptions(const std::vector<std::uint8_t>& options);
class IncompatibleTableOptionsError : public std::invalid_argument {
  public:
    using std::invalid_argument::invalid_argument;
};
// Checks whether the options can be used with the table's stored features.
void RequireCompatibleTableOptions(FeatureFlags features, const TableOptions& options);
// Throws std::invalid_argument unless the expire_column of `options`, when
// set, is a u64 block column of `schema` that no narrowing changes.
void RequireValidExpireColumn(const TableOptions& options, const TableSchema& schema);

[[nodiscard]] std::filesystem::path StoreManifestPath(const std::filesystem::path& data_dir);
void RequireNoPendingNativeWalConversion(const std::filesystem::path& data_dir);
[[nodiscard]] std::vector<std::uint8_t> SerializeStoreManifest(const StoreManifest& manifest);
// Advance the unchanged companion of one column-domain change, then validate
// both complete histories before the caller publishes a replacement manifest.
void AlignManifestSchemaDomains(
    StoreManifest* manifest, const TableSchema& previous_blocks, const TableSchema& previous_chunks);
// Throws std::runtime_error saying what is wrong unless `bytes` is a complete,
// checksum-valid manifest of this version with well-formed options (no
// unknown option type unless an unknown non-incompat feature owns it), a
// valid schema and geometry, and a non-zero store id. Feature flags are returned as they
// are; RequireOpenableFeatures decides whether the store may be opened.
[[nodiscard]] StoreManifest ParseStoreManifest(const std::vector<std::uint8_t>& bytes);
// Returns std::nullopt only when the manifest does not exist. A manifest that
// cannot be inspected, read, or parsed is an error.
[[nodiscard]] std::optional<StoreManifest> ReadStoreManifest(const std::filesystem::path& data_dir);
struct StoreManifestReadHook {
    virtual ~StoreManifestReadHook() = default;
    virtual void AfterOpen(const std::filesystem::path& path) = 0;
};
void SetStoreManifestReadHookForTests(StoreManifestReadHook* hook) noexcept;
// Whether a top-level entry of a store directory is chunkdb state: chunk
// directories (`L_<x>_<y>`), the manifest and bookkeeping (`chunkdb.*`,
// `.chunkdb.*`). The writer lock and unpublished temp files of the manifest and of
// a decision to join a group are not, since a crashed or concurrent
// initialization leaves them before the store exists. Anything else, such as `lost+found` on a volume root, is not
// chunkdb's: store code neither reads nor descends into it.
[[nodiscard]] bool IsStoreEntryName(const std::string& name);
// The same for the entries of a data directory. The writer lock is none, because
// it precedes the manifest. Anything else there is not chunkdb's.
[[nodiscard]] bool IsDataDirEntryName(const std::string& name);
// Throws std::runtime_error if `data_dir`, a directory without
// `chunkdb.manifest`, holds chunkdb data. An older chunkdb wrote that, and it is
// never opened or changed. The caller has checked that no creation is pending.
void RequireNoUnconvertedDataDir(const std::filesystem::path& data_dir);
// Name of the first entry of `data_dir` that is chunkdb state (chunk
// directories, bookkeeping files), or std::nullopt when there is none or the
// directory is absent. The writer lock and unpublished manifest temp files do
// not count, and neither do entries chunkdb never creates. Throws on listing
// errors.
[[nodiscard]] std::optional<std::string> FindStoreEntry(const std::filesystem::path& data_dir);

// `chunkdb.manifest` records that a directory is a chunkdb data directory
// holding tables under `tables/`, with feature flags for the directory
// itself (docs/storage-format/data-directory-manifest.md). Little-endian:
//   [0, 4)    magic "CKDM"
//   [4, 6)    u16 version (2)
//   [6, 8)    u16 reserved, zero
//   [8, 20)   u32 incompat, ro_compat, compat feature flags
//   [20, 36)  data-directory id (16 random bytes, not all zero)
//   [36, 40)  u32 options_size
//   [40, 40 + options_size)  options: TLV entries (u16 type, u16 length):
//                            1 version_floor (u64, see below)
//                            2 commit owner scope
//                            3 replication membership
//                            4 replication origin
//   then      u32 CRC32 over every preceding byte
inline constexpr std::string_view kDataDirManifestFileName = "chunkdb.manifest";
inline constexpr std::uint16_t kDataDirManifestVersion = 2;
inline constexpr std::size_t kDataDirManifestMinSize = 44;
inline constexpr std::size_t kDataDirManifestMaxSize = 64U * 1024U;

struct DataDirManifest {
    FeatureFlags features{.incompat = kFeatureChunkModel};
    StoreId data_dir_id{};
    std::vector<std::uint8_t> options;
    std::optional<CommitOwnerScope> commit_owner{};
    // Both or neither. A directory with them has a replication log.
    std::optional<ReplicationMembership> replication_membership{};
    std::optional<ReplicationTermVote> replication_term_vote{};
};

// Every version token a table that gave up its name issued is below the
// version_floor option (raised by DROP TABLE, RENAME TO and SWAP TABLES
// before the name changes); every table's version clock opens at or above
// it, so a table that takes a name never reuses a token of a table that
// held it. 0 when the option is absent.
inline constexpr std::uint16_t kDataDirOptionVersionFloor = 1;
inline constexpr std::uint16_t kDataDirOptionCommitOwnerScope = 2;
inline constexpr std::uint16_t kDataDirOptionReplicationMembership = 3;
[[nodiscard]] std::uint64_t DataDirVersionFloor(const DataDirManifest& manifest);
void SetDataDirVersionFloor(DataDirManifest* manifest, std::uint64_t floor);

// The replication group and the applied log position a directory was copied
// from. It only records where the data came from and never makes the directory
// a member. The option stays in the raw options, so every rewrite of the
// manifest keeps it.
struct ReplicationOrigin {
    StoreId group{};
    crypto::Sha256Digest genesis{};
    // Zero for a copy from before the first entry.
    DirectoryLogPosition position{};
    // Digest of the log prefix through that entry.
    crypto::Sha256Digest prefix{};
    friend bool operator==(const ReplicationOrigin&, const ReplicationOrigin&) = default;
};
inline constexpr std::uint16_t kDataDirOptionReplicationOrigin = 4;
[[nodiscard]] std::optional<ReplicationOrigin> DataDirReplicationOrigin(const DataDirManifest& manifest);
// Replaces an earlier origin.
void SetDataDirReplicationOrigin(DataDirManifest* manifest, const ReplicationOrigin& origin);

// `manifest` without its group: no quorum_failover, membership, term or vote.
// The genesis digest covers this form.
[[nodiscard]] DataDirManifest StandaloneManifest(DataDirManifest manifest);

[[nodiscard]] std::filesystem::path DataDirManifestPath(const std::filesystem::path& data_dir);
[[nodiscard]] std::vector<std::uint8_t> SerializeDataDirManifest(const DataDirManifest& manifest);
[[nodiscard]] DataDirManifest ParseDataDirManifest(const std::vector<std::uint8_t>& bytes);
// std::nullopt only when the manifest does not exist.
[[nodiscard]] std::optional<DataDirManifest> ReadDataDirManifest(
    const std::filesystem::path& data_dir);

[[nodiscard]] StoreId NewStoreId();
[[nodiscard]] std::string StoreIdHex(const StoreId& store_id);
void AppendStoreIdHex(std::string& out, const StoreId& store_id);
[[nodiscard]] std::string DescribeGeometry(const GeometryConfig& geometry);
[[nodiscard]] bool SameGeometry(const GeometryConfig& lhs, const GeometryConfig& rhs) noexcept;

}  // namespace chunkdb
