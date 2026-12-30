#include "store_manifest.hpp"

#include <algorithm>
#include <array>
#include <atomic>
#include <limits>
#include <random>
#include <span>
#include <stdexcept>
#include <system_error>

#include "chunk_store_internal.hpp"
#include "decimal.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "secondary_index.hpp"
#include "shared_file_input.hpp"

namespace chunkdb {

namespace {

constexpr std::array<std::uint8_t, 4> kStoreManifestMagic = {'C', 'K', 'M', 'F'};
constexpr std::size_t kFlagsOffset = 8U;
constexpr std::size_t kDimensionsOffset = 20U;
constexpr std::size_t kGeometryOffset = 24U;
constexpr std::size_t kStoreIdOffset = 48U;
constexpr std::size_t kOptionsSizeOffset = 64U;
constexpr std::size_t kOptionsOffset = 68U;
constexpr std::size_t kOptionEntryHeaderSize = 4U;

constexpr std::array<std::uint8_t, 4> kDataDirManifestMagic = {'C', 'K', 'D', 'M'};
constexpr std::size_t kDataDirIdOffset = 20U;
constexpr std::size_t kDataDirOptionsSizeOffset = 36U;
constexpr std::size_t kDataDirOptionsOffset = 40U;

constexpr std::uint16_t kReplicationOriginFormat = 1U;
constexpr std::size_t kReplicationOriginBytes = 100U;

[[nodiscard]] bool IsKnownTableOptionType(std::uint16_t type) noexcept {
    return (type >= kOptionDurabilityMode && type <= kOptionVarMaxChunkBytes) ||
           type == kOptionFeedBufferBytes || type == kOptionSlotMaxBytes || type == kOptionExpireColumn || type == kOptionMaxDiskBytes;
}

// The value of the first well-formed expire_column entry, or 0.
[[nodiscard]] std::uint32_t ExpireColumnEntry(const std::vector<std::uint8_t>& options) {
    for (std::size_t at = 0; options.size() - at >= kOptionEntryHeaderSize;) {
        const auto type = ReadLe16(options, at);
        const auto length = ReadLe16(options, at + 2U);
        const auto value_at = at + kOptionEntryHeaderSize;
        if (options.size() - value_at < length) break;
        if (type == kOptionExpireColumn && length == 4U) return ReadLe32(options, value_at);
        at = value_at + length;
    }
    return 0U;
}

[[nodiscard]] bool IsKnownTableManifestType(std::uint16_t type) noexcept {
    return IsKnownTableOptionType(type) || type == kOptionParentEpoch ||
           type == kOptionForkRevision || type == kOptionCommitOwnerScope || type == kOptionFollower ||
           type == kOptionNameFloor || type == kOptionSecondaryIndexes || type == kOptionPrefixIndexes ||
           type == kOptionTablePart;
}

void RequireOwnerScope(const FeatureFlags& features, const std::optional<CommitOwnerScope>& scope,
    const StoreId& identity, bool directory) {
    if (!directory && (features.incompat & kFeatureQuorumFailover) != 0U)
        throw std::invalid_argument("quorum_failover belongs only to the data directory");
    if (((features.incompat & kFeatureCommitGroups) != 0U) != scope.has_value())
        throw std::invalid_argument("commit_groups feature and owner scope must both be present or absent");
    if (!scope) return;
    (void)SerializeCommitOwnerScope(*scope);
    if ((directory && (scope->role != CommitOwnerRole::kCatalog || scope->directory_id != identity)) ||
        (!directory && scope->role == CommitOwnerRole::kStandalone && scope->directory_id != identity))
        throw std::invalid_argument("commit owner scope does not match its manifest identity or role");
}

void RequireNoRawOption(const std::vector<std::uint8_t>& options, std::uint16_t owned_type) {
    for (std::size_t at = 0U; at < options.size();) {
        if (options.size() - at < 4U) throw std::invalid_argument("truncated manifest option");
        const auto type = ReadLe16(options, at), length = ReadLe16(options, at + 2U);
        if (length > options.size() - at - 4U) throw std::invalid_argument("manifest option overruns its area");
        if (type == owned_type) throw std::invalid_argument("option " + std::to_string(type) + " must use its owned manifest field");
        at += 4U + length;
    }
}

std::optional<CommitOwnerScope> ExtractOwnerScope(std::vector<std::uint8_t>& options, std::uint16_t owned_type) {
    std::optional<CommitOwnerScope> scope;
    std::vector<std::uint8_t> retained;
    retained.reserve(options.size());
    for (std::size_t at = 0U; at < options.size();) {
        const auto type = ReadLe16(options, at), length = ReadLe16(options, at + 2U);
        const auto next = at + 4U + length;
        if (type == owned_type) {
            if (scope) throw std::runtime_error("commit owner scope appears twice");
            if (length != kCommitOwnerScopeBytes) throw std::runtime_error("commit owner scope has invalid length");
            scope = ParseCommitOwnerScope(std::span(options).subspan(at + 4U, length));
        } else {
            retained.insert(retained.end(), options.begin() + static_cast<std::ptrdiff_t>(at),
                options.begin() + static_cast<std::ptrdiff_t>(next));
        }
        at = next;
    }
    options = std::move(retained);
    return scope;
}

void AppendOwnerScope(std::vector<std::uint8_t>& bytes, std::uint16_t type,
    const std::optional<CommitOwnerScope>& scope) {
    if (!scope) return;
    const auto encoded = SerializeCommitOwnerScope(*scope);
    WriteLe16(bytes, type); WriteLe16(bytes, static_cast<std::uint16_t>(encoded.size()));
    bytes.insert(bytes.end(), encoded.begin(), encoded.end());
}

void RequireValidLineage(const StoreManifest& manifest) {
    if (!manifest.lineage) return;
    if ((manifest.features.incompat & kFeatureTableLineage) == 0U)
        throw std::invalid_argument("lineage metadata requires table_lineage feature");
    const auto& parent = manifest.lineage->parent_epoch;
    if (parent == StoreId{}) throw std::invalid_argument("lineage parent epoch is zero");
    if (parent == manifest.store_id)
        throw std::invalid_argument("lineage parent epoch equals the table epoch");
}

// Remove only owned lineage TLVs. All mutable and unknown options survive.
void DecodeLineage(StoreManifest* manifest) {
    std::optional<StoreId> parent;
    std::optional<std::uint64_t> fork;
    bool partial_restore = false;
    for (std::size_t at = 0; at < manifest->options.size();) {
        const auto type = ReadLe16(manifest->options, at);
        const auto length = ReadLe16(manifest->options, at + 2U);
        const auto next = at + kOptionEntryHeaderSize + length;
        if (type == kOptionParentEpoch) {
            if (parent) throw std::runtime_error("lineage parent epoch appears twice");
            if (length != StoreId{}.size()) throw std::runtime_error("lineage parent epoch has invalid length");
            parent.emplace();
            std::copy_n(manifest->options.begin() + static_cast<std::ptrdiff_t>(at + 4U),
                parent->size(), parent->begin());
        } else if (type == kOptionForkRevision) {
            if (fork) throw std::runtime_error("lineage fork revision appears twice");
            partial_restore = length == 9U;
            if (length != 8U && !partial_restore) throw std::runtime_error("lineage fork revision has invalid length");
            if (partial_restore && manifest->options[next - 1U] != 1U)
                throw std::runtime_error("lineage partial restore marker is invalid");
            fork = ReadLe64(manifest->options, at + 4U);
        }
        at = next;
    }
    if (parent.has_value() != fork.has_value())
        throw std::runtime_error("lineage parent epoch and fork revision must both be present");
    if (!parent) return;
    manifest->lineage = TableLineage{*parent, *fork, partial_restore};
    try { RequireValidLineage(*manifest); }
    catch (const std::invalid_argument& e) { throw std::runtime_error(e.what()); }
    std::vector<std::uint8_t> options;
    options.reserve(manifest->options.size() - (partial_restore ? 33U : 32U));
    for (std::size_t at = 0; at < manifest->options.size();) {
        const auto type = ReadLe16(manifest->options, at);
        const auto next = at + kOptionEntryHeaderSize + ReadLe16(manifest->options, at + 2U);
        if (type != kOptionParentEpoch && type != kOptionForkRevision)
            options.insert(options.end(), manifest->options.begin() + static_cast<std::ptrdiff_t>(at),
                manifest->options.begin() + static_cast<std::ptrdiff_t>(next));
        at = next;
    }
    manifest->options = std::move(options);
}

// Moves the owned follower and name floor TLVs out of the options area.
void DecodeFollowerAndNameFloor(StoreManifest* manifest) {
    std::vector<std::uint8_t> options;
    options.reserve(manifest->options.size());
    for (std::size_t at = 0; at < manifest->options.size();) {
        const auto type = ReadLe16(manifest->options, at);
        const auto length = ReadLe16(manifest->options, at + 2U);
        const auto next = at + kOptionEntryHeaderSize + length;
        if (type == kOptionFollower) {
            if (manifest->follower) throw std::runtime_error("follower option appears twice");
            if (length != 8U) throw std::runtime_error("follower option has invalid length");
            manifest->follower = ReadLe64(manifest->options, at + 4U);
        } else if (type == kOptionNameFloor) {
            if (manifest->name_floor != 0U) throw std::runtime_error("name floor appears twice");
            if (length != 8U) throw std::runtime_error("name floor has invalid length");
            manifest->name_floor = ReadLe64(manifest->options, at + 4U);
            if (manifest->name_floor == 0U) throw std::runtime_error("name floor is zero");
        } else {
            options.insert(options.end(), manifest->options.begin() + static_cast<std::ptrdiff_t>(at),
                manifest->options.begin() + static_cast<std::ptrdiff_t>(next));
        }
        at = next;
    }
    manifest->options = std::move(options);
}

void ValidateIndexDefinitions(const StoreManifest& manifest) {
    if (((manifest.features.incompat & kFeatureSecondaryIndexes) != 0U) != !manifest.indexes.empty())
        throw std::invalid_argument("secondary_indexes feature and index definitions must both be present or absent");
    if (manifest.indexes.size() > kMaxTableIndexes)
        throw std::invalid_argument("table has too many indexes");
    for (auto at = manifest.indexes.begin(); at != manifest.indexes.end(); ++at) {
        if (!IsValidIndexName(at->name) || at->id == 0U || at->id > kMaxTableIndexes)
            throw std::invalid_argument("invalid index name or id");
        if (std::any_of(manifest.indexes.begin(), at, [&](const auto& other) {
                return other.id == at->id || other.name == at->name;
            }))
            throw std::invalid_argument("duplicate index name or id");
        const auto& column = manifest.schema.columns[RequireIndexColumn(manifest.schema, *at)];
        if (manifest.schema.pending && manifest.schema.pending->column_id == column.id &&
            manifest.schema.pending->type != column.type)
            throw std::invalid_argument("indexed column has a pending type change");
    }
}

std::vector<std::uint8_t> EncodeIndexDefinitions(const StoreManifest& manifest, bool with_prefix) {
    ValidateIndexDefinitions(manifest);
    std::vector<std::uint8_t> value;
    if (manifest.indexes.empty()) return value;
    value.push_back(static_cast<std::uint8_t>(manifest.indexes.size()));
    for (const auto& index : manifest.indexes) {
        WriteLe32(value, index.id);
        WriteLe32(value, index.column_id);
        if (with_prefix) WriteLe32(value, index.prefix);
        value.push_back(static_cast<std::uint8_t>(index.name.size()));
        value.insert(value.end(), index.name.begin(), index.name.end());
    }
    return value;
}

void DecodeIndexDefinitions(StoreManifest* manifest, const std::vector<std::uint8_t>& value, bool with_prefix) {
    if (!manifest->indexes.empty() || value.empty() || value.front() == 0U ||
        value.front() > kMaxTableIndexes)
        throw std::runtime_error("invalid or duplicate secondary index option");
    std::size_t at = 1U;
    const std::size_t header_bytes = with_prefix ? 13U : 9U;
    bool has_prefix = false;
    for (std::size_t i = 0; i < value.front(); ++i) {
        if (value.size() - at < header_bytes || value[at + header_bytes - 1U] > value.size() - at - header_bytes)
            throw std::runtime_error("truncated secondary index definition");
        const auto name_size = value[at + header_bytes - 1U];
        const auto prefix = with_prefix ? ReadLe32(value, at + 8U) : 0U;
        has_prefix |= prefix != 0U;
        const auto name = std::span(value).subspan(at + header_bytes, name_size);
        manifest->indexes.push_back(TableIndexDefinition{
            .name = std::string(name.begin(), name.end()),
            .id = ReadLe32(value, at),
            .column_id = ReadLe32(value, at + 4U),
            .prefix = prefix,
        });
        at += header_bytes + name_size;
    }
    if (at != value.size()) throw std::runtime_error("trailing bytes in secondary index option");
    if (with_prefix && !has_prefix) throw std::runtime_error("prefix index option requires a prefix definition");
}

void ExtractIndexDefinitions(StoreManifest* manifest) {
    std::vector<std::uint8_t> options;
    options.reserve(manifest->options.size());
    for (std::size_t at = 0; at < manifest->options.size();) {
        const auto type = ReadLe16(manifest->options, at);
        const auto length = ReadLe16(manifest->options, at + 2U);
        const auto next = at + kOptionEntryHeaderSize + length;
        if (type == kOptionSecondaryIndexes || type == kOptionPrefixIndexes) {
            DecodeIndexDefinitions(manifest, std::vector<std::uint8_t>(
                manifest->options.begin() + static_cast<std::ptrdiff_t>(at + kOptionEntryHeaderSize),
                manifest->options.begin() + static_cast<std::ptrdiff_t>(next)), type == kOptionPrefixIndexes);
        } else {
            options.insert(options.end(), manifest->options.begin() + static_cast<std::ptrdiff_t>(at),
                manifest->options.begin() + static_cast<std::ptrdiff_t>(next));
        }
        at = next;
    }
    manifest->options = std::move(options);
}

void RequireValidPart(const StoreManifest& manifest) {
    if (((manifest.features.incompat & kFeatureRangeParts) != 0U) != manifest.part.has_value())
        throw std::invalid_argument("range_parts feature and the range of a part must both be present or absent");
    if (!manifest.part) return;
    if (manifest.follower) throw std::invalid_argument("a part of a sharded table is no follower");
    if (manifest.geometry.dims < manifest.part->dims)
        throw std::invalid_argument("a part of a sharded table lacks an axis of its map");
}

// Moves the owned range of a part out of the options area.
void ExtractTablePart(StoreManifest* manifest) {
    std::vector<std::uint8_t> options;
    options.reserve(manifest->options.size());
    for (std::size_t at = 0; at < manifest->options.size();) {
        const auto length = ReadLe16(manifest->options, at + 2U);
        const auto next = at + kOptionEntryHeaderSize + length;
        if (ReadLe16(manifest->options, at) == kOptionTablePart) {
            if (manifest->part) throw std::runtime_error("the range of a part appears twice");
            manifest->part = DecodeTablePart(std::span(manifest->options).subspan(at + kOptionEntryHeaderSize, length));
        } else {
            options.insert(options.end(), manifest->options.begin() + static_cast<std::ptrdiff_t>(at),
                manifest->options.begin() + static_cast<std::ptrdiff_t>(next));
        }
        at = next;
    }
    manifest->options = std::move(options);
}

// Walks a TLV options area: every entry must lie inside it, and an entry of a
// type `is_known` rejects is allowed only when the manifest carries a feature
// this build does not know (which may own that type).
template <typename IsKnown>
void ValidateOptions(
    const std::vector<std::uint8_t>& options,
    const FeatureFlags& features,
    IsKnown is_known) {
    std::size_t at = 0;
    while (at < options.size()) {
        if (options.size() - at < kOptionEntryHeaderSize) {
            throw std::runtime_error("truncated option entry");
        }
        const std::uint16_t type = ReadLe16(options, at);
        const std::uint16_t length = ReadLe16(options, at + 2U);
        if (options.size() - at - kOptionEntryHeaderSize < length) {
            throw std::runtime_error("option " + std::to_string(type) + " overruns the options area");
        }
        if (!is_known(type) && !MaySkipUnknownTypes(features)) {
            throw std::runtime_error("unknown option type " + std::to_string(type));
        }
        at += kOptionEntryHeaderSize + length;
    }
}

// The options area without the entries of one type.
std::vector<std::uint8_t> WithoutOption(const std::vector<std::uint8_t>& options, std::uint16_t dropped) {
    std::vector<std::uint8_t> kept;
    for (std::size_t at = 0; at + kOptionEntryHeaderSize <= options.size();) {
        const std::uint16_t type = ReadLe16(options, at);
        const std::size_t end = at + kOptionEntryHeaderSize + ReadLe16(options, at + 2U);
        if (end > options.size()) {
            throw std::runtime_error("manifest rewrite found a truncated option entry");
        }
        if (type != dropped) {
            kept.insert(kept.end(), options.begin() + static_cast<std::ptrdiff_t>(at),
                        options.begin() + static_cast<std::ptrdiff_t>(end));
        }
        at = end;
    }
    return kept;
}

void RequireValidOrigin(const ReplicationOrigin& origin) {
    if (origin.group == StoreId{}) throw std::invalid_argument("replication origin has a zero group ID");
    if ((origin.position.term == 0U) != (origin.position.index == 0U))
        throw std::invalid_argument("replication origin has only one of term and index");
}

void AppendOption(std::vector<std::uint8_t>& out, std::uint16_t type, std::uint8_t value) {
    WriteLe16(out, type);
    WriteLe16(out, 1U);
    out.push_back(value);
}

void AppendOption(std::vector<std::uint8_t>& out, std::uint16_t type, std::uint64_t value) {
    WriteLe16(out, type);
    WriteLe16(out, 8U);
    WriteLe64(out, value);
}

#ifdef CHUNKDB_FAILPOINTS
std::atomic<StoreManifestReadHook*> manifest_read_hook{nullptr};
#endif

std::optional<std::vector<std::uint8_t>> ReadManifestFile(
    const std::filesystem::path& path, std::size_t max_size, const char* what) {
    try {
#ifdef CHUNKDB_FAILPOINTS
        return ReadOptionalRegularFile(path, max_size, what, [](const std::filesystem::path& opened) {
            if (auto* hook = manifest_read_hook.load(std::memory_order_acquire)) hook->AfterOpen(opened);
        });
#else
        return ReadOptionalRegularFile(path, max_size, what);
#endif
    } catch (const FileSizeLimitError& error) {
        throw std::runtime_error(std::string(error.what()) + "; restore it from a backup of this data directory");
    }
}

[[nodiscard]] bool StartsWith(const std::string& text, std::string_view prefix) {
    return text.rfind(prefix, 0) == 0;
}

}  // namespace

bool IsValidIndexName(std::string_view name) noexcept {
    const auto letter = [](char ch) { return (ch >= 'a' && ch <= 'z') || ch == '_'; };
    return !name.empty() && name.size() <= 63U && letter(name.front()) &&
        std::all_of(name.begin() + 1, name.end(), [&](char ch) {
            return letter(ch) || (ch >= '0' && ch <= '9');
        });
}

std::size_t RequireIndexColumn(const TableSchema& schema, const TableIndexDefinition& index) {
    const auto at = std::find_if(schema.columns.begin(), schema.columns.end(),
        [&](const Column& column) { return column.id == index.column_id; });
    if (at == schema.columns.end()) throw std::invalid_argument("secondary index column does not exist");
    if (!IsFixedWidth(at->type.kind) && index.prefix == 0U)
        throw std::invalid_argument("text and bytes indexes require PREFIX n");
    RequireIndexableColumn(*at, index.prefix);
    return static_cast<std::size_t>(at - schema.columns.begin());
}

void RequireCompatibleIndexColumns(const std::vector<TableIndexDefinition>& indexes,
    const TableSchema& before, const TableSchema& after) {
    for (const auto& index : indexes) {
        const auto& old_column = before.columns[RequireIndexColumn(before, index)];
        const auto next = std::find_if(after.columns.begin(), after.columns.end(),
            [&](const Column& column) { return column.id == index.column_id; });
        if (next == after.columns.end() || next->name != old_column.name ||
            next->type != old_column.type || (after.pending && after.pending->column_id == index.column_id &&
                after.pending->type != old_column.type))
            throw std::invalid_argument("drop index '" + index.name + "' before changing column '" + old_column.name + "'");
    }
}

void SetStoreManifestReadHookForTests(StoreManifestReadHook* hook) noexcept {
#ifdef CHUNKDB_FAILPOINTS
    manifest_read_hook.store(hook, std::memory_order_release);
#else
    (void)hook;
#endif
}

bool IsStoreEntryName(const std::string& name) {
    if (StartsWith(name, ".chunkdb.lock") ||
        StartsWith(name, std::string(kStoreManifestFileName) + ".tmp.") ||
        StartsWith(name, "chunkdb.index.tmp.") ||
        // A server decides to join a group before it creates anything else.
        StartsWith(name, std::string(kReplicationGenesisFileName) + ".tmp.")) {
        return false;
    }
    if (name == kStoreManifestFileName || StartsWith(name, "chunkdb.") ||
        StartsWith(name, ".chunkdb.")) {
        return true;
    }
    LargeChunkCoord three_axes;
    if (ParseLargeChunkName(name, 3, &three_axes)) return true;
    if (!StartsWith(name, "L_")) {
        return false;
    }
    const auto rest = std::string_view(name).substr(2);
    const auto separator = rest.find('_');
    return separator != std::string_view::npos &&
           ParseStoredInt64(rest.substr(0, separator)).has_value() &&
           ParseStoredInt64(rest.substr(separator + 1)).has_value();
}

bool IsDataDirEntryName(const std::string& name) {
    if (StartsWith(name, std::string(kDataDirManifestFileName) + ".tmp.")) return false;
    return name == "tables" || IsStoreEntryName(name);
}

void RequireNoUnconvertedDataDir(const std::filesystem::path& data_dir) {
    std::error_code ec;
    std::filesystem::directory_iterator it(data_dir, ec);
    const std::filesystem::directory_iterator end;
    for (; !ec && it != end; it.increment(ec)) {
        const auto name = it->path().filename().string();
        if (!IsDataDirEntryName(name)) continue;
        throw std::runtime_error(
            "data directory " + data_dir.string() + " has no " +
            std::string(kDataDirManifestFileName) + " but holds chunkdb data (found '" + name +
            "'): it was written by an older chunkdb, and this build opens only the 2.0 "
            "storage format; the directory is not changed");
    }
    if (ec) throw std::runtime_error("cannot list data directory " + data_dir.string() + ": " + ec.message());
}

std::filesystem::path StoreManifestPath(const std::filesystem::path& data_dir) {
    return data_dir / std::string(kStoreManifestFileName);
}

void RequireNoPendingNativeWalConversion(const std::filesystem::path& data_dir) {
    if (std::filesystem::symlink_status(data_dir / kNativeWalConversionFileName).type() != std::filesystem::file_type::not_found)
        throw std::runtime_error("native WAL conversion is pending for " + data_dir.string() +
            "; start chunkdb_server with the flags of its replication group to finish it");
}

void AlignManifestSchemaDomains(
    StoreManifest* manifest, const TableSchema& previous_blocks, const TableSchema& previous_chunks) {
    if (!manifest->chunk_schema) throw std::invalid_argument("chunk schema domain is missing");
    auto& blocks = manifest->schema;
    auto& chunks = *manifest->chunk_schema;
    if (blocks.version < previous_blocks.version || chunks.version < previous_chunks.version)
        throw std::invalid_argument("schema revisions cannot move backwards");
    if (blocks.version > chunks.version) {
        if (chunks != previous_chunks) throw std::invalid_argument("both column domains changed at different revisions");
        while (chunks.version < blocks.version) chunks = AdvanceOtherDomain(chunks, ColumnDomain::kChunk);
    } else if (chunks.version > blocks.version) {
        if (blocks != previous_blocks) throw std::invalid_argument("both column domains changed at different revisions");
        while (blocks.version < chunks.version) blocks = AdvanceOtherDomain(blocks, ColumnDomain::kBlock);
    }
    ValidateSchemaDomains(blocks, chunks);
}

std::vector<std::uint8_t> SerializeStoreManifest(const StoreManifest& manifest) {
    RequireValidLineage(manifest);
    RequireOwnerScope(manifest.features, manifest.commit_owner, manifest.store_id, false);
    RequireNoRawOption(manifest.options, kOptionCommitOwnerScope);
    RequireNoRawOption(manifest.options, kOptionSecondaryIndexes);
    RequireNoRawOption(manifest.options, kOptionPrefixIndexes);
    RequireNoRawOption(manifest.options, kOptionTablePart);
    RequireValidPart(manifest);
    if ((manifest.features.incompat & kFeatureChunkModel) == 0)
        throw std::invalid_argument("table manifest lacks chunk_model feature");
    const auto chunk_schema = manifest.chunk_schema ? *manifest.chunk_schema : EmptyChunkSchemaFor(manifest.schema);
    ValidateSchemaDomains(manifest.schema, chunk_schema);
    if (manifest.geometry.block_bits != FixedBitsPerBlock(manifest.schema)) {
        throw std::invalid_argument(
            "store manifest geometry block_bits " + std::to_string(manifest.geometry.block_bits) +
            " does not match the schema's " + std::to_string(FixedBitsPerBlock(manifest.schema)) +
            " fixed bits per block");
    }
    (void)Geometry(manifest.geometry, manifest.schema, chunk_schema);
    // Malformed options are ParseStoreManifest's to refuse; a well-formed
    // expire_column must name a column the schema keeps.
    RequireValidExpireColumn(TableOptions{.expire_column = ExpireColumnEntry(manifest.options)}, manifest.schema);
    const auto schema = EncodeTableSchema(manifest.schema);
    const auto encoded_chunk_schema = EncodeChunkSchema(chunk_schema);
    const bool with_prefix = std::any_of(manifest.indexes.begin(), manifest.indexes.end(),
        [](const auto& index) { return index.prefix != 0U; });
    const auto indexes = EncodeIndexDefinitions(manifest, with_prefix);
    const auto part = manifest.part ? EncodeTablePart(*manifest.part) : std::vector<std::uint8_t>{};
    const auto owned_bytes = (manifest.lineage ? (manifest.lineage->partial_restore ? 33U : 32U) : 0U)
        + (manifest.commit_owner ? 44U : 0U)
        + (manifest.follower ? 12U : 0U) + (manifest.name_floor != 0U ? 12U : 0U)
        + (indexes.empty() ? 0U : kOptionEntryHeaderSize + indexes.size())
        + (part.empty() ? 0U : kOptionEntryHeaderSize + part.size());
    if (manifest.options.size() > kStoreManifestMaxSize - owned_bytes)
        throw std::invalid_argument("store manifest options and schema are too large");
    const auto options_size = manifest.options.size() + owned_bytes;
    if (options_size > kStoreManifestMaxSize - kStoreManifestMinSize ||
        schema.size() > kStoreManifestMaxSize - kStoreManifestMinSize - options_size ||
        encoded_chunk_schema.size() > kStoreManifestMaxSize - kStoreManifestMinSize - options_size - schema.size()) {
        throw std::invalid_argument("store manifest options and schema are too large");
    }
    const std::size_t size = kStoreManifestMinSize + options_size + schema.size() + encoded_chunk_schema.size();
    std::vector<std::uint8_t> bytes;
    bytes.reserve(size);
    bytes.insert(bytes.end(), kStoreManifestMagic.begin(), kStoreManifestMagic.end());
    WriteLe16(bytes, kStoreManifestVersion);
    WriteLe16(bytes, 0U);
    WriteLe32(bytes, manifest.features.incompat);
    WriteLe32(bytes, manifest.features.ro_compat);
    WriteLe32(bytes, manifest.features.compat);
    bytes.push_back(manifest.geometry.dims);
    bytes.insert(bytes.end(), 3, 0);
    WriteLe32(bytes, manifest.geometry.large_chunk_width_chunks);
    WriteLe32(bytes, manifest.geometry.large_chunk_height_chunks);
    WriteLe32(bytes, manifest.geometry.large_chunk_depth_chunks);
    WriteLe32(bytes, manifest.geometry.chunk_width_blocks);
    WriteLe32(bytes, manifest.geometry.chunk_height_blocks);
    WriteLe32(bytes, manifest.geometry.chunk_depth_blocks);
    bytes.insert(bytes.end(), manifest.store_id.begin(), manifest.store_id.end());
    WriteLe32(bytes, static_cast<std::uint32_t>(options_size));
    bytes.insert(bytes.end(), manifest.options.begin(), manifest.options.end());
    if (manifest.lineage) {
        WriteLe16(bytes, kOptionParentEpoch);
        WriteLe16(bytes, static_cast<std::uint16_t>(manifest.lineage->parent_epoch.size()));
        bytes.insert(bytes.end(), manifest.lineage->parent_epoch.begin(), manifest.lineage->parent_epoch.end());
        if (manifest.lineage->partial_restore) {
            // Older readers reject this length before they can resume at the fork.
            WriteLe16(bytes, kOptionForkRevision);
            WriteLe16(bytes, 9U);
            WriteLe64(bytes, manifest.lineage->fork_revision);
            bytes.push_back(1U);
        } else {
            AppendOption(bytes, kOptionForkRevision, manifest.lineage->fork_revision);
        }
    }
    AppendOwnerScope(bytes, kOptionCommitOwnerScope, manifest.commit_owner);
    if (manifest.follower) AppendOption(bytes, kOptionFollower, *manifest.follower);
    if (manifest.name_floor != 0U) AppendOption(bytes, kOptionNameFloor, manifest.name_floor);
    if (!indexes.empty()) {
        WriteLe16(bytes, with_prefix ? kOptionPrefixIndexes : kOptionSecondaryIndexes);
        WriteLe16(bytes, static_cast<std::uint16_t>(indexes.size()));
        bytes.insert(bytes.end(), indexes.begin(), indexes.end());
    }
    if (!part.empty()) {
        WriteLe16(bytes, kOptionTablePart);
        WriteLe16(bytes, static_cast<std::uint16_t>(part.size()));
        bytes.insert(bytes.end(), part.begin(), part.end());
    }
    WriteLe32(bytes, static_cast<std::uint32_t>(schema.size()));
    bytes.insert(bytes.end(), schema.begin(), schema.end());
    WriteLe32(bytes, static_cast<std::uint32_t>(encoded_chunk_schema.size()));
    bytes.insert(bytes.end(), encoded_chunk_schema.begin(), encoded_chunk_schema.end());
    WriteLe32(bytes, Crc32(bytes.data(), bytes.size()));
    return bytes;
}

StoreManifest ParseStoreManifest(const std::vector<std::uint8_t>& bytes) {
    if (bytes.size() < 6U ||
        !std::equal(kStoreManifestMagic.begin(), kStoreManifestMagic.end(), bytes.begin())) {
        throw std::runtime_error("bad magic");
    }
    const std::uint16_t version = ReadLe16(bytes, 4U);
    if (version >= 1U && version < kStoreManifestVersion) {
        throw EarlierDevelopmentFormatError();
    }
    if (version != kStoreManifestVersion) {
        throw std::runtime_error(
            "unsupported manifest version " + std::to_string(version) + ", expected " +
            std::to_string(kStoreManifestVersion));
    }
    if (bytes.size() < kStoreManifestMinSize || bytes.size() > kStoreManifestMaxSize) {
        throw std::runtime_error(
            "size is " + std::to_string(bytes.size()) + " bytes, expected " +
            std::to_string(kStoreManifestMinSize) + ".." + std::to_string(kStoreManifestMaxSize));
    }
    const std::size_t crc_offset = bytes.size() - 4U;
    if (ReadLe32(bytes, crc_offset) != Crc32(bytes.data(), crc_offset)) {
        throw std::runtime_error("checksum mismatch");
    }
    if (ReadLe16(bytes, 6U) != 0U) {
        throw std::runtime_error("reserved field is not zero");
    }
    const std::uint32_t options_size = ReadLe32(bytes, kOptionsSizeOffset);
    if (options_size > crc_offset - kOptionsOffset - 8U) {
        throw std::runtime_error(
            "options size " + std::to_string(options_size) + " overruns the file");
    }
    const std::size_t schema_size_offset = kOptionsOffset + options_size;
    const std::uint32_t schema_size = ReadLe32(bytes, schema_size_offset);
    if (schema_size > crc_offset - schema_size_offset - 8U) {
        throw std::runtime_error(
            "schema size " + std::to_string(schema_size) + " overruns the file");
    }
    const auto chunk_schema_size_offset = schema_size_offset + 4U + schema_size;
    const auto chunk_schema_size = ReadLe32(bytes, chunk_schema_size_offset);
    if (chunk_schema_size != crc_offset - chunk_schema_size_offset - 4U)
        throw std::runtime_error("chunk schema size does not match the file size");

    StoreManifest manifest;
    manifest.features = FeatureFlags{
        .incompat = ReadLe32(bytes, kFlagsOffset),
        .ro_compat = ReadLe32(bytes, kFlagsOffset + 4U),
        .compat = ReadLe32(bytes, kFlagsOffset + 8U),
    };
    if ((manifest.features.incompat & kFeatureChunkModel) == 0)
        throw std::runtime_error("table manifest lacks chunk_model feature");
    if (bytes[kDimensionsOffset + 1U] != 0 || bytes[kDimensionsOffset + 2U] != 0 ||
        bytes[kDimensionsOffset + 3U] != 0)
        throw std::runtime_error("geometry reserved fields are nonzero");
    manifest.geometry = GeometryConfig{
        .large_chunk_width_chunks = ReadLe32(bytes, kGeometryOffset),
        .large_chunk_height_chunks = ReadLe32(bytes, kGeometryOffset + 4U),
        .chunk_width_blocks = ReadLe32(bytes, kGeometryOffset + 12U),
        .chunk_height_blocks = ReadLe32(bytes, kGeometryOffset + 16U),
        .dims = bytes[kDimensionsOffset],
        .chunk_depth_blocks = ReadLe32(bytes, kGeometryOffset + 20U),
        .large_chunk_depth_chunks = ReadLe32(bytes, kGeometryOffset + 8U),
    };
    try {
        manifest.schema = DecodeTableSchema(bytes.data() + schema_size_offset + 4U, schema_size);
        manifest.chunk_schema = DecodeChunkSchema(bytes.data() + chunk_schema_size_offset + 4U, chunk_schema_size);
        ValidateSchemaDomains(manifest.schema, *manifest.chunk_schema);
    } catch (const std::exception& e) {
        throw std::runtime_error(std::string("invalid schema: ") + e.what());
    }
    if (const auto reason = UnsupportedSchemaReason(manifest.schema); !reason.empty()) {
        throw std::runtime_error("unsupported schema: " + reason);
    }
    manifest.geometry.block_bits = FixedBitsPerBlock(manifest.schema);
    try {
        (void)Geometry(manifest.geometry, manifest.schema, *manifest.chunk_schema);
    } catch (const std::invalid_argument& e) {
        throw std::runtime_error(std::string("invalid geometry: ") + e.what());
    }
    std::copy_n(
        bytes.begin() + static_cast<std::ptrdiff_t>(kStoreIdOffset),
        manifest.store_id.size(),
        manifest.store_id.begin());
    if (std::all_of(manifest.store_id.begin(), manifest.store_id.end(),
                    [](std::uint8_t byte) { return byte == 0U; })) {
        throw std::runtime_error("store id is zero");
    }
    manifest.options.assign(
        bytes.begin() + static_cast<std::ptrdiff_t>(kOptionsOffset),
        bytes.begin() + static_cast<std::ptrdiff_t>(schema_size_offset));
    ValidateOptions(manifest.options, manifest.features, IsKnownTableManifestType);
    manifest.commit_owner = ExtractOwnerScope(manifest.options, kOptionCommitOwnerScope);
    RequireOwnerScope(manifest.features, manifest.commit_owner, manifest.store_id, false);
    DecodeLineage(&manifest);
    DecodeFollowerAndNameFloor(&manifest);
    ExtractIndexDefinitions(&manifest);
    ExtractTablePart(&manifest);
    try {
        ValidateIndexDefinitions(manifest);
        RequireValidPart(manifest);
        RequireValidExpireColumn(DecodeTableOptions(manifest.options), manifest.schema);
    } catch (const std::invalid_argument& e) {
        throw std::runtime_error(std::string("invalid options: ") + e.what());
    }
    return manifest;
}

std::optional<StoreManifest> ReadStoreManifest(const std::filesystem::path& data_dir) {
    const auto path = StoreManifestPath(data_dir);
    const auto bytes = ReadManifestFile(path, kStoreManifestMaxSize, "table manifest");
    if (!bytes.has_value()) {
        return std::nullopt;
    }
    try {
        return ParseStoreManifest(*bytes);
    } catch (const EarlierDevelopmentFormatError&) {
        throw;
    } catch (const std::exception& e) {
        throw std::runtime_error(
            "table manifest " + path.string() + " is damaged (" + e.what() +
            "); restore it from a backup of this data directory");
    }
}

std::vector<std::uint8_t> EncodeTableOptions(const TableOptions& options) {
    std::vector<std::uint8_t> out;
    AppendOption(out, kOptionDurabilityMode, static_cast<std::uint8_t>(options.durability_mode));
    AppendOption(
        out, kOptionCheckpointUpdates,
        static_cast<std::uint64_t>(options.checkpoint_update_interval));
    AppendOption(
        out, kOptionCheckpointWalBytes, static_cast<std::uint64_t>(options.checkpoint_wal_bytes));
    AppendOption(
        out, kOptionWalGroupCommitUpdates,
        static_cast<std::uint64_t>(options.wal_group_commit_updates));
    AppendOption(
        out, kOptionCheckpointCompression,
        static_cast<std::uint8_t>(options.checkpoint_compression));
    AppendOption(out, kOptionVarMaxChunkBytes, static_cast<std::uint64_t>(options.var_max_chunk_bytes));
    if (options.feed_buffer_bytes) AppendOption(out, kOptionFeedBufferBytes, static_cast<std::uint64_t>(*options.feed_buffer_bytes));
    if (options.slot_max_bytes) AppendOption(out, kOptionSlotMaxBytes, static_cast<std::uint64_t>(*options.slot_max_bytes));
    if (options.expire_column != 0U) {
        WriteLe16(out, kOptionExpireColumn);
        WriteLe16(out, 4U);
        WriteLe32(out, options.expire_column);
    }
    if (options.max_disk_bytes) AppendOption(out, kOptionMaxDiskBytes, static_cast<std::uint64_t>(*options.max_disk_bytes));
    return out;
}

void RequireValidExpireColumn(const TableOptions& options, const TableSchema& schema) {
    if (options.expire_column == 0U) return;
    const auto at = std::find_if(schema.columns.begin(), schema.columns.end(),
        [&](const Column& column) { return column.id == options.expire_column; });
    if (at == schema.columns.end()) {
        throw std::invalid_argument("the expire_column is not a column of the table; set expire_column = NULL first");
    }
    if (at->type != ColumnType{.kind = ColumnKind::kUnsigned, .size = 64U}) {
        throw std::invalid_argument("expire_column " + at->name + " must be u64; set expire_column = NULL first");
    }
    if (schema.pending && schema.pending->column_id == at->id && !schema.pending->not_null) {
        throw std::invalid_argument("expire_column " + at->name + " must stay u64; set expire_column = NULL first");
    }
}

void RequireCompatibleTableOptions(FeatureFlags features, const TableOptions& options) {
    if ((features.incompat & kFeatureSharedDurabilityLog) != 0U && options.durability_mode == DurabilityMode::kRelaxed)
        throw IncompatibleTableOptionsError("shared_durability_log requires synced table durability");
}

void ReplaceTableOptions(StoreManifest* manifest, const TableOptions& options) {
    ValidateOptions(manifest->options, manifest->features, IsKnownTableOptionType);
    auto replacement = EncodeTableOptions(options);
    for (std::size_t at = 0; at < manifest->options.size();) {
        const auto type = ReadLe16(manifest->options, at);
        const auto next = at + kOptionEntryHeaderSize + ReadLe16(manifest->options, at + 2U);
        if (!IsKnownTableOptionType(type))
            replacement.insert(replacement.end(), manifest->options.begin() + static_cast<std::ptrdiff_t>(at),
                manifest->options.begin() + static_cast<std::ptrdiff_t>(next));
        at = next;
    }
    manifest->options = std::move(replacement);
}

TableOptions DecodeTableOptions(const std::vector<std::uint8_t>& options) {
    TableOptions decoded;
    std::uint32_t seen = 0;
    std::size_t at = 0;
    while (at < options.size()) {
        if (options.size() - at < kOptionEntryHeaderSize) {
            throw std::runtime_error("truncated option entry");
        }
        const std::uint16_t type = ReadLe16(options, at);
        const std::uint16_t length = ReadLe16(options, at + 2U);
        const std::size_t value_at = at + kOptionEntryHeaderSize;
        if (options.size() - value_at < length) {
            throw std::runtime_error("option " + std::to_string(type) + " overruns the options area");
        }
        at = value_at + length;
        if (!IsKnownTableOptionType(type)) {
            continue;
        }
        const std::uint32_t bit = 1U << type;
        if ((seen & bit) != 0U) {
            throw std::runtime_error("option " + std::to_string(type) + " appears twice");
        }
        seen |= bit;
        if (type == kOptionExpireColumn) {
            if (length != 4U) throw std::runtime_error("option " + std::to_string(type) + " has length " + std::to_string(length));
            decoded.expire_column = ReadLe32(options, value_at);
            if (decoded.expire_column == 0U) throw std::runtime_error("option " + std::to_string(type) + " has value 0");
            continue;
        }
        const bool is_u8 =
            type == kOptionDurabilityMode || type == kOptionCheckpointCompression;
        if (length != (is_u8 ? 1U : 8U)) {
            throw std::runtime_error(
                "option " + std::to_string(type) + " has length " + std::to_string(length));
        }
        if (is_u8) {
            const std::uint8_t value = options[value_at];
            if (type == kOptionDurabilityMode) {
                if (value > static_cast<std::uint8_t>(DurabilityMode::kFsyncCheckpoint)) {
                    throw std::runtime_error("unknown durability mode " + std::to_string(value));
                }
                decoded.durability_mode = static_cast<DurabilityMode>(value);
            } else {
                if (value > static_cast<std::uint8_t>(CheckpointCompression::kZrle)) {
                    throw std::runtime_error(
                        "unknown checkpoint compression " + std::to_string(value));
                }
                decoded.checkpoint_compression = static_cast<CheckpointCompression>(value);
            }
            continue;
        }
        const std::uint64_t value = ReadLe64(options, value_at);
        if (value == 0U || value > std::numeric_limits<std::size_t>::max()) {
            throw std::runtime_error(
                "option " + std::to_string(type) + " has value " + std::to_string(value));
        }
        const auto size_value = static_cast<std::size_t>(value);
        if (type == kOptionCheckpointUpdates) {
            decoded.checkpoint_update_interval = size_value;
        } else if (type == kOptionCheckpointWalBytes) {
            decoded.checkpoint_wal_bytes = size_value;
        } else if (type == kOptionWalGroupCommitUpdates) {
            decoded.wal_group_commit_updates = size_value;
        } else if (type == kOptionFeedBufferBytes) {
            decoded.feed_buffer_bytes = size_value;
        } else if (type == kOptionSlotMaxBytes) {
            decoded.slot_max_bytes = size_value;
        } else if (type == kOptionMaxDiskBytes) {
            decoded.max_disk_bytes = size_value;
        } else {
            try {
                RequireValidVarLimit(size_value);
            } catch (const std::invalid_argument& e) {
                throw std::runtime_error(e.what());
            }
            decoded.var_max_chunk_bytes = size_value;
        }
    }
    return decoded;
}

std::filesystem::path DataDirManifestPath(const std::filesystem::path& data_dir) {
    return data_dir / std::string(kDataDirManifestFileName);
}

std::vector<std::uint8_t> SerializeDataDirManifest(const DataDirManifest& manifest) {
    RequireOwnerScope(manifest.features, manifest.commit_owner, manifest.data_dir_id, true);
    RequireNoRawOption(manifest.options, kDataDirOptionCommitOwnerScope);
    std::vector<std::uint8_t> membership;
    if (manifest.replication_term_vote.has_value() != manifest.replication_membership.has_value())
        throw std::invalid_argument("replication membership requires a term and vote");
    if ((manifest.features.incompat & kFeatureQuorumFailover) != 0U || manifest.replication_membership) {
        RequireNoRawOption(manifest.options, kDataDirOptionReplicationMembership);
        if (manifest.replication_membership) {
            if ((manifest.features.incompat & kFeatureQuorumFailover) == 0U)
                throw std::invalid_argument("replication membership requires quorum_failover");
            membership = EncodeReplicationMembership(*manifest.replication_membership, *manifest.replication_term_vote);
        }
    }
    if ((manifest.features.incompat & kFeatureChunkModel) == 0)
        throw std::invalid_argument("data directory manifest lacks chunk_model feature");
    const auto owned_bytes = (manifest.commit_owner ? 44U : 0U) +
        (membership.empty() ? 0U : kOptionEntryHeaderSize + membership.size());
    if (manifest.options.size() > kDataDirManifestMaxSize - kDataDirManifestMinSize - owned_bytes) {
        throw std::invalid_argument("data directory manifest options are too large");
    }
    const auto options_size = manifest.options.size() + owned_bytes;
    const std::size_t size = kDataDirManifestMinSize + options_size;
    std::vector<std::uint8_t> bytes;
    bytes.reserve(size);
    bytes.insert(bytes.end(), kDataDirManifestMagic.begin(), kDataDirManifestMagic.end());
    WriteLe16(bytes, kDataDirManifestVersion);
    WriteLe16(bytes, 0U);
    WriteLe32(bytes, manifest.features.incompat);
    WriteLe32(bytes, manifest.features.ro_compat);
    WriteLe32(bytes, manifest.features.compat);
    bytes.insert(bytes.end(), manifest.data_dir_id.begin(), manifest.data_dir_id.end());
    WriteLe32(bytes, static_cast<std::uint32_t>(options_size));
    bytes.insert(bytes.end(), manifest.options.begin(), manifest.options.end());
    AppendOwnerScope(bytes, kDataDirOptionCommitOwnerScope, manifest.commit_owner);
    if (!membership.empty()) {
        WriteLe16(bytes, kDataDirOptionReplicationMembership);
        WriteLe16(bytes, static_cast<std::uint16_t>(membership.size()));
        bytes.insert(bytes.end(), membership.begin(), membership.end());
    }
    WriteLe32(bytes, Crc32(bytes.data(), bytes.size()));
    return bytes;
}

DataDirManifest ParseDataDirManifest(const std::vector<std::uint8_t>& bytes) {
    if (bytes.size() >= 4U &&
        std::equal(kStoreManifestMagic.begin(), kStoreManifestMagic.end(), bytes.begin())) {
        throw EarlierDevelopmentFormatError();
    }
    if (bytes.size() < 6U ||
        !std::equal(kDataDirManifestMagic.begin(), kDataDirManifestMagic.end(), bytes.begin())) {
        throw std::runtime_error("bad magic");
    }
    const std::uint16_t version = ReadLe16(bytes, 4U);
    if (version != 0 && version < kDataDirManifestVersion) throw EarlierDevelopmentFormatError();
    if (version != kDataDirManifestVersion) {
        throw std::runtime_error(
            "unsupported version " + std::to_string(version) + ", expected " +
            std::to_string(kDataDirManifestVersion));
    }
    if (bytes.size() < kDataDirManifestMinSize || bytes.size() > kDataDirManifestMaxSize) {
        throw std::runtime_error(
            "size is " + std::to_string(bytes.size()) + " bytes, expected " +
            std::to_string(kDataDirManifestMinSize) + ".." +
            std::to_string(kDataDirManifestMaxSize));
    }
    const std::size_t crc_offset = bytes.size() - 4U;
    if (ReadLe32(bytes, crc_offset) != Crc32(bytes.data(), crc_offset)) {
        throw std::runtime_error("checksum mismatch");
    }
    if (ReadLe16(bytes, 6U) != 0U) {
        throw std::runtime_error("reserved field is not zero");
    }
    const std::uint32_t options_size = ReadLe32(bytes, kDataDirOptionsSizeOffset);
    if (options_size != crc_offset - kDataDirOptionsOffset) {
        throw std::runtime_error(
            "options size " + std::to_string(options_size) + " does not match the file size");
    }
    DataDirManifest manifest;
    manifest.features = FeatureFlags{
        .incompat = ReadLe32(bytes, kFlagsOffset),
        .ro_compat = ReadLe32(bytes, kFlagsOffset + 4U),
        .compat = ReadLe32(bytes, kFlagsOffset + 8U),
    };
    if ((manifest.features.incompat & kFeatureChunkModel) == 0)
        throw std::runtime_error("data directory manifest lacks chunk_model feature");
    std::copy_n(
        bytes.begin() + static_cast<std::ptrdiff_t>(kDataDirIdOffset),
        manifest.data_dir_id.size(),
        manifest.data_dir_id.begin());
    if (std::all_of(manifest.data_dir_id.begin(), manifest.data_dir_id.end(),
                    [](std::uint8_t byte) { return byte == 0U; })) {
        throw std::runtime_error("data directory id is zero");
    }
    manifest.options.assign(
        bytes.begin() + static_cast<std::ptrdiff_t>(kDataDirOptionsOffset),
        bytes.begin() + static_cast<std::ptrdiff_t>(crc_offset));
    ValidateOptions(manifest.options, manifest.features, [](std::uint16_t type) {
        return type == kDataDirOptionVersionFloor || type == kDataDirOptionCommitOwnerScope ||
            type == kDataDirOptionReplicationMembership || type == kDataDirOptionReplicationOrigin;
    });
    manifest.commit_owner = ExtractOwnerScope(manifest.options, kDataDirOptionCommitOwnerScope);
    for (std::size_t at = 0; at < manifest.options.size();) {
        const auto type = ReadLe16(manifest.options, at);
        const auto length = ReadLe16(manifest.options, at + 2U);
        const auto next = at + kOptionEntryHeaderSize + length;
        if (type != kDataDirOptionReplicationMembership) {
            at = next;
            continue;
        }
        if ((manifest.features.incompat & kFeatureQuorumFailover) == 0U || manifest.replication_membership)
            throw std::runtime_error("unowned or repeated replication membership");
        ReplicationTermVote state;
        manifest.replication_membership = DecodeReplicationMembership(
            std::span(manifest.options).subspan(at + kOptionEntryHeaderSize, length), &state);
        manifest.replication_term_vote = state;
        manifest.options.erase(manifest.options.begin() + static_cast<std::ptrdiff_t>(at),
            manifest.options.begin() + static_cast<std::ptrdiff_t>(next));
    }
    RequireOwnerScope(manifest.features, manifest.commit_owner, manifest.data_dir_id, true);
    (void)DataDirVersionFloor(manifest);  // checks its length and that it appears once
    (void)DataDirReplicationOrigin(manifest);  // likewise, and its fields
    return manifest;
}

std::uint64_t DataDirVersionFloor(const DataDirManifest& manifest) {
    const auto& options = manifest.options;
    std::optional<std::uint64_t> floor;
    for (std::size_t at = 0; at + kOptionEntryHeaderSize <= options.size();) {
        const std::uint16_t type = ReadLe16(options, at);
        const std::uint16_t length = ReadLe16(options, at + 2U);
        const std::size_t value_at = at + kOptionEntryHeaderSize;
        at = value_at + length;
        if (type != kDataDirOptionVersionFloor) {
            continue;
        }
        if (length != 8U || at > options.size()) {
            throw std::runtime_error("version_floor option has length " + std::to_string(length));
        }
        if (floor.has_value()) {
            throw std::runtime_error("version_floor option appears twice");
        }
        floor = ReadLe64(options, value_at);
    }
    return floor.value_or(0U);
}

void SetDataDirVersionFloor(DataDirManifest* manifest, std::uint64_t floor) {
    auto options = WithoutOption(manifest->options, kDataDirOptionVersionFloor);
    AppendOption(options, kDataDirOptionVersionFloor, floor);
    manifest->options = std::move(options);
}

std::optional<ReplicationOrigin> DataDirReplicationOrigin(const DataDirManifest& manifest) {
    const auto& options = manifest.options;
    std::optional<ReplicationOrigin> origin;
    for (std::size_t at = 0; at + kOptionEntryHeaderSize <= options.size();) {
        const std::uint16_t type = ReadLe16(options, at);
        const std::uint16_t length = ReadLe16(options, at + 2U);
        const std::size_t value_at = at + kOptionEntryHeaderSize;
        at = value_at + length;
        if (type != kDataDirOptionReplicationOrigin) continue;
        if (origin) throw std::runtime_error("replication origin appears twice");
        if (at > options.size() || length < 4U)
            throw std::runtime_error("replication origin has length " + std::to_string(length));
        // The format comes first: another one can have any length.
        const auto format = ReadLe16(options, value_at);
        if (format != kReplicationOriginFormat)
            throw std::runtime_error("unsupported replication origin format " + std::to_string(format));
        // A later build may add fields at the end of format 1.
        if (length < kReplicationOriginBytes)
            throw std::runtime_error("replication origin has length " + std::to_string(length));
        if (ReadLe16(options, value_at + 2U) != 0U)
            throw std::runtime_error("replication origin reserved field is not zero");
        const auto value = std::span(options).subspan(value_at, kReplicationOriginBytes);
        origin.emplace();
        std::ranges::copy(value.subspan(4U, origin->group.size()), origin->group.begin());
        std::ranges::copy(value.subspan(20U, origin->genesis.size()), origin->genesis.begin());
        origin->position = {ReadLe64(options, value_at + 52U), ReadLe64(options, value_at + 60U)};
        std::ranges::copy(value.subspan(68U, origin->prefix.size()), origin->prefix.begin());
        RequireValidOrigin(*origin);
    }
    return origin;
}

void SetDataDirReplicationOrigin(DataDirManifest* manifest, const ReplicationOrigin& origin) {
    RequireValidOrigin(origin);
    auto options = WithoutOption(manifest->options, kDataDirOptionReplicationOrigin);
    WriteLe16(options, kDataDirOptionReplicationOrigin);
    WriteLe16(options, static_cast<std::uint16_t>(kReplicationOriginBytes));
    WriteLe16(options, kReplicationOriginFormat);
    WriteLe16(options, 0U);
    options.insert(options.end(), origin.group.begin(), origin.group.end());
    options.insert(options.end(), origin.genesis.begin(), origin.genesis.end());
    WriteLe64(options, origin.position.term);
    WriteLe64(options, origin.position.index);
    options.insert(options.end(), origin.prefix.begin(), origin.prefix.end());
    manifest->options = std::move(options);
}

DataDirManifest StandaloneManifest(DataDirManifest manifest) {
    manifest.features.incompat &= ~kFeatureQuorumFailover;
    manifest.replication_membership.reset();
    manifest.replication_term_vote.reset();
    return manifest;
}

std::optional<DataDirManifest> ReadDataDirManifest(const std::filesystem::path& data_dir) {
    const auto path = DataDirManifestPath(data_dir);
    const auto bytes =
        ReadManifestFile(path, kDataDirManifestMaxSize, "data directory manifest");
    if (!bytes.has_value()) {
        return std::nullopt;
    }
    try {
        return ParseDataDirManifest(*bytes);
    } catch (const EarlierDevelopmentFormatError&) {
        throw;
    } catch (const std::exception& e) {
        throw std::runtime_error(
            "data directory manifest " + path.string() + " is not usable (" + e.what() + ")");
    }
}

std::optional<std::string> FindStoreEntry(const std::filesystem::path& data_dir) {
    std::error_code status_ec;
    const auto status = std::filesystem::status(data_dir, status_ec);
    if (status_ec == std::errc::no_such_file_or_directory ||
        (!status_ec && status.type() == std::filesystem::file_type::not_found)) {
        return std::nullopt;
    }
    if (status_ec) {
        throw std::runtime_error(
            "cannot inspect data directory " + data_dir.string() + ": " + status_ec.message());
    }
    if (status.type() != std::filesystem::file_type::directory) {
        throw std::runtime_error("data directory path is not a directory: " + data_dir.string());
    }

    std::error_code ec;
    std::filesystem::directory_iterator it(data_dir, ec);
    const std::filesystem::directory_iterator end;
    for (; !ec && it != end; it.increment(ec)) {
        const auto name = it->path().filename().string();
        if (IsStoreEntryName(name)) {
            return name;
        }
    }
    if (ec) {
        throw std::runtime_error(
            "cannot list data directory " + data_dir.string() + ": " + ec.message());
    }
    return std::nullopt;
}

StoreId NewStoreId() {
    std::random_device device;
    StoreId id{};
    while (std::all_of(id.begin(), id.end(), [](std::uint8_t byte) { return byte == 0U; })) {
        for (std::size_t i = 0; i < id.size(); i += 4U) {
            const std::uint32_t word = device();
            for (std::size_t j = 0; j < 4U; ++j) {
                id[i + j] = static_cast<std::uint8_t>((word >> (8U * j)) & 0xFFU);
            }
        }
    }
    return id;
}

std::string StoreIdHex(const StoreId& store_id) {
    std::string text;
    AppendStoreIdHex(text, store_id);
    return text;
}

void AppendStoreIdHex(std::string& out, const StoreId& store_id) {
    static constexpr char kDigits[] = "0123456789abcdef";
    std::array<char, 2U * StoreId{}.size()> text;
    auto at = text.begin();
    for (const auto byte : store_id) {
        *at++ = kDigits[byte >> 4U];
        *at++ = kDigits[byte & 0x0FU];
    }
    out.append(text.data(), text.size());
}

std::string DescribeGeometry(const GeometryConfig& geometry) {
    return "large_chunk_width=" + std::to_string(geometry.large_chunk_width_chunks) +
           " large_chunk_height=" + std::to_string(geometry.large_chunk_height_chunks) +
           " chunk_width=" + std::to_string(geometry.chunk_width_blocks) +
           " chunk_height=" + std::to_string(geometry.chunk_height_blocks) +
           " block_bits=" + std::to_string(geometry.block_bits);
}

bool SameGeometry(const GeometryConfig& lhs, const GeometryConfig& rhs) noexcept {
    return lhs.dims == rhs.dims &&
           lhs.large_chunk_depth_chunks == rhs.large_chunk_depth_chunks &&
           lhs.chunk_depth_blocks == rhs.chunk_depth_blocks &&
           lhs.large_chunk_width_chunks == rhs.large_chunk_width_chunks &&
           lhs.large_chunk_height_chunks == rhs.large_chunk_height_chunks &&
           lhs.chunk_width_blocks == rhs.chunk_width_blocks &&
           lhs.chunk_height_blocks == rhs.chunk_height_blocks &&
           lhs.block_bits == rhs.block_bits;
}

}  // namespace chunkdb
