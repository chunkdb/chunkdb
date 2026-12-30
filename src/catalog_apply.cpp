#include "catalog_apply.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cmath>
#include <cstdlib>
#include <limits>
#include <locale.h>
#include <map>
#include <mutex>
#include <set>
#include <shared_mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <type_traits>
#include <utility>
#include <vector>

#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/table_catalog.hpp"
#include "cql.hpp"
#include "feature_flags.hpp"
#include "replication_push.hpp"
#include "statement_control.hpp"
#include "store_manifest.hpp"
#include "table_options_text.hpp"

#if defined(__APPLE__)
#include <xlocale.h>
#endif

namespace chunkdb {
namespace {

constexpr std::array<std::uint8_t, 4> kMagic{'C', 'K', 'F', 'P'};
constexpr std::uint16_t kFormat = 1U;
constexpr std::size_t kEpochOffset = 8U;
constexpr std::size_t kRevisionOffset = 24U;
constexpr std::size_t kCrcOffset = 32U;
constexpr std::size_t kFileSize = 36U;

[[noreturn]] void Bad(std::string_view message) {
    throw std::invalid_argument("malformed catalog push: " + std::string(message));
}

using Value = ReplicationPushValue;
using Fields = std::map<std::string_view, const Value*, std::less<>>;

std::string_view String(const Value& value) {
    if (value.type != '$' && value.type != '+') Bad("expected a string");
    return value.text;
}

std::uint64_t Unsigned(const Value& value, std::uint64_t max = std::numeric_limits<std::uint64_t>::max()) {
    if ((value.type != ':' && value.type != '(') || value.negative || value.unsigned_value > max)
        Bad("expected an unsigned integer in range");
    return value.unsigned_value;
}

bool Boolean(const Value& value) {
    if (value.type != '#') Bad("expected a boolean");
    return value.text == "t";
}

const std::vector<Value>& Array(const Value& value) {
    if (value.type != '*') Bad("expected an array");
    return value.items;
}

Fields Map(const Value& value) {
    if (value.type != '%') Bad("expected a map");
    Fields fields;
    for (std::size_t i = 0U; i < value.items.size(); i += 2U) {
        if (!fields.emplace(String(value.items[i]), &value.items[i + 1U]).second) Bad("duplicate map key");
    }
    return fields;
}

const Value& Field(const Fields& fields, std::string_view key) {
    const auto at = fields.find(key);
    if (at == fields.end()) Bad("missing " + std::string(key));
    return *at->second;
}

StoreId Epoch(const Value& value) {
    const auto epoch = ParseEpochHex(String(value));
    if (!epoch || *epoch == StoreId{}) Bad("expected a nonzero epoch");
    return *epoch;
}

template <class Float>
Float Floating(const Value& value) {
    if (value.type != ',') Bad("expected a floating point default");
    if (value.text == "nan") return std::numeric_limits<Float>::quiet_NaN();
    if (value.text == "inf") return std::numeric_limits<Float>::infinity();
    if (value.text == "-inf") return -std::numeric_limits<Float>::infinity();
    if (value.text.empty() || value.text.size() > 64U || value.text.find_first_not_of("0123456789+-.eE") != std::string_view::npos)
        Bad("invalid floating point default");
    const std::string text(value.text);
    char* end = nullptr;
    Float number;
#ifdef _WIN32
    const auto locale = _create_locale(LC_NUMERIC, "C");
    if (!locale) throw std::runtime_error("cannot create the C numeric locale");
    errno = 0;
    if constexpr (std::is_same_v<Float, float>) number = _strtof_l(text.c_str(), &end, locale);
    else number = _strtod_l(text.c_str(), &end, locale);
    const int conversion_error = errno;
    _free_locale(locale);
#else
    const auto locale = newlocale(LC_NUMERIC_MASK, "C", nullptr);
    if (!locale) throw std::runtime_error("cannot create the C numeric locale");
    errno = 0;
    if constexpr (std::is_same_v<Float, float>) number = strtof_l(text.c_str(), &end, locale);
    else number = strtod_l(text.c_str(), &end, locale);
    const int conversion_error = errno;
    freelocale(locale);
#endif
    // Darwin reports ERANGE for nonzero subnormals as well as overflow.
    if (end == text.c_str() || end != text.c_str() + text.size() || !std::isfinite(number) ||
        (conversion_error == ERANGE && (number == Float{} || std::abs(number) >= std::numeric_limits<Float>::max())))
        Bad("invalid floating point default");
    return number;
}

ColumnValue DefaultValue(const Column& column, const Value& value) {
    switch (column.type.kind) {
        case ColumnKind::kUnsigned: return Unsigned(value);
        case ColumnKind::kSigned:
            if (value.type != ':') Bad("expected a signed integer default");
            return value.integer;
        case ColumnKind::kBool: return Boolean(value);
        case ColumnKind::kFloat32: return Floating<float>(value);
        case ColumnKind::kFloat64: return Floating<double>(value);
        case ColumnKind::kText:
        case ColumnKind::kBytes:
            throw std::logic_error("variable defaults are already encoded");
        case ColumnKind::kBits: {
            const auto bits = column.type.size;
            const auto bytes = String(value);
            if (bits == 0U || bits > kMaxFixedBitsPerBlock || bytes.size() != (bits + 7U) / 8U ||
                (bits % 8U != 0U && (static_cast<std::uint8_t>(bytes.back()) >> (bits % 8U)) != 0U))
                Bad("invalid bits default");
            return DecodeColumnValue(column, reinterpret_cast<const std::uint8_t*>(bytes.data()));
        }
    }
    throw std::logic_error("unknown column kind");
}

TableSchema InitialSchema(const Value& value) {
    const auto& columns = Array(value);
    if (columns.size() > kMaxColumnsPerTable) Bad("too many columns");
    TableSchema schema;
    schema.columns.reserve(columns.size());
    for (const auto& entry : columns) {
        const auto fields = Map(entry);
        Column column;
        column.id = static_cast<std::uint32_t>(Unsigned(Field(fields, "id"), std::numeric_limits<std::uint32_t>::max() - 1U));
        if (column.id == 0U) Bad("column id must be nonzero");
        schema.next_column_id = std::max(schema.next_column_id, column.id + 1U);
        column.name = String(Field(fields, "name"));
        try {
            column.type = cql::ParseColumnType(String(Field(fields, "type")));
        } catch (const cql::ParseError& error) {
            Bad(error.what());
        }
        ValidateColumnType(column);
        column.nullable = Boolean(Field(fields, "null"));
        column.required = Boolean(Field(fields, "required"));
        const auto& supplied = Field(fields, "default");
        if (supplied.type != '_') {
            column.has_default = true;
            if (column.type.kind == ColumnKind::kUnsigned && supplied.type == '$' && supplied.text == "COMMIT_TIME") {
                column.default_commit_time = true;
                column.default_value.assign(8U, 0U);
            } else if (IsFixedWidth(column.type.kind)) {
                column.default_value = EncodeColumnValue(column, DefaultValue(column, supplied));
            } else {
                const auto bytes = String(supplied);
                if (bytes.size() > column.type.size) Bad("variable default exceeds the width of column " + column.name);
                column.default_value.assign(bytes.begin(), bytes.end());
            }
        }
        schema.columns.push_back(std::move(column));
    }
    return schema;
}

struct DesiredTable {
    StoreId epoch{};
    Fields fields{};
    bool create = false;
    std::uint64_t version = 0U;
};

TableSchema BlockSchema(const DesiredTable& desired) {
    auto schema = InitialSchema(Field(desired.fields, "columns"));
    if (const auto at = desired.fields.find("checks"); at != desired.fields.end()) {
        const auto& checks = Array(*at->second);
        if (checks.size() > kMaxChecksPerTable) Bad("too many checks");
        for (const auto& entry : checks) {
            const auto check = Map(entry);
            schema.checks.push_back(CheckConstraint{.name = std::string(String(Field(check, "name"))),
                .expression = std::string(String(Field(check, "expression")))});
        }
    }
    return schema;
}

GeometryConfig ReadGeometry(const DesiredTable& desired, std::uint32_t block_bits) {
    const auto dims = Unsigned(Field(desired.fields, "dims"), 3U);
    if (dims != 2U && dims != 3U) Bad("table dimensions must be 2 or 3");
    const auto& chunk = Array(Field(desired.fields, "chunk"));
    const auto& large = Array(Field(desired.fields, "large"));
    if (chunk.size() != dims || large.size() != dims) Bad("geometry does not match table dimensions");
    const auto side = [](const Value& value) {
        return static_cast<std::uint32_t>(Unsigned(value, std::numeric_limits<std::uint32_t>::max()));
    };
    return {.large_chunk_width_chunks = side(large[0]), .large_chunk_height_chunks = side(large[1]),
        .chunk_width_blocks = side(chunk[0]), .chunk_height_blocks = side(chunk[1]), .block_bits = block_bits,
        .dims = static_cast<std::uint8_t>(dims), .chunk_depth_blocks = dims == 3U ? side(chunk[2]) : 1U,
        .large_chunk_depth_chunks = dims == 3U ? side(large[2]) : 1U};
}

void RequireMatchingDescriptor(const DesiredTable& desired, const TableInfo& follower) {
    // Block width follows the schema. Axes and chunk dimensions are immutable.
    if (!SameGeometry(ReadGeometry(desired, follower.geometry.block_bits), follower.geometry))
        throw TableArgumentError("catalog_conflict", "geometry differs for follower '" + follower.name + "'");
    if (desired.version != follower.schema.version) return;

    const auto schema = BlockSchema(desired);
    const auto chunks = InitialSchema(Field(desired.fields, "chunk_columns"));
    const auto columns = [](const std::vector<Column>& values) {
        std::string encoded;
        Protocol::AppendColumns(encoded, values);
        return encoded;
    };
    // Compare the descriptors in wire encoding, including its canonical NaN.
    if (schema.checks != follower.schema.checks || columns(schema.columns) != columns(follower.schema.columns) ||
        columns(chunks.columns) != columns(follower.chunk_schema.columns))
        throw TableArgumentError("catalog_conflict", "schema differs for follower '" + follower.name + "'");
}

TableDefinition Definition(const DesiredTable& desired, const TableOptions& defaults, const DataDirManifest& directory) {
    TableSchema schema, chunks;
    if (desired.version == 1U) {
        schema = BlockSchema(desired);
        chunks = InitialSchema(Field(desired.fields, "chunk_columns"));
    } else {
        const auto block = desired.fields.find("block_schema"), chunk = desired.fields.find("chunk_schema");
        if (block == desired.fields.end() || chunk == desired.fields.end())
            throw TableArgumentError("catalog_seed_required", "APPLY CATALOG needs the schema history for table '" +
                std::string(String(Field(desired.fields, "table"))) + "' at schema version " + std::to_string(desired.version));
        const auto blocks_bytes = String(*block->second), chunks_bytes = String(*chunk->second);
        if (blocks_bytes.size() > kStoreManifestMaxSize || chunks_bytes.size() > kStoreManifestMaxSize)
            Bad("table schema history is too large");
        try {
            schema = DecodeTableSchema(reinterpret_cast<const std::uint8_t*>(blocks_bytes.data()), blocks_bytes.size());
            chunks = DecodeChunkSchema(reinterpret_cast<const std::uint8_t*>(chunks_bytes.data()), chunks_bytes.size());
        } catch (const std::runtime_error& error) {
            Bad(error.what());
        }
        if (schema.version != desired.version || chunks.version != desired.version || schema.pending || chunks.pending)
            Bad("table schema history does not name the published schema version");
    }
    const auto geometry = ReadGeometry(desired, FixedBitsPerBlock(schema));
    TableOptionsUpdate update;
    // DESCRIBE omits optional limits and expiry when they are unset.
    update.expire_column = 0U;
    update.max_disk_bytes = 0U;
    const auto options_fields = Map(Field(desired.fields, "options"));
    for (const auto* key : {"durability_mode", "checkpoint_updates", "checkpoint_wal_bytes", "wal_group_commit_updates",
            "checkpoint_compression", "var_max_chunk_bytes", "feed_buffer_bytes", "slot_max_bytes"})
        (void)Field(options_fields, key);
    for (const auto& [key, value] : options_fields) {
        if (key == "follower") {
            (void)Boolean(*value);
            continue;
        }
        const bool textual = key == "durability_mode" || key == "checkpoint_compression" || key == "expire_column";
        ApplyTableOption(&update, key, textual ? std::string(String(*value)) : std::to_string(Unsigned(*value)));
    }
    auto options = update.ApplyTo(defaults, &schema);
    RequireValidTableOptions(options);
    // Check the serialized size and both schema domains before changing any
    // table name. Create will recheck the live directory features under DDL admission.
    (void)SerializeStoreManifest(StoreManifest{.features = TableScopedFeatures(directory.features), .geometry = geometry,
        .store_id = desired.epoch, .options = EncodeTableOptions(options), .schema = schema, .follower = 0U,
        .chunk_schema = chunks, .commit_owner = directory.commit_owner});
    return {geometry, std::move(options), std::move(schema), std::move(chunks), desired.epoch};
}

struct CatalogPush {
    FeedPosition position{};
    bool whole = false;
    bool progress = false;
    std::map<std::string, DesiredTable, std::less<>> desired{};
    std::set<std::string, std::less<>> drops{};
    std::set<StoreId> epochs{};
};

CatalogPush ReadPush(const Value& value) {
    if ((value.type != '>' && value.type != '*') || value.items.empty()) Bad("expected a push");
    const auto& items = value.items;
    const auto kind = String(items[0]);
    CatalogPush push;
    if (kind == "progress") {
        if (items.size() != 3U) Bad("progress needs three fields");
        push.progress = true;
    } else if (kind == "catalog") {
        if (items.size() != 9U && items.size() != 8U) Bad("catalog needs a snapshot or delta marker");
        (void)Unsigned(items[3]);
        if (items[4].type != '_') (void)String(items[4]);
        if (items[6].type != '_') Bad("catalog transaction must be null");
        // The older eight-field string form carries the same distinction.
        // A boolean alone cannot distinguish an incomplete snapshot from a delta.
        const auto marker = String(items.back());
        if (items.size() == 9U && Boolean(items[7]) != (marker == "snapshot"))
            Bad("catalog whole flag disagrees with its marker");
        if (marker == "incomplete")
            throw TableArgumentError("catalog_snapshot_required", "APPLY CATALOG needs a complete whole catalog; watch again");
        if (marker != "snapshot" && marker != "delta") Bad("unknown catalog marker");
        push.whole = marker == "snapshot";
    } else {
        throw std::invalid_argument("APPLY CATALOG takes catalog and progress pushes; after resync send the whole catalog");
    }
    push.position = {Epoch(items[1]), Unsigned(items[2])};
    if (push.progress) return push;
    std::set<std::string, std::less<>> seen;
    for (const auto& item : Array(items[5])) {
        const auto fields = Map(item);
        const auto type = String(Field(fields, "kind"));
        const auto action = String(Field(fields, "action"));
        const auto name = String(Field(fields, "name"));
        const auto& table = Field(fields, "table");
        const auto& data = Field(fields, "data");
        if (action != "create" && action != "alter" && action != "drop") Bad("unknown catalog action");
        if (push.whole && action != "create") Bad("a whole catalog contains only create entries");
        if ((action == "drop" && data.type != '_') || (action != "drop" && data.type != '%'))
            Bad("expected null data for drop and a map for create or alter");
        if (type == "user" && table.type == '_') continue;
        if (type == "slot") {
            RequireValidTableName(String(table));
            continue;
        }
        if (type != "table" || table.type != '_') Bad("invalid table entry");
        RequireValidTableName(name);
        if (name == kReservedTableName) continue;
        if (!seen.emplace(name).second) Bad("duplicate table name");
        if (action == "drop") {
            push.drops.emplace(name);
            continue;
        }
        auto descriptor = Map(data);
        if (String(Field(descriptor, "table")) != name) Bad("table names disagree");
        if (descriptor.contains("map"))
            throw TableArgumentError("sharded_table", "the source has the sharded table '" + std::string(name) +
                "', which has no follower; follow a source without sharded tables");
        const auto epoch = Epoch(Field(descriptor, "epoch"));
        if (!push.epochs.insert(epoch).second) Bad("duplicate table epoch");
        const auto version = Unsigned(Field(descriptor, "version"), kMaxSchemaVersions + 1U);
        if (version == 0U) Bad("schema version must be positive");
        push.desired.emplace(std::string(name), DesiredTable{.epoch = epoch, .fields = std::move(descriptor),
            .create = action == "create", .version = version});
    }
    return push;
}

struct NameChange {
    std::string from{};
    std::string to{};
    StoreId moving{};
    std::optional<StoreId> displaced{};
};

void RequireVacantPath(const std::filesystem::path& path) {
    std::error_code error;
    const auto status = std::filesystem::symlink_status(path, error);
    if (error == std::errc::no_such_file_or_directory || (!error && status.type() == std::filesystem::file_type::not_found))
        return;
    if (error) throw std::filesystem::filesystem_error("cannot inspect catalog destination", path, error);
    throw TableExistsError("catalog destination is occupied: " + path.string());
}

}  // namespace

std::optional<FeedPosition> ReadAppliedCatalog(const std::filesystem::path& data_dir) {
    const auto path = data_dir / kAppliedCatalogFileName;
    std::error_code error;
    const auto status = std::filesystem::symlink_status(path, error);
    if (error == std::errc::no_such_file_or_directory || (!error && status.type() == std::filesystem::file_type::not_found))
        return std::nullopt;
    if (error) throw std::filesystem::filesystem_error("cannot inspect applied catalog position", path, error);
    const auto damaged = [&] { return std::runtime_error("invalid applied catalog position in " + path.string()); };
    if (!std::filesystem::is_regular_file(status) || std::filesystem::file_size(path) != kFileSize) throw damaged();
    const auto bytes = LoadFile(path);
    if (bytes.size() != kFileSize || !std::equal(kMagic.begin(), kMagic.end(), bytes.begin()) ||
        ReadLe16(bytes, 4U) != kFormat || ReadLe16(bytes, 6U) != 0U ||
        ReadLe32(bytes, kCrcOffset) != Crc32(bytes.data(), kCrcOffset))
        throw damaged();
    FeedPosition position;
    std::copy_n(bytes.begin() + kEpochOffset, position.epoch.size(), position.epoch.begin());
    if (position.epoch == StoreId{}) throw damaged();
    position.revision = ReadLe64(bytes, kRevisionOffset);
    return position;
}

void RequireCatalogFollower(const Table& table, const StoreId& epoch) {
    if (!table.follower() || table.store_id() != epoch) {
        throw TableArgumentError("catalog_conflict", "table '" + table.name() +
            "' does not hold the expected follower epoch " + StoreIdHex(epoch));
    }
}

void TableCatalog::LoadAppliedCatalog() {
    if (applied_catalog_loaded_) return;
    const auto position = ReadAppliedCatalog(config_.data_dir);
    // A crash or post-replace I/O error can leave a visible position without
    // a synced parent directory. Confirm it before reporting the position.
    if (position) SyncDirectoryPath(config_.data_dir);
    applied_catalog_ = position;
    applied_catalog_loaded_ = true;
}

std::optional<FeedPosition> TableCatalog::AppliedCatalog() {
    std::lock_guard lock(catalog_apply_mutex_);
    // Another writer's rename can be visible before its sync. Only the
    // exclusive writer can certify the cursor for resumption.
    if (config_.access_mode == AccessMode::kReadOnly || config_.allow_multiple_processes)
        return std::nullopt;
    LoadAppliedCatalog();
    return applied_catalog_;
}

FeedPosition TableCatalog::ApplyCatalog(std::string_view frame) {
    RequireWritable("APPLY CATALOG");
    if (config_.allow_multiple_processes)
        throw std::invalid_argument("APPLY CATALOG requires the exclusive writer lock");
    if (frame.size() > config_.feed_buffer_bytes) throw std::invalid_argument("catalog push exceeds --feed-buffer-bytes");
    const auto value = DecodeReplicationValue(frame);
    const auto push = ReadPush(value);
    std::lock_guard lock(catalog_apply_mutex_);
    CheckStatementCancellation();
    const auto manifest = ReadDataDirManifest(config_.data_dir);
    if (!manifest) throw std::runtime_error("data directory manifest disappeared");
    RequireFeature(manifest->features, *FindFeature("catalog_revision"));
    RequireFeature(manifest->features, *FindFeature("catalog_apply"));
    LoadAppliedCatalog();
    if (applied_catalog_ && push.position.epoch == applied_catalog_->epoch) {
        if (push.position.revision <= applied_catalog_->revision) return *applied_catalog_;
    } else if (!push.whole) {
        throw TableArgumentError("catalog_snapshot_required", "APPLY CATALOG needs a whole catalog for this epoch");
    }

    std::unique_lock<BackupMaintenanceGate> topology;
    if (!push.progress && (push.whole || !push.desired.empty() || !push.drops.empty())) {
        if (!topology_gate_.lock(StatementStopToken())) {
            CheckStatementCancellation();
            throw std::runtime_error("catalog topology admission cancelled");
        }
        topology = std::unique_lock(topology_gate_, std::adopt_lock);
        const auto touched = [&](const std::string& name) {
            return name != kReservedTableName && (push.whole || push.desired.contains(name) || push.drops.contains(name));
        };
        // Plan all changes, including validation of every creation, before
        // any name is changed. Simulate each operation so a replay starts
        // from whichever prefix of the plan already reached disk.
        std::map<std::string, StoreId, std::less<>> followers;
        std::map<StoreId, std::string> names;
        {
            std::shared_lock tables(tables_mutex_);
            for (const auto& [name, table] : tables_) {
                if (table->follower()) {
                    followers.emplace(name, table->store_id());
                    names.emplace(table->store_id(), name);
                } else if (push.desired.contains(name)) {
                    throw TableArgumentError("catalog_conflict", "table '" + name + "' is a local writable table");
                }
            }
        }
        const auto refuse_fence = [&](const TableFence& fence) {
            if (!fence.info || fence.info->follower || push.desired.contains(fence.table))
                throw TableFencedError("table '" + fence.table + "' is fenced; run RECOVER TABLE " + fence.table);
        };
        for (const auto& fence : Fences()) {
            if (touched(fence.table)) refuse_fence(fence);
        }

        std::vector<std::pair<std::string, StoreId>> drops;
        std::set<std::string, std::less<>> vacated;
        for (auto at = followers.begin(); at != followers.end();) {
            const auto& [name, epoch] = *at;
            if (!touched(name) || push.epochs.contains(epoch)) {
                ++at;
                continue;
            }
            const auto replacement = push.desired.find(name);
            if (!push.whole && !push.drops.contains(name) &&
                (replacement == push.desired.end() || replacement->second.create)) {
                throw TableArgumentError("catalog_conflict", "table '" + name + "' holds a different follower epoch");
            }
            drops.emplace_back(name, epoch);
            vacated.insert(name);
            names.erase(epoch);
            at = followers.erase(at);
        }

        std::vector<std::pair<std::string, TableDefinition>> creates;
        for (const auto& [name, desired] : push.desired) {
            if (const auto matching = names.find(desired.epoch); matching != names.end()) {
                RequireMatchingDescriptor(desired, Require(matching->second)->Info());
                continue;
            }
            // A settled cut can combine drop and create of one name into an
            // alter. A retry after the drop can find the name already empty.
            RequireUnusedEpoch(desired.epoch);
            auto definition = Definition(desired, config_.default_options, *manifest);
            RequireRecoverableOptions(name, definition.options);
            creates.emplace_back(name, std::move(definition));
        }
        if (!creates.empty()) {
            RequireFeature(TableScopedFeatures(manifest->features), *FindFeature("feed_slots"));
            RequireDiskRoom();
        }
        std::vector<NameChange> moves;
        for (const auto& [to, desired] : push.desired) {
            const auto moving = names.find(desired.epoch);
            if (moving == names.end() || moving->second == to) continue;
            const auto from = moving->second;
            if (!touched(from))
                throw TableArgumentError("catalog_conflict", "follower epoch for table '" + to + "' is in use by '" + from + "'");
            if (const auto occupant = followers.find(to); occupant != followers.end()) {
                moves.push_back(NameChange{.from = from, .to = to, .moving = desired.epoch, .displaced = occupant->second});
                names.at(occupant->second) = from;
                followers.at(from) = occupant->second;
                occupant->second = desired.epoch;
            } else {
                if (!vacated.contains(to)) RequireVacantPath(TablesDir() / to);
                moves.push_back(NameChange{.from = from, .to = to, .moving = desired.epoch});
                vacated.insert(from);
                followers.erase(from);
                followers.emplace(to, desired.epoch);
            }
            moving->second = to;
        }
        for (const auto& entry : creates) {
            const auto& name = entry.first;
            if (followers.contains(name))
                throw TableArgumentError("catalog_conflict", "cannot clear follower name '" + name + "'");
            if (!vacated.contains(name)) RequireVacantPath(TablesDir() / name);
        }

        for (const auto& [name, epoch] : drops) DropAdmitted(name, nullptr, false, epoch);
        for (const auto& move : moves) {
            if (move.displaced) SwapAdmitted(move.from, move.to, StatementStopToken(), std::pair{move.moving, *move.displaced});
            else RenameAdmitted(move.from, move.to, nullptr, StatementStopToken(), move.moving);
        }
        for (auto& [name, definition] : creates)
            (void)CreateAdmitted(name, [&] { return std::move(definition); }, false);
        for (const auto& [name, desired] : push.desired)
            RequireCatalogFollower(*Require(name), desired.epoch);
        for (const auto& name : push.drops) {
            if (const auto table = Find(name); table && table->follower())
                throw TableArgumentError("catalog_conflict", "table '" + name + "' still holds a follower");
            if (const auto fence = Fence(name)) refuse_fence(*fence);
        }
        SyncCatalogNamespace();
    }

    // Saving the upstream position alone does not change the local catalog.
    RequireWritable("APPLY CATALOG");
    bool entered = false;
    const ScopedDecisionHook cursor_decision({}, entered);
    EnterStatementDecision();
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CRASH_APPLY_CATALOG_BEFORE_POSITION_ONCE")) ExitAbruptly(86);
    std::vector<std::uint8_t> bytes;
    bytes.reserve(kFileSize);
    bytes.insert(bytes.end(), kMagic.begin(), kMagic.end());
    WriteLe16(bytes, kFormat);
    WriteLe16(bytes, 0U);
    bytes.insert(bytes.end(), push.position.epoch.begin(), push.position.epoch.end());
    WriteLe64(bytes, push.position.revision);
    WriteLe32(bytes, Crc32(bytes.data(), bytes.size()));
    bool replaced = false;
    try {
        AtomicWrite(config_.data_dir / kAppliedCatalogFileName, bytes, /*fsync_file=*/true, /*fsync_directory=*/true,
            &replaced, "CHUNKDB_FAILPOINT_APPLY_CATALOG_POSITION_SYNC_FAIL_ONCE", /*enable_generic_failpoints=*/false,
            /*before_replace=*/{}, "CHUNKDB_FAILPOINT_CRASH_APPLY_CATALOG_AFTER_REPLACE_ONCE");
    } catch (const std::exception&) {
        if (replaced) applied_catalog_loaded_ = false;
        throw;
    }
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CRASH_APPLY_CATALOG_AFTER_POSITION_ONCE")) ExitAbruptly(86);
    applied_catalog_ = push.position;
    return push.position;
}

}  // namespace chunkdb
