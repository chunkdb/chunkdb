// Protocol 3: CQL statements over the typed column API, with typed replies
// (docs/CQL.md).

#include <algorithm>
#include <array>
#include <bit>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <new>
#include <optional>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <system_error>
#include <type_traits>
#include <variant>
#include <vector>

#include "chunkdb/byte_budget.hpp"
#include "chunkdb/engine.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/server_defaults.hpp"
#include "aggregate.hpp"
#include "area_copy.hpp"
#include "block_checks.hpp"
#include "block_filter.hpp"
#include "block_selection.hpp"
#include "chunkdb/schema.hpp"
#include "chunk_store_internal.hpp"
#include "chunk_vars_storage.hpp"
#include "chunk_coordinate_index.hpp"
#include "chunk_form.hpp"
#include "chunk_scale.hpp"
#include "typed_chunk_form.hpp"
#include "area_cursor.hpp"
#include "area_reply.hpp"
#include "sectioned_chunk_form.hpp"
#include "chunkdb/chunk_columns.hpp"
#include "cql.hpp"
#include "expr.hpp"
#include "feature_flags.hpp"
#include "range_route.hpp"
#include "read_plan.hpp"
#include "backup.hpp"
#include "catalog_feed.hpp"
#include "crypto.hpp"
#include "chunk_check.hpp"
#include "slot_watch.hpp"
#include "feed_protocol.hpp"
#include "feed_slot_records.hpp"
#include "store_manifest.hpp"
#include "table_options_text.hpp"
#include "table_stats.hpp"
#include "table_indexes.hpp"
#include "user_registry.hpp"
#include "migrations.hpp"
#include "reply_stream.hpp"
#include "returning.hpp"
#include "statement_control.hpp"
#include "cluster_report.hpp"
#include "range_change.hpp"
#include "replication_peer_secret.hpp"
#include "replication_push.hpp"
#include "replication_startup.hpp"
#include "replication_group.hpp"
#include "replication_election.hpp"
#include "replication_members.hpp"
#include "replication_tree.hpp"
#include "replication_write_entry.hpp"
#include "replication_writes.hpp"
#include "txn_block_deltas.hpp"
#include "txn_block_memory.hpp"
#include "txn_group.hpp"
#include "txn_requests.hpp"
#include "txn_block_rows.hpp"
#include "txn_retained_state.hpp"
#include "chunkdb/change_feed.hpp"
#include "chunkdb/table_catalog.hpp"

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#endif

namespace chunkdb {

struct SessionTxnBlocks {
    struct WrittenChunk {
        std::size_t variable_bytes = 0U;
        bool written = false;
    };

    SessionTxnBlocks(SessionTransaction& txn, const ChunkStore& store, const EngineConfig& config)
        : layout(store.geometry().layout_),
          memory(txn.bytes, txn.budget->bytes, config.txn_max_bytes, config.txn_total_bytes),
          deltas(store.store_id(), *layout, &memory), reads(&memory), writes(&memory) {}

    // Keep the journal layout alive across table replacement.
    std::shared_ptr<const ChunkLayout> layout;
    TxnBlockMemoryResource memory;
    TxnBlockDeltas deltas;
    std::pmr::set<ChunkCoord> reads;
    std::pmr::map<ChunkCoord, WrittenChunk> writes;
};

SessionTxnTable::SessionTxnTable() = default;
SessionTxnTable::~SessionTxnTable() { writes.clear(); }
SessionTxnTable::SessionTxnTable(SessionTxnTable&&) noexcept = default;
SessionTxnTable& SessionTxnTable::operator=(SessionTxnTable&&) noexcept = default;

class TxnOverlayCharge {
  public:
    TxnOverlayCharge() = default;
    TxnOverlayCharge(const TxnOverlayCharge&) = delete;
    TxnOverlayCharge& operator=(const TxnOverlayCharge&) = delete;
    ~TxnOverlayCharge() { Reset(); }

    void Reserve(TxnBlockMemoryResource& memory, std::size_t bytes) {
        memory.Reserve(bytes);
        memory_ = &memory;
        bytes_ = bytes;
    }
    void Resize(std::size_t bytes) {
        if (bytes > bytes_) memory_->Reserve(bytes - bytes_);
        else if (bytes < bytes_) memory_->Release(bytes_ - bytes);
        bytes_ = bytes;
    }
    void Reset() noexcept {
        policy_ = {};
        if (memory_) memory_->Release(bytes_);
        memory_ = nullptr;
        bytes_ = 0U;
    }
    void Transfer() noexcept {
        if (memory_) memory_->Transfer(bytes_);
        memory_ = nullptr;
        bytes_ = 0U;
    }
    [[nodiscard]] const detail::ChunkStoragePolicyPtr& policy() const noexcept { return policy_; }
    void SetPolicy(detail::ChunkStoragePolicyPtr policy) noexcept { policy_ = std::move(policy); }
    [[nodiscard]] std::size_t bytes() const noexcept { return bytes_; }

  private:
    detail::ChunkStoragePolicyPtr policy_{};
    TxnBlockMemoryResource* memory_ = nullptr;
    std::size_t bytes_ = 0U;
};

namespace {

[[nodiscard]] std::size_t TxnWrittenChunkCount(const SessionTxnTable& table) noexcept {
    return table.writes.size() + (table.blocks ? table.blocks->writes.size() : 0U);
}

template <typename... Fn>
struct Overloaded : Fn... {
    using Fn::operator()...;
};
template <typename... Fn>
Overloaded(Fn...) -> Overloaded<Fn...>;

// The message a write's PUBLISH clause publishes (docs/design/MESSAGES.md);
// none without the clause. The table needs the `messages` feature.
[[nodiscard]] std::optional<FeedMessage> PublishedMessage(const cql::Publish* publish, const ChunkStore& store,
    std::span<const std::optional<std::string>> parameters) {
    if (publish == nullptr) return std::nullopt;
    RequireFeature(store.features(), *FindFeature("messages"));
    FeedMessage message{.channel = publish->channel, .payload = {}};
    if (const auto* parameter = std::get_if<cql::Parameter>(&publish->payload)) {
        const auto& frame = parameters[parameter->index - 1U];
        if (!frame.has_value()) throw std::invalid_argument("a message cannot be NULL");
        message.payload = *frame;
    } else if (const auto* text = std::get_if<cql::Text>(&publish->payload)) {
        message.payload = text->value;
    } else {
        const auto& bytes = std::get<cql::Bytes>(publish->payload).value;
        message.payload.assign(bytes.begin(), bytes.end());
    }
    if (message.payload.size() > kMaxFeedMessageBytes)
        throw std::out_of_range("a message has at most " + std::to_string(kMaxFeedMessageBytes) + " bytes");
    return message;
}
// A PUBLISH parameter is a message's payload frame.
void AllowMessageParameter(CommandEngine::PayloadRequest& request, const cql::Publish* publish) {
    if (publish == nullptr) return;
    if (const auto* parameter = std::get_if<cql::Parameter>(&publish->payload)) {
        auto& limit = request.parameter_limits.at(parameter->index - 1U);
        limit = std::max(limit, kMaxFeedMessageBytes);
        // A bound on all frames together makes room for the message.
        if (request.parameter_bytes_limit != std::numeric_limits<std::size_t>::max())
            request.parameter_bytes_limit += kMaxFeedMessageBytes;
    }
}
// A transaction publishes at most one message, at its COMMIT; checked
// before the statement stages its write.
void RequireTxnMessageRoom(const SessionTransaction& txn, const std::optional<FeedMessage>& message) {
    if (message && txn.message) throw std::invalid_argument("a transaction publishes at most one message");
}

[[nodiscard]] const std::string* TagParameter(cql::Parameter tag,
    std::span<const std::optional<std::string>> parameters) {
    if (tag.index == 0U) return nullptr;
    const auto& value = parameters[tag.index - 1U];
    if (!value) throw std::invalid_argument("a write tag cannot be NULL");
    if (value->size() > kMaxWriteTagBytes)
        throw std::out_of_range("a write tag has at most " + std::to_string(kMaxWriteTagBytes) + " bytes");
    return &*value;
}

[[nodiscard]] const std::string* WriteTagFor(const SessionState& session, cql::Parameter tag,
    std::span<const std::optional<std::string>> parameters) {
    const auto* specified = TagParameter(tag, parameters);
    if (session.transaction != nullptr) {
        const auto& transaction_tag = session.transaction->tag;
        if (specified != nullptr && (!transaction_tag || *specified != *transaction_tag))
            throw std::invalid_argument("the write tag must agree with the transaction's tag");
        return transaction_tag ? &*transaction_tag : nullptr;
    }
    if (specified != nullptr) return specified;
    const auto& default_tag = session.hello_options.default_tag;
    return default_tag ? &*default_tag : nullptr;
}

void RequireWriteTag(const ChunkStore& store, const std::string* tag) {
    if (tag != nullptr) RequireFeature(store.features(), *FindFeature("write_tags"));
}

void AllowTagParameter(CommandEngine::PayloadRequest& request, cql::Parameter tag) {
    if (tag.index == 0U) return;
    request.parameter_limits.at(tag.index - 1U) = kMaxWriteTagBytes;
    if (request.parameter_bytes_limit != std::numeric_limits<std::size_t>::max())
        request.parameter_bytes_limit += kMaxWriteTagBytes;
}

void AllowIdParameter(CommandEngine::PayloadRequest& request, cql::Parameter id) {
    if (id.index == 0U) return;
    request.parameter_limits.at(id.index - 1U) = kMaxRequestIdBytes;
    if (request.parameter_bytes_limit != std::numeric_limits<std::size_t>::max())
        request.parameter_bytes_limit += kMaxRequestIdBytes;
}

// The ID of ID $n or SHOW COMMIT $1.
[[nodiscard]] const std::string& RequestIdParameter(cql::Parameter id,
    std::span<const std::optional<std::string>> parameters) {
    const auto& value = parameters[id.index - 1U];
    if (!value || value->empty()) throw std::invalid_argument("an ID cannot be NULL or empty");
    if (value->size() > kMaxRequestIdBytes)
        throw std::out_of_range("an ID has at most " + std::to_string(kMaxRequestIdBytes) + " bytes");
    return *value;
}

// What a write outside a transaction needs to admit its ID.
struct WriteWithId {
    const std::string* table = nullptr;
    cql::Parameter tag{};
    cql::Parameter id{};
    bool chunk = false;
    bool returning = false;
};

// Nothing for a write without an ID and for every other statement.
[[nodiscard]] std::optional<WriteWithId> WriteWithIdOf(const cql::Statement& statement) {
    if (const auto* set = std::get_if<cql::SetBlock>(&statement); set != nullptr && set->id.index != 0U)
        return WriteWithId{.table = &set->table, .tag = set->tag, .id = set->id, .returning = set->returning != nullptr};
    if (const auto* del = std::get_if<cql::DeleteBlock>(&statement); del != nullptr && del->id.index != 0U)
        return WriteWithId{.table = &del->table, .tag = del->tag, .id = del->id, .returning = del->returning != nullptr};
    if (const auto* set = std::get_if<cql::SetChunk>(&statement); set != nullptr && set->id.index != 0U)
        return WriteWithId{.table = &set->table, .tag = set->tag, .id = set->id, .chunk = true};
    return std::nullopt;
}

// The most bytes a parameter of `type` holds: uN and iN 8, little-endian;
// bool 1; f32 4; f64 8; bits(N) (N + 7) / 8, the lowest bit first; text and
// bytes their maximum.
[[nodiscard]] std::size_t ParameterBytes(const ColumnType& type) {
    switch (type.kind) {
        case ColumnKind::kUnsigned:
        case ColumnKind::kSigned:
        case ColumnKind::kFloat64:
            return 8;
        case ColumnKind::kBool:
            return 1;
        case ColumnKind::kFloat32:
            return 4;
        case ColumnKind::kBits:
            return (static_cast<std::size_t>(type.size) + 7U) / 8U;
        case ColumnKind::kText:
        case ColumnKind::kBytes:
            return type.size;
    }
    throw std::logic_error("unknown column kind");
}

// The most bytes the parameter frames of one statement take together. Each
// frame is already bounded by the column it fills, but a statement may name
// one column many times (SET BLOCK ... b=$1, b=$2, ...), which the store
// only refuses once every frame has been read; without a sum, a request line
// of a few kilobytes makes the server hold tens of gigabytes. The bound is
// what the values of one block can ever store -- a chunk's whole
// variable-length budget, which var_max_chunk_bytes never exceeds, plus the
// fixed-width columns a table may have -- so a statement that could succeed
// is never refused.
constexpr std::size_t kMaxStatementParameterBytes =
    kVarMaxChunkBytesLimit + static_cast<std::size_t>(kMaxColumnsPerTable) * 8U;

[[nodiscard]] std::uint64_t LoadLittleEndian(std::string_view bytes) {
    std::uint64_t value = 0;
    for (std::size_t i = 0; i < bytes.size(); ++i) {
        value |= static_cast<std::uint64_t>(static_cast<std::uint8_t>(bytes[i])) << (8U * i);
    }
    return value;
}

[[nodiscard]] std::string Describe(const Column& column) {
    // An expression's parameter has no column of its own.
    if (column.name.empty()) return "a " + ColumnTypeName(column.type) + " value";
    return "column " + column.name + " (" + ColumnTypeName(column.type) + ")";
}

// The value parameter $`index` sent for `column`.
[[nodiscard]] ColumnValue ParameterValue(
    const Column& column,
    std::size_t index,
    const std::optional<std::string>& frame) {
    if (!frame.has_value()) {
        return std::monostate{};
    }
    const std::string& bytes = *frame;
    const auto require_size = [&](std::size_t size) {
        if (bytes.size() != size) {
            throw std::invalid_argument(
                "$" + std::to_string(index) + " for " + Describe(column) + " must be " + std::to_string(size) +
                " bytes, got " + std::to_string(bytes.size()));
        }
    };
    switch (column.type.kind) {
        case ColumnKind::kUnsigned:
            require_size(8);
            return LoadLittleEndian(bytes);
        case ColumnKind::kSigned:
            require_size(8);
            return static_cast<std::int64_t>(LoadLittleEndian(bytes));
        case ColumnKind::kBool: {
            require_size(1);
            const auto byte = static_cast<std::uint8_t>(bytes[0]);
            if (byte > 1U) {
                throw std::invalid_argument("$" + std::to_string(index) + " for " + Describe(column) + " must be 0 or 1");
            }
            return byte == 1U;
        }
        case ColumnKind::kFloat32:
            require_size(4);
            return std::bit_cast<float>(static_cast<std::uint32_t>(LoadLittleEndian(bytes)));
        case ColumnKind::kFloat64:
            require_size(8);
            return std::bit_cast<double>(LoadLittleEndian(bytes));
        case ColumnKind::kBits: {
            require_size(ParameterBytes(column.type));
            const std::uint32_t tail = column.type.size % 8U;
            if (tail != 0U && (static_cast<std::uint8_t>(bytes.back()) >> tail) != 0U) {
                throw std::invalid_argument(
                    "$" + std::to_string(index) + " for " + Describe(column) + " has bits past its width");
            }
            return DecodeColumnValue(column, reinterpret_cast<const std::uint8_t*>(bytes.data()));
        }
        case ColumnKind::kText:
            return bytes;
        case ColumnKind::kBytes:
            return BytesValue{.bytes = std::vector<std::uint8_t>(bytes.begin(), bytes.end())};
    }
    throw std::logic_error("unknown column kind");
}

// A read's WHERE planned against `geometry`, with its parameters decoded as
// the types they take and NOW() the time the statement starts.
[[nodiscard]] BlockFilter WhereFilter(
    const Geometry& geometry,
    const expr::Expression& where,
    std::span<const std::optional<std::string>> parameters) {
    BlockFilter filter(geometry, where);
    std::vector<ColumnValue> values(parameters.size());
    for (const auto& parameter : filter.parameters()) {
        // Named as every expression parameter is (Describe).
        const Column column{.name = {}, .type = parameter.type, .nullable = true, .default_value = {}};
        values.at(parameter.index - 1U) = ParameterValue(column, parameter.index, parameters[parameter.index - 1U]);
    }
    const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    filter.Bind(std::move(values), static_cast<std::uint64_t>(std::max<std::int64_t>(now, 0)));
    return filter;
}

constexpr std::size_t kBlockLookupRows = 1024U;
constexpr std::size_t kBlockLookupCandidates = 4096U;
constexpr std::size_t kBlockLookupReadChunks = 64U;

std::string BlockLookupPlanError(std::string_view reason, const expr::Expression& condition) {
    if (reason == "index_candidate_limit")
        return Protocol::Error("INVALID_ARGUMENT", "indexed BLOCKS selection exceeds its candidate or seek limit; use ALLOW SCAN",
            {{"reason", reason}});
    if (reason == "index_unavailable")
        return Protocol::Error("INVALID_ARGUMENT", "the selected index is unavailable; use ALLOW SCAN from the first page",
            {{"reason", reason}});
    std::set<std::string> names;
    for (const auto& node : condition.nodes) {
        if (node.op == expr::Op::kColumn) names.insert(node.name);
        if (node.op == expr::Op::kChunkColumn) names.insert("chunk." + node.name);
    }
    std::string columns;
    for (const auto& name : names) {
        if (!columns.empty()) columns += ',';
        columns += name;
    }
    return Protocol::Error("INVALID_ARGUMENT", "WHERE needs a usable secondary index or ALLOW SCAN",
        {{"reason", "no_index"}, {"columns", columns}});
}

struct BlockIndexCandidate {
    IndexEntry position{};
    bool effective = false;
};

struct BlockIndexPage {
    struct SnapshotChunk {
        std::uint64_t revision = 0U;
        std::vector<std::uint32_t> blocks{};
    };
    TableSecondaryIndexes* owner = nullptr;
    std::uint64_t published = 0U;
    std::vector<BlockIndexCandidate> candidates{};
    bool more = false;
    std::map<ChunkCoord, SnapshotChunk> snapshot_chunks{};
    [[nodiscard]] bool available() const noexcept { return owner != nullptr; }
    [[nodiscard]] const std::vector<std::uint32_t>* SnapshotBlocks(const ChunkCoord& coord, std::uint64_t revision) const {
        const auto at = snapshot_chunks.find(coord);
        return at != snapshot_chunks.end() && at->second.revision == revision ? &at->second.blocks : nullptr;
    }
};

bool MissingIndexFile(const std::error_code& code) {
#ifdef _WIN32
    if (code.category() == std::system_category() &&
        (code.value() == ERROR_FILE_NOT_FOUND || code.value() == ERROR_PATH_NOT_FOUND || code.value() == ERROR_DIRECTORY))
        return true;
#endif
    return code == std::errc::no_such_file_or_directory || code == std::errc::not_a_directory ||
        code == std::errc::too_many_symbolic_link_levels;
}

// The layers that serve `plan`, or null while they cannot be trusted. The
// caller holds the owner's mutex.
const TableSecondaryIndexes::Index* ServingIndex(const TableSecondaryIndexes& owner, const BlockIndexPlan& plan,
    bool read_only) {
    const auto index = std::find_if(owner.indexes.begin(), owner.indexes.end(),
        [&](const auto& layer) { return layer.id == plan.index_id; });
    const auto& failed = read_only ? owner.read_only_failed : owner.recovery_required;
    if (index == owner.indexes.end() || index->layers->failed() || failed.load(std::memory_order_acquire))
        return nullptr;
    return &*index;
}

// What ReadBlockIndexPage finds before it visits the index.
bool IndexServes(TableSecondaryIndexes* owner, const BlockIndexPlan& plan, bool read_only) {
    if (owner == nullptr) return false;
    const std::lock_guard layers(owner->mutex);
    return ServingIndex(*owner, plan, read_only) != nullptr;
}

BlockIndexPage ReadBlockIndexPage(TableSecondaryIndexes* owner, const BlockIndexPlan& plan,
    const IndexEntry* after = nullptr, const IndexChunkWindow* window = nullptr,
    const std::function<bool(const IndexEntry&)>& in_page = {},
    const std::vector<ChunkCoord>* snapshot_coords = nullptr, bool read_only = false) {
    if (owner == nullptr) return {};
    const std::lock_guard layers(owner->mutex);
    const auto* index = ServingIndex(*owner, plan, read_only);
    if (index == nullptr) return {};
    auto& failed = read_only ? owner->read_only_failed : owner->recovery_required;

    BlockIndexPage page{.owner = owner, .published = owner->published};
    if (snapshot_coords && snapshot_coords->empty()) return page;
    const auto seek_limit = window ? kBlockLookupSeekPositions : kBlockLookupCandidates;
    std::size_t examined = 0U;
    try {
        for (const auto& range : plan.ranges) {
            if (!index->layers->VisitRange(range, after, seek_limit - examined,
                    [&](const IndexEntry& position, bool effective) {
                        ++examined;
                        if (in_page && !in_page(position)) return true;
                        if (page.candidates.size() == kBlockLookupCandidates) return false;
                        page.candidates.push_back({.position = position, .effective = effective});
                        return true;
                    }, window)) {
                page.more = true;
                break;
            }
        }
        if (snapshot_coords && !page.more) {
            index->layers->VisitCovers(*snapshot_coords, [&](const ChunkCoord& coord, std::uint64_t revision) {
                page.snapshot_chunks.try_emplace(coord, BlockIndexPage::SnapshotChunk{.revision = revision});
            });
            // An unlisted run can shadow a listed key the range walk still
            // includes. It can only add work to the authoritative recheck.
            for (const auto& candidate : page.candidates) {
                if (!candidate.effective) continue;
                const auto at = page.snapshot_chunks.find(candidate.position.coord);
                if (at != page.snapshot_chunks.end()) at->second.blocks.push_back(candidate.position.block);
            }
            for (auto& [coord, chunk] : page.snapshot_chunks) {
                (void)coord;
                std::sort(chunk.blocks.begin(), chunk.blocks.end());
            }
        }
    } catch (const std::system_error& error) {
        if (IndexFileResourceExhausted(error.code()))
            throw IndexLookupBusyError("index file resources are temporarily exhausted", "index_resource");
        if (!read_only && !MissingIndexFile(error.code())) throw;
        failed.store(true, std::memory_order_release);
        return {};
    } catch (const IndexRunReadError&) {
        failed.store(true, std::memory_order_release);
        return {};
    }
    return page;
}

// The copied positions describe one indexed publication. Do not keep the
// writer gate while rechecking them. A new publication anywhere in the
// table may have introduced a match, even outside the copied candidates.
void ValidateBlockIndexPage(const BlockIndexPage& page) {
    if (!page.available()) return;
    const std::lock_guard admission(page.owner->staging);
    if (page.owner->published != page.published || page.owner->recovery_required.load(std::memory_order_acquire))
        throw IndexLookupBusyError("the index changed during the lookup; retry the page", "index_changed");
}

// Storage can discover a racing publication before the page's final check.
// Recheck the cut on failure and preserve errors from a stable observation.
template <typename Read, typename Validate>
decltype(auto) ReadIndexedSnapshot(Read&& read, Validate&& validate) {
    try {
        return read();
    } catch (const StatementStoppedError&) {
        throw;
    } catch (const ReplyAdmissionError&) {
        throw;
    } catch (const std::runtime_error&) {
        CheckStatementCancellation();
        validate();
        throw;
    }
}

struct BlockLookupCursor {
    std::uint32_t index_id = 0U;
    std::uint32_t column_id = 0U;
    std::uint32_t prefix = 0U;
    IndexEntry position{};
};

constexpr std::size_t kLookupCursorFixedBytes = StoreId{}.size() + 8U + 4U + 4U + 3U * 8U + 4U;
// The high half of the slot field binds the ordering of prefix cursors.
constexpr unsigned kLookupCursorPrefixShift = 16U;

std::string EncodeLookupCursor(const ChunkStore& store, const BlockLookupCursor& cursor) {
    const auto& [x, y, z] = cursor.position.coord;
    std::vector<std::uint8_t> bytes(store.store_id().begin(), store.store_id().end());
    WriteLe64(bytes, store.geometry().layout().schema().version);
    WriteLe32(bytes, cursor.index_id | (cursor.prefix << kLookupCursorPrefixShift));
    WriteLe32(bytes, cursor.column_id);
    WriteLe64(bytes, static_cast<std::uint64_t>(x));
    WriteLe64(bytes, static_cast<std::uint64_t>(y));
    WriteLe64(bytes, static_cast<std::uint64_t>(z));
    WriteLe32(bytes, cursor.position.block);
    bytes.insert(bytes.end(), cursor.position.key.begin(), cursor.position.key.end());
    return crypto::Base64Encode(bytes);
}

BlockLookupCursor DecodeLookupCursor(const ChunkStore& store, std::string_view text) {
    const auto invalid = [] { return std::invalid_argument("invalid GET BLOCKS lookup cursor"); };
    if (text.size() > (kLookupCursorFixedBytes + kMaxEncodedIndexKeyBytes + 2U) / 3U * 4U) throw invalid();
    const auto bytes = crypto::Base64Decode(text);
    if (!bytes || bytes->size() < kLookupCursorFixedBytes ||
        !std::equal(store.store_id().begin(), store.store_id().end(), bytes->begin()) ||
        ReadLe64(*bytes, 16U) != store.geometry().layout().schema().version)
        throw invalid();
    const auto slot = ReadLe32(*bytes, 24U);
    BlockLookupCursor cursor{.index_id = slot & ((1U << kLookupCursorPrefixShift) - 1U),
        .column_id = ReadLe32(*bytes, 28U), .prefix = slot >> kLookupCursorPrefixShift};
    cursor.position.coord = {std::bit_cast<std::int64_t>(ReadLe64(*bytes, 32U)),
        std::bit_cast<std::int64_t>(ReadLe64(*bytes, 40U)), std::bit_cast<std::int64_t>(ReadLe64(*bytes, 48U))};
    cursor.position.block = ReadLe32(*bytes, 56U);
    cursor.position.key.assign(bytes->begin() + kLookupCursorFixedBytes, bytes->end());
    if (cursor.index_id > kMaxTableIndexes || cursor.prefix > kMaxIndexKeyBytes ||
        (cursor.index_id == 0U && (cursor.column_id != 0U || cursor.prefix != 0U || !cursor.position.key.empty())) ||
        cursor.position.block >= store.geometry().layout().block_count() ||
        (store.geometry().dims() == 2U && cursor.position.coord.z != 0))
        throw invalid();
    return cursor;
}

// The value a literal of the statement gives `column`. Whether it is in
// the column's range is checked where the store encodes it.
[[nodiscard]] ColumnValue LiteralValue(const Column& column, const cql::Literal& literal) {
    const ColumnKind kind = column.type.kind;
    const auto mismatch = [&column](std::string_view what) {
        return std::invalid_argument(Describe(column) + " does not take " + std::string(what));
    };
    return std::visit(
        Overloaded{
            [](const cql::Null&) -> ColumnValue { return std::monostate{}; },
            [&](const cql::Integer& value) -> ColumnValue {
                switch (kind) {
                    case ColumnKind::kUnsigned:
                        if (value.negative) {
                            throw std::invalid_argument(Describe(column) + " does not hold a negative value");
                        }
                        return value.magnitude;
                    case ColumnKind::kSigned: {
                        const std::uint64_t limit =
                            static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()) + (value.negative ? 1U : 0U);
                        if (value.magnitude > limit) {
                            throw std::invalid_argument(Describe(column) + " does not hold this value");
                        }
                        return value.negative ? static_cast<std::int64_t>(0U - value.magnitude)
                                              : static_cast<std::int64_t>(value.magnitude);
                    }
                    case ColumnKind::kFloat32:
                    case ColumnKind::kFloat64: {
                        const double number = value.negative ? -static_cast<double>(value.magnitude)
                                                             : static_cast<double>(value.magnitude);
                        if (kind == ColumnKind::kFloat64) {
                            return number;
                        }
                        return static_cast<float>(number);
                    }
                    default:
                        throw mismatch("an integer");
                }
            },
            [&](double value) -> ColumnValue {
                if (kind == ColumnKind::kFloat64) {
                    return value;
                }
                if (kind == ColumnKind::kFloat32) {
                    if (std::isfinite(value) && std::abs(value) > static_cast<double>(std::numeric_limits<float>::max())) {
                        throw std::invalid_argument(Describe(column) + " does not hold this value");
                    }
                    return static_cast<float>(value);
                }
                throw mismatch("a number with a fraction");
            },
            [&](bool value) -> ColumnValue {
                if (kind != ColumnKind::kBool) {
                    throw mismatch("TRUE or FALSE");
                }
                return value;
            },
            [&](const cql::Text& value) -> ColumnValue {
                if (kind != ColumnKind::kText) {
                    throw mismatch("text");
                }
                return value.value;
            },
            [&](const cql::Bytes& value) -> ColumnValue {
                if (kind != ColumnKind::kBytes) {
                    throw mismatch("bytes");
                }
                return BytesValue{.bytes = value.value};
            },
            [&](const cql::Bits& value) -> ColumnValue {
                if (kind != ColumnKind::kBits) {
                    throw mismatch("bits");
                }
                return BitsValue{.digits = value.digits};
            },
            [](const cql::Parameter&) -> ColumnValue {
                throw std::logic_error("a parameter is not a literal");
            },
        },
        literal);
}

std::size_t ValueReplyBytes(const ColumnValue& value) {
    std::optional<std::size_t> bulk;
    if (const auto* text = std::get_if<std::string>(&value)) bulk = text->size();
    else if (const auto* bytes = std::get_if<BytesValue>(&value)) bulk = bytes->bytes.size();
    else if (const auto* bits = std::get_if<BitsValue>(&value)) bulk = (bits->digits.size() + 7U) / 8U;
    if (bulk) {
        if (*bulk > kMaxChunkRangeResponseBytes) return kMaxChunkRangeResponseBytes + 1U;
        return *bulk + std::to_string(*bulk).size() + 5U;
    }
    std::string scalar;
    Protocol::AppendValue(scalar, value);
    return scalar.size();
}

[[nodiscard]] std::size_t RequireColumn(const ChunkLayout& layout, std::string_view name) {
    const std::size_t index = layout.FindColumn(name);
    if (index == std::string_view::npos) {
        throw std::invalid_argument("the table has no column " + std::string(name));
    }
    return index;
}

void RequireDimensions(const Geometry& geometry, std::uint8_t dims) { chunkdb::RequireDimensions(geometry.dims(), dims); }

ChunkCoord BlockCoord(const Geometry& geometry, std::int64_t x, std::int64_t y, std::int64_t z) {
    return geometry.dims() == 3U ? geometry.BlockToChunk(x, y, z) : geometry.BlockToChunk(x, y);
}

[[nodiscard]] TxnBlockKey BlockKey(const Geometry& geometry, std::int64_t x, std::int64_t y, std::int64_t z) {
    const auto coord = BlockCoord(geometry, x, y, z);
    if (geometry.dims() == 3U) {
        const auto local = geometry.BlockToLocal(x, y, z);
        return {coord, geometry.LocalBlockIndex(local[0], local[1], local[2])};
    }
    const auto [local_x, local_y] = geometry.BlockToLocal(x, y);
    return {coord, geometry.LocalBlockIndex(local_x, local_y)};
}

void AppendChunkState(ReplyParts& reply, const Geometry& geometry, const ChunkState& state,
    std::span<const std::size_t> columns, bool private_state) {
    reply.AppendBulk(EncodeSectionedChunkState(geometry, state, kVarMaxChunkBytesLimit, columns, private_state));
}

// A large reply becomes a continuation when the caller writes one.
[[nodiscard]] std::string FinishReply(ReplyParts reply, std::unique_ptr<ReplyContinuation>* continuation) {
    if (continuation == nullptr) return std::move(reply).Join();
    *continuation = std::move(reply).Continuation();
    return std::string{};
}

using detail::AreaReplyPrefix;
using detail::AreaReplyPrefixBytes;
using detail::AreaReplySuffix;
using detail::AreaReplySuffixBytes;
using detail::RespUnsignedBytes;

// The cells `selector` requests, at most `bound`, which is positive.
[[nodiscard]] std::size_t AreaCellBound(const ChunkAreaSelector& selector, std::size_t bound) {
    const auto extent = [bound](std::int64_t first, std::int64_t last) {
        if (last < first) return bound;
        const auto delta = static_cast<std::uint64_t>(last) - static_cast<std::uint64_t>(first);
        return delta >= bound ? bound : static_cast<std::size_t>(delta + 1U);
    };
    // Each axis multiplies the count, which never exceeds the bound.
    const auto times = [bound](std::size_t count, std::size_t axis) {
        return axis > bound / count ? bound : count * axis;
    };
    auto count = bound;
    if (!selector.around) {
        count = times(extent(selector.first.x, selector.last.x), extent(selector.first.y, selector.last.y));
        if (selector.dims == 3U) count = times(count, extent(selector.first.z, selector.last.z));
    } else if (selector.within.given) {
        const auto bounds = detail::AreaCursor(selector).Bounds();
        // The bound is positive, also of an empty selection.
        if (!bounds) return 1U;
        const auto& [first, last] = *bounds;
        count = times(extent(first.x, last.x), extent(first.y, last.y));
        if (selector.dims == 3U) count = times(count, extent(first.z, last.z));
    } else if (selector.radius >= 0 && static_cast<std::uint64_t>(selector.radius) < bound / 2U) {
        const auto diameter = static_cast<std::size_t>(selector.radius) * 2U + 1U;
        count = times(diameter, diameter);
        if (selector.dims == 3U) count = times(count, diameter);
    }
    return count;
}

// Bound admitted wire storage independently of a lowered write quota; the
// locked mutation checks whether the resulting stored state may grow.
[[nodiscard]] std::size_t ChunkFormBytes(const Geometry& geometry, bool projected) {
    std::size_t metadata = 4U + 16U * geometry.chunk_schema().columns.size();
    for (const auto& column : geometry.chunk_schema().columns)
        if (IsFixedWidth(column.type.kind)) metadata += (FixedWidthBits(column.type) + 7U) / 8U;
    return 36U + 6U * 12U + 4U + 24U * geometry.layout().schema().columns.size() +
        ChunkPresenceBitmapBytes(geometry) + geometry.ChunkPayloadBytes() + metadata +
        kVarMaxChunkBytesLimit * (projected ? 2U : 1U);
}

// The most one encoded chunk form of the table takes in a reply, with the
// variable byte bound only where a block or chunk column is variable.
[[nodiscard]] std::size_t ChunkReplyFormBytes(const Geometry& geometry) {
    const auto& chunk_columns = geometry.chunk_schema().columns;
    const bool variable = geometry.layout().has_var_columns() ||
        std::any_of(chunk_columns.begin(), chunk_columns.end(),
            [](const Column& column) { return !IsFixedWidth(column.type.kind); });
    return ChunkFormBytes(geometry, false) - (variable ? 0U : kVarMaxChunkBytesLimit);
}

std::size_t BlockLookupWorkingBytes(const Geometry& geometry) {
    const auto& schema = geometry.layout().schema();
    const auto& metadata = geometry.chunk_schema();
    // A cold read can hold the previous schema's payload during replay,
    // even if the active projection names a single column.
    const auto history = !schema.history.empty() || !metadata.history.empty();
    constexpr std::size_t max_payload = 64U * 1024U * 1024U;
    const auto fixed = (history ? max_payload : geometry.ChunkPayloadBytes()) + ChunkPresenceBitmapBytes(geometry);
    std::size_t variable = 0U;
    std::size_t metadata_fixed = 4U + 16U * metadata.columns.size();
    const auto add_vars = [&](const TableSchema& table, std::size_t blocks) {
        for (const auto& column : table.columns) {
            if (IsFixedWidth(column.type.kind)) continue;
            const auto per_value = static_cast<std::size_t>(column.type.size) + kVarEntryHeaderBytes;
            const auto remaining = kVarMaxChunkBytesLimit - variable;
            variable += blocks > remaining / per_value ? remaining : per_value * blocks;
        }
    };
    for (const auto& column : metadata.columns)
        if (IsFixedWidth(column.type.kind)) metadata_fixed += (FixedWidthBits(column.type) + 7U) / 8U;
    if (history) {
        variable = kVarMaxChunkBytesLimit;
        metadata_fixed = max_payload;
    } else {
        add_vars(schema, geometry.ChunkBlockCount());
        add_vars(metadata, 1U);
    }
    // Chunk copy, replay and schema conversion state, variable-value backing
    // and indexes, and decoded metadata used by WHERE. File buffers are
    // charged separately after their extents are validated.
    return 256U * 1024U + 6U * (fixed + metadata_fixed + variable);
}

std::size_t BlockLookupFilterBytes(const expr::Expression& where,
    std::span<const std::optional<std::string>> parameters) {
    // The parsed inputs are already retained by request admission. Charge
    // the owned copies and the working expression program here.
    std::size_t bytes = 1024U + where.nodes.size() * 512U;
    for (const auto& parameter : parameters)
        if (parameter) bytes = BlockBatchReplyCaptureBound(bytes, parameter->size());
    for (const auto& node : where.nodes) {
        const auto literal_bytes = std::visit([](const auto& literal) -> std::size_t {
            using T = std::decay_t<decltype(literal)>;
            if constexpr (std::is_same_v<T, cql::Text>) return literal.value.size();
            else if constexpr (std::is_same_v<T, cql::Bytes>) return literal.value.size();
            else if constexpr (std::is_same_v<T, cql::Bits>) return literal.digits.size();
            else return 0U;
        }, node.literal);
        bytes = BlockBatchReplyCaptureBound(bytes, literal_bytes);
    }
    return bytes;
}

std::size_t BlockLookupIndexCaptureBytes(bool rectangular, std::size_t key_bytes) {
    const auto examined = rectangular ? kBlockLookupSeekPositions : kBlockLookupCandidates;
    const auto width = std::max<std::size_t>(key_bytes, kMaxIndexKeyBytes);
    return SecondaryIndex::VisitCaptureBytes(examined, width) +
        kBlockLookupCandidates * (2U * sizeof(BlockIndexCandidate) + width + 128U);
}

std::size_t SnapshotIndexCaptureBytes(std::size_t coords) {
    return coords * (sizeof(ChunkCoord) + sizeof(BlockIndexPage::SnapshotChunk) + 128U);
}

class BlockLookupCapture {
  public:
    explicit BlockLookupCapture(const std::function<void(std::size_t)>* reserve) : reserve_(reserve) {}
    void Add(std::size_t bytes) {
        if (bytes > std::numeric_limits<std::size_t>::max() - fixed_)
            throw ReplyAdmissionError("lookup capture bound overflows");
        fixed_ += bytes;
        Admit();
    }
    void FileBuffer(std::size_t bytes) {
        if (bytes <= file_) return;
        file_ = bytes;
        Admit();
    }
    void Reply(std::size_t capacity) {
        capacity_ = capacity;
        Admit();
    }
  private:
    void Admit() const {
        if (!reserve_) return;
        if (file_ > std::numeric_limits<std::size_t>::max() - fixed_)
            throw ReplyAdmissionError("lookup capture bound overflows");
        (*reserve_)(BlockBatchReplyCaptureBound(fixed_ + file_, capacity_));
    }
    const std::function<void(std::size_t)>* reserve_;
    std::size_t fixed_ = 0U;
    std::size_t file_ = 0U;
    std::size_t capacity_ = 0U;
};

// Retained state of `count` chunk forms, each with `framing` bytes, within
// the response byte limit `budget`.
[[nodiscard]] std::size_t ChunkReplyStateBytes(const Geometry& geometry, std::size_t count, std::size_t framing,
    std::size_t budget = kMaxChunkRangeResponseBytes) {
    const auto chunk_bytes = std::min<std::size_t>(budget, framing + ChunkReplyFormBytes(geometry));
    return count > budget / chunk_bytes ? budget : count * chunk_bytes;
}

// Schema indexes of `names`, or empty for every column.
[[nodiscard]] std::vector<std::size_t> ColumnsOf(const ChunkLayout& layout, const std::vector<std::string>& names);

// The statement without the line's CR LF or LF.
[[nodiscard]] std::string_view StatementOf(std::string_view line) noexcept {
    while (!line.empty() && (line.back() == '\n' || line.back() == '\r')) {
        line.remove_suffix(1);
    }
    return line;
}

std::vector<std::size_t> ColumnsOf(const ChunkLayout& layout, const std::vector<std::string>& names) {
    std::vector<std::size_t> columns;
    columns.reserve(names.size());
    for (const auto& name : names) {
        columns.push_back(RequireColumn(layout, name));
    }
    return columns;
}

// The name of a table under `key`. A part of a sharded table has the name of its
// table and a second key, `range`.
void AppendTableName(std::string& reply, std::string_view key, const std::string& name) {
    const auto part = ParsePartName(name);
    Protocol::AppendBulk(reply, key);
    Protocol::AppendBulk(reply, part ? part->first : name);
    if (!part) return;
    Protocol::AppendBulk(reply, "range");
    Protocol::AppendInteger(reply, part->second);
}

// RANGE names a range of a sharded table, and `part` is what the statement got.
void RequireRangeOf(const TablePart* part, const std::optional<RangeId>& range, const std::string& table) {
    if (range && part == nullptr)
        throw TableArgumentError("not_sharded", "table '" + table + "' is not sharded, so it has no range; leave out RANGE");
}

template<class Statement>
FeedSlotFilters SlotFilters(const std::shared_ptr<Table>& table, const Statement& statement) {
    for (const auto& area : statement.areas) RequireDimensions(table->geometry(), area.dims);
    FeedSlotFilters filters{.areas = statement.areas, .no_before = statement.no_before, .chunks = statement.chunks,
                            .channels = statement.channels};
    SortFeedAreas(filters.areas);
    if (statement.columns) filters.column_ids = table->ResolveFeedColumns(*statement.columns);
    return filters;
}

// OWNER, else the user running CREATE SLOT; none without authentication.
std::optional<std::string> SlotOwner(const cql::CreateSlot& create, bool require_auth, const std::string& user) {
    if (create.owner) return create.owner;
    return require_auth ? std::optional<std::string>(user) : std::nullopt;
}

// Gives `column`, of a valid type, the DEFAULT `literal`; NULL leaves a NULL
// column without one.
void SetDefault(Column& column, const cql::Literal& literal) {
    const ColumnValue value = LiteralValue(column, literal);
    column.default_commit_time = false;
    if (std::holds_alternative<std::monostate>(value)) {
        // A NULL column without a DEFAULT takes NULL.
        if (!column.nullable) {
            throw std::invalid_argument(Describe(column) + " cannot be NULL, so its DEFAULT cannot be NULL");
        }
        column.has_default = false;
        column.default_value.clear();
        return;
    }
    column.has_default = true;
    column.default_value =
        IsFixedWidth(column.type.kind) ? EncodeColumnValue(column, value) : EncodeVarValue(column, value);
}

// Gives `column` DEFAULT COMMIT_TIME: a zero default the commit time
// replaces (ValidateTableSchema checks that it is u64).
void SetCommitTimeDefault(Column& column) {
    column.has_default = true;
    column.default_value.assign(8U, 0U);
    column.default_commit_time = true;
}

// A column of CREATE TABLE or ADD COLUMN; `id` is replaced by AddColumn.
[[nodiscard]] Column ColumnFrom(const cql::ColumnDefinition& definition, std::uint32_t id) {
    Column column;
    column.id = id;
    column.name = definition.name;
    column.type = definition.type;
    column.nullable = definition.nullable;
    column.required = definition.required;
    if (definition.default_commit_time) {
        SetCommitTimeDefault(column);
        return column;
    }
    if (!definition.default_value.has_value()) {
        return column;
    }
    // Before the default is read and encoded for the type.
    ValidateColumnType(column);
    SetDefault(column, *definition.default_value);
    return column;
}

// The check `definition` makes in `schema`; an unnamed one takes a name
// from `column` (a column's own CHECK) or from the first column it reads.
[[nodiscard]] CheckConstraint CheckFrom(
    const cql::CheckDefinition& definition, const TableSchema& schema, std::string_view column = {}) {
    CheckConstraint check{.name = definition.name.value_or(std::string{}), .expression = definition.expression};
    if (!definition.name.has_value()) check.name = NewCheckName(schema, definition.expression, column);
    else if (HasCheck(schema, check.name)) throw std::invalid_argument("the table already has a CHECK named " + check.name);
    return check;
}

// The NULL, REQUIRED and DEFAULT column `attribute.column` of `schema` takes
// after ALTER COLUMN (chunkdb::ChangeColumnAttributes checks the result).
[[nodiscard]] Column AttributesFrom(const TableSchema& schema, const cql::AlterColumnAttribute& attribute) {
    using Change = cql::AlterColumnAttribute::Change;
    const auto at = std::find_if(schema.columns.begin(), schema.columns.end(),
        [&](const Column& column) { return column.name == attribute.column; });
    if (at == schema.columns.end()) throw std::invalid_argument("the table has no column " + attribute.column);
    Column column = *at;
    switch (attribute.change) {
        case Change::kSetDefault:
            if (attribute.value) SetDefault(column, *attribute.value);
            else SetCommitTimeDefault(column);
            break;
        case Change::kDropDefault:
            if (!column.has_default) throw std::invalid_argument(Describe(column) + " has no DEFAULT");
            column.has_default = false;
            column.default_value.clear();
            column.default_commit_time = false;
            break;
        case Change::kSetNull: column.nullable = true; break;
        case Change::kDropNull: column.nullable = false; break;
        case Change::kSetRequired: column.required = true; break;
        case Change::kDropRequired: column.required = false; break;
    }
    return column;
}

// WITH and SET options, by the names TABLEINFO prints; each at most once.
[[nodiscard]] TableOptionsUpdate OptionsFrom(const std::vector<cql::Option>& options) {
    TableOptionsUpdate update;
    std::vector<std::string_view> seen;
    for (const auto& option : options) {
        if (std::find(seen.begin(), seen.end(), option.name) != seen.end()) {
            throw std::invalid_argument("option " + option.name + " is given twice");
        }
        seen.push_back(option.name);
        std::string text;
        if (const auto* integer = std::get_if<cql::Integer>(&option.value); integer != nullptr && !integer->negative) {
            text = std::to_string(integer->magnitude);
        } else if (const auto* word = std::get_if<cql::Text>(&option.value); word != nullptr) {
            text = word->value;
        } else if (std::holds_alternative<cql::Null>(option.value) && option.name == "expire_column") {
            // NULL: no expiry.
        } else {
            throw std::invalid_argument("option " + option.name + " takes a number or a quoted value");
        }
        ApplyTableOption(&update, option.name, text);
    }
    return update;
}

// A sharded table as its definition says, for DescribeReply with this record.
[[nodiscard]] TableInfo SharedInfo(const TableCatalog& catalog, const std::string& name, const TableRecord& record) {
    const auto& manifest = record.definition.manifest();
    TableInfo info;
    info.name = name;
    info.store_id = record.id;
    info.geometry = manifest.geometry;
    info.schema = manifest.schema;
    info.options = DecodeTableOptions(manifest.options);
    info.feed_buffer_bytes = info.options.feed_buffer_bytes.value_or(catalog.feed_buffer_bytes());
    info.slot_max_bytes = info.options.slot_max_bytes.value_or(catalog.slot_max_bytes());
    info.chunk_schema = manifest.chunk_schema.value();
    info.indexes = manifest.indexes;
    return info;
}

// The value a column's encoded DEFAULT holds.
// DESCRIBE: a map of the table's name, schema version, columns, chunk and
// large-chunk sizes, options, epoch and completed revision, and why it is
// fenced when it is. A fenced table has no `store` and a null revision. A
// catalog record (`revision` false) has no revision: it describes the table,
// not its data. `info` can be of a part of a sharded table. With `whole` it is the
// table itself (SharedInfo), which has no epoch and no revision of its own.
[[nodiscard]] std::string DescribeReply(
    const TableInfo& info, const ChunkStore* store, const std::string* fenced, bool revision = true,
    const TxnSnapshot* snapshot = nullptr, const TableRecord* whole = nullptr) {
    std::string reply;
    const auto key = [&reply](std::string_view name) { Protocol::AppendBulk(reply, name); };
    const auto sides = [&reply, &info](std::uint64_t first, std::uint64_t second, std::uint64_t third) {
        Protocol::AppendArrayHeader(reply, info.geometry.dims);
        Protocol::AppendInteger(reply, first);
        Protocol::AppendInteger(reply, second);
        if (info.geometry.dims == 3U) Protocol::AppendInteger(reply, third);
    };
    const auto& checks = info.schema.checks;
    const bool history = !revision && info.schema.version > 1U;
    Protocol::AppendMapHeader(reply, (revision ? 10U : 9U) + (fenced != nullptr ? 1U : 0U) +
        (whole != nullptr ? 4U : info.part ? 2U : 0U) +
        (checks.empty() ? 0U : 1U) + (info.indexes.empty() && !info.building_index ? 0U : 1U) + (history ? 2U : 0U));
    key("table");
    Protocol::AppendBulk(reply, info.part ? ParsePartName(info.name).value().first : info.name);
    if (whole != nullptr) {
        key("map");
        Protocol::AppendBulk(reply, whole->map);
        key("id");
        Protocol::AppendBulk(reply, StoreIdHex(whole->id));
        key("definition");
        Protocol::AppendInteger(reply, whole->version);
        key("definition_key");
        Protocol::AppendBulk(reply, StoreIdHex(DefinitionKey(*whole)));
    } else if (info.part) {
        key("map");
        Protocol::AppendBulk(reply, info.part->map);
        key("range");
        Protocol::AppendInteger(reply, info.part->range);
    }
    key("version");
    Protocol::AppendInteger(reply, info.schema.version);
    key("columns");
    Protocol::AppendColumns(reply, info.schema.columns);
    key("chunk");
    sides(info.geometry.chunk_width_blocks, info.geometry.chunk_height_blocks, info.geometry.chunk_depth_blocks);
    key("large");
    sides(info.geometry.large_chunk_width_chunks, info.geometry.large_chunk_height_chunks,
        info.geometry.large_chunk_depth_chunks);
    key("options");
    const bool follower = store != nullptr ? store->follower() : info.follower;
    const auto expire_column = std::find_if(info.schema.columns.begin(), info.schema.columns.end(),
        [&](const Column& column) { return column.id == info.options.expire_column; });
    const bool expires = info.options.expire_column != 0U && expire_column != info.schema.columns.end();
    Protocol::AppendMapHeader(reply, 8U + (follower ? 1U : 0U) + (expires ? 1U : 0U) +
        (info.options.max_disk_bytes ? 1U : 0U));
    key("durability_mode");
    Protocol::AppendBulk(reply, DurabilityModeName(info.options.durability_mode));
    key("checkpoint_updates");
    Protocol::AppendInteger(reply, static_cast<std::uint64_t>(info.options.checkpoint_update_interval));
    key("checkpoint_wal_bytes");
    Protocol::AppendInteger(reply, static_cast<std::uint64_t>(info.options.checkpoint_wal_bytes));
    key("wal_group_commit_updates");
    Protocol::AppendInteger(reply, static_cast<std::uint64_t>(info.options.wal_group_commit_updates));
    key("checkpoint_compression");
    Protocol::AppendBulk(reply, CheckpointCompressionName(info.options.checkpoint_compression));
    key("var_max_chunk_bytes");
    Protocol::AppendInteger(reply, static_cast<std::uint64_t>(info.options.var_max_chunk_bytes));
    key("feed_buffer_bytes");
    Protocol::AppendInteger(reply, static_cast<std::uint64_t>(info.feed_buffer_bytes));
    key("slot_max_bytes");
    Protocol::AppendInteger(reply, static_cast<std::uint64_t>(info.slot_max_bytes));
    if (follower) {
        key("follower");
        Protocol::AppendBoolean(reply, true);
    }
    if (expires) {
        key("expire_column");
        Protocol::AppendBulk(reply, expire_column->name);
    }
    if (info.options.max_disk_bytes) {
        key("max_disk_bytes");
        Protocol::AppendInteger(reply, static_cast<std::uint64_t>(*info.options.max_disk_bytes));
    }
    key("epoch");
    if (whole != nullptr) Protocol::AppendNull(reply);
    else Protocol::AppendBulk(reply, StoreIdHex(store != nullptr ? store->store_id() : info.store_id));
    if (revision) {
        key("revision");
        const auto completed = snapshot != nullptr ? std::optional(snapshot->version())
            : store != nullptr ? store->CompletedRevision() : std::nullopt;
        if (completed)
            Protocol::AppendInteger(reply, *completed);
        else Protocol::AppendNull(reply);
    }
    key("dims");
    Protocol::AppendInteger(reply, static_cast<std::uint64_t>(info.geometry.dims));
    key("chunk_columns");
    Protocol::AppendColumns(reply, info.chunk_schema.columns);
    if (!checks.empty()) {
        key("checks");
        Protocol::AppendArrayHeader(reply, checks.size());
        for (const auto& check : checks) {
            Protocol::AppendMapHeader(reply, 2);
            key("name");
            Protocol::AppendBulk(reply, check.name);
            key("expression");
            Protocol::AppendBulk(reply, check.expression);
        }
    }
    if (!info.indexes.empty() || info.building_index) {
        key("indexes");
        Protocol::AppendArrayHeader(reply, info.indexes.size() + (info.building_index ? 1U : 0U));
        const auto append = [&](const TableIndexDefinition& index, bool building) {
            const auto column = std::find_if(info.schema.columns.begin(), info.schema.columns.end(),
                [&](const Column& candidate) { return candidate.id == index.column_id; });
            Protocol::AppendMapHeader(reply, building ? 6U : 4U);
            key("name");
            Protocol::AppendBulk(reply, index.name);
            key("column");
            Protocol::AppendBulk(reply, column->name);
            key("prefix");
            if (index.prefix == 0U) Protocol::AppendNull(reply);
            else Protocol::AppendInteger(reply, static_cast<std::uint64_t>(index.prefix));
            key("state");
            Protocol::AppendBulk(reply, building ? "building" : "ready");
            if (building) {
                key("chunks_done");
                Protocol::AppendInteger(reply, info.index_chunks_done);
                key("chunks_total");
                Protocol::AppendInteger(reply, std::max(info.index_chunks_done, info.index_chunks_total));
            }
        };
        for (const auto& index : info.indexes) append(index, false);
        if (info.building_index) append(*info.building_index, true);
    }
    if (history) {
        const auto append = [&](std::string_view field, const std::vector<std::uint8_t>& bytes) {
            key(field);
            Protocol::AppendBulk(reply, {reinterpret_cast<const char*>(bytes.data()), bytes.size()});
        };
        // A pending narrowing or CHECK is not an upstream schema version.
        append("block_schema", EncodeTableSchema(info.schema.pending ? WithoutPendingNarrowing(info.schema) : info.schema));
        append("chunk_schema", EncodeChunkSchema(info.chunk_schema));
    }
    if (fenced != nullptr) {
        key("fenced");
        Protocol::AppendBulk(reply, *fenced);
    }
    return reply;
}

[[nodiscard]] const char* RightName(Right right) noexcept {
    switch (right) {
        case Right::kRead:
            return "READ";
        case Right::kWrite:
            return "WRITE";
        case Right::kAdmin:
            return "ADMIN";
    }
    return "?";
}

// A user as SHOW USERS and catalog user records show it: name, flags, the
// number of verifiers, grants and server rights; never a verifier.
void AppendUserMap(std::string& reply, const std::string& name, const User& user) {
    Protocol::AppendMapHeader(reply, 6);
    Protocol::AppendBulk(reply, "name");
    Protocol::AppendBulk(reply, name);
    Protocol::AppendBulk(reply, "manages_users");
    Protocol::AppendBoolean(reply, user.manages_users);
    Protocol::AppendBulk(reply, "requires_channel_binding");
    Protocol::AppendBoolean(reply, user.requires_channel_binding);
    Protocol::AppendBulk(reply, "verifiers");
    Protocol::AppendInteger(reply, std::uint64_t{user.added_verifier ? 2U : 1U});
    // Prefix grants as written: `p*`, in name order with the others.
    std::map<std::string, Right> grants = user.grants;
    for (const auto& [prefix, right] : user.prefix_grants) grants.emplace(prefix + "*", right);
    Protocol::AppendBulk(reply, "grants");
    Protocol::AppendMapHeader(reply, grants.size());
    for (const auto& [table, right] : grants) {
        Protocol::AppendBulk(reply, table);
        Protocol::AppendBulk(reply, RightName(right));
    }
    constexpr std::array<std::pair<ServerRight, const char*>, 3> kServerRightNames{{
        {ServerRight::kMonitor, "MONITOR"}, {ServerRight::kBackup, "BACKUP"},
        {ServerRight::kReplication, "REPLICATION"}}};
    std::size_t held = 0U;
    for (const auto& [right, _] : kServerRightNames) held += chunkdb::HasServerRight(user, right) ? 1U : 0U;
    Protocol::AppendBulk(reply, "server_rights");
    Protocol::AppendArrayHeader(reply, held);
    for (const auto& [right, label] : kServerRightNames)
        if (chunkdb::HasServerRight(user, right)) Protocol::AppendBulk(reply, label);
}

// The `filters` key and map of SHOW SLOTS and catalog slot records.
void AppendSlotFilters(std::string& reply, const FeedSlot& slot) {
    const auto append_area = [&](const FeedArea& area) {
        Protocol::AppendArrayHeader(reply, static_cast<std::size_t>(area.dims) * 2U);
        Protocol::AppendInteger(reply, area.first.x);
        Protocol::AppendInteger(reply, area.first.y);
        if (area.dims == 3U) Protocol::AppendInteger(reply, area.first.z);
        Protocol::AppendInteger(reply, area.last.x);
        Protocol::AppendInteger(reply, area.last.y);
        if (area.dims == 3U) Protocol::AppendInteger(reply, area.last.z);
    };
    const auto& areas = slot.filters.areas;
    Protocol::AppendBulk(reply, "filters"); Protocol::AppendMapHeader(reply, 7U);
    // `area` is the only area, null for none or several; `areas` lists them all, null for none.
    Protocol::AppendBulk(reply, "area");
    if (areas.size() == 1U) append_area(areas.front());
    else Protocol::AppendNull(reply);
    Protocol::AppendBulk(reply, "areas");
    if (!areas.empty()) {
        Protocol::AppendArrayHeader(reply, areas.size());
        for (const auto& area : areas) append_area(area);
    } else Protocol::AppendNull(reply);
    Protocol::AppendBulk(reply, "column_ids");
    if (slot.filters.column_ids) {
        Protocol::AppendArrayHeader(reply, slot.filters.column_ids->size());
        for (const auto id : *slot.filters.column_ids) Protocol::AppendInteger(reply, static_cast<std::uint64_t>(id));
    } else Protocol::AppendNull(reply);
    Protocol::AppendBulk(reply, "columns");
    if (slot.filters.column_ids) {
        Protocol::AppendArrayHeader(reply, slot.column_names.size());
        for (const auto& name : slot.column_names) {
            if (name) Protocol::AppendBulk(reply, *name); else Protocol::AppendNull(reply);
        }
    } else Protocol::AppendNull(reply);
    Protocol::AppendBulk(reply, "no_before"); reply += slot.filters.no_before ? "#t\r\n" : "#f\r\n";
    Protocol::AppendBulk(reply, "chunks"); reply += slot.filters.chunks ? "#t\r\n" : "#f\r\n";
    Protocol::AppendBulk(reply, "channels");
    if (!slot.filters.channels.empty()) {
        Protocol::AppendArrayHeader(reply, slot.filters.channels.size());
        for (const auto& channel : slot.filters.channels) Protocol::AppendBulk(reply, channel);
    } else Protocol::AppendNull(reply);
}

// A catalog slot record: its filters and owner; the owner only with `owner`.
[[nodiscard]] std::string SlotRecord(const FeedSlot& slot, bool owner) {
    std::string record;
    Protocol::AppendMapHeader(record, 2U);
    AppendSlotFilters(record, slot);
    Protocol::AppendBulk(record, "owner");
    if (owner && slot.owner) Protocol::AppendBulk(record, *slot.owner);
    else Protocol::AppendNull(record);
    return record;
}

// What a statement can change in the catalog feed's records; std::nullopt for
// a statement that changes none. Every statement in scope refreshes the users
// as well, since table statements move and remove grants.
[[nodiscard]] std::optional<CatalogScope> CatalogScopeOf(const cql::Statement& statement) {
    const auto tables = [](std::vector<std::string> names) { return CatalogScope{.tables = std::move(names), .all_tables = false}; };
    return std::visit(Overloaded{
        [&](const cql::Apply& apply) -> std::optional<CatalogScope> {
            if (apply.kind == cql::Apply::Kind::kCatalog) return CatalogScope{.tables = {}, .all_tables = true};
            return std::nullopt;
        },
        [&](const cql::CreateTable& create) -> std::optional<CatalogScope> { return tables({create.table}); },
        [&](const cql::AlterTable& alter) -> std::optional<CatalogScope> {
            auto scope = tables({alter.table});
            if (const auto* rename = std::get_if<cql::RenameTable>(&alter.change)) scope.tables.push_back(rename->new_name);
            return scope;
        },
        [&](const cql::CreateIndex& create) -> std::optional<CatalogScope> { return tables({create.table}); },
        [&](const cql::DropIndex& drop) -> std::optional<CatalogScope> { return tables({drop.table}); },
        [&](const cql::DropTable& drop) -> std::optional<CatalogScope> { return tables({drop.table}); },
        [&](const cql::RecoverTable& recover) -> std::optional<CatalogScope> { return tables({recover.table}); },
        [&](const cql::RestoreTable& restore) -> std::optional<CatalogScope> { return tables({restore.name}); },
        [&](const cql::PromoteTable& promote) -> std::optional<CatalogScope> { return tables({promote.table}); },
        [&](const cql::SwapTables& swap) -> std::optional<CatalogScope> { return tables({swap.first, swap.second}); },
        [&](const cql::CreateSlot& create) -> std::optional<CatalogScope> { return tables({create.table}); },
        [&](const cql::DropSlot& drop) -> std::optional<CatalogScope> { return tables({drop.table}); },
        // An attach can record the slot's first owner.
        [&](const cql::Watch& watch) -> std::optional<CatalogScope> {
            if (!watch.slot) return std::nullopt;
            return tables({watch.table});
        },
        [&](const cql::Migrate&) -> std::optional<CatalogScope> { return CatalogScope{.tables = {}, .all_tables = true}; },
        [&](const cql::CreateUser&) -> std::optional<CatalogScope> { return CatalogScope{}; },
        [&](const cql::AlterUser&) -> std::optional<CatalogScope> { return CatalogScope{}; },
        [&](const cql::DropUser&) -> std::optional<CatalogScope> { return CatalogScope{}; },
        [&](const cql::GrantRight&) -> std::optional<CatalogScope> { return CatalogScope{}; },
        [&](const auto&) -> std::optional<CatalogScope> { return std::nullopt; },
    }, statement);
}

// The most bytes of a verifier, sent as a parameter or a text literal.
constexpr std::size_t kMaxVerifierBytes = 512;

// The verifier of CREATE USER or ALTER USER: a parameter frame or a text
// literal, in the SCRAM-SHA-256$... form.
[[nodiscard]] scram::Verifier VerifierFrom(
    const cql::Literal& value,
    std::span<const std::optional<std::string>> parameters) {
    if (const auto* parameter = std::get_if<cql::Parameter>(&value); parameter != nullptr) {
        const auto& frame = parameters[parameter->index - 1U];
        if (!frame.has_value()) {
            throw std::invalid_argument("the verifier cannot be NULL");
        }
        return scram::ParseVerifier(*frame);
    }
    const auto& text = std::get<cql::Text>(value).value;
    if (text.size() > kMaxVerifierBytes) {
        throw std::invalid_argument("a verifier has at most " + std::to_string(kMaxVerifierBytes) + " bytes");
    }
    return scram::ParseVerifier(text);
}

[[nodiscard]] std::string VersionReply(const ChunkMutationResult& result) {
    if (!result.ok) {
        return Protocol::Error("VERSION_MISMATCH", "", {{"current", std::to_string(result.version)}});
    }
    std::string reply;
    Protocol::AppendInteger(reply, result.version);
    return reply;
}

std::string NullReply() {
    std::string reply;
    Protocol::AppendNull(reply);
    return reply;
}

// IF VERSION is refused inside a transaction.
void RequireNoVersionInTxn(const SessionState& session, const std::optional<std::uint64_t>& if_version) {
    if (session.transaction != nullptr && if_version.has_value()) {
        throw std::invalid_argument(
            "IF VERSION is not used inside a transaction");
    }
}

// The expressions of one point or selection write, planned against the
// table's columns as they are.
struct BlockWritePlan {
    std::optional<expr::ConditionPlan> condition;
    std::optional<expr::AssignmentsPlan> assignments;
    // The block columns they read (schema indexes, ascending).
    std::vector<std::size_t> block_slots;
    bool reads_now = false;
    bool reads_position = false;
    bool reads_chunk_columns = false;
    // Whether the statement depends on the chunk as it is: a condition, or
    // a value that reads a block or chunk column.
    bool reads_chunk = false;
};

[[nodiscard]] BlockWritePlan PlanBlockWrite(const expr::WriteExpressions& expressions, const Geometry& geometry) {
    const expr::ColumnSpans schema(geometry.layout().schema().columns, geometry.chunk_schema().columns);
    BlockWritePlan plan;
    if (expressions.condition) plan.condition = expr::PlanCondition(*expressions.condition, schema);
    if (!expressions.assignments.empty()) plan.assignments = expr::PlanAssignments(expressions.assignments, schema);
    const auto reads = [&plan](expr::Op op) {
        return (plan.condition && plan.condition->Reads(op)) || (plan.assignments && plan.assignments->Reads(op));
    };
    plan.reads_now = reads(expr::Op::kNow);
    plan.reads_position = reads(expr::Op::kPosX) || reads(expr::Op::kPosY) || reads(expr::Op::kPosZ);
    plan.reads_chunk_columns = reads(expr::Op::kChunkColumn);
    if (plan.condition) plan.block_slots = plan.condition->BlockSlots();
    if (plan.assignments) {
        const auto slots = plan.assignments->BlockSlots();
        plan.block_slots.insert(plan.block_slots.end(), slots.begin(), slots.end());
        std::sort(plan.block_slots.begin(), plan.block_slots.end());
        plan.block_slots.erase(std::unique(plan.block_slots.begin(), plan.block_slots.end()), plan.block_slots.end());
    }
    plan.reads_chunk = plan.condition || !plan.block_slots.empty() || plan.reads_chunk_columns;
    return plan;
}

// The columns RETURNING names, as schema indexes in its order; every
// column for *.
[[nodiscard]] std::vector<std::size_t> ReturnedColumns(const ChunkLayout& layout, const cql::Returning& returning) {
    std::vector<std::size_t> columns;
    if (returning.columns.empty()) {
        columns.resize(layout.schema().columns.size());
        for (std::size_t i = 0; i < columns.size(); ++i) columns[i] = i;
        return columns;
    }
    columns.reserve(returning.columns.size());
    for (const auto& name : returning.columns) columns.push_back(RequireColumn(layout, name));
    return columns;
}

// The reply of a single write with RETURNING before its rows:
// {applied, version, rows} (docs/protocol/returning.md).
[[nodiscard]] std::string ReturningPrefix(bool applied, bool has_version, std::uint64_t version) {
    std::string prefix;
    Protocol::AppendMapHeader(prefix, 3U);
    Protocol::AppendBulk(prefix, "applied");
    Protocol::AppendBoolean(prefix, applied);
    Protocol::AppendBulk(prefix, "version");
    if (has_version) Protocol::AppendInteger(prefix, version);
    else Protocol::AppendNull(prefix);
    Protocol::AppendBulk(prefix, "rows");
    return prefix;
}

// Calls `use` with each parameter the expressions take and its type.
template <class Use>
void ForEachExpressionParameter(const BlockWritePlan& plan, Use&& use) {
    if (plan.condition)
        for (const auto& parameter : plan.condition->parameters()) use(parameter);
    if (plan.assignments)
        for (const auto& parameter : plan.assignments->parameters()) use(parameter);
}

// The expressions' parameters, $n at index n - 1, each decoded as the type
// it takes.
[[nodiscard]] std::vector<ColumnValue> ExpressionParameters(
    const BlockWritePlan& plan, std::span<const std::optional<std::string>> frames) {
    std::vector<ColumnValue> values(frames.size());
    ForEachExpressionParameter(plan, [&](const expr::ParameterType& parameter) {
        Column column;
        column.type = parameter.type;
        values[parameter.index - 1U] = ParameterValue(column, parameter.index, frames[parameter.index - 1U]);
    });
    return values;
}

[[nodiscard]] bool SessionControl(const cql::Statement& statement) {
    return std::holds_alternative<cql::ShowConnections>(statement) ||
           std::holds_alternative<cql::Cancel>(statement) || std::holds_alternative<cql::KillConnection>(statement);
}

// A READ ONLY transaction runs no write and may scan. It keeps no read set.
[[nodiscard]] bool AllowedInTransaction(const cql::Statement& statement, bool read_only) {
    if (SessionControl(statement)) return true;
    if (std::holds_alternative<cql::SetBlock>(statement) || std::holds_alternative<cql::DeleteBlock>(statement) ||
        std::holds_alternative<cql::SetChunk>(statement) || std::holds_alternative<cql::SetChunks>(statement) ||
        std::holds_alternative<cql::WriteArea>(statement) || std::holds_alternative<cql::CopyArea>(statement))
        return !read_only;
    if (std::holds_alternative<cql::ScanChunks>(statement)) return read_only;
    return std::holds_alternative<cql::GetBlock>(statement) || std::holds_alternative<cql::GetBlockPoints>(statement) ||
           std::holds_alternative<cql::GetBlockValues>(statement) ||
           std::holds_alternative<cql::GetChunk>(statement) ||
           std::holds_alternative<cql::GetArea>(statement) || std::holds_alternative<cql::Aggregate>(statement) ||
           std::holds_alternative<cql::Describe>(statement) || std::holds_alternative<cql::Ping>(statement) ||
           std::holds_alternative<cql::Begin>(statement) ||
           std::holds_alternative<cql::Commit>(statement) || std::holds_alternative<cql::Rollback>(statement);
}

// What a server that opened its data directory read-only runs: reads and
// listings. Every other statement would change data, schema, users, rights or
// slots, or needs a writer (WATCH, BEGIN, FLUSH WAL, BACKUP).
[[nodiscard]] bool AvailableReadOnly(const cql::Statement& statement) {
    if (SessionControl(statement)) return true;
    return std::holds_alternative<cql::GetBlock>(statement) || std::holds_alternative<cql::GetBlockPoints>(statement) ||
           std::holds_alternative<cql::GetBlockValues>(statement) ||
           std::holds_alternative<cql::GetChunk>(statement) ||
           std::holds_alternative<cql::GetArea>(statement) || std::holds_alternative<cql::ScanChunks>(statement) ||
           std::holds_alternative<cql::Aggregate>(statement) ||
           std::holds_alternative<cql::ShowTableStats>(statement) ||
           std::holds_alternative<cql::ShowTables>(statement) || std::holds_alternative<cql::Describe>(statement) ||
           std::holds_alternative<cql::ShowUsers>(statement) || std::holds_alternative<cql::ShowSlots>(statement) ||
           std::holds_alternative<cql::ShowMigrations>(statement) || std::holds_alternative<cql::ShowMetrics>(statement) ||
           std::holds_alternative<cql::ShowStatus>(statement) ||
           std::holds_alternative<cql::ShowReplicationGroup>(statement) ||
           std::holds_alternative<cql::ShowCluster>(statement) || std::holds_alternative<cql::ShowRangeMap>(statement) ||
           std::holds_alternative<cql::ClusterProbe>(statement) ||
           std::holds_alternative<cql::AlterReplicationGroup>(statement) ||
           std::holds_alternative<cql::ReplicationRpc>(statement) ||
           std::holds_alternative<cql::ReplicationHello>(statement) ||
           std::holds_alternative<cql::ReplicationProbe>(statement) ||
           std::holds_alternative<cql::ReplicationJoin>(statement) ||
           std::holds_alternative<cql::ReplicationPrepare>(statement) ||
           std::holds_alternative<cql::ReplicationFetch>(statement) ||
           std::holds_alternative<cql::ShowAppliedCatalog>(statement) ||
           std::holds_alternative<cql::ReloadTls>(statement) || std::holds_alternative<cql::Ping>(statement) ||
           std::holds_alternative<cql::Commit>(statement) || std::holds_alternative<cql::Rollback>(statement) ||
           std::holds_alternative<cql::Unwatch>(statement) || std::holds_alternative<cql::Ack>(statement);
}

// What a connection between members of a replication group runs.
[[nodiscard]] bool PeerStatement(const cql::Statement& statement) {
    return std::holds_alternative<cql::Ping>(statement) || std::holds_alternative<cql::ReplicationHello>(statement) ||
           std::holds_alternative<cql::ReplicationProbe>(statement) || std::holds_alternative<cql::ReplicationJoin>(statement) ||
           std::holds_alternative<cql::ReplicationRpc>(statement) || std::holds_alternative<cql::ReplicationPrepare>(statement) ||
           std::holds_alternative<cql::ReplicationFetch>(statement);
}

// What the leader of another group runs.
[[nodiscard]] bool ClusterStatement(const cql::Statement& statement) {
    return std::holds_alternative<cql::Ping>(statement) || std::holds_alternative<cql::ClusterProbe>(statement);
}

// A connection between servers runs only its own statements.
[[nodiscard]] bool Reserved(const SessionState& session, const cql::Statement& statement) {
    return (CommandEngine::PeerConnection(session) && !PeerStatement(statement)) ||
           (CommandEngine::ClusterConnection(session) && !ClusterStatement(statement));
}

// What a server runs that has no replication group yet, and what a user can run on
// a joined member before its first copy. The catalog is empty, so nothing may read,
// change or back up that.
[[nodiscard]] bool WaitingStatement(const cql::Statement& statement) {
    return std::holds_alternative<cql::Ping>(statement) || std::holds_alternative<cql::ReplicationProbe>(statement) ||
           std::holds_alternative<cql::ShowReplicationGroup>(statement);
}

[[nodiscard]] std::string RefusedWhileWaiting() {
    return Protocol::Error("INVALID_ARGUMENT", "this server has no replication group yet; SHOW REPLICATION GROUP says "
        "what it waits for", {{"reason", "replication_fenced"}});
}

// The other members go on with their statements, which bring the copy.
[[nodiscard]] bool RefusedWhileJoining(const ReplicationGroup* group, const SessionState& session,
    const cql::Statement& statement) {
    return group != nullptr && group->joining.load(std::memory_order_relaxed) &&
           !CommandEngine::PeerConnection(session) && !WaitingStatement(statement);
}

[[nodiscard]] std::string NoCopyYet() {
    return Protocol::Error("INVALID_ARGUMENT", "this member still copies the directory of its replication group; use "
        "another member", {{"reason", "replication_fenced"}});
}

[[nodiscard]] std::string ReservedForPeers() {
    return Protocol::Error("INVALID_ARGUMENT", "this connection is reserved for replication control",
        {{"reason", "peer_connection"}});
}

[[nodiscard]] bool WritesBlocks(const cql::Statement& statement) {
    return std::holds_alternative<cql::SetBlock>(statement) || std::holds_alternative<cql::DeleteBlock>(statement) ||
           std::holds_alternative<cql::SetChunk>(statement) || std::holds_alternative<cql::SetChunks>(statement) ||
           std::holds_alternative<cql::WriteArea>(statement) || std::holds_alternative<cql::CopyArea>(statement);
}

// The other statements that belong to the log of a group, so that only its leader
// takes them.
[[nodiscard]] bool ChangesDirectory(const cql::Statement& statement) {
    // A group has no follower tables.
    if (const auto* create = std::get_if<cql::CreateTable>(&statement))
        return std::ranges::none_of(create->options, [](const cql::Option& option) { return option.name == "follower"; });
    return std::holds_alternative<cql::AlterTable>(statement) || std::holds_alternative<cql::DropTable>(statement) ||
           std::holds_alternative<cql::CompactTombstones>(statement) || std::holds_alternative<cql::SwapTables>(statement) ||
           std::holds_alternative<cql::CreateIndex>(statement) || std::holds_alternative<cql::DropIndex>(statement) ||
           std::holds_alternative<cql::CreateSlot>(statement) || std::holds_alternative<cql::DropSlot>(statement) ||
           std::holds_alternative<cql::Migrate>(statement) || std::holds_alternative<cql::EnableFeature>(statement) ||
           std::holds_alternative<cql::CreateUser>(statement) || std::holds_alternative<cql::AlterUser>(statement) ||
           std::holds_alternative<cql::DropUser>(statement) || std::holds_alternative<cql::GrantRight>(statement) ||
           std::holds_alternative<cql::CreateCluster>(statement) || std::holds_alternative<cql::CreateRangeMap>(statement);
}

// What every member of a group runs besides writes: it reads or copies the
// member's applied cut, or changes only the connection.
// The rest has no place in a group: it needs a follower table, or changes this
// directory alone.
[[nodiscard]] bool ManagedMember(const cql::Statement& statement) {
    return AvailableReadOnly(statement) ||
           std::holds_alternative<cql::Begin>(statement) || std::holds_alternative<cql::Watch>(statement) ||
           std::holds_alternative<cql::ShowCommit>(statement) || std::holds_alternative<cql::FlushWal>(statement) ||
           std::holds_alternative<cql::CheckTable>(statement) || std::holds_alternative<cql::Backup>(statement);
}

[[nodiscard]] std::size_t NonVariableStateBytes(const ChunkState& state) {
    return state.payload.size() + state.presence_bitmap.size() + state.unset_times.size() +
        (state.chunk_columns ? state.chunk_columns->bytes.size() : 0U);
}

[[nodiscard]] std::size_t StateBytes(const ChunkState& state) {
    return NonVariableStateBytes(state) + detail::ChunkVarsStorageAccess::BufferAllocationBytes(state.vars);
}

// Whole-chunk edits without a storage policy can leave undo space in both
// vectors. Drop that space before charging the actual retained allocations.
[[nodiscard]] std::size_t CompactTxnState(ChunkState& state) {
    auto& vars = state.vars;
    if (vars.Encode().capacity() > vars.encoded_size() ||
        detail::ChunkVarsStorageAccess::OffsetCapacityBytes(vars) > vars.size() * sizeof(std::uint32_t))
        vars = ChunkVars(vars);
    return StateBytes(state);
}

// The fewest StateBytes of the state `form` decodes to: the chunk's payload
// and presence, and for a full form its values and metadata row as well. A
// projected form's values merge with the chunk's, so they are not counted.
[[nodiscard]] std::size_t DecodedStateBytesAtLeast(
    const Geometry& geometry, const ChunkFormSections& form, bool projected) {
    std::size_t bytes = geometry.ChunkPayloadBytes() + ChunkPresenceBitmapBytes(geometry);
    if (projected) return bytes;
    for (const auto& section : form.sections) {
        if (section.kind == static_cast<std::uint16_t>(ChunkFormSectionKind::kVariableValues) ||
            (section.kind == static_cast<std::uint16_t>(ChunkFormSectionKind::kChunkColumns) &&
                !geometry.chunk_schema().columns.empty()))
            bytes += section.body.size();
    }
    return bytes;
}


// A follower changes only through APPLY (docs/design/REPLICATION_APPLY.md).
void RequireLocalWrites(const ChunkStore& store, std::string_view table, std::string_view verb) {
    if (store.follower())
        throw TableArgumentError("follower", "table '" + std::string(table) + "' is a follower: " + std::string(verb) +
            " is refused; it changes only through APPLY");
}

// CREATE TABLE ... WITH follower = 'epoch': the epoch, and the statement
// without the option, whose other options DefinitionFrom reads.
[[nodiscard]] std::optional<StoreId> TakeFollowerOption(cql::CreateTable& create) {
    const auto at = std::find_if(create.options.begin(), create.options.end(),
        [](const cql::Option& option) { return option.name == "follower"; });
    if (at == create.options.end()) return std::nullopt;
    const auto* text = std::get_if<cql::Text>(&at->value);
    const auto epoch = text != nullptr ? ParseEpochHex(text->value) : std::nullopt;
    if (!epoch) throw std::invalid_argument("option follower takes the primary's epoch, 32 hex digits");
    if (std::all_of(epoch->begin(), epoch->end(), [](std::uint8_t byte) { return byte == 0U; }))
        throw std::invalid_argument("option follower takes an epoch that is not zero");
    create.options.erase(at);
    if (std::any_of(create.options.begin(), create.options.end(),
            [](const cql::Option& option) { return option.name == "follower"; }))
        throw std::invalid_argument("option follower is given twice");
    return epoch;
}

[[nodiscard]] std::string ApplyReply(bool applied) {
    return Protocol::SimpleString(applied ? "applied" : "skipped");
}

void AppendAppliedPosition(std::string& reply, const FeedPosition& position) {
    Protocol::AppendMapHeader(reply, 2U);
    Protocol::AppendBulk(reply, "epoch");
    Protocol::AppendBulk(reply, StoreIdHex(position.epoch));
    Protocol::AppendBulk(reply, "revision");
    Protocol::AppendInteger(reply, position.revision);
}

[[nodiscard]] std::string ApplySchemaMismatch(std::uint64_t current, std::uint64_t actual, const std::string& table) {
    return Protocol::Error("SCHEMA_MISMATCH",
        "the push was encoded for schema version " + std::to_string(actual) + "; the follower has schema version " +
            std::to_string(current),
        {{"current", std::to_string(current)}, {"actual", std::to_string(actual)}, {"table", table}});
}

[[noreturn]] void ThrowNoEpoch(const StoreId& epoch) {
    throw TableNotFoundError("no table of this server has epoch " + StoreIdHex(epoch));
}

[[noreturn]] void ThrowNotFollower(const std::string& name) {
    throw TableArgumentError("not_follower", "table '" + name + "' has the push's epoch but is not a follower");
}

void RequireUnfencedFollower(const TableCatalog& catalog, const std::string& name) {
    if (catalog.Fence(name))
        throw TableFencedError("follower '" + name + "' is fenced; run RECOVER TABLE or restart");
}

// The states one source commit gives the chunks of a follower, whose apply
// lock the caller holds. Returns the error reply of a push encoded for
// another schema version; empty when `writes` is filled.
[[nodiscard]] std::string ReplicatedWrites(ChunkStore& store, const std::string& name, const ReplicationPush& push,
    std::vector<TxnChunkWrite>& writes) {
    const Geometry& geometry = store.geometry();
    const auto& schema = geometry.layout().schema();
    if (push.schema_version != schema.version) return ApplySchemaMismatch(schema.version, push.schema_version, name);
    const auto coordinates = [](const ChunkCoord& coord) {
        return std::to_string(coord.x) + "," + std::to_string(coord.y) + "," + std::to_string(coord.z);
    };
    const auto values = [](const std::vector<Column>& columns, const std::vector<std::optional<std::string>>& row,
                            const char* what) {
        if (row.size() != columns.size())
            throw TableArgumentError("apply", std::string(what) + " has " + std::to_string(row.size()) +
                " values for " + std::to_string(columns.size()) + " columns");
        std::vector<ColumnValue> decoded;
        decoded.reserve(row.size());
        for (std::size_t i = 0; i < row.size(); ++i) decoded.push_back(ParameterValue(columns[i], i + 1U, row[i]));
        return decoded;
    };
    writes.reserve(push.chunks.size());
    for (const auto& chunk : push.chunks) {
        if (chunk.version != push.revision)
            throw TableArgumentError("apply", "chunk " + coordinates(chunk.coord) + " has version " +
                std::to_string(chunk.version) + ", not the push's revision " + std::to_string(push.revision));
        ChunkState state;
        if (chunk.rows) {
            state = store.ReadChunkState(chunk.coord);
            for (const auto& row : chunk.blocks) {
                if (BlockCoord(geometry, row.x, row.y, row.z) != chunk.coord)
                    throw TableArgumentError("apply", "a block of chunk " + coordinates(chunk.coord) + " lies in another chunk");
                if (!row.after) {
                    if (geometry.dims() == 3U) store.UnsetBlockInState3D(state, row.x, row.y, row.z);
                    else store.UnsetBlockInState(state, row.x, row.y);
                    continue;
                }
                auto decoded = values(schema.columns, *row.after, "a block row");
                std::vector<ColumnAssignment> assignments;
                assignments.reserve(decoded.size());
                for (std::size_t i = 0; i < decoded.size(); ++i)
                    assignments.push_back(ColumnAssignment{.column = schema.columns[i].name, .value = std::move(decoded[i])});
                if (geometry.dims() == 3U) store.SetBlockInState3D(state, row.x, row.y, row.z, assignments);
                else store.SetBlockInState(state, row.x, row.y, assignments);
            }
            if (chunk.chunk_row) {
                const auto& chunk_schema = geometry.chunk_schema();
                state.chunk_columns = std::make_shared<const ChunkColumnState>(
                    EncodeChunkColumns(chunk_schema, values(chunk_schema.columns, *chunk.chunk_row, "the chunk row")));
            }
        } else if (chunk.form) {
            const std::span<const std::uint8_t> bytes(
                reinterpret_cast<const std::uint8_t*>(chunk.form->data()), chunk.form->size());
            const auto limit = ChunkFormBytes(geometry, false);
            const auto form = ParseChunkFormSections(bytes, limit, ChunkFormReadMode::kMutation);
            if (form.header.schema_version != schema.version)
                return ApplySchemaMismatch(schema.version, form.header.schema_version, name);
            if (form.header.chunk_version != push.revision || form.header.commit_time_ms != push.commit_time_ms)
                throw TableArgumentError("apply", "the form of chunk " + coordinates(chunk.coord) +
                    " does not carry the push's revision and commit time");
            // The table's value limit, as rows meet in SetBlockInState.
            state = DecodeSectionedChunkState(geometry, bytes, store.var_max_chunk_bytes(), {}, limit);
        } else {
            // A deletion leaves the chunk written and empty.
            state = store.ReadChunkState(chunk.coord);
            std::fill(state.payload.begin(), state.payload.end(), std::uint8_t{0});
            std::fill(state.presence_bitmap.begin(), state.presence_bitmap.end(), std::uint8_t{0});
            state.vars = ChunkVars{};
            state.chunk_columns.reset();
        }
        state.written = true;
        writes.push_back(TxnChunkWrite{.coord = chunk.coord, .state = std::move(state)});
    }
    return {};
}

}  // namespace

// APPLY and APPLY GROUP commit one source commit: per table one lease and one
// apply lock, and one durable transaction for all of them, regardless of the
// frame count.
std::string CommandEngine::ApplyPushes(std::span<const std::optional<std::string>> frames, bool group) {
    auto values = DecodeReplicationFrames(frames, catalog_->feed_buffer_bytes());
    if (!group) {
        const auto kind = ReadReplicationPushHeader(values.front()).kind;
        if (kind != ReplicationPushKind::kReplication && kind != ReplicationPushKind::kProgress)
            return ApplyMaintenance(values.front());
    }
    // The epoch order is the order of leases, apply locks and chunk locks.
    std::map<StoreId, std::vector<ReplicationPushValue>> by_epoch;
    for (auto& value : values) {
        const auto header = ReadReplicationPushHeader(value);
        if (group && header.kind != ReplicationPushKind::kReplication)
            throw std::invalid_argument("APPLY GROUP takes the replication pushes of one commit");
        by_epoch[header.epoch].push_back(std::move(value));
    }
    struct Member {
        std::shared_ptr<Table> table;
        ReplicationPush push{};
        std::optional<Table::Lease> lease{};
        std::unique_lock<std::mutex> apply{};
        std::unique_ptr<TxnSnapshot> snapshot{};
        std::vector<TxnChunkWrite> writes{};
        [[nodiscard]] ChunkStore& store() const { return lease->store(); }
    };
    std::vector<Member> members;
    members.reserve(by_epoch.size());
    for (const auto& [epoch, pushes] : by_epoch) {
        auto& member = members.emplace_back(Member{.table = TableOfEpoch(epoch)});
        if (member.table == nullptr) ThrowNoEpoch(epoch);
        // One table takes its lease first, so a table that leaves the
        // catalog meanwhile reads as missing. A group takes a whole cohort.
        if (by_epoch.size() == 1U) {
            auto lease = member.table->Acquire();
            if (!lease) ThrowNoEpoch(epoch);
            member.lease.emplace(std::move(*lease));
        }
        const auto& name = member.table->name();
        if (!member.table->follower()) ThrowNotFollower(name);
        // The cohort reports a table that left the catalog as changed.
        if (by_epoch.size() != 1U) RequireUnfencedFollower(*catalog_, name);
        const auto dims = member.table->geometry().dims();
        member.push = group ? ReadReplicationGroup(pushes, dims, name) : ReadReplicationPush(pushes.front(), dims, name);
    }
    const auto& first = members.front().push;
    for (const auto& member : members)
        if (!SameTxn(member.push.txn, first.txn) || member.push.user != first.user || member.push.tag != first.tag ||
            (members.size() > 1U && !first.txn))
            throw std::invalid_argument("APPLY GROUP needs the pushes of one source transaction by one user with one tag");
    if (first.txn) {
        for (const auto& declared : first.txn->tables) {
            if (by_epoch.contains(declared.epoch)) continue;
            if (!group)
                throw TableArgumentError("group_required", "transaction " + std::to_string(first.txn->id) + " changed " +
                    std::to_string(first.txn->tables.size()) + " tables; send their pushes together with APPLY GROUP");
            // A table this directory does not hold cannot be split here: it
            // was dropped, or is not mirrored. Any other needs its push.
            try {
                catalog_->RequireUnusedEpoch(declared.epoch);
            } catch (const TableArgumentError&) {
                throw TableArgumentError("group_incomplete", "the push of source table '" + declared.name + "', epoch " +
                    StoreIdHex(declared.epoch) + ", is missing from transaction " + std::to_string(first.txn->id));
            }
        }
    }
    if (members.size() > 1U) {
        std::vector<CatalogTxnParticipant> participants;
        participants.reserve(members.size());
        for (const auto& member : members) participants.push_back({member.table, nullptr});
        auto leases = catalog_->AcquireTxnTables(participants, kMaxTxnDuration, StatementStopToken());
        for (std::size_t i = 0; i < members.size(); ++i) members[i].lease.emplace(std::move(leases[i].lease));
    }
    std::size_t held = 0U;
    for (auto& member : members) {
        member.apply = member.store().LockReplicationApply();
        RequireUnfencedFollower(*catalog_, member.table->name());
        if (const auto completed = member.store().CompletedRevision(); completed && member.push.revision <= *completed) ++held;
    }
    if (held == members.size()) return ApplyReply(false);
    if (held != 0U)
        throw TableArgumentError("group_position", "a follower of transaction " + std::to_string(first.txn->id) +
            " already passed its revision while another did not");
    for (auto& member : members) {
        catalog_->RequireDiskRoom(member.table.get());
        if (member.push.kind == ReplicationPushKind::kProgress)
            return ApplyReply(member.store().ApplyReplicatedProgress(member.push.revision));
        if (auto mismatch = ReplicatedWrites(member.store(), member.table->name(), member.push, member.writes); !mismatch.empty())
            return mismatch;
    }
    // The primary's user, in the followers' WAL frames and feeds.
    const ScopedWriteUser user(first.user ? std::string_view(*first.user) : std::string_view{});
    const auto* tag = first.tag ? &*first.tag : nullptr;
    if (members.size() == 1U) {
        auto& member = members.front();
        return ApplyReply(member.store().ApplyReplicatedCommit(member.push.revision, member.push.commit_time_ms,
            std::move(member.writes), first.txn.get(), tag));
    }
    std::vector<TxnGroupTable> tables;
    tables.reserve(members.size());
    for (auto& member : members) {
        member.snapshot = member.store().BeginTxnSnapshot(kMaxTxnDuration);
        tables.push_back(TxnGroupTable{.store = &member.store(), .snapshot = member.snapshot.get(),
            .name = member.table->name(), .reads = {}, .writes = std::move(member.writes), .writer = true,
            .source_revision = member.push.revision, .source_time_ms = member.push.commit_time_ms, .source_tag = tag});
    }
    (void)catalog_->CommitTxnGroup(std::move(tables), kMaxTxnDuration, nullptr, first.txn.get());
    return ApplyReply(true);
}

// A schema, collect or compact push of a source table, in its stream order.
std::string CommandEngine::ApplyMaintenance(const ReplicationPushValue& value) {
    const auto epoch = ReadReplicationPushHeader(value).epoch;
    const auto table = TableOfEpoch(epoch);
    ReplicationPush push;
    for (;;) {
        {
            const auto lease = table != nullptr ? table->Acquire() : std::nullopt;
            if (!lease) ThrowNoEpoch(epoch);
            auto& store = lease->store();
            const auto& name = table->name();
            if (!store.follower()) ThrowNotFollower(name);
            push = ReadReplicationPush(value, store.geometry().dims(), name);
            const auto apply = store.LockReplicationApply();
            RequireUnfencedFollower(*catalog_, name);
            if (const auto completed = store.CompletedRevision(); completed && push.revision <= *completed) return ApplyReply(false);
            catalog_->RequireDiskRoom(table.get());
            if (push.kind == ReplicationPushKind::kCollect &&
                store.ApplyReplicatedCollection(push.revision, push.collected, push.collected_version, push.commit_time_ms))
                return ApplyReply(true);
            if (push.kind == ReplicationPushKind::kSchema) {
                const auto& blocks = store.geometry().layout().schema();
                const auto& chunks = store.geometry().chunk_schema();
                if (push.schema_version > blocks.version + 1U) return ApplySchemaMismatch(blocks.version, push.schema_version, name);
                if (push.schema_version <= blocks.version) {
                    // A catalog replay or an earlier attempt brought this version.
                    if (!ContinuesSchema(blocks, push.blocks) || !ContinuesSchema(chunks, push.chunk_columns))
                        throw TableArgumentError("apply", "schema version " + std::to_string(push.schema_version) +
                            " of the push is not the one follower '" + name + "' has");
                    return ApplyReply(store.ApplyReplicatedProgress(push.revision));
                }
            }
        }
        if (push.kind != ReplicationPushKind::kCollect) break;
        // A backup can wait for this table's leases while it owns the
        // chunk's files, so the wait for it holds no lease and no lock.
        table->AwaitBackupFiles();
    }
    // Both reopen the store, which waits for every lease.
    return ApplyReply(push.kind == ReplicationPushKind::kSchema
        ? catalog_->ApplyReplicatedSchema(table, push.blocks, push.chunk_columns, push.revision)
        : catalog_->ApplyReplicatedCompaction(table, push.before, push.revision));
}

const User* CommandEngine::CurrentUser(SessionState& session) const {
    if (!config_.require_auth) {
        return nullptr;
    }
    // One atomic read while nothing changed; a changed or dropped user is
    // read again. Another incarnation is another user: one dropped and
    // created again under the same name gives this session nothing.
    const std::uint64_t generation = config_.users->Generation();
    if (session.user_generation != generation) {
        // The ticket names the incarnation this session logged in as.
        auto found = config_.users->FindForConnection(session.user, session.user_ticket);
        session.user_rights = found.has_value() ? std::make_shared<const User>(std::move(*found)) : nullptr;
        session.user_generation = generation;
        session.read_right_table_size = 0U;
    }
    return session.user_rights.get();
}

std::optional<Right> CommandEngine::RightOnTable(
    SessionState& session, const std::string& table, bool cache_read) const {
    if (!config_.require_auth) {
        return Right::kAdmin;
    }
    const User* user = CurrentUser(session);
    if (user == nullptr) {
        return std::nullopt;
    }
    if (!cache_read || table.empty() || table.size() > session.read_right_table.size())
        return RightOn(*user, table);
    if (table == std::string_view(session.read_right_table.data(), session.read_right_table_size))
        return session.read_right;
    session.read_right = RightOn(*user, table);
    std::copy(table.begin(), table.end(), session.read_right_table.begin());
    session.read_right_table_size = table.size();
    return session.read_right;
}

namespace {

// Fills what the logs say about `statement`: its verb, its audit event (for
// logins, schema, users, rights, backups, migrations and slots), and the
// names it acts on. Values, verifiers and parameters are never copied.
void DescribeStatement(const cql::Statement& statement, StatementLogInfo& info) {
    const auto table_change = [&info](const auto& change, const char* verb, const char* event) {
        info.verb = verb;
        info.audit_event = event;
        info.table = change.table;
    };
    const auto grant = [&info](const cql::GrantRight& grant) {
        info.verb = grant.revoke ? "REVOKE" : "GRANT";
        info.audit_event = grant.revoke ? "revoke" : "grant";
        info.table = grant.table;
        info.target_user = grant.user;
    };
    const auto slot = [&info](const auto& change, const char* verb, const char* event) {
        info.verb = verb;
        info.audit_event = event;
        info.table = change.table;
        info.slot = change.name;
    };
    std::visit(
        Overloaded{
            [&](const cql::GetBlock& get) { info.verb = "GET BLOCK"; info.table = get.table; info.chunks = 1U; },
            [&](const cql::GetBlockPoints& get) { info.verb = "GET BLOCKS"; info.table = get.table; },
            [&](const cql::GetBlockValues& get) { info.verb = "GET BLOCKS"; info.table = get.table; },
            [&](const cql::SetBlock& set) { info.verb = "SET BLOCK"; info.table = set.table; info.chunks = 1U; },
            [&](const cql::DeleteBlock& del) { info.verb = "DELETE BLOCK"; info.table = del.table; info.chunks = 1U; },
            [&](const cql::GetChunk& get) { info.verb = "GET CHUNK"; info.table = get.table; info.chunks = 1U; },
            [&](const cql::SetChunk& set) { info.verb = "SET CHUNK"; info.table = set.table; info.chunks = 1U; },
            [&](const cql::SetChunks& set) { info.verb = "SET CHUNKS"; info.table = set.table; info.chunks = set.chunks.size(); },
            [&](const cql::WriteArea& write) {
                info.verb = write.remove ? (write.blocks ? "DELETE BLOCKS" : "DELETE AREA")
                                         : (write.blocks ? "SET BLOCKS" : "SET AREA");
                info.table = write.table;
            },
            [&](const cql::CopyArea& copy) {
                info.verb = copy.move ? (copy.blocks ? "MOVE BLOCKS" : "MOVE AREA")
                                      : (copy.blocks ? "COPY BLOCKS" : "COPY AREA");
                info.table = copy.source == copy.target ? copy.target : copy.source + "," + copy.target;
            },
            [&](const cql::GetArea& get) { info.verb = get.blocks ? "GET BLOCKS" : "GET AREA"; info.table = get.table; },
            [&](const cql::Aggregate& aggregate) { info.verb = "AGGREGATE"; info.table = aggregate.table; },
            [&](const cql::ScanChunks& scan) { info.verb = "SCAN CHUNKS"; info.table = scan.table; },
            [&](const cql::CreateTable& create) { table_change(create, "CREATE TABLE", "create_table"); },
            [&](const cql::AlterTable& alter) {
                table_change(alter, "ALTER TABLE", "alter_table");
                if (const auto* rename = std::get_if<cql::RenameTable>(&alter.change)) info.table += "," + rename->new_name;
            },
            [&](const cql::CreateIndex& create) { table_change(create, "CREATE INDEX", "create_index"); },
            [&](const cql::DropIndex& drop) { table_change(drop, "DROP INDEX", "drop_index"); },
            [&](const cql::DropTable& drop) { table_change(drop, "DROP TABLE", "drop_table"); },
            [&](const cql::RecoverTable& recover) { table_change(recover, "RECOVER TABLE", "recover_table"); },
            [&](const cql::PromoteTable& promote) { table_change(promote, "PROMOTE TABLE", "promote_table"); },
            [&](const cql::CompactTombstones& compact) { table_change(compact, "COMPACT TOMBSTONES", "compact_tombstones"); },
            [&](const cql::ShowTableStats& stats) { info.verb = "SHOW TABLE STATS"; info.table = stats.table; },
            [&](const cql::CheckTable& check) { info.verb = "CHECK TABLE"; info.table = check.table; },
            [&](const cql::ShowTables&) { info.verb = "SHOW TABLES"; },
            [&](const cql::Describe& describe) { info.verb = "DESCRIBE"; info.table = describe.table; },
            [&](const cql::FlushWal&) { info.verb = "FLUSH WAL"; },
            [&](const cql::Backup& backup) {
                info.verb = backup.path ? "BACKUP" : "BACKUP STREAM";
                info.audit_event = "backup";
                if (!backup.path) info.change = "stream";
            },
            [&](const cql::RestoreTable& restore) {
                info.verb = "RESTORE TABLE";
                info.audit_event = "restore_table";
                info.table = restore.name;
            },
            [&](const cql::SwapTables& swap) {
                info.verb = "SWAP TABLES";
                info.audit_event = "swap_tables";
                info.table = swap.first + "," + swap.second;
            },
            [&](const cql::ShowMetrics&) { info.verb = "SHOW METRICS"; },
            [&](const cql::ReloadTls&) { info.verb = "RELOAD TLS"; info.audit_event = "reload_tls"; },
            [&](const cql::ShowStatus&) { info.verb = "SHOW STATUS"; },
            [&](const cql::ShowReplicationGroup&) { info.verb = "SHOW REPLICATION GROUP"; },
            [&](const cql::ShowCluster&) { info.verb = "SHOW CLUSTER"; },
            [&](const cql::ClusterProbe&) { info.verb = "CLUSTER PROBE"; },
            [&](const cql::ShowRangeMap& show) { info.verb = "SHOW RANGE MAP"; info.table = show.table; },
            [&](const cql::CreateCluster&) { info.verb = "CREATE CLUSTER"; info.audit_event = "create_cluster"; },
            [&](const cql::CreateRangeMap&) { info.verb = "CREATE RANGE MAP"; info.audit_event = "create_range_map"; },
            [&](const cql::AlterReplicationGroup&) {
                info.verb = "ALTER REPLICATION GROUP";
                info.audit_event = "alter_replication_group";
            },
            [&](const cql::ReplicationRpc& rpc) {
                info.verb = rpc.vote ? "REPLICATION VOTE" : rpc.transfer ? "REPLICATION TRANSFER" : "REPLICATION APPEND";
            },
            [&](const cql::ReplicationHello&) { info.verb = "REPLICATION HELLO"; info.audit_event = "replication_hello"; },
            [&](const cql::ReplicationProbe&) { info.verb = "REPLICATION PROBE"; },
            [&](const cql::ReplicationJoin&) { info.verb = "REPLICATION JOIN"; info.audit_event = "replication_join"; },
            [&](const cql::ReplicationPrepare&) { info.verb = "REPLICATION PREPARE"; },
            [&](const cql::ReplicationFetch&) { info.verb = "REPLICATION FETCH"; },
            [&](const cql::ShowAppliedCatalog&) { info.verb = "SHOW APPLIED CATALOG"; },
            [&](const cql::ShowConnections&) { info.verb = "SHOW CONNECTIONS"; },
            [&](const cql::Cancel& cancel) {
                info.verb = "CANCEL"; info.audit_event = "cancel"; info.target_connection = cancel.id;
            },
            [&](const cql::KillConnection& kill) {
                info.verb = "KILL CONNECTION"; info.audit_event = "kill_connection"; info.target_connection = kill.id;
            },
            [&](const cql::EnableFeature&) { info.verb = "ENABLE FEATURE"; info.audit_event = "enable_feature"; },
            [&](const cql::Ping&) { info.verb = "PING"; },
            [&](const cql::CreateUser& create) {
                info.verb = "CREATE USER";
                info.audit_event = "create_user";
                info.target_user = create.user;
            },
            [&](const cql::AlterUser& alter) {
                info.verb = "ALTER USER";
                info.audit_event = "alter_user";
                info.target_user = alter.user;
                // The same order as the statement runs its forms.
                info.change = alter.verifier ? "verifier"
                    : alter.added_verifier ? "add_verifier"
                    : alter.drop_old_verifier ? "drop_old_verifier"
                    : alter.max_connections || alter.statements_per_sec ? "limit"
                    : alter.requires_channel_binding ? "requires_channel_binding"
                    : "manages_users";
            },
            [&](const cql::DropUser& drop) {
                info.verb = "DROP USER";
                info.audit_event = "drop_user";
                info.target_user = drop.user;
            },
            [&](const cql::GrantRight& right) { grant(right); },
            [&](const cql::ShowUsers&) { info.verb = "SHOW USERS"; },
            [&](const cql::Begin&) { info.verb = "BEGIN"; },
            [&](const cql::Commit&) { info.verb = "COMMIT"; },
            [&](const cql::Rollback&) { info.verb = "ROLLBACK"; },
            [&](const cql::ShowCommit&) { info.verb = "SHOW COMMIT"; },
            [&](const cql::Watch& watch) {
                info.verb = watch.catalog ? "WATCH CATALOG" : watch.table.empty() ? "WATCH AREA" : "WATCH";
                info.table = watch.table;
            },
            [&](const cql::Unwatch&) { info.verb = "UNWATCH"; },
            [&](const cql::CreateSlot& create) { slot(create, "CREATE SLOT", "create_slot"); },
            [&](const cql::DropSlot& drop) { slot(drop, "DROP SLOT", "drop_slot"); },
            [&](const cql::ShowSlots& show) { info.verb = "SHOW SLOTS"; if (show.table) info.table = *show.table; },
            [&](const cql::Ack&) { info.verb = "ACK"; },
            [&](const cql::Migrate& migrate) {
                std::visit([&](const auto& inner) { DescribeStatement(cql::Statement(inner), info); }, migrate.statement);
                // A unit can change several tables: name each once, in statement order.
                std::set<std::string> named{info.table};
                for (const auto& step : migrate.then) {
                    const auto table = std::visit([](const auto& inner) { return inner.table; }, step);
                    if (named.insert(table).second) info.table += "," + table;
                }
                info.verb = "MIGRATE";
                info.audit_event = "migrate";
                info.migration = migrate.name;
            },
            [&](const cql::ShowMigrations&) { info.verb = "SHOW MIGRATIONS"; },
            [&](const cql::Apply& apply) {
                info.verb = apply.kind == cql::Apply::Kind::kCatalog ? "APPLY CATALOG" :
                    apply.kind == cql::Apply::Kind::kGroup ? "APPLY GROUP" : "APPLY";
                if (apply.kind == cql::Apply::Kind::kCatalog) info.audit_event = "apply_catalog";
            },
        },
        statement);
}

TableDefinition DefinitionFrom(const cql::CreateTable& create, const TableOptions& defaults) {
    if (create.columns.size() > kMaxColumnsPerTable) {
        throw std::invalid_argument("a table has at most " + std::to_string(kMaxColumnsPerTable) + " columns");
    }
    TableSchema schema{
        .version = 1,
        .next_column_id = static_cast<std::uint32_t>(create.columns.size() + 1U),
        .columns = {}, .history = {}, .pending = std::nullopt,
    };
    for (std::size_t i = 0; i < create.columns.size(); ++i)
        schema.columns.push_back(ColumnFrom(create.columns[i], static_cast<std::uint32_t>(i + 1U)));
    // Column CHECKs in column order, then the table's; ValidateTableSchema
    // checks each against the columns.
    for (const auto& column : create.columns)
        for (const auto& check : column.checks) schema.checks.push_back(CheckFrom(check, schema, column.name));
    for (const auto& check : create.checks) schema.checks.push_back(CheckFrom(check, schema));
    if (schema.checks.size() > kMaxChecksPerTable)
        throw std::invalid_argument("a table has at most " + std::to_string(kMaxChecksPerTable) + " CHECK constraints");
    GeometryConfig geometry;
    geometry.chunk_width_blocks = create.chunk_width;
    geometry.chunk_height_blocks = create.chunk_height;
    geometry.chunk_depth_blocks = create.chunk_depth;
    geometry.dims = create.dims;
    if (create.large) {
        geometry.large_chunk_width_chunks = create.large->first;
        geometry.large_chunk_height_chunks = create.large->second;
        geometry.large_chunk_depth_chunks = create.large_depth;
    }
    geometry.block_bits = FixedBitsPerBlock(schema);
    TableSchema chunk_schema{.version = 1U, .next_column_id = static_cast<std::uint32_t>(create.chunk_columns.size() + 1U),
        .columns = {}, .history = {}, .pending = std::nullopt};
    for (std::size_t i = 0U; i < create.chunk_columns.size(); ++i)
        chunk_schema.columns.push_back(ColumnFrom(create.chunk_columns[i], static_cast<std::uint32_t>(i + 1U)));
    auto options = OptionsFrom(create.options).ApplyTo(defaults, &schema);
    return {geometry, std::move(options), std::move(schema), std::move(chunk_schema)};
}

bool HasColumn(const TableSchema& schema, std::string_view name) {
    return std::any_of(schema.columns.begin(), schema.columns.end(),
                       [name](const Column& column) { return column.name == name; });
}

// ADMIN on `*`, from that grant alone.
[[nodiscard]] bool HasAdminOnEveryTable(const User* user) {
    if (user == nullptr) return false;
    const auto found = user->grants.find(kEveryTable);
    return found != user->grants.end() && found->second >= Right::kAdmin;
}

// A recorded migration belongs to what its statement changes: ADMIN on the
// table it names, or MANAGES USERS for GRANT and REVOKE. Only a caller with
// that right sees the record or learns whether its name skips or conflicts.
// A recorded statement that no longer parses needs ADMIN on `*`.
bool MayReplayMigration(bool require_auth, const User* user, const MigrationRecord& record,
                        std::vector<std::string>* step_texts = nullptr) {
    if (!require_auth && step_texts == nullptr) return true;
    if (require_auth && user == nullptr) return false;
    std::vector<cql::Statement> steps;
    try {
        steps = cql::ParseMigrationSteps(record.statement, step_texts);
    } catch (const cql::ParseError&) {
        if (!require_auth) return true;
        const auto right = RightOn(*user, std::string(kEveryTable));
        return right.has_value() && *right >= Right::kAdmin;
    }
    if (!require_auth) return true;
    // A migration of several steps is within the rights of every step.
    return std::all_of(steps.begin(), steps.end(), [&](const cql::Statement& statement) {
        if (std::holds_alternative<cql::GrantRight>(statement)) return user->manages_users;
        const auto table = std::visit([](const auto& inner) -> std::string {
            using T = std::decay_t<decltype(inner)>;
            if constexpr (std::is_same_v<T, cql::CreateTable> || std::is_same_v<T, cql::AlterTable> || std::is_same_v<T, cql::DropTable> ||
                          std::is_same_v<T, cql::CreateSlot> || std::is_same_v<T, cql::DropSlot>)
                return inner.table;
            return {};
        }, statement);
        const auto right = table.empty() ? std::nullopt : RightOn(*user, table);
        return right.has_value() && *right >= Right::kAdmin;
    });
}

}  // namespace

void CommandEngine::DescribeLine(std::string_view line, StatementLogInfo& info) {
    cql::Parsed parsed;
    try {
        parsed = cql::Parse(StatementOf(line));
    } catch (const cql::ParseError&) {
        return;  // As in ExecuteStatement: a statement that does not parse is not logged.
    }
    DescribeStatement(parsed.statement, info);
}

void CommandEngine::RequireRight(SessionState& session, const std::string& table, Right needed) const {
    const auto right = RightOnTable(session, table, needed == Right::kRead);
    if (!right.has_value()) {
        // As for a table that does not exist: names do not leak.
        throw TableNotFoundError("table '" + table + "' does not exist");
    }
    if (*right < needed) {
        throw PermissionDeniedError(RightName(needed), table);
    }
}

void CommandEngine::RecheckRight(SessionState& session, const std::string& table, Right needed) const {
    if (!config_.require_auth || config_.users->Generation() == session.user_generation) [[likely]] return;
    RequireRight(session, table, needed);
}

void CommandEngine::AfterTableRightCheck([[maybe_unused]] std::string_view table) const {
#ifdef CHUNKDB_FAILPOINTS
    if (auto* hook = hook_.load(std::memory_order_acquire))
        hook->Run(CommandEngineTestHook::Point::kAfterTableRightCheck, table);
#endif
}

void CommandEngine::RequireRightOnEveryTable(SessionState& session, Right needed) const {
    if (!config_.require_auth) {
        return;
    }
    const User* user = CurrentUser(session);
    const auto found = user != nullptr ? user->grants.find(kEveryTable) : decltype(user->grants.end()){};
    if (user == nullptr || found == user->grants.end() || found->second < needed) {
        throw PermissionDeniedError(RightName(needed), "*");
    }
}

bool CommandEngine::HasServerRight(SessionState& session, ServerRight right) const {
    if (!config_.require_auth) return true;
    const User* user = CurrentUser(session);
    return user != nullptr && chunkdb::HasServerRight(*user, right);
}

std::shared_ptr<Table> CommandEngine::TableOfEpoch(const StoreId& epoch) const {
    {
        std::lock_guard lock(epoch_tables_mutex_);
        if (const auto found = epoch_tables_.find(epoch); found != epoch_tables_.end()) {
            // Still the table serving its name: a drop, swap or rename retires it.
            if (auto table = found->second.lock(); table != nullptr && catalog_->Find(table->name()) == table)
                return table;
        }
    }
    auto table = catalog_->FindByEpoch(epoch);
    if (table != nullptr) {
        std::lock_guard lock(epoch_tables_mutex_);
        if (epoch_tables_.size() >= 4096U) std::erase_if(epoch_tables_, [](const auto& entry) { return entry.second.expired(); });
        epoch_tables_[epoch] = table;
    }
    return table;
}

void CommandEngine::RequireReplication(SessionState& session) const {
    if (!HasServerRight(session, ServerRight::kReplication)) throw PermissionDeniedError("REPLICATION");
}

void CommandEngine::RequireMonitor(SessionState& session) const {
    if (!HasServerRight(session, ServerRight::kMonitor) && !HasAdminOnEveryTable(CurrentUser(session))) {
        throw PermissionDeniedError("MONITOR or ADMIN", "*");
    }
}

void CommandEngine::RequireCreateRight(SessionState& session, const std::string& table) const {
    // Checked before the name is looked up: the reply does not tell whether it exists.
    if (const auto right = RightOnTable(session, table); !right.has_value() || *right < Right::kAdmin) {
        throw PermissionDeniedError("ADMIN", table);
    }
}

void CommandEngine::RequireManagesUsers(SessionState& session) const {
    if (config_.users == nullptr) {
        throw std::invalid_argument("this server runs without users (--auth none)");
    }
    if (!config_.require_auth) {
        return;
    }
    const User* user = CurrentUser(session);
    if (user == nullptr || !user->manages_users) {
        throw PermissionDeniedError("MANAGES USERS");
    }
}

CatalogState CommandEngine::ReadCatalog(const CatalogScope& scope) const {
    // Outside the statement that ran before: its cancellation or deadline
    // neither stops this read nor ends the catalog watches.
    const ScopedStatementControl detached(nullptr);
    CatalogState state;
    auto names = scope.tables;
    std::sort(names.begin(), names.end());
    names.erase(std::unique(names.begin(), names.end()), names.end());
    const auto tables = catalog_->CatalogTables(names, scope.all_tables);
    if (scope.all_tables) {
        if (auto* hook = hook_.load(std::memory_order_acquire))
            hook->Run(CommandEngineTestHook::Point::kAfterCatalogTablesCaptured, {});
    }
    for (const auto& [name, table, fenced, catalog_uncertain] : tables) {
        if (catalog_uncertain) state.unknown_tables.insert(name);
        if (!table) {
            state.unknown_tables.insert(name);
            state.unknown_slots.insert(name);
            continue;
        }
        auto record = DescribeReply(table->Info(), nullptr, nullptr, false);
        state.records.emplace(CatalogKey{.kind = CatalogKind::kTable, .table = name, .name = {}},
            CatalogValue{.full = record, .limited = record});
        if (fenced) {
            state.unknown_slots.insert(name);
            continue;
        }
        // Never waits for a table being reopened: its slots stay as published
        // and are read again with the next change. A table that refuses leases,
        // such as one whose feed needs recovery, does the same.
        std::optional<std::vector<FeedSlot>> slots;
        try {
            slots = table->TryListFeedSlots(true);
        } catch (const TableNotFoundError&) {
            // The expected refusals; any other error ends the catalog watches.
            slots.reset();
        } catch (const TableFencedError&) {
            slots.reset();
        } catch (const FeedRecoveryRequiredError&) {
            slots.reset();
        } catch (const MigrationRecoveryRequiredError&) {
            slots.reset();
        } catch (const FeatureRecoveryRequiredError&) {
            slots.reset();
        }
        if (!slots) {
            state.unknown_slots.insert(name);
            continue;
        }
        for (const auto& slot : *slots) {
            state.records.emplace(CatalogKey{.kind = CatalogKind::kSlot, .table = name, .name = slot.name},
                CatalogValue{.full = SlotRecord(slot, true), .limited = SlotRecord(slot, false)});
        }
    }
    if (catalog_->RoutesVersion() != 0U) {
        // One record for each sharded table, without anything of a range, also where
        // the group has none.
        const auto routes = catalog_->Routes();
        for (const auto& [name, table] : routes->records().tables) {
            if (!scope.all_tables && !std::ranges::binary_search(names, name)) continue;
            const auto record = DescribeReply(SharedInfo(*catalog_, name, table), nullptr, nullptr, false, nullptr, &table);
            state.records.emplace(CatalogKey{.kind = CatalogKind::kTable, .table = name, .name = {}},
                CatalogValue{.full = record, .limited = record});
        }
    }
    state.topology_unresolved = catalog_->CatalogTopologyUnresolved();
    if (config_.users) {
        for (const auto& [name, user] : config_.users->Snapshot().users) {
            std::string record;
            AppendUserMap(record, name, user);
            state.records.emplace(CatalogKey{.kind = CatalogKind::kUser, .table = {}, .name = name},
                CatalogValue{.full = std::move(record), .limited = std::nullopt});
        }
    }
    return state;
}

std::array<std::uint8_t, 16> CommandEngine::CatalogDigest() const {
    crypto::Sha256 hash;
    // A saved position from before slot filters gained `areas` must rebuild.
    hash.Update(std::string_view{"slot_areas"});
    // Saved catalog positions with the old slot filter map must rebuild.
    hash.Update(std::string_view{"watch_channel"});
    // Saved positions from before the snapshot marker can describe partial inventories.
    hash.Update(std::string_view{"catalog_complete_snapshot"});
    // These defaults appear in the records of tables with no explicit limit.
    const std::array limits{static_cast<std::uint64_t>(catalog_->feed_buffer_bytes()),
                           static_cast<std::uint64_t>(catalog_->slot_max_bytes())};
    for (auto limit : limits) {
        std::array<std::uint8_t, 8> bytes{};
        for (auto& byte : bytes) {
            byte = static_cast<std::uint8_t>(limit);
            limit >>= 8U;
        }
        hash.Update(bytes);
    }
    if (config_.users) {
        for (const auto& [name, user] : config_.users->Snapshot().users) {
            std::string record;
            AppendUserMap(record, name, user);
            hash.Update(std::string_view(record));
        }
    }
    const auto full = hash.Finish();
    std::array<std::uint8_t, 16> digest{};
    std::copy_n(full.begin(), digest.size(), digest.begin());
    return digest;
}

const RangeRoutes* CommandEngine::RoutesOf(SessionState& session) const {
    const auto version = catalog_->RoutesVersion();
    if (version == 0U) [[likely]] return nullptr;
    // They can be newer than the number, and then the next statement reads them again.
    if (session.ranges.version != version) session.ranges = {version, catalog_->Routes(), {}};
    return session.ranges.routes.get();
}

void CommandEngine::RouteStatement(SessionState& session, const cql::Parsed& parsed) {
    if (session.route.sharded) session.route = {};
    auto* const txn = session.transaction.get();
    const auto* const routes = RoutesOf(session);
    if (routes == nullptr && (txn == nullptr || !txn->range)) [[likely]] return;
    const auto use = TableUseOf(parsed.statement);
    if (use.kind == TableUse::Kind::kNone) return;
    const auto& group = catalog_->replication_group()->membership.group;
    if (txn != nullptr && txn->range && (routes == nullptr || !routes->Reads(*txn->range, group)))
        throw TransactionConflictError(TxnConflictReason::kRangeMoved,
            "range " + std::to_string(*txn->range) + " of the transaction went to another group; nothing was written");
    // SHOW SLOTS of all tables.
    if (use.table == nullptr) return;
    const bool one_table = use.other == nullptr && use.more.empty();
    if (txn == nullptr && one_table && *use.table == session.ranges.other_table) [[likely]] return;

    const auto sharded = [&](const std::string* name) { return name != nullptr && routes->Sharded(*name); };
    const auto* named = sharded(use.table) ? use.table : sharded(use.other) ? use.other : nullptr;
    for (const auto* const name : use.more)
        if (named == nullptr && sharded(name)) named = name;
    if (named == nullptr) {
        if (one_table) session.ranges.other_table = *use.table;
        if (txn == nullptr || !txn->range) return;
        RequireRight(session, *use.table, use.right);
        (void)catalog_->Require(*use.table);
        throw RangeRefusedError("cross_range", "a transaction uses one range or tables that are not sharded, not both; "
            "this statement read and wrote nothing");
    }
    if (use.kind == TableUse::Kind::kParts) {
        // The statement asks for its rights itself.
        session.route.sharded = true;
        return;
    }
    if (use.kind == TableUse::Kind::kRefused) {
        // As for a table that does not exist: names do not leak.
        RequireRight(session, *named, use.right);
        throw RangeRefusedError("sharded_table", "this statement does not work on the sharded table '" + *named +
            "'; nothing was changed");
    }
    if (!use.monitor || !HasServerRight(session, ServerRight::kMonitor)) {
        RequireRight(session, *use.table, use.right);
        if (use.other != nullptr) RequireRight(session, *use.other, Right::kRead);
    }
    if (use.other != nullptr) {
        const auto& tables = routes->records().tables;
        if (!sharded(use.table) || !sharded(use.other) || tables.at(*use.table).map != tables.at(*use.other).map)
            throw RangeRefusedError("cross_range", "a copy between two tables works only for sharded tables of one map, "
                "or for tables that are not sharded; nothing was read or written");
    }
    session.route.sharded = true;
    if (use.kind == TableUse::Kind::kTable && !use.range) {
        // In a transaction the table looks as in its snapshot.
        if (txn != nullptr && txn->range && txn->tables.contains(*use.table)) session.route.range = txn->range;
        return;
    }

    // The size of a chunk comes from the definition, also without a part here.
    const auto shape_of = [&](const std::string& name) -> const GeometryConfig& {
        return routes->records().tables.at(name).definition.manifest().geometry;
    };
    NamedChunks chunks;
    if (use.kind == TableUse::Kind::kRange) {
        const auto& shape = shape_of(*use.table);
        const auto& source = use.other == nullptr ? shape : shape_of(*use.other);
        chunks = ChunksOf(parsed.statement, shape, source);
        if (chunks.box) session.route.chunks.emplace(chunks.box->first, chunks.box->last);
        session.route.shape = shape;
        if (use.other != nullptr) session.route.source = *use.other;
        session.route.source_shape = source;
    }
    if (txn != nullptr && txn->range) {
        if (use.range && *use.range != *txn->range)
            throw RangeRefusedError("cross_range", "the transaction uses range " + std::to_string(*txn->range) +
                "; this statement read and wrote nothing");
        // A scan without an area names its range here too, or it would look like one of
        // the whole table.
        const bool named = chunks.named || use.range;
        session.route.range = routes->Find(*use.table, group, chunks, named ? txn->range : std::nullopt, /*writes=*/false);
        return;
    }
    // The writes of a transaction are private, and COMMIT asks again.
    const auto range = routes->Find(*use.table, group, chunks, use.range, use.writes && txn == nullptr);
    if (txn != nullptr) BindTransaction(session, *txn, range);
    session.route.range = range;
}

void CommandEngine::BindTransaction(SessionState& session, SessionTransaction& txn, std::uint64_t range) {
    if (std::ranges::any_of(txn.tables, [](const auto& item) { return item.second.touched; }))
        throw RangeRefusedError("cross_range", "a transaction uses one range or tables that are not sharded, not both; "
            "this statement read and wrote nothing");
    if (std::exchange(txn.captured, false)) {
        // PING or a refused statement took it. Nothing came out of it.
        (void)txn.Detach({});
        txn.aborted.reset();
    }
    CaptureTxnTables(session, txn, range);
    txn.range = range;
    // The snapshot is of a time when the range was here.
    const auto* const routes = RoutesOf(session);
    if (routes == nullptr || !routes->Reads(range, catalog_->replication_group()->membership.group))
        throw TransactionConflictError(TxnConflictReason::kRangeMoved,
            "range " + std::to_string(range) + " went to another group while the transaction began; nothing was written");
}

std::shared_ptr<Table> CommandEngine::RequireRoutedPart(SessionState& session, const std::string& name) const {
    const auto range = session.route.range.value();
    if (auto table = catalog_->FindPart(name, range)) return table;
    try {
        (void)catalog_->Require(PartName(name, range));
    } catch (const TableNotFoundError&) {
        // The table, or this range of it, went since the statement began.
    }
    const auto* const routes = RoutesOf(session);
    if (routes == nullptr || !routes->Sharded(name)) throw TableNotFoundError("table '" + name + "' does not exist");
    throw RangeRoutes::Refusal(routes->records(), catalog_->replication_group()->membership.group, range, /*writes=*/false);
}

void CommandEngine::RequireRoutedChunks(const SessionState& session, const std::string& name, const Table& table) {
    const auto& route = session.route;
    if (!route.range) [[likely]] return;
    const auto* const part = table.part();
    if (part == nullptr || part->range != *route.range || table.table_name() != name)
        throw std::logic_error("a statement got another table than the part of its range");
    if (!route.chunks) return;
    const auto& known = route.source == name ? route.source_shape : route.shape;
    const auto& held = table.shape();
    if (known.dims != held.dims || known.chunk_width_blocks != held.chunk_width_blocks ||
            known.chunk_height_blocks != held.chunk_height_blocks || known.chunk_depth_blocks != held.chunk_depth_blocks)
        throw RangeRefusedError("range_not_here", "table '" + name +
            "' was dropped and created again while the statement began; nothing was read or written. Try again");
    if (!part->box.Contains(RangeBox{route.chunks->first, route.chunks->second}))
        throw RangeRefusedError("cross_range", "the statement has a chunk outside range " + std::to_string(part->range) +
            " of table '" + name + "'; nothing was read or written");
}

std::string CommandEngine::DescribeSharded(SessionState& session, const std::string& name) const {
    const auto records = catalog_->Ranges();
    const auto table = records->tables.find(name);
    RecheckRight(session, name, Right::kRead);
    if (table == records->tables.end()) throw TableNotFoundError("table '" + name + "' does not exist");
    return DescribeReply(SharedInfo(*catalog_, name, table->second), nullptr, nullptr, true, nullptr, &table->second);
}

std::string CommandEngine::RangeMapReply(SessionState& session, std::string map, const std::string& table) const {
    const auto records = catalog_->Ranges();
    const bool every = HasServerRight(session, ServerRight::kMonitor) || HasAdminOnEveryTable(CurrentUser(session));
    const auto readable = [&](const std::string& name) { return every || RightOnTable(session, name, /*read=*/true).has_value(); };
    if (!table.empty()) {
        if (!every) RequireRight(session, table, Right::kRead);
        const auto found = records->tables.find(table);
        if (found == records->tables.end()) {
            (void)catalog_->Require(table);
            throw TableArgumentError("not_sharded", "table '" + table + "' is not sharded, so it has no map");
        }
        map = found->second.map;
    } else if (!every && std::ranges::none_of(records->tables, [&](const auto& item) {
                   return item.second.map == map && readable(item.first);
               })) {
        // As for a map that does not exist: names do not leak.
        throw TableArgumentError("unknown_map", "this group does not know the map '" + map + "'");
    }
    // The map of a copy has the cluster ID of the original, and a client would take it for that.
    if (records->cluster && !catalog_->OwnCluster())
        throw RangeRefusedError("range_not_here", "this group is a copy that owns no ranges yet");
    RequireMapGroup(*records);
    if (!records->maps.contains(map))
        throw TableArgumentError("unknown_map", "the cluster has no map '" + map + "'");
    std::string reply;
    // Only a member of the map group comes here.
    AppendRangeMap(reply, *records, map, *catalog_->replication_group(), readable);
    return reply;
}

std::shared_ptr<Table> CommandEngine::RequireNamedTable(SessionState& session, const std::string& name, Right needed) const {
    AfterTableRightCheck(name);
    auto table = session.route.range ? RequireRoutedPart(session, name) : catalog_->Require(name);
    RequireRoutedChunks(session, name, *table);
    RecheckRight(session, name, needed);
    return table;
}

Table::Lease CommandEngine::AcquireNamedTable(SessionState& session, const std::string& name,
    std::optional<Right> needed) const {
    AfterTableRightCheck(name);
    const auto not_found = [&name] {
        return TableNotFoundError("table '" + name + "' does not exist");
    };
    const auto find = [&] { return session.route.range ? RequireRoutedPart(session, name) : catalog_->Require(name); };
    const auto fits = [&](const Table& table) {
        if (!session.route.range) [[likely]] return table.name() == name;
        return table.part() != nullptr && table.part()->range == *session.route.range && table.table_name() == name;
    };
    if (session.table == nullptr || !fits(*session.table)) {
        session.table = find();
    }
    if (auto lease = session.table->Acquire(); lease.has_value()) {
        RequireRoutedChunks(session, name, *session.table);
        if (needed) RecheckRight(session, name, *needed);
        return std::move(*lease);
    }
    // Dropped, fenced or recovered since the last statement; a table of that
    // name may exist again.
    session.table = find();
    auto lease = session.table->Acquire();
    if (!lease.has_value()) {
        throw not_found();
    }
    RequireRoutedChunks(session, name, *session.table);
    if (needed) RecheckRight(session, name, *needed);
    return std::move(*lease);
}

namespace {

struct BlockSyntaxCredit {
    BlockSyntaxCredit(const std::shared_ptr<ServerByteBudget>& pool, std::size_t bytes) noexcept
        : pool(pool), bytes(bytes) {}
    BlockSyntaxCredit(const BlockSyntaxCredit&) = delete;
    BlockSyntaxCredit& operator=(const BlockSyntaxCredit&) = delete;
    BlockSyntaxCredit(BlockSyntaxCredit&&) noexcept = default;
    ~BlockSyntaxCredit() { if (pool) pool->Release(bytes); }

    std::shared_ptr<ServerByteBudget> pool{};
    std::size_t bytes = 0U;
};

struct CachedBlockSyntax {
    CachedBlockSyntax(BlockSyntaxCredit&& credit, cql::Parsed&& parsed)
        : credit(std::move(credit)), parsed(std::move(parsed)) {}

    // The parse is destroyed before its reservation is returned.
    BlockSyntaxCredit credit;
    cql::Parsed parsed{};
};

std::size_t LiteralCapacity(const cql::Literal& literal) {
    if (const auto* text = std::get_if<cql::Text>(&literal)) return text->value.capacity() + 1U;
    if (const auto* bits = std::get_if<cql::Bits>(&literal)) return bits->digits.capacity() + 1U;
    if (const auto* bytes = std::get_if<cql::Bytes>(&literal)) return bytes->value.capacity();
    return 0U;
}

std::optional<std::size_t> BlockSyntaxBytes(const cql::SetBlock& set, std::size_t limit) {
    // Charge allocated capacities, including space for string terminators.
    // Counting short strings this way also covers the inline storage.
    constexpr std::size_t shared_owner_bytes = 4U * sizeof(void*); // Control block allowance.
    std::size_t bytes = sizeof(CachedBlockSyntax) + shared_owner_bytes;
    const auto add = [&](std::size_t size) {
        if (size > limit - bytes) return false;
        bytes += size;
        return true;
    };
    if (bytes > limit || !add(set.table.capacity() + 1U) ||
        !add(set.values.capacity() * sizeof(cql::Assignment))) return std::nullopt;
    for (const auto& assignment : set.values)
        if (!add(assignment.column.capacity() + 1U) || !add(LiteralCapacity(assignment.value)))
            return std::nullopt;
    if (set.publish && (!add(sizeof(cql::Publish) + shared_owner_bytes) ||
        !add(set.publish->channel.capacity() + 1U) || !add(LiteralCapacity(set.publish->payload))))
        return std::nullopt;
    return bytes;
}

}  // namespace

CommandEngine::PayloadRequest CommandEngine::PlanParameters(SessionState& session, std::string_view line,
    const std::shared_ptr<ServerByteBudget>& block_syntax_budget) const {
    PayloadRequest request;
    request.frame_count = cql::CountParameterTokens(line);
    if (request.frame_count == 0U) {
        return request;
    }
    // A repeated write is answered from its ID although its table is gone or
    // has other columns by now: its frames are read without the schema, and
    // execution finds the result or refuses the statement itself.
    std::size_t repeatable_parameters = 0U;
    // Invalid statements still have a lexical frame count. The connection
    // drains them under its global bound without retaining their payloads.
    const auto reject = [&request, &repeatable_parameters](std::string response) {
        if (repeatable_parameters != 0U) {
            request.parameter_limits.assign(repeatable_parameters, kMaxStatementParameterBytes);
            request.parameter_bytes_limit = kMaxStatementParameterBytes;
            request.plan = PayloadPlan::kParameters;
            return request;
        }
        request.plan = PayloadPlan::kDiscard;
        request.reject_response = std::move(response);
        return request;
    };
    // A session without its user drains the frames and closes, as Execute
    // answers it.
    if (std::string lost = LostUserReply(session); !lost.empty()) return reject(std::move(lost));
    cql::Parsed parsed;
    try {
        parsed = cql::Parse(StatementOf(line));
    } catch (const cql::UnknownCommandError& e) {
        return reject(Protocol::Error("UNKNOWN_COMMAND", e.what()));
    } catch (const cql::ParseError& e) {
        return reject(Protocol::Error("SYNTAX", e.what()));
    }
    if (parsed.parameters == 0) {
        return request;
    }
    if (Reserved(session, parsed.statement)) return reject(ReservedForPeers());
    if (config_.waiting && !WaitingStatement(parsed.statement)) return reject(RefusedWhileWaiting());
    if (RefusedWhileJoining(catalog_->replication_group(), session, parsed.statement)) return reject(NoCopyYet());
    // The table as it is now: the one the session last used may have been
    // dropped and created again with other columns or chunk sizes.
    // A table the user has no right on reads as one that does not exist. The
    // right is read after the lookup, so it belongs to the table found.
    const auto find = [this, &session](const std::string& name) -> std::shared_ptr<Table> {
        auto table = catalog_->Find(name);
        // Each part of a sharded table takes the same values.
        if (table == nullptr && RoutesOf(session) != nullptr) table = catalog_->FindPart(name);
        return RightOnTable(session, name).has_value() ? table : nullptr;
    };
    // A fenced table reads as fenced, not absent.
    const auto missing = [this, &session, &reject](const std::string& name) {
        try {
            (void)catalog_->Require(name);
        } catch (const TableFencedError& fenced) {
            if (RightOnTable(session, name).has_value()) return reject(Protocol::Error("INTERNAL", fenced.what()));
        } catch (const TableNotFoundError&) {
            // Absent, as answered below.
        }
        if (const auto* const routes = RoutesOf(session);
            routes != nullptr && routes->Sharded(name) && RightOnTable(session, name).has_value())
            return reject(ErrorReply(RangeRefusedError("range_not_here", "this group has no range of table '" + name +
                "'; nothing was read or written. Load the map of the ranges and try again")));
        return reject(Protocol::Error("NO_TABLE", "table '" + name + "' does not exist; use SHOW TABLES to list accessible tables"));
    };
    if (std::holds_alternative<cql::CreateUser>(parsed.statement) ||
        std::holds_alternative<cql::AlterUser>(parsed.statement)) {
        request.parameter_limits = {kMaxVerifierBytes};
        request.plan = PayloadPlan::kParameters;
        return request;
    }
    if (const auto* begin = std::get_if<cql::Begin>(&parsed.statement)) {
        request.parameter_limits.assign(parsed.parameters, 0U);
        AllowTagParameter(request, begin->tag);
        AllowIdParameter(request, begin->id);
        request.plan = PayloadPlan::kParameters;
        return request;
    }
    if (const auto* show = std::get_if<cql::ShowCommit>(&parsed.statement)) {
        request.parameter_limits.assign(parsed.parameters, 0U);
        AllowIdParameter(request, show->id);
        request.plan = PayloadPlan::kParameters;
        return request;
    }
    if (const auto write = WriteWithIdOf(parsed.statement);
        write && session.transaction == nullptr && RightOnTable(session, *write->table).has_value())
        repeatable_parameters = parsed.parameters;
    if (const auto* batch = std::get_if<cql::SetChunks>(&parsed.statement)) {
        const auto table = find(batch->table);
        if (!table) return missing(batch->table);
        const auto bytes = ChunkFormBytes(table->geometry(), false);
        request.parameter_limits.assign(parsed.parameters, 0U);
        for (const auto& input : batch->chunks) request.parameter_limits[input.state.index - 1U] = bytes;
        request.parameter_bytes_limit = kMaxStatementParameterBytes;
        AllowTagParameter(request, batch->tag);
        request.plan = PayloadPlan::kParameters;
        return request;
    }
    if (const auto* chunk = std::get_if<cql::SetChunk>(&parsed.statement); chunk != nullptr) {
        const std::shared_ptr<Table> table = find(chunk->table);
        if (table == nullptr) {
            return missing(chunk->table);
        }
        request.parameter_limits.assign(parsed.parameters, 0U);
        if (chunk->metadata) {
            const auto info = table->Info();
            for (const auto& assignment : *chunk->metadata) {
                const auto* parameter = std::get_if<cql::Parameter>(&assignment.value);
                if (parameter == nullptr) continue;
                const auto at = std::find_if(info.chunk_schema.columns.begin(), info.chunk_schema.columns.end(),
                    [&](const auto& column) { return column.name == assignment.column; });
                if (at == info.chunk_schema.columns.end())
                    return reject(Protocol::Error("INVALID_ARGUMENT", "unknown chunk column " + assignment.column));
                request.parameter_limits[parameter->index - 1U] = ParameterBytes(at->type);
            }
            request.parameter_bytes_limit = kMaxStatementParameterBytes;
        } else if (!chunk->blocks.empty()) {
            const auto geometry = table->geometry();
            const auto& layout = geometry.layout();
            for (const auto& edit : chunk->blocks) {
                for (const auto& assignment : edit.values) {
                    const auto* parameter = std::get_if<cql::Parameter>(&assignment.value);
                    if (parameter == nullptr) continue;
                    const auto index = layout.FindColumn(assignment.column);
                    if (index == std::string_view::npos)
                        return reject(Protocol::Error("INVALID_ARGUMENT", "the table has no column " + assignment.column +
                            "; use DESCRIBE " + chunk->table + " to check column names"));
                    request.parameter_limits[parameter->index - 1U] = ParameterBytes(layout.schema().columns[index].type);
                }
            }
            request.parameter_bytes_limit = kMaxStatementParameterBytes;
        } else {
            request.parameter_limits[chunk->state.index - 1U] = ChunkFormBytes(table->geometry(), !chunk->columns.empty());
        }
        AllowMessageParameter(request, chunk->publish.get());
        AllowTagParameter(request, chunk->tag);
        AllowIdParameter(request, chunk->id);
        request.plan = PayloadPlan::kParameters;
        return request;
    }
    if (const auto* copy = std::get_if<cql::CopyArea>(&parsed.statement)) {
        request.parameter_limits.assign(parsed.parameters, 0U);
        if (copy->where) {
            const auto table = find(copy->source);
            if (!table) return missing(copy->source);
            const auto geometry = table->geometry();
            try {
                const BlockFilter filter(geometry, *copy->where);
                for (const auto& parameter : filter.parameters())
                    request.parameter_limits.at(parameter.index - 1U) = ParameterBytes(parameter.type);
            } catch (const std::invalid_argument& error) {
                return reject(ErrorReply(error));
            } catch (const std::out_of_range& error) {
                return reject(ErrorReply(error));
            }
        }
        request.parameter_bytes_limit = kMaxStatementParameterBytes;
        AllowTagParameter(request, copy->tag);
        request.plan = PayloadPlan::kParameters;
        return request;
    }
    // A read's WHERE: each parameter is at most the size of the type it
    // takes from the table.
    const auto where_read = [&]() -> std::optional<std::pair<std::string, std::shared_ptr<const expr::Expression>>> {
        if (const auto* aggregate = std::get_if<cql::Aggregate>(&parsed.statement)) return std::pair{aggregate->table, aggregate->where};
        if (const auto* scan = std::get_if<cql::ScanChunks>(&parsed.statement)) return std::pair{scan->table, scan->where};
        if (const auto* get = std::get_if<cql::GetArea>(&parsed.statement)) return std::pair{get->table, get->where};
        if (const auto* get = std::get_if<cql::GetBlockValues>(&parsed.statement)) return std::pair{get->table, get->where};
        return std::nullopt;
    }();
    if (where_read && where_read->second) {
        const std::shared_ptr<Table> table = find(where_read->first);
        if (table == nullptr) return missing(where_read->first);
        const Geometry geometry = table->geometry();
        try {
            const BlockFilter filter(geometry, *where_read->second);
            request.parameter_limits.assign(parsed.parameters, 0U);
            for (const auto& parameter : filter.parameters())
                request.parameter_limits.at(parameter.index - 1U) = ParameterBytes(parameter.type);
        } catch (const std::invalid_argument& error) {
            return reject(ErrorReply(error));
        } catch (const std::out_of_range& error) {
            return reject(ErrorReply(error));
        }
        request.parameter_bytes_limit = kMaxStatementParameterBytes;
        request.plan = PayloadPlan::kParameters;
        return request;
    }
    if (const auto* rpc = std::get_if<cql::ReplicationRpc>(&parsed.statement)) {
        if (!session.replication_peer)
            return reject(Protocol::Error("AUTH_FAILED", "replication control requires an admitted peer",
                {{"reason", "peer_required"}}));
        // A larger entry travels alone. The slack covers the batch framing.
        const auto limit = std::max(kReplicationAppendBytes, kMaxWriteEntryBytes) + 64U * 1024U;
        if (rpc->payload.index != 1U || parsed.parameters != 1U)
            return reject(Protocol::Error("SYNTAX", "ENTRIES and SNAPSHOT take $1"));
        request.parameter_limits = {rpc->snapshot ? kMaxMembersEntryBytes : limit};
        request.parameter_bytes_limit = limit;
        request.plan = PayloadPlan::kParameters;
        return request;
    }
    if (const auto* prepare = std::get_if<cql::ReplicationPrepare>(&parsed.statement)) {
        if (!session.replication_peer)
            return reject(Protocol::Error("AUTH_FAILED", "replication control requires an admitted peer",
                {{"reason", "peer_required"}}));
        if (prepare->change.index != 1U || parsed.parameters != 1U)
            return reject(Protocol::Error("SYNTAX", "REPLICATION PREPARE takes $1"));
        request.parameter_limits = {kMaxWriteEntryBytes};
        request.parameter_bytes_limit = kMaxWriteEntryBytes;
        request.plan = PayloadPlan::kParameters;
        return request;
    }
    if (const auto* hello = std::get_if<cql::ReplicationHello>(&parsed.statement)) {
        if (hello->member.index != 1U || parsed.parameters != 1U)
            return reject(Protocol::Error("SYNTAX", "REPLICATION HELLO takes $1"));
        request.parameter_limits = {kMaxMembersEntryBytes};
        request.plan = PayloadPlan::kParameters;
        return request;
    }
    if (const auto* join = std::get_if<cql::ReplicationJoin>(&parsed.statement)) {
        if (!session.peer_login)
            return reject(Protocol::Error("AUTH_FAILED", "a request to join requires a login with the peer secret",
                {{"reason", "peer_required"}}));
        if (join->member.index != 1U || parsed.parameters != 1U)
            return reject(Protocol::Error("SYNTAX", "REPLICATION JOIN takes $1"));
        request.parameter_limits = {kMaxMembersEntryBytes};
        request.plan = PayloadPlan::kParameters;
        return request;
    }
    if (std::holds_alternative<cql::Apply>(parsed.statement)) {
        // Only REPLICATION sends a push that large.
        if (!HasServerRight(session, ServerRight::kReplication))
            return reject(ErrorReply(PermissionDeniedError("REPLICATION")));
        request.parameter_limits.assign(parsed.parameters, catalog_->feed_buffer_bytes());
        request.parameter_bytes_limit = catalog_->feed_buffer_bytes();
        request.plan = PayloadPlan::kParameters;
        return request;
    }
    const auto* set = std::get_if<cql::SetBlock>(&parsed.statement);
    const auto* del = std::get_if<cql::DeleteBlock>(&parsed.statement);
    const auto* area = std::get_if<cql::WriteArea>(&parsed.statement);
    if (!area && !set &&
        (!del || (!del->expressions && !del->publish && del->tag.index == 0U && del->id.index == 0U))) {
        return reject(Protocol::Error("UNKNOWN_COMMAND", "this statement is not available yet"));
    }
    const std::string& table_name = area ? area->table : set ? set->table : del->table;
    const std::shared_ptr<Table> table = find(table_name);
    if (table == nullptr) {
        return missing(table_name);
    }
    // The statement checks the values again under its lease, so a column
    // that changes in between is not trusted.
    const Geometry geometry = table->geometry();
    const auto& layout = geometry.layout();
    request.parameter_limits.assign(parsed.parameters, 0);
    // An expression's parameter takes the type the plan gives it.
    if (const auto& expressions = area ? area->expressions : set ? set->expressions : del->expressions) {
        try {
            ForEachExpressionParameter(PlanBlockWrite(*expressions, geometry), [&](const expr::ParameterType& parameter) {
                request.parameter_limits[parameter.index - 1U] = ParameterBytes(parameter.type);
            });
            if (expressions->version_parameter != 0U) request.parameter_limits[expressions->version_parameter - 1U] = 8U;
        } catch (const std::invalid_argument& e) {
            return reject(ErrorReply(e));
        } catch (const std::out_of_range& e) {
            return reject(ErrorReply(e));
        }
    }
    for (const auto& assignment :
         set != nullptr ? std::span<const cql::Assignment>(set->values) : std::span<const cql::Assignment>{}) {
        const auto* parameter = std::get_if<cql::Parameter>(&assignment.value);
        if (parameter == nullptr) {
            continue;
        }
        const std::size_t index = layout.FindColumn(assignment.column);
        if (index == std::string_view::npos) {
            return reject(Protocol::Error("INVALID_ARGUMENT", "the table has no column " + assignment.column + "; use DESCRIBE " + table_name + " to check column names"));
        }
        request.parameter_limits[parameter->index - 1U] = ParameterBytes(layout.schema().columns[index].type);
    }
    // The connection checks actual declared frame lengths before reading
    // each payload, not the sum of column maxima: small values may fit even
    // when their columns allow a much larger total.
    request.parameter_bytes_limit = kMaxStatementParameterBytes;
    if (!area) AllowMessageParameter(request, set ? set->publish.get() : del->publish.get());
    AllowTagParameter(request, area ? area->tag : set ? set->tag : del->tag);
    if (!area) AllowIdParameter(request, set ? set->id : del->id);
    request.plan = PayloadPlan::kParameters;
    if (block_syntax_budget && set != nullptr && !set->expressions && !set->returning) {
        const auto bytes = BlockSyntaxBytes(*set, block_syntax_budget->limit());
        if (bytes && block_syntax_budget->TryReserve(*bytes)) {
            try {
                BlockSyntaxCredit credit{block_syntax_budget, *bytes};
#ifdef CHUNKDB_FAILPOINTS
                if (auto* hook = hook_.load(std::memory_order_acquire))
                    hook->Run(CommandEngineTestHook::Point::kBeforeBlockSyntaxCacheAllocation, set->table);
#endif
                auto cached = std::make_shared<CachedBlockSyntax>(std::move(credit), std::move(parsed));
                const auto* statement = &cached->parsed;
                request.parsed_block = std::shared_ptr<const cql::Parsed>(std::move(cached), statement);
            } catch (const std::bad_alloc&) {
                // The frame plan is complete. Execution can reparse the line.
            }
        }
    }
    return request;
}

namespace {

// By which a repeat of a statement on a sharded table is known.
crypto::Sha256Digest StatementDigest(std::string_view text) {
    const std::vector<std::uint8_t> bytes(text.begin(), text.end());
    return crypto::Sha256Of(bytes);
}

// One step of a unit that alters a table. It refers to the statement.
void FillAlterStep(const cql::AlterTable& alter, MigrationRequest& step) {
    step.kind = MigrationRequest::Kind::kAlter;
    step.table = alter.table;
    step.at_definition = alter.at_definition;
    std::visit(Overloaded{
        [&](const cql::AddColumn& add) {
            step.chunk_column = add.chunk_column;
            if (add.if_not_exists)
                step.columns_if_needed = [&add](const TableSchema& schema) { return !HasColumn(schema, add.column.name); };
            step.alter = [&add](StoreManifest& m) {
                if (add.chunk_column) *m.chunk_schema = AddChunkColumn(*m.chunk_schema,
                    ColumnFrom(add.column, m.chunk_schema->next_column_id), true);
                else m.schema = AddColumn(m.schema, ColumnFrom(add.column, m.schema.next_column_id), true);
            };
        },
        [&](const cql::DropColumn& drop) {
            step.chunk_column = drop.chunk_column;
            if (drop.if_exists)
                step.columns_if_needed = [&drop](const TableSchema& schema) { return HasColumn(schema, drop.column); };
            step.alter = [&drop](StoreManifest& m) {
                if (drop.chunk_column) *m.chunk_schema = DropChunkColumn(*m.chunk_schema, drop.column);
                else m.schema = DropColumn(m.schema, drop.column);
            };
        },
        [&](const cql::RenameColumn& rename) {
            step.chunk_column = rename.chunk_column;
            step.alter = [&rename](StoreManifest& m) {
                if (rename.chunk_column) *m.chunk_schema = RenameChunkColumn(*m.chunk_schema, rename.column, rename.new_name);
                else m.schema = RenameColumn(m.schema, rename.column, rename.new_name);
            };
        },
        [&](const cql::AlterColumnType& change) {
            if (change.conversion) {
                step.alter = [&change](StoreManifest& m) { m.schema = ChangeColumnType(m.schema, change.column, change.type, *change.conversion); };
            } else step.narrowing = std::make_pair(change.column, change.type);
        },
        [&](const cql::SetOption& set) {
            step.alter = [&set](StoreManifest& m) {
                ReplaceTableOptions(&m, OptionsFrom({set.option}).ApplyTo(DecodeTableOptions(m.options), &m.schema));
            };
        },
        [&](const cql::AlterColumnAttribute& attribute) {
            if (attribute.change == cql::AlterColumnAttribute::Change::kDropNull) {
                step.drop_null = attribute.column;
                return;
            }
            step.alter = [&attribute](StoreManifest& m) {
                m.schema = ChangeColumnAttributes(m.schema, attribute.column, AttributesFrom(m.schema, attribute));
            };
        },
        [&](const cql::RenameTable&) {
            // The parser refuses it inside MIGRATE, and a sharded table keeps its name.
            throw std::invalid_argument("this statement cannot rename a table");
        },
        [&](const cql::AddCheck& add) {
            step.add_check = [&add](const TableSchema& schema) { return CheckFrom(add.check, schema); };
        },
        [&](const cql::DropCheck& drop) {
            if (drop.if_exists)
                step.columns_if_needed = [&drop](const TableSchema& schema) { return HasCheck(schema, drop.name); };
            step.alter = [&drop](StoreManifest& m) { m.schema = chunkdb::DropCheck(m.schema, drop.name); };
        }
    }, alter.change);
}

TableArgumentError ShardedEpochError(const std::string& table) {
    return {"sharded_table", "each range of table '" + table + "' has an epoch of its own, so IF EPOCH does not fit it; nothing was changed"};
}

// One step of a unit that creates a slot.
void FillSlotStep(const cql::CreateSlot& slot, bool require_auth, const std::string& user, MigrationRequest& step) {
    step.kind = MigrationRequest::Kind::kCreateSlot;
    step.table = slot.table;
    step.slot = slot.name;
    step.if_not_exists = slot.if_not_exists;
    step.at_definition = slot.at_definition;
    step.slot_filters = {.areas = slot.areas, .no_before = slot.no_before, .chunks = slot.chunks, .channels = slot.channels};
    step.slot_columns = slot.columns;
    step.slot_owner = SlotOwner(slot, require_auth, user);
    step.slot_owner_given = slot.owner.has_value();
}

}  // namespace

std::string CommandEngine::ExecuteStatement(
    SessionState& session,
    std::string_view line,
    std::span<const std::optional<std::string>> parameters,
    MetricsRegistry::CommandClass& command_class,
    StatementLogInfo* info,
    std::unique_ptr<ReplyContinuation>* continuation,
    const std::function<void(std::size_t)>* reserve_reply,
    BackupStreamTransport* backup_stream,
    const cql::Parsed* planned,
    std::string* payload_rejection,
    std::shared_lock<BackupMaintenanceGate>* publication) {
    try {
        CheckStatementCancellation();
        // The statements of BEGIN ID, also those that fail: COMMIT compares
        // them. The frames of a refused payload were hashed as they drained.
        const auto record_transcript = [&](bool compared = true) {
            if (session.transaction == nullptr || !session.transaction->request) [[likely]] return;
            auto& request = *session.transaction->request;
            request.announced = false;
            if (compared && payload_rejection == nullptr && request.transcript.complete())
                request.transcript.AddStatement(StatementOf(line), parameters);
        };
        std::optional<cql::Parsed> parsed_line;
        if (planned == nullptr) {
            try {
                parsed_line.emplace(cql::Parse(StatementOf(line)));
            } catch (const cql::UnknownCommandError& e) {
                if (payload_rejection != nullptr) return std::move(*payload_rejection);
                record_transcript();
                return Protocol::Error("UNKNOWN_COMMAND", e.what());
            } catch (const cql::ParseError& e) {
                if (payload_rejection != nullptr) return std::move(*payload_rejection);
                record_transcript();
                return Protocol::Error("SYNTAX", e.what());
            }
            planned = &*parsed_line;
#ifdef CHUNKDB_FAILPOINTS
        } else if (auto* hook = hook_.load(std::memory_order_acquire)) {
            hook->Run(CommandEngineTestHook::Point::kReuseBlockSyntax, {});
#endif
        }
        const auto& parsed = *planned;
        // Described before the health check, so a statement refused because
        // migrations need recovery is still audited.
        if (info != nullptr) {
            DescribeStatement(parsed.statement, *info);
            if (parsed.explain) info->verb = "EXPLAIN";
        }
        if (session.transaction != nullptr)
            record_transcript(!SessionControl(parsed.statement) && !std::holds_alternative<cql::Ping>(parsed.statement) &&
                !std::holds_alternative<cql::Commit>(parsed.statement) &&
                !std::holds_alternative<cql::Rollback>(parsed.statement));
        catalog_->migration_health()->Check();
        if (parameters.size() != parsed.parameters && payload_rejection == nullptr) {
            return Protocol::Error(
                "PROTOCOL",
                "the statement takes " + std::to_string(parsed.parameters) + " parameters, got " +
                    std::to_string(parameters.size()));
        }
        if (Reserved(session, parsed.statement)) return ReservedForPeers();
        if (config_.waiting && !WaitingStatement(parsed.statement)) return RefusedWhileWaiting();
        if (RefusedWhileJoining(catalog_->replication_group(), session, parsed.statement)) return NoCopyYet();
        if (catalog_->access_mode() == AccessMode::kReadOnly) {
            if (!AvailableReadOnly(parsed.statement)) {
                StatementLogInfo described;
                DescribeStatement(parsed.statement, described);
                return Protocol::Error(
                    "INVALID_ARGUMENT",
                    std::string(described.verb) + " is not available: the server opened its data directory read-only");
            }
        }
        if (const auto* writes = ManagedWrites()) {
            if (WritesBlocks(parsed.statement) || ChangesDirectory(parsed.statement))
                writes->RequireLeader(session.replication_term);
            else if (!ManagedMember(parsed.statement))
                return Protocol::Error("INVALID_ARGUMENT", "a replication group does not take this statement",
                    {{"reason", "replication_fenced"}});
        }
        if (session.transaction != nullptr && session.transaction->aborted.has_value() && !SessionControl(parsed.statement)) {
            // Ended by a conflict: only COMMIT or ROLLBACK closes it.
            std::string reply = *session.transaction->aborted;
            if (std::holds_alternative<cql::Rollback>(parsed.statement)) {
                reply = Protocol::SimpleString("OK");
            }
            if (std::holds_alternative<cql::Rollback>(parsed.statement) ||
                std::holds_alternative<cql::Commit>(parsed.statement)) {
                // The conflict can be with the commit this one repeats. The
                // wait for that commit can still be cancelled.
                const bool repeats = std::holds_alternative<cql::Commit>(parsed.statement) &&
                    session.transaction->request && session.transaction->request->comparable();
                if (!repeats) EnterStatementDecision();
                const auto ended = std::move(session.transaction);
                if (repeats) {
                    const auto repeated = AdmitCommit(session, *ended);
                    if (repeated.retained()) return TxnGroupReply(*repeated.retained());
                }
            }
            return reply;
        }
        if (session.transaction != nullptr &&
            !AllowedInTransaction(parsed.statement, session.transaction->read_only)) {
            return Protocol::Error(
                "INVALID_ARGUMENT",
                session.transaction->read_only
                    ? "inside a READ ONLY transaction only GET statements, SCAN CHUNKS, AGGREGATE, DESCRIBE, PING, "
                      "SHOW CONNECTIONS, CANCEL, KILL CONNECTION, COMMIT and ROLLBACK run"
                    : "inside a transaction only GET, SET, DELETE, COPY and MOVE statements, AGGREGATE, DESCRIBE, PING, "
                      "SHOW CONNECTIONS, CANCEL, KILL CONNECTION, COMMIT and ROLLBACK run");
        }
        if (payload_rejection != nullptr) {
            auto& txn = *session.transaction;
            if (txn.captured && !txn.aborted) {
                // Parameter planning uses live schema without waiting for a
                // table lease. Before returning its error, check whether the
                // table still owns the snapshot this statement would use.
                const auto [table, right] = std::visit([](const auto& statement) -> std::pair<const std::string*, Right> {
                    using T = std::decay_t<decltype(statement)>;
                    if constexpr (std::is_same_v<T, cql::SetBlock> || std::is_same_v<T, cql::DeleteBlock> ||
                                  std::is_same_v<T, cql::SetChunk> || std::is_same_v<T, cql::SetChunks> ||
                                  std::is_same_v<T, cql::WriteArea>)
                        return {&statement.table, Right::kWrite};
                    if constexpr (std::is_same_v<T, cql::CopyArea>) return {&statement.source, Right::kRead};
                    if constexpr (std::is_same_v<T, cql::GetArea> || std::is_same_v<T, cql::Aggregate> ||
                                  std::is_same_v<T, cql::ScanChunks> || std::is_same_v<T, cql::GetBlockValues>)
                        return {&statement.table, Right::kRead};
                    return {nullptr, Right::kRead};
                }, parsed.statement);
                if (table != nullptr) {
                    RequireRight(session, *table, right);
                    // One that does not belong to the transaction is refused anyway.
                    const auto* const routes = RoutesOf(session);
                    if ((routes != nullptr && routes->Sharded(*table)) == txn.range.has_value())
                        (void)LeaseTxnEntry(txn, TxnTable(txn, *table));
                }
            }
            return std::move(*payload_rejection);
        }
        // Before a snapshot, because the range of the statement decides what is in it.
        if (session.transaction != nullptr) RouteStatement(session, parsed);
        if (auto* txn = session.transaction.get(); txn != nullptr && !txn->captured &&
            !SessionControl(parsed.statement) && !std::holds_alternative<cql::Begin>(parsed.statement) &&
            !std::holds_alternative<cql::Commit>(parsed.statement) && !std::holds_alternative<cql::Rollback>(parsed.statement)) {
            CaptureTxnTables(session, *txn);
        }
        // After a statement that can change the catalog, finished or failed,
        // catalog watches receive what changed.
        struct CatalogRefresh {
            CatalogFeed& feed;
            std::optional<CatalogScope> scope;
            std::string_view user;
            const std::atomic<CommandEngineTestHook*>& hook;
            bool marked = false;
            bool decided = false;
            ~CatalogRefresh() { Publish(false); }
            void Publish(bool uncertain) noexcept {
                if (!std::exchange(marked, false)) return;
                if (decided) {
                    if (auto* test = hook.load(std::memory_order_acquire)) test->Run(CommandEngineTestHook::Point::kBeforeCatalogRefresh, {});
                }
                feed.Refresh(*scope, user, decided, uncertain);
            }
        };
        CatalogRefresh catalog_refresh{*catalog_feed_, CatalogScopeOf(parsed.statement), session.user, hook_};
        // Of the pushes APPLY takes, only a schema push changes the catalog.
        if (const auto* apply = std::get_if<cql::Apply>(&parsed.statement); apply != nullptr &&
            apply->kind == cql::Apply::Kind::kTable && !parameters.empty() && parameters.front() &&
            StartsSchemaPush(*parameters.front()))
            catalog_refresh.scope = CatalogScope{.tables = {}, .all_tables = true};
        // Mark before admitting the decision. A stop accepted during admission
        // releases the mark without taking a statement revision.
        const auto mark_catalog = [this, &catalog_refresh] {
            if (catalog_refresh.marked) return;
            catalog_feed_->Begin();
            catalog_refresh.marked = true;
            if (auto* test = hook_.load(std::memory_order_acquire)) test->Run(CommandEngineTestHook::Point::kAfterCatalogMark, {});
        };
        std::optional<ScopedDecisionHook> catalog_mark;
        // WATCH can enter an in-memory decision to change live ownership.
        // Its catalog mark belongs to the separate first-owner publication.
        if (catalog_refresh.scope && !std::holds_alternative<cql::Watch>(parsed.statement))
            catalog_mark.emplace(mark_catalog, catalog_refresh.decided);
        // Admitted before the table is leased, so a repeated write waits for
        // the first one without holding anything it needs.
        std::optional<TxnRequestHold> once;
        // Such a write takes the same form as one with an ID. A statement of
        // a transaction stays local until COMMIT.
        const bool managed = session.transaction == nullptr && ManagedWrites() != nullptr;
        if (const auto write = WriteWithIdOf(parsed.statement)) [[unlikely]] {
            command_class = write->chunk ? MetricsRegistry::CommandClass::kChunkWrite : MetricsRegistry::CommandClass::kPointWrite;
            RequireRight(session, *write->table, Right::kWrite);
            if (session.transaction != nullptr)
                throw std::invalid_argument("a write inside a transaction takes no ID; give it to BEGIN");
            once.emplace(AdmitWrite(session, line, RequestIdParameter(write->id, parameters), parameters,
                WriteTagFor(session, write->tag, parameters)));
            if (const auto& retained = once->retained()) {
                const auto revision = retained->versions.front().revision;
                std::string reply;
                if (write->returning) {
                    // The rows were not retained.
                    reply = ReturningPrefix(true, true, revision);
                    Protocol::AppendNull(reply);
                } else {
                    Protocol::AppendInteger(reply, revision);
                }
                return reply;
            }
        }
        // After the result of a repeated write, which its first group still has.
        if (session.transaction == nullptr) RouteStatement(session, parsed);
        // EXPLAIN reads no chunk, so it does not count with the reads.
        const auto read_class = [&parsed](MetricsRegistry::CommandClass read) {
            return parsed.explain ? MetricsRegistry::CommandClass::kAdmin : read;
        };
        // Runs `change`, a catalog change that resolves the tables it names
        // itself, within the rights `require` checks. They are confirmed at
        // the change's decision, when its tables are resolved, and, for a
        // change that ends without one, before its answer. A decided change
        // is not checked again: it may have moved its own user's grants.
        const auto change_catalog = [&](std::string_view table, const std::function<void()>& require,
                                        const std::function<void()>& change) {
            if (!config_.require_auth) {
                change();
                return;
            }
            // Read before the rights, so a change after it is never missed.
            auto checked = config_.users->Generation();
            require();
            AfterTableRightCheck(table);
            bool& decided = catalog_refresh.decided;
            const auto recheck = [&] {
                const auto generation = config_.users->Generation();
                if (decided || generation == checked) return;
                require();
                checked = generation;
            };
            // A replication group can stage more than one entry, and the
            // statement can wait before each.
            const StageCheck at_stage(require);
            const ScopedDecisionHook at_decision([&] {
                recheck();
                if (catalog_refresh.scope) mark_catalog();
            }, decided);
            try {
                change();
            } catch (const std::exception&) {
                recheck();
                throw;
            }
            recheck();
        };
        // As change_catalog, for a change that a replication group takes
        // through its log.
        const auto change_directory = [&](CatalogChange kind, std::string_view table, const std::function<void()>& require,
                                          const std::function<void()>& change) {
            change_catalog(table, require, [&] { catalog_->ChangeDirectory(kind, session.replication_term, change); });
        };
        // A statement on a sharded table: one step for all of its parts.
        const auto change_sharded = [&](CatalogChange kind, const std::string& table,
                                        const std::function<void(MigrationRequest&)>& fill) {
            MigrationRequest change;
            change.recorded = false;
            change.cancelled = StatementStopToken();
            change.table = table;
            change.statement = StatementDigest(StatementOf(line));
            fill(change);
            change_directory(kind, table, [&] { RequireRight(session, table, Right::kAdmin); },
                [&] { catalog_->ChangeSharded(change); });
            return Protocol::SimpleString("OK");
        };
        // For a change of users. In a group it can wait for others, and one of
        // them can take the right away, so `require` runs again once no other
        // change can come before this one.
        const auto change_users = [&](const std::function<void()>& require, const std::function<void()>& change) {
            require();
            catalog_->ChangeDirectory(CatalogChange::kUsers, session.replication_term, [&] {
                require();
                change();
            });
        };
        return std::visit(
            Overloaded{
                [&](const cql::ShowConnections&) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    return ListConnections(session);
                },
                [&](const cql::Cancel& cancel) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    return ControlConnection(session, cancel.id, false);
                },
                [&](const cql::KillConnection& kill) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    return ControlConnection(session, kill.id, true);
                },
                [&](const cql::Migrate& migration) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    MigrationRequest request;
                    std::stop_source cancelled;
                    const auto request_stop = [&] { cancelled.request_stop(); };
                    std::stop_callback shutdown(session.backup_cancelled, request_stop);
                    std::stop_callback statement(StatementStopToken(), request_stop);
                    request.cancelled = cancelled.get_token();
                    request.record = {migration.name, 0U, config_.require_auth ? session.user : std::string{}, migration.text};
                    const auto require_step = [&](const cql::MigrationStatement& migration_step) {
                        std::visit(Overloaded{
                            [&](const cql::CreateTable& create) { RequireCreateRight(session, create.table); },
                            [&](const cql::GrantRight&) { RequireManagesUsers(session); },
                            [&](const auto& named) { RequireRight(session, named.table, Right::kAdmin); }
                        }, migration_step);
                    };
                    // Each step checks its own rights and becomes one request.
                    const auto fill = [&](const cql::MigrationStatement& migration_step, MigrationRequest& step) {
                        require_step(migration_step);
                        std::visit(Overloaded{
                            [&](const cql::CreateTable& create) {
                                step.kind = MigrationRequest::Kind::kCreate;
                                step.table = create.table;
                                step.map = create.map;
                                step.table_id = create.id;
                                step.if_not_exists = create.if_not_exists;
                                step.definition = [&] {
                                    return DefinitionFrom(create, create.map ? TableOptions{} : catalog_->default_options());
                                };
                            },
                            [&](const cql::AlterTable& alter) { FillAlterStep(alter, step); },
                            [&](const cql::DropTable& drop) {
                                step.kind = MigrationRequest::Kind::kDrop; step.table = drop.table; step.if_exists = drop.if_exists;
                                step.table_id = drop.id;
                            },
                            [&](const cql::GrantRight& grant) {
                                step.kind = MigrationRequest::Kind::kGrant;
                                step.user = grant.user; step.table = grant.table;
                                step.right = grant.right; step.server_rights = grant.server_rights; step.revoke = grant.revoke;
                            },
                            [&](const cql::CreateSlot& slot) {
                                // Migration slot requests have no partition count.
                                if (slot.partitions) throw std::invalid_argument("MIGRATE does not take PARTITIONS; create a partitioned slot outside a migration");
                                FillSlotStep(slot, config_.require_auth, session.user, step);
                            },
                            [&](const cql::DropSlot& slot) {
                                step.kind = MigrationRequest::Kind::kDropSlot; step.table = slot.table; step.slot = slot.name; step.if_exists = slot.if_exists;
                                step.at_definition = slot.at_definition;
                            }
                        }, migration_step);
                    };
                    fill(migration.statement, request);
                    request.then.reserve(migration.then.size());
                    for (const auto& migration_step : migration.then) fill(migration_step, request.then.emplace_back());
                    request.statement = StatementDigest(migration.text);
                    // The rights just checked, so the lookup reads no user state.
                    (void)CurrentUser(session);
                    request.require_recorded_access = [require_auth = config_.require_auth, user = session.user_rights](const MigrationRecord& record) {
                        if (!MayReplayMigration(require_auth, user.get(), record))
                            throw PermissionDeniedError("MIGRATION ACCESS", {},
                                "migration name '" + record.name + "' is recorded for a change outside your rights");
                    };
                    catalog_->RequireDiskRoom();
                    bool applied = false;
                    change_directory(CatalogChange::kMigration, request.table, [&] {
                        require_step(migration.statement);
                        for (const auto& migration_step : migration.then) require_step(migration_step);
                    }, [&] { applied = catalog_->Migrate(request, config_.users.get()); });
                    return Protocol::SimpleString(applied ? "applied" : "skipped");
                },
                [&](const cql::ShowMigrations&) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    auto ledger = catalog_->Migrations([&] {
                        const User* user = CurrentUser(session);
                        // Without MANAGES USERS or ADMIN there is no visible record.
                        return !config_.require_auth ||
                            (user != nullptr && (user->manages_users || HasAnyGrant(*user, Right::kAdmin)));
                    });
                    const User* user = session.user_rights.get();
                    struct VisibleMigration {
                        MigrationRecord record;
                        std::vector<std::string> steps{};
                    };
                    std::vector<VisibleMigration> records;
                    for (auto& record : ledger) {
                        std::vector<std::string> steps;
                        if (MayReplayMigration(config_.require_auth, user, record, &steps))
                            records.push_back({std::move(record), std::move(steps)});
                    }
                    // Who applied a record is user information: MANAGES USERS shows it.
                    const bool show_user = !config_.require_auth || (user != nullptr && user->manages_users);
                    std::string reply;
                    Protocol::AppendArrayHeader(reply, records.size());
                    for (const auto& [record, steps] : records) {
                        Protocol::AppendMapHeader(reply, 6U);
                        Protocol::AppendBulk(reply, "name"); Protocol::AppendBulk(reply, record.name);
                        Protocol::AppendBulk(reply, "applied_ms"); Protocol::AppendInteger(reply, record.applied_ms);
                        Protocol::AppendBulk(reply, "user");
                        if (show_user) Protocol::AppendBulk(reply, record.user);
                        else Protocol::AppendNull(reply);
                        Protocol::AppendBulk(reply, "statement"); Protocol::AppendBulk(reply, record.statement);
                        Protocol::AppendBulk(reply, "outcome"); Protocol::AppendBulk(reply, "applied");
                        Protocol::AppendBulk(reply, "steps");
                        if (steps.empty()) {
                            Protocol::AppendNull(reply);
                        } else {
                            Protocol::AppendArrayHeader(reply, steps.size());
                            for (const auto& step : steps) Protocol::AppendBulk(reply, step);
                        }
                    }
                    return reply;
                },
                [&](const cql::Watch& watch) {
                    if (!watch.catalog && watch.table.empty()) return ReplaceWatchAreas(session, watch.areas);
                    // The open watch, its rights check and its count stay as they are.
                    if (session.Watching()) return Protocol::Error("INVALID_ARGUMENT", "a watch is already open");
                    const auto start_reply = [](const FeedPosition& position, std::string_view generation = {},
                        std::span<const std::uint16_t> partitions = {}) {
                        std::string reply;
                        Protocol::AppendMapHeader(reply, generation.empty() ? 2U : 4U);
                        Protocol::AppendBulk(reply, "epoch");
                        Protocol::AppendBulk(reply, StoreIdHex(position.epoch));
                        Protocol::AppendBulk(reply, "revision");
                        Protocol::AppendInteger(reply, position.revision);
                        if (!generation.empty()) {
                            Protocol::AppendBulk(reply, "generation");
                            Protocol::AppendBulk(reply, generation);
                            Protocol::AppendBulk(reply, "partitions");
                            Protocol::AppendArrayHeader(reply, partitions.size());
                            for (const auto partition : partitions)
                                Protocol::AppendInteger(reply, static_cast<std::uint64_t>(partition));
                        }
                        return reply;
                    };
                    if (watch.catalog) {
                        // MONITOR, the visibility of users and the generation
                        // the feed checks from come from this one user.
                        const User* user = CurrentUser(session);
                        if (config_.require_auth) {
                            if (user == nullptr) throw UserDroppedError();
                            if (!chunkdb::HasServerRight(*user, ServerRight::kMonitor) && !HasAdminOnEveryTable(user))
                                throw PermissionDeniedError("MONITOR or ADMIN", "*");
                        }
                        const bool users = !config_.require_auth || user->manages_users;
                        const auto generation = session.user_generation;
                        // Another process could change the catalog without a push.
                        if (catalog_->allow_multiple_processes())
                            throw std::invalid_argument("WATCH CATALOG requires a server that is the only process of its data directory");
                        if (session.reserve_watch && !session.reserve_watch())
                            return Protocol::Error("BUSY", "maximum watches reached");
                        // The feed ends the watch once these rights or the user are gone.
                        session.watch_right = nullptr;
                        if (config_.require_auth) {
                            session.watch_right = std::make_shared<ReadRightCheck>(config_.users, session.user,
                                session.user_incarnation, std::string{}, generation);
                            session.watch_right->RequireCatalog(users);
                        }
                        auto state = catalog_feed_->Subscribe(users, session.watch_options.notify, watch.after);
                        auto reply = start_reply({state->epoch(), state->revision()});
                        session.catalog_watch = std::move(state);
                        // Catalog watches share one output budget, apart from every table's watches.
                        session.table.reset();
                        return reply;
                    }
                    if (watch.replication) {
                        if (!HasServerRight(session, ServerRight::kReplication))
                            throw PermissionDeniedError("REPLICATION", "*");
                    } else RequireRight(session, watch.table, Right::kRead);
                    // The feed ends the watch once the right or user is gone,
                    // checking from the generation the right was confirmed at. Set
                    // before subscribing: no watch exists without its check.
                    session.watch_right = config_.require_auth ? std::make_shared<ReadRightCheck>(config_.users,
                        session.user, session.user_incarnation, watch.table, session.user_generation) : nullptr;
                    if (session.watch_right && watch.replication) session.watch_right->RequireReplication();
                    // WATCH REPLICATION needs no right on the table itself.
                    auto table = watch.replication ? catalog_->Require(watch.table)
                                                   : RequireNamedTable(session, watch.table, Right::kRead);
                    RequireRangeOf(table->part(), watch.range, watch.table);
                    const auto filters = SlotFilters(table, watch);
                    if (session.reserve_watch && !session.reserve_watch())
                        return Protocol::Error("BUSY", "maximum watches reached");
                    FeedOptions options{
                        .after = watch.after,
                        .areas = watch.areas,
                        .column_ids = filters.column_ids,
                        .no_before = filters.no_before,
                        .chunks = filters.chunks,
                        .buffer_bytes = session.watch_options.buffer_bytes,
                        .progress_interval = session.watch_options.progress_interval,
                        .ack_timeout_ms = watch.ack_timeout_ms,
                        .notify = session.watch_options.notify,
                        .partitions = watch.partitions,
                        .replication = watch.replication,
                        .channels = filters.channels,
                        .member = watch.member,
                    };
                    if (watch.slot) {
                        // Every member keeps the slot, but only the leader delivers it.
                        if (const auto* writes = ManagedWrites()) writes->RequireLeader(session.replication_term);
                        if (auto* hook = hook_.load(std::memory_order_acquire))
                            hook->Run(CommandEngineTestHook::Point::kBeforeSlotWatchUserRecheck, watch.table);
                        const auto* user = config_.require_auth ? CurrentUser(session) : nullptr;
                        // A user dropped since the right check must not become an owner.
                        if (config_.require_auth && !user) throw UserDroppedError();
                        const bool admin_all = !config_.require_auth || (user && user->grants.contains(kEveryTable) &&
                            user->grants.at(kEveryTable) >= Right::kAdmin);
                        const auto authorize_owner = [&](std::string_view owner) {
                            if (config_.require_auth && owner != session.user && !admin_all)
                                throw PermissionDeniedError("ADMIN", "*");
                        };
                        auto reservation = session.reserve_slot_watch ? session.reserve_slot_watch() : nullptr;
                        if (session.reserve_slot_watch && !reservation)
                            return Protocol::Error("BUSY", "maximum slot catch-up workers reached", {{"reason", "slot_worker_limit"}, {"table", watch.table}});
                        auto state = SlotWatch::Create(table, *watch.slot, options, watch.takeover,
                            config_.require_auth ? session.user : std::string{}, authorize_owner, session.remote_endpoint,
                            catalog_->LeadSlots(session.replication_term, session.backup_cancelled));
                        // A reply encoding failure must release the claim without publishing the watch.
                        if (auto* hook = hook_.load(std::memory_order_acquire))
                            hook->Run(CommandEngineTestHook::Point::kBeforeSlotWatchReply, watch.table);
                        auto reply = start_reply(state->position(), state->member_generation(), state->member_partitions());
                        // The catch-up worker can only release the claim after publication.
                        if (auto* hook = hook_.load(std::memory_order_acquire))
                            hook->Run(CommandEngineTestHook::Point::kBeforeSlotOwnerBind, watch.table);
                        if (session.watch_right) {
                            // The user can have lost the right, or have been dropped
                            // and created again, while this waited. Such a user must
                            // not become the owner for good.
                            const std::function<void()> require = [&] {
                                if (CurrentUser(session) == nullptr) throw UserDroppedError();
                                RequireRight(session, table->table_name(), Right::kRead);
                            };
                            const StageCheck at_stage(require);
                            const ScopedDecisionHook owner_mark([&] {
                                require();
                                mark_catalog();
                            }, catalog_refresh.decided);
                            if (catalog_->BindFeedSlotOwner(*state, table, session.replication_term, authorize_owner) != session.user)
                                session.watch_right->RequireEveryTableAdmin();
                        }
                        if (reservation) reservation->Publish(state);
                        session.slot_watch = std::move(state);
                        session.table = std::move(table);
                        return reply;
                    }
                    auto state = table->SubscribeFeed(options);
                    auto reply = start_reply(state->position());
                    session.watch_part = table->part() != nullptr ? table->Info().part : nullptr;
                    session.watch = std::move(state);
                    session.table = std::move(table);
                    return reply;
                },
                [&](const cql::Unwatch&) { return Protocol::Error("INVALID_ARGUMENT", "no watch is open"); },
                [&](const cql::Ack&) { return Protocol::Error("INVALID_ARGUMENT", "no slot watch is open"); },
                [&](const cql::CreateSlot& create) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    RequireRight(session, create.table, Right::kAdmin);
                    if (session.route.sharded || create.at_definition) {
                        if (create.if_epoch) throw ShardedEpochError(create.table);
                        return change_sharded(CatalogChange::kSlot, create.table, [&](MigrationRequest& change) {
                            FillSlotStep(create, config_.require_auth, session.user, change);
                            change.slot_partitions = create.partitions.value_or(1U);
                        });
                    }
                    const auto table = RequireNamedTable(session, create.table, Right::kAdmin);
                    if (create.if_epoch && table->store_id() != *create.if_epoch)
                        return Protocol::Error("INVALID_ARGUMENT", "slot table epoch does not match IF EPOCH");
                    const auto change = [&] {
                        catalog_->CreateFeedSlot(table, create.name, create.if_not_exists, SlotFilters(table, create),
                            SlotOwner(create, config_.require_auth, session.user), create.owner.has_value(), create.partitions.value_or(1U));
                    };
                    if (ManagedWrites() == nullptr) change();
                    else change_directory(CatalogChange::kSlot, create.table,
                        [&] { RequireRight(session, create.table, Right::kAdmin); }, change);
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::DropSlot& drop) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    RequireRight(session, drop.table, Right::kAdmin);
                    if (session.route.sharded || drop.at_definition) {
                        if (drop.if_epoch) throw ShardedEpochError(drop.table);
                        return change_sharded(CatalogChange::kSlot, drop.table, [&](MigrationRequest& change) {
                            change.kind = MigrationRequest::Kind::kDropSlot;
                            change.slot = drop.name;
                            change.if_exists = drop.if_exists;
                            change.at_definition = drop.at_definition;
                        });
                    }
                    const auto table = RequireNamedTable(session, drop.table, Right::kAdmin);
                    // The resolved Table has an immutable epoch. Drop through
                    // that object even if the catalog name is retargeted.
                    if (drop.if_epoch && table->store_id() != *drop.if_epoch)
                        return Protocol::Error("INVALID_ARGUMENT", "slot table epoch does not match IF EPOCH");
                    const auto change = [&] { catalog_->DropFeedSlot(table, drop.name, drop.if_exists); };
                    if (ManagedWrites() == nullptr) change();
                    else change_directory(CatalogChange::kSlot, drop.table,
                        [&] { RequireRight(session, drop.table, Right::kAdmin); }, change);
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::ShowSlots& show) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    struct TableSlot {
                        std::string table{};
                        std::optional<RangeId> range{};
                        FeedSlot slot{};
                    };
                    std::vector<TableSlot> slots;
                    std::size_t admitted = 64U; // RESP array header.
                    const std::function<void(std::size_t)> reserve_slots = reserve_reply ?
                        std::function<void(std::size_t)>{[&](std::size_t bytes) {
                            if (bytes > std::numeric_limits<std::size_t>::max() - admitted)
                                throw ReplyAdmissionError("slot listing bound overflows");
                            admitted += bytes;
                            (*reserve_reply)(admitted);
                        }} : std::function<void(std::size_t)>{};
                    // MONITOR lists the slots of every table; owners stay hidden.
                    const bool monitor = HasServerRight(session, ServerRight::kMonitor);
                    // Each range of a sharded table has its own slots and positions.
                    const auto append = [&](const std::string& name) {
                        const auto part = ParsePartName(name);
                        const auto& shown = part ? part->first : name;
                        if (!monitor) AfterTableRightCheck(name);
                        const auto table = catalog_->Require(name);
                        if (!monitor) RecheckRight(session, shown, Right::kRead);
                        if (auto* hook = hook_.load(std::memory_order_acquire))
                            hook->Run(CommandEngineTestHook::Point::kBeforeSlotTableList, name);
                        CheckStatementCancellation();
                        for (auto& slot : table->ListFeedSlots(true, show.prefix.value_or(""), reserve_slots))
                            slots.push_back({shown, part ? std::optional(part->second) : std::nullopt, std::move(slot)});
                    };
                    if (show.table && !session.route.sharded) {
                        if (!monitor) RequireRight(session, *show.table, Right::kRead);
                        append(*show.table);
                    } else if (show.table) {
                        // An empty list says that the ranges here have no slot, so it
                        // needs a range.
                        const auto& group = catalog_->replication_group()->membership.group;
                        const auto routes = catalog_->Routes();
                        const auto ranges = routes->Sharded(*show.table) ? routes->Readable(*show.table, group) : std::vector<RangeId>{};
                        if (ranges.empty())
                            throw RangeRefusedError("range_not_here", "this group serves no range of table '" + *show.table +
                                "', so it does not know the slots there. Load the map of the ranges and ask another group");
                        for (const auto range : ranges) {
                            try {
                                append(PartName(*show.table, range));
                            } catch (const TableNotFoundError&) {
                                throw RangeRoutes::Refusal(*catalog_->Ranges(), group, range, /*writes=*/false);
                            }
                        }
                    } else {
                        const auto tables = catalog_->List();
                        // After the list, so each part in it has its range here.
                        const auto routes = std::ranges::any_of(tables, [](const TableInfo& info) { return info.part != nullptr; })
                            ? catalog_->Routes() : nullptr;
                        if (auto* hook = hook_.load(std::memory_order_acquire))
                            hook->Run(CommandEngineTestHook::Point::kAfterSlotTablesListed, {});
                        for (const auto& info : tables) {
                            const auto shown = info.part ? ParsePartName(info.name).value().first : info.name;
                            // A copy has the slots of its source.
                            if (info.part && !routes->Reads(info.part->range, catalog_->replication_group()->membership.group)) continue;
                            if (!monitor && !RightOnTable(session, shown)) continue;
                            try {
                                append(info.name);
                            } catch (const TableNotFoundError&) {
                                // DROP may finish after List or Find. An unscoped
                                // listing omits that table; ON t stays strict.
                            } catch (const TableFencedError&) {
                                // So may a failure that fences it.
                            }
                        }
                    }
                    std::string reply;
                    // An owner is user information: the owner itself or MANAGES USERS sees it.
                    const auto* viewer = CurrentUser(session);
                    const bool show_owners = !config_.require_auth || (viewer != nullptr && viewer->manages_users);
                    Protocol::AppendArrayHeader(reply, slots.size());
                    const bool show_peers = ControlAccess(session).list_all;
                    const auto now = std::chrono::steady_clock::now();
                    const auto append_holder = [&](std::string_view user, std::string_view peer,
                        std::optional<std::chrono::steady_clock::time_point> last_ack) {
                        Protocol::AppendBulk(reply, "peer");
                        if (!peer.empty() && (show_peers || user == session.user)) Protocol::AppendBulk(reply, peer);
                        else Protocol::AppendNull(reply);
                        Protocol::AppendBulk(reply, "last_ack_ms");
                        if (last_ack) {
                            Protocol::AppendInteger(reply, static_cast<std::uint64_t>(std::max<std::int64_t>(0,
                                std::chrono::duration_cast<std::chrono::milliseconds>(now - *last_ack).count())));
                        } else Protocol::AppendNull(reply);
                    };
                    for (const auto& [name, range, slot] : slots) {
                        Protocol::AppendMapHeader(reply, range ? 16U : 15U);
                        Protocol::AppendBulk(reply, "table");
                        Protocol::AppendBulk(reply, name);
                        if (range) {
                            Protocol::AppendBulk(reply, "range");
                            Protocol::AppendInteger(reply, *range);
                        }
                        Protocol::AppendBulk(reply, "name");
                        Protocol::AppendBulk(reply, slot.name);
                        Protocol::AppendBulk(reply, "epoch");
                        Protocol::AppendBulk(reply, StoreIdHex(slot.position.epoch));
                        Protocol::AppendBulk(reply, "acked");
                        Protocol::AppendInteger(reply, slot.position.revision);
                        // A slot delivers up to the durable revision its records hold.
                        Protocol::AppendBulk(reply, "revision");
                        Protocol::AppendInteger(reply, slot.durable_watermark);
                        Protocol::AppendBulk(reply, "lag_revisions");
                        Protocol::AppendInteger(reply, slot.durable_watermark > slot.position.revision ? slot.durable_watermark - slot.position.revision : 0U);
                        Protocol::AppendBulk(reply, "retained_bytes");
                        Protocol::AppendInteger(reply, slot.retained_bytes);
                        Protocol::AppendBulk(reply, "attached");
                        Protocol::AppendBoolean(reply, slot.attached);
                        // A sole watch's client and the time since the latest ACK of any attached watch.
                        append_holder(slot.watch_user, slot.peer, slot.last_ack);
                        Protocol::AppendBulk(reply, "lost");
                        reply += slot.lost ? "#t\r\n" : "#f\r\n";
                        Protocol::AppendBulk(reply, "lost_reason");
                        if (slot.lost) Protocol::AppendBulk(reply, slot.schema_filter_lost ? "schema_filter" : "retention_limit");
                        else Protocol::AppendNull(reply);
                        AppendSlotFilters(reply, slot);
                        Protocol::AppendBulk(reply, "owner");
                        if (slot.owner && (show_owners || (viewer != nullptr && *slot.owner == session.user))) Protocol::AppendBulk(reply, *slot.owner);
                        else Protocol::AppendNull(reply);
                        // One entry per partition; a slot without partitions has one.
                        Protocol::AppendBulk(reply, "partitions");
                        Protocol::AppendArrayHeader(reply, slot.partition_holders.size());
                        for (std::size_t i = 0U; i < slot.partition_holders.size(); ++i) {
                            const auto& holder = slot.partition_holders[i];
                            Protocol::AppendMapHeader(reply, 5U);
                            Protocol::AppendBulk(reply, "partition");
                            Protocol::AppendInteger(reply, static_cast<std::uint64_t>(i));
                            Protocol::AppendBulk(reply, "acked");
                            Protocol::AppendInteger(reply, slot.partitions.empty() ? slot.position.revision : slot.partitions[i].written);
                            Protocol::AppendBulk(reply, "attached");
                            Protocol::AppendBoolean(reply, static_cast<bool>(holder));
                            if (holder) append_holder(holder->user, holder->peer, holder->last_ack);
                            else append_holder({}, {}, std::nullopt);
                        }
                    }
                    return reply;
                },
                [&](const cql::GetBlock& get) {
                    command_class = MetricsRegistry::CommandClass::kPointRead;
                    RequireRight(session, get.table, Right::kRead);
                    const auto lease = session.transaction != nullptr ? TxnLease(session, get.table)
                                                                      : AcquireNamedTable(session, get.table, Right::kRead);
                    ChunkStore& store = lease.store();
                    RequireDimensions(store.geometry(), get.dims);
                    const auto& layout = store.geometry().layout();
                    const auto columns = ColumnsOf(layout, get.columns);
                    const auto count = columns.empty() ? layout.schema().columns.size() : columns.size();
                    const auto column_at = [&](std::size_t slot) { return columns.empty() ? slot : columns[slot]; };
                    if (reserve_reply) (*reserve_reply)(BlockReplyCaptureBound(layout, columns, columns.empty()));
                    std::string reply;
                    const auto encode = [&](const BlockReadMetadata& read) {
                        if (get.with_version || get.with_schema) {
                            Protocol::AppendArrayHeader(reply, 1U + (get.with_version ? 1U : 0U) + (get.with_schema ? 1U : 0U));
                            if (get.with_version) {
                                if (read.version) Protocol::AppendInteger(reply, *read.version);
                                else Protocol::AppendNull(reply);
                            }
                            if (get.with_schema) Protocol::AppendInteger(reply, layout.schema().version);
                        }
                        if (!read.values) {
                            Protocol::AppendNull(reply);
                            return;
                        }
                        Protocol::AppendArrayHeader(reply, count);
                        auto response_bytes = reply.size();
                        for (std::size_t slot = 0U; slot < count; ++slot) {
                            CheckStatementCancellation();
                            const auto bytes = ValueReplyBytes((*read.values)[column_at(slot)]);
                            if (bytes > kMaxChunkRangeResponseBytes - response_bytes)
                                throw std::out_of_range("GET BLOCK response exceeds the response byte limit; request fewer columns");
                            response_bytes += bytes;
                        }
                        reply.reserve(response_bytes);
                        for (std::size_t slot = 0U; slot < count; ++slot)
                            Protocol::AppendValue(reply, (*read.values)[column_at(slot)]);
                    };
                    if (auto* txn = session.transaction.get()) {
                        TxnEditBlock(*txn, TxnTable(*txn, get.table), store, BlockKey(store.geometry(), get.x, get.y, get.z),
                            TxnBlockAction::kObserve, nullptr, /*count_read=*/true, encode);
                    } else {
                        encode(store.ReadBlockForReply(get.x, get.y, get.z, get.with_version));
                    }
                    return reply;
                },
                [&](const cql::GetBlockValues& get) {
                    command_class = read_class(MetricsRegistry::CommandClass::kRange);
                    return GetBlocksByValue(session, get, parameters, reserve_reply,
                        parsed.explain ? std::optional(StatementOf(line)) : std::nullopt);
                },
                [&](const cql::GetBlockPoints& get) {
                    command_class = MetricsRegistry::CommandClass::kRange;
                    RequireRight(session, get.table, Right::kRead);
                    auto* txn = session.transaction.get();
                    const auto lease = txn != nullptr ? TxnLease(session, get.table) : AcquireNamedTable(session, get.table, Right::kRead);
                    auto& store = lease.store();
                    const auto& geometry = store.geometry();
                    const auto& layout = geometry.layout();
                    RequireDimensions(geometry, get.dims);
                    const auto columns = ColumnsOf(layout, get.columns);
                    const auto count = columns.empty() ? layout.schema().columns.size() : columns.size();
                    const auto column_at = [&](std::size_t slot) { return columns.empty() ? slot : columns[slot]; };
                    auto* table = txn != nullptr ? &TxnTable(*txn, get.table) : nullptr;
                    const auto budget = store.query_limits().max_area_response_bytes;
                    const auto too_large = [] {
                        return Protocol::Error("OUT_OF_RANGE",
                            "GET BLOCKS response exceeds the response byte limit. Request fewer points or columns",
                            {{"reason", "response_limit"}});
                    };
                    std::string reply;
                    if (get.with_schema) {
                        Protocol::AppendArrayHeader(reply, 2U);
                        Protocol::AppendInteger(reply, layout.schema().version);
                    }
                    Protocol::AppendArrayHeader(reply, get.points.size());
                    if (reply.size() > budget) return too_large();
                    const auto decoded_bytes = reserve_reply ? BlockReplyCaptureBound(layout, {}) : 0U;
                    if (reserve_reply) (*reserve_reply)(BlockBatchReplyCaptureBound(decoded_bytes, reply.capacity()));
                    std::vector<ChunkCoord> covered;
                    if (txn != nullptr && !txn->read_only) covered.reserve(get.points.size());
                    std::string prefix;
                    for (const auto& [x, y, z] : get.points) {
                        CheckStatementCancellation();
                        BlockReadMetadata read;
                        if (table != nullptr) {
                            const auto key = BlockKey(geometry, x, y, z);
                            if (!txn->read_only) covered.push_back(key.chunk);
                            read = TxnGetBlock(*table, store, key);
                        } else {
                            read = store.ReadBlockForReply(x, y, z, get.with_version);
                        }
                        prefix.clear();
                        if (get.with_version) {
                            Protocol::AppendArrayHeader(prefix, 2U);
                            if (read.version) Protocol::AppendInteger(prefix, *read.version);
                            else Protocol::AppendNull(prefix);
                        }
                        if (read.values) Protocol::AppendArrayHeader(prefix, count);
                        else Protocol::AppendNull(prefix);
                        auto remaining = budget - reply.size();
                        if (prefix.size() > remaining) return too_large();
                        remaining -= prefix.size();
                        if (read.values) {
                            for (std::size_t slot = 0U; slot < count; ++slot) {
                                CheckStatementCancellation();
                                const auto bytes = ValueReplyBytes((*read.values)[column_at(slot)]);
                                if (bytes > remaining) return too_large();
                                remaining -= bytes;
                            }
                        }
                        const auto wanted = budget - remaining;
                        if (wanted > reply.capacity()) {
                            const auto doubled = reply.capacity() > budget / 2U ? budget : reply.capacity() * 2U;
                            const auto capacity = std::max(wanted, doubled);
                            if (reserve_reply) (*reserve_reply)(BlockBatchReplyCaptureBound(decoded_bytes, capacity));
                            reply.reserve(capacity);
                        }
                        reply += prefix;
                        if (read.values)
                            for (std::size_t slot = 0U; slot < count; ++slot)
                                Protocol::AppendValue(reply, (*read.values)[column_at(slot)]);
                    }
                    CheckStatementCancellation();
                    if (table != nullptr) TxnRead(*txn, *table, store, covered, /*decide=*/true);
                    return reply;
                },
                [&](const cql::SetBlock& set) {
                    if (set.expressions || set.returning)
                        return BlockWriteWithExpressions(session, &set, nullptr, parameters, command_class, continuation, reserve_reply,
                            once ? &*once : nullptr);
                    command_class = set.if_version.has_value() ? MetricsRegistry::CommandClass::kConditional
                                                               : MetricsRegistry::CommandClass::kPointWrite;
                    RequireRight(session, set.table, Right::kWrite);
                    RequireNoVersionInTxn(session, set.if_version);
                    const auto* tag = WriteTagFor(session, set.tag, parameters);
                    const auto lease = WriteLease(session, set.table, "SET BLOCK");
                    ChunkStore& store = lease.store();
                    RequireDimensions(store.geometry(), set.dims);
                    RequireWriteTag(store, tag);
                    const auto& layout = store.geometry().layout();
                    std::vector<ChunkStore::BlockColumnValue> values;
                    values.reserve(set.values.size());
                    for (const auto& assignment : set.values) {
                        const auto index = RequireColumn(layout, assignment.column);
                        const Column& column = layout.schema().columns[index];
                        const auto* parameter = std::get_if<cql::Parameter>(&assignment.value);
                        values.push_back(ChunkStore::BlockColumnValue{
                            .index = index,
                            .value = parameter != nullptr
                                         ? ParameterValue(column, parameter->index, parameters[parameter->index - 1U])
                                         : LiteralValue(column, assignment.value),
                        });
                    }
                    auto message = PublishedMessage(set.publish.get(), store, parameters);
                    if (session.transaction != nullptr) {
                        RequireTxnMessageRoom(*session.transaction, message);
                        auto& txn = *session.transaction;
                        std::vector<ColumnAssignment> assignments;
                        assignments.reserve(values.size());
                        for (auto& value : values)
                            assignments.push_back({layout.schema().columns[value.index].name, std::move(value.value)});
                        TxnEditBlock(txn, TxnTable(txn, set.table), store,
                            BlockKey(store.geometry(), set.x, set.y, set.z), TxnBlockAction::kReplace, &assignments);
                        if (message) txn.SetMessage(std::move(message));
                        return NullReply();
                    }
                    std::optional<ScopedWriteMetadata> write_metadata;
                    if (message || tag != nullptr)
                        write_metadata.emplace(WriteMetadata{.message = message ? &*message : nullptr, .tag = tag});
                    if (once || managed) [[unlikely]] {
                        TxnGroupEdit edit{.coord = BlockCoord(store.geometry(), set.x, set.y, set.z),
                            .apply = [&](ChunkState& state, std::uint64_t) {
                                if (set.if_version && store.ReportedVersion(state.version) != *set.if_version) return false;
                                store.SetBlockInStateByIndex(state, set.x, set.y, set.z, values);
                                return true;
                            }};
                        CommitEdit(session, store, set.table, once ? &*once : nullptr, message.has_value(), edit);
                        return VersionReply({.ok = edit.applied, .version = edit.revision});
                    }
                    return VersionReply(store.SetBlockByIndex(set.x, set.y, set.z, values, set.if_version));
                },
                [&](const cql::DeleteBlock& del) {
                    if (del.expressions || del.returning)
                        return BlockWriteWithExpressions(session, nullptr, &del, parameters, command_class, continuation, reserve_reply,
                            once ? &*once : nullptr);
                    command_class = del.if_version.has_value() ? MetricsRegistry::CommandClass::kConditional
                                                               : MetricsRegistry::CommandClass::kPointWrite;
                    RequireRight(session, del.table, Right::kWrite);
                    RequireNoVersionInTxn(session, del.if_version);
                    const auto* tag = WriteTagFor(session, del.tag, parameters);
                    const auto lease = WriteLease(session, del.table, "DELETE BLOCK");
                    if (session.transaction != nullptr) {
                        ChunkStore& store = lease.store();
                        RequireDimensions(store.geometry(), del.dims);
                        RequireWriteTag(store, tag);
                        auto message = PublishedMessage(del.publish.get(), store, parameters);
                        RequireTxnMessageRoom(*session.transaction, message);
                        auto& txn = *session.transaction;
                        TxnEditBlock(txn, TxnTable(txn, del.table), store, BlockKey(store.geometry(), del.x, del.y, del.z),
                            TxnBlockAction::kDelete);
                        if (message) txn.SetMessage(std::move(message));
                        return NullReply();
                    }
                    RequireDimensions(lease.store().geometry(), del.dims);
                    RequireWriteTag(lease.store(), tag);
                    const auto message = PublishedMessage(del.publish.get(), lease.store(), parameters);
                    std::optional<ScopedWriteMetadata> write_metadata;
                    if (message || tag != nullptr)
                        write_metadata.emplace(WriteMetadata{.message = message ? &*message : nullptr, .tag = tag});
                    if (once || managed) [[unlikely]] {
                        ChunkStore& store = lease.store();
                        TxnGroupEdit edit{.coord = BlockCoord(store.geometry(), del.x, del.y, del.z),
                            .apply = [&](ChunkState& state, std::uint64_t) {
                                if (del.if_version && store.ReportedVersion(state.version) != *del.if_version) return false;
                                if (del.dims == 3U) store.UnsetBlockInState3D(state, del.x, del.y, del.z);
                                else store.UnsetBlockInState(state, del.x, del.y);
                                return true;
                            }};
                        CommitEdit(session, store, del.table, once ? &*once : nullptr, message.has_value(), edit);
                        return VersionReply({.ok = edit.applied, .version = edit.revision});
                    }
                    return VersionReply(del.dims == 3U
                        ? lease.store().UnsetBlock3D(del.x, del.y, del.z, del.if_version)
                        : lease.store().UnsetBlock(del.x, del.y, del.if_version));
                },
                [&](const cql::GetChunk& get) {
                    command_class = MetricsRegistry::CommandClass::kChunkRead;
                    RequireRight(session, get.table, Right::kRead);
                    const auto lease = session.transaction != nullptr ? TxnLease(session, get.table)
                                                                      : AcquireNamedTable(session, get.table, Right::kRead);
                    ChunkStore& store = lease.store();
                    RequireDimensions(store.geometry(), get.dims);
                    const auto& layout = store.geometry().layout();
                    const auto columns = ColumnsOf(layout, get.columns);
                    ChunkState state;
                    const ChunkState* result = &state;
                    bool private_state = false;
                    const ChunkCoord coord{get.chunk_x, get.chunk_y, get.chunk_z};
                    if (reserve_reply)
                        (*reserve_reply)(ChunkReplyCaptureBound(layout, ChunkReplyStateBytes(store.geometry(), 1U, 64U)));
                    if (session.transaction != nullptr) {
                        auto& txn = *session.transaction;
                        auto& table = TxnTable(txn, get.table);
                        RequireTxnPointReadRoom(txn, table, coord);
                        if (!table.writes.contains(coord) && (!table.blocks || !table.blocks->writes.contains(coord))) {
                            state = store.ReadChunkStateAt(*table.snapshot, coord);
                            state.version = store.ReportedVersion(state.version);
                        }
                        TxnRead(txn, table, store, std::span<const ChunkCoord>(&coord, 1));
                        const auto own = table.writes.find(coord);
                        private_state = own != table.writes.end();
                        if (private_state) result = &own->second;
                    } else {
                        state = store.ReadChunkState(coord);
                    }
                    if (!result->written) return NullReply();
                    ReplyParts reply;
                    AppendChunkState(reply, store.geometry(), *result, columns, private_state);
                    return FinishReply(std::move(reply), continuation);
                },
                [&](const cql::SetChunk& set) {
                    command_class = set.if_version.has_value() || set.if_absent ? MetricsRegistry::CommandClass::kConditional
                                                                              : MetricsRegistry::CommandClass::kChunkWrite;
                    RequireRight(session, set.table, Right::kWrite);
                    RequireNoVersionInTxn(session, set.if_version);
                    if (session.transaction != nullptr && set.if_absent)
                        throw std::invalid_argument("IF ABSENT is not used inside a transaction");
                    const auto* tag = WriteTagFor(session, set.tag, parameters);
                    const auto lease = WriteLease(session, set.table, "SET CHUNK");
                    ChunkStore& store = lease.store();
                    const auto& geometry = store.geometry();
                    RequireDimensions(geometry, set.dims);
                    RequireWriteTag(store, tag);
                    const ChunkCoord coord{set.chunk_x, set.chunk_y, set.chunk_z};
                    // Scope the commit metadata to the standalone write.
                    auto message = PublishedMessage(set.publish.get(), store, parameters);
                    if (session.transaction != nullptr) RequireTxnMessageRoom(*session.transaction, message);
                    std::optional<ScopedWriteMetadata> write_metadata;
                    if ((message || tag != nullptr) && session.transaction == nullptr)
                        write_metadata.emplace(WriteMetadata{.message = message ? &*message : nullptr, .tag = tag});
                    const auto change_once = [&](const std::function<void(ChunkState&)>& transform) {
                        TxnGroupEdit edit{.coord = coord, .apply = [&](ChunkState& state, std::uint64_t) {
                            if (set.if_version && store.ReportedVersion(state.version) != *set.if_version) return false;
                            if (set.if_absent && ChunkPopulated(geometry, state.presence_bitmap, state.chunk_columns.get()))
                                return false;
                            store.TransformTxnChunkState(state, transform);
                            return true;
                        }};
                        CommitEdit(session, store, set.table, once ? &*once : nullptr, message.has_value(), edit);
                        return VersionReply({.ok = edit.applied, .version = edit.revision});
                    };
                    const auto change = [&](const std::function<void(ChunkState&)>& transform) {
                        if (once || managed) [[unlikely]] return change_once(transform);
                        if (session.transaction == nullptr)
                            return VersionReply(store.TransformChunkState(coord, set.if_version, set.if_absent, transform));
                        TxnWrite(*session.transaction, TxnTable(*session.transaction, set.table), store, coord, [&](ChunkState& state) {
                            const auto policy = detail::ChunkVarsStorageAccess::Policy(state.vars);
                            const auto current_vars = policy.get() ? detail::ChunkVarsStorageAccess::Clone(state.vars, policy) : state.vars;
                            const auto current_metadata = !state.written && geometry.chunk_columns_require_initialization()
                                ? nullptr : state.chunk_columns;
                            if (!state.written && geometry.chunk_columns_require_initialization()) state.chunk_columns.reset();
                            const auto* checks = geometry.checks();
                            // The blocks before the statement, kept only to evaluate the changed ones.
                            std::vector<std::uint8_t> payload;
                            std::vector<std::uint8_t> presence;
                            if (checks != nullptr) {
                                payload = state.payload;
                                presence = state.presence_bitmap;
                            }
                            transform(state);
                            store.PrepareTxnChunkState(state, current_vars, current_metadata.get());
                            // A failing block refuses the statement; COMMIT checks again.
                            if (checks != nullptr)
                                checks->RequireChanged(coord, state.payload, state.presence_bitmap, state.vars, payload,
                                    presence, current_vars, /*defer_commit_time=*/true);
                            state.written = true;
                        });
                        if (message) session.transaction->SetMessage(std::move(message));
                        return NullReply();
                    };
                    if (!set.blocks.empty()) {
                        const auto& layout = geometry.layout();
                        std::set<ChunkCoord, ChunkCoordLess> points;
                        std::vector<std::vector<ColumnAssignment>> values;
                        values.reserve(set.blocks.size());
                        for (const auto& edit : set.blocks) {
                            CheckStatementCancellation();
                            const auto& [x, y, z] = edit.point;
                            if (BlockCoord(geometry, x, y, z) != coord)
                                throw std::invalid_argument("every block edit must be in the named chunk");
                            if (!points.insert(edit.point).second)
                                throw std::invalid_argument("a block appears twice in SET CHUNK BLOCKS");
                            auto& assignments = values.emplace_back();
                            assignments.reserve(edit.values.size());
                            for (const auto& assignment : edit.values) {
                                const auto& column = layout.schema().columns[RequireColumn(layout, assignment.column)];
                                const auto* parameter = std::get_if<cql::Parameter>(&assignment.value);
                                assignments.push_back(ColumnAssignment{.column = assignment.column,
                                    .value = parameter != nullptr
                                        ? ParameterValue(column, parameter->index, parameters[parameter->index - 1U])
                                        : LiteralValue(column, assignment.value)});
                            }
                        }
                        const auto edit_blocks = [&](ChunkState& state) {
                            for (std::size_t i = 0U; i < set.blocks.size(); ++i) {
                                CheckStatementCancellation();
                                const auto& [x, y, z] = set.blocks[i].point;
                                if (values[i].empty()) {
                                    if (set.dims == 3U) store.UnsetBlockInState3D(state, x, y, z);
                                    else store.UnsetBlockInState(state, x, y);
                                } else {
                                    if (set.dims == 3U) store.SetBlockInState3D(state, x, y, z, values[i]);
                                    else store.SetBlockInState(state, x, y, values[i]);
                                }
                            }
                        };
                        if (once || managed) [[unlikely]] return change_once(edit_blocks);
                        if (session.transaction == nullptr)
                            return VersionReply(store.EditChunkBlocks(coord, set.if_version, set.if_absent, edit_blocks));
                        auto& txn = *session.transaction;
                        StageTxnChunkBatch(txn, TxnTable(txn, set.table), store, coord, edit_blocks, std::move(message));
                        return NullReply();
                    }
                    // Metadata statements have no state parameter. Handle them
                    // before inspecting the form's one-based parameter index.
                    if (set.metadata) {
                        std::vector<ColumnAssignment> values;
                        values.reserve(set.metadata->size());
                        for (const auto& assignment : *set.metadata) {
                            const auto& columns = geometry.chunk_schema().columns;
                            const auto at = std::find_if(columns.begin(), columns.end(),
                                [&](const auto& column) { return column.name == assignment.column; });
                            if (at == columns.end()) throw std::invalid_argument("unknown chunk column " + assignment.column);
                            const auto* parameter = std::get_if<cql::Parameter>(&assignment.value);
                            values.push_back({assignment.column, parameter != nullptr
                                ? ParameterValue(*at, parameter->index, parameters[parameter->index - 1U])
                                : LiteralValue(*at, assignment.value)});
                        }
                        return change([&](ChunkState& state) {
                            state.chunk_columns = std::make_shared<const ChunkColumnState>(AssignChunkColumns(
                                geometry.chunk_schema(), state.chunk_columns.get(), values, !state.written));
                        });
                    }
                    const auto& frame = parameters[set.state.index - 1U];
                    if (!frame.has_value()) {
                        throw std::invalid_argument("the chunk cannot be NULL; DELETE its blocks instead");
                    }
                    const auto columns = ColumnsOf(geometry.layout(), set.columns);
                    const std::span<const std::uint8_t> bytes(reinterpret_cast<const std::uint8_t*>(frame->data()), frame->size());
                    const auto limit = ChunkFormBytes(geometry, !columns.empty());
                    const auto form = ParseChunkFormSections(bytes, limit, ChunkFormReadMode::kMutation);
                    const std::uint64_t encoded_for = form.header.schema_version;
                    const std::uint64_t current = geometry.layout().schema().version;
                    if (encoded_for != current) {
                        return Protocol::Error(
                            "SCHEMA_MISMATCH",
                            "the chunk was encoded for schema version " + std::to_string(encoded_for) +
                                "; use DESCRIBE " + set.table + " and encode the chunk again with the current columns",
                            {{"current", std::to_string(current)}, {"actual", std::to_string(encoded_for)}, {"table", set.table}});
                    }
                    if (session.transaction != nullptr) {
                        // The transaction's limits are checked by the fewest
                        // bytes the decoded state takes, before the form is
                        // decoded or the chunk is read.
                        RequireTxnRoom(*session.transaction, TxnTable(*session.transaction, set.table), coord,
                            DecodedStateBytesAtLeast(geometry, form, !columns.empty()));
                    }
                    auto next = DecodeSectionedChunkState(geometry, bytes, kVarMaxChunkBytesLimit, columns, limit);
                    if (!columns.empty()) return change([&](ChunkState& state) {
                        if (!state.written && geometry.chunk_columns_require_initialization())
                            throw std::invalid_argument("a first write must supply the REQUIRED chunk columns");
                        state = MergeProjectedChunkState(geometry, state, next, columns, store.var_max_chunk_bytes());
                    });
                    if (session.transaction == nullptr && !once && !managed)
                        return VersionReply(store.WriteChunkState(coord, std::move(next), set.if_version, set.if_absent));
                    return change([&](ChunkState& state) {
                        const auto version = state.version;
                        const auto time = state.commit_time_ms;
                        state = std::move(next);
                        state.version = version;
                        state.commit_time_ms = time;
                    });
                },
                [&](const cql::WriteArea& write) {
                    command_class = MetricsRegistry::CommandClass::kChunkWrite;
                    return GroupWrite(session, &write, nullptr, nullptr, parameters, info, continuation, reserve_reply);
                },
                [&](const cql::CopyArea& copy) {
                    command_class = MetricsRegistry::CommandClass::kChunkWrite;
                    return GroupWrite(session, nullptr, nullptr, &copy, parameters, info, continuation, reserve_reply);
                },
                [&](const cql::SetChunks& set) {
                    command_class = MetricsRegistry::CommandClass::kChunkWrite;
                    return GroupWrite(session, nullptr, &set, nullptr, parameters, info, continuation, reserve_reply);
                },
                [&](const cql::GetArea& get) {
                    command_class = read_class(MetricsRegistry::CommandClass::kRange);
                    RequireRight(session, get.table, Right::kRead);
                    const auto lease = session.transaction != nullptr ? TxnLease(session, get.table)
                                                                      : AcquireNamedTable(session, get.table, Right::kRead);
                    ChunkStore& store = lease.store();
                    RequireDimensions(store.geometry(), get.dims);
                    const auto& layout = store.geometry().layout();
                    const auto columns = ColumnsOf(layout, get.columns);
                    // A downsampled read checks its factor and column types before any chunk is read.
                    const std::optional<Geometry> scaled = get.scale
                        ? std::optional<Geometry>(ScaledGeometry(store.geometry(), *get.scale, columns)) : std::nullopt;
                    const Geometry& form_geometry = scaled ? *scaled : store.geometry();
                    const ChunkFormScale* scale = get.scale ? &*get.scale : nullptr;
                    const AreaSelection selection = SelectArea(store.geometry(), get.around, get.blocks, get.dims,
                        {get.x0, get.y0, get.z0}, {get.x1, get.y1, get.z1}, get.radius, get.within);
                    const ChunkAreaSelector& selector = selection.chunks;
                    // WHERE and BLOCKS keep only some blocks of each chunk, and
                    // leave out a chunk where none stays.
                    const bool paged = get.limit.has_value() || get.after.has_value();
                    const auto& limits = store.query_limits();
                    const auto limit = get.limit.value_or(limits.max_area_chunks);
                    if (limit == 0U || limit > limits.max_area_chunks)
                        throw std::invalid_argument("area page LIMIT must be between 1 and " +
                            std::to_string(limits.max_area_chunks) + " requested chunks");
                    if (!paged && detail::AreaRequestedExceeds(selector, limits.max_area_chunks))
                        throw std::invalid_argument("area exceeds its limit of " +
                            std::to_string(limits.max_area_chunks) + " requested chunks; use LIMIT");
                    auto* table = session.transaction != nullptr ? &TxnTable(*session.transaction, get.table) : nullptr;
                    ReadOnlyIndexLookup read_only_index;
                    std::optional<BlockIndexPage> index_page;
                    std::optional<std::map<ChunkCoord, std::vector<std::uint32_t>>> indexed_blocks;
                    std::function<bool(const ChunkCoord&)> may_match;
                    const auto coordinate_reason = CoordinateReadReason(get, selector,
                        session.hello_options.block_value_lookup.value_or(false));
                    const bool indexed_selection = coordinate_reason.empty();
                    BlockLookupCapture lookup_capture(reserve_reply);
                    if (indexed_selection && reserve_reply)
                        lookup_capture.Add(BlockReplyCaptureBound(layout, {}) + BlockLookupFilterBytes(*get.where, parameters));
                    std::optional<BlockFilter> filter;
                    if (get.where) filter.emplace(WhereFilter(store.geometry(), *get.where, parameters));
                    ReadExplanation explained{.statement = get.blocks ? "GET BLOCKS" : "GET AREA", .table = get.table,
                        .where = get.where.get(), .scan = {.reason = coordinate_reason}};
                    // With the option off, EXPLAIN plans what the option would bring.
                    if (indexed_selection || (parsed.explain && coordinate_reason == kOptionOff)) {
                        const detail::AreaCursor cells(selector);
                        const auto first = cells.After(get.after);
                        if (first) {
                            IndexChunkWindow window{.first = *first, .last = *first};
                            bool bounded = true;
                            for (std::size_t i = 1U; i < limit; ++i) {
                                if (i % 1024U == 0U) CheckStatementCancellation();
                                const auto next = cells.Next(window.last);
                                if (!next) break;
                                if (i == kBlockLookupSeekPositions) {
                                    bounded = false;
                                    break;
                                }
                                window.last = *next;
                            }
                            const auto definitions = store.index_definitions_
                                ? std::span<const TableIndexDefinition>(*store.index_definitions_)
                                : std::span<const TableIndexDefinition>{};
                            const auto plan = filter->IndexPlan(definitions,
                                [&](std::size_t bytes) { lookup_capture.Add(bytes); }, &explained.detail);
                            auto* owner = store.secondary_indexes_.get();
                            if (plan && bounded && store.access_mode() == AccessMode::kReadOnly) {
                                read_only_index = store.OpenReadOnlyIndex(plan->index_id);
                                owner = read_only_index.owner.get();
                            }
                            const auto choose = [&](bool serves, bool over_limit) {
                                return ChooseScan({.planned = plan.has_value(), .serves = serves,
                                    .over_limit = over_limit || (plan && !bounded), .allow_scan = get.allow_scan});
                            };
                            if (parsed.explain) {
                                explained.index = plan ? &*plan : nullptr;
                                const auto choice = choose(plan && bounded &&
                                    IndexServes(owner, *plan, read_only_index.owner != nullptr), false);
                                if (indexed_selection) explained.scan = choice;
                                else explained.detail = OptionOffDetail(choice);
                                explained.may_exceed_limit = true;
                                return ExplainReply(StatementOf(line), layout, definitions, explained);
                            }
                            if (plan && bounded && owner) {
                                if (reserve_reply) lookup_capture.Add(BlockLookupIndexCaptureBytes(true, plan->key_bytes));
                                const auto& box = *selection.blocks;
                                const auto in_page = [&](const IndexEntry& position) {
                                    if (position.coord < window.first || window.last < position.coord ||
                                        !cells.Contains(position.coord) || position.block >= layout.block_count()) return false;
                                    const auto point = LookupBlockPoint(store.geometry(), position.coord, position.block);
                                    return point && point->x >= box.first.x && point->x <= box.last.x &&
                                        point->y >= box.first.y && point->y <= box.last.y &&
                                        point->z >= box.first.z && point->z <= box.last.z;
                                };
                                std::vector<ChunkCoord> snapshot_coords;
                                if (table != nullptr) {
                                    store.WaitForTxnSnapshotWrites(*table->snapshot);
                                    if (reserve_reply) lookup_capture.Add(SnapshotIndexCaptureBytes(
                                        AreaCellBound(selector, static_cast<std::size_t>(limit))));
                                    for (auto coord = first; coord; coord = cells.Next(*coord)) {
                                        snapshot_coords.push_back(*coord);
                                        if (*coord == window.last) break;
                                    }
                                }
                                index_page.emplace(ReadBlockIndexPage(owner, *plan, nullptr, &window, in_page,
                                    table ? &snapshot_coords : nullptr, read_only_index.owner != nullptr));
                            }
                            if (index_page && index_page->available() && !index_page->more) {
                                store.ThrowIfDurabilityPoisoned();
                                std::map<ChunkCoord, std::vector<std::uint32_t>> blocks;
                                for (const auto& candidate : index_page->candidates) {
                                    if (!candidate.effective) continue;
                                    const auto& pos = candidate.position;
                                    blocks[pos.coord].push_back(pos.block);
                                    if (blocks.size() > kBlockLookupReadChunks) {
                                        index_page->more = true;
                                        break;
                                    }
                                }
                                if (!table) indexed_blocks.emplace(std::move(blocks));
                            }
                            const auto scan = choose(index_page && index_page->available(), index_page && index_page->more);
                            if (scan.refused) return BlockLookupPlanError(scan.reason, *get.where);
                            if (!scan.reason.empty()) {
                                index_page.reset();
                                indexed_blocks.reset();
                            } else if (indexed_blocks) {
                                may_match = [&](const ChunkCoord& coord) { return indexed_blocks->contains(coord); };
                            }
                        } else {
                            explained.scan.reason = "end_of_area";
                        }
                    }
                    if (parsed.explain) {
                        // The walk makes this check for the read.
                        (void)detail::AreaCursor(selector);
                        return ExplainReply(StatementOf(line), layout, {}, explained);
                    }
                    const auto keep_blocks = [&](const ChunkCoord& coord, std::optional<ChunkRangeEntry>& entry) {
                        if (!entry || (!filter && !selection.blocks)) return;
                        const std::vector<std::uint32_t>* blocks = nullptr;
                        if (indexed_blocks) blocks = &indexed_blocks->at(coord);
                        else if (table && index_page && !table->writes.contains(coord) &&
                            (!table->blocks || !table->blocks->writes.contains(coord)))
                            blocks = index_page->SnapshotBlocks(coord, entry->version);
                        if (blocks) {
                            std::vector<std::uint8_t> present(entry->presence_bitmap.size(), 0U);
                            for (const auto block : *blocks)
                                if (block < layout.block_count() && BlockPresent(entry->presence_bitmap, block))
                                    SetBlockPresent(&present, block, true);
                            entry->presence_bitmap = std::move(present);
                        }
                        std::size_t kept = selection.blocks
                            ? ClipToBox(store.geometry(), *selection.blocks, coord, entry->presence_bitmap)
                            : 1U;
                        if (kept != 0U && filter)
                            kept = filter->Apply(coord, entry->payload, entry->presence_bitmap, entry->vars,
                                entry->chunk_columns.get());
                        if (kept == 0U) {
                            entry.reset();
                            return;
                        }
                        DropAbsentBlocks(store.geometry(), entry->presence_bitmap, &entry->payload, &entry->vars);
                    };
                    const auto budget = limits.max_area_response_bytes;
                    const auto too_large = [budget] {
                        return std::out_of_range("area response exceeds the " + std::to_string(budget) +
                            "-byte limit; request fewer chunks");
                    };
                    if (reserve_reply) {
                        // The chunks one reply may return.
                        const auto count = AreaCellBound(selector, static_cast<std::size_t>(limit));
                        const auto bytes = ChunkReplyCaptureBound(layout,
                            ChunkReplyStateBytes(store.geometry(), count, 96U, budget));
                        if (indexed_selection) lookup_capture.Add(bytes + BlockLookupWorkingBytes(store.geometry()));
                        else (*reserve_reply)(bytes);
                    }
                    std::vector<ChunkCoord> covered;
                    TxnAreaRead read;
                    TxnOverlayCharge overlay_charge;
                    std::optional<ChunkState> overlay;
                    if (table != nullptr) {
                        read.overlay = [&](const ChunkCoord& coord) {
                            return TxnAreaOverlay(*table, store, coord, overlay, overlay_charge);
                        };
                        read.covered = &covered;
                    }
                    ReplyParts reply;
                    std::size_t count = 0U;
                    std::size_t body_bytes = 0U;
                    // The framing around the rows is measured at every cell and
                    // built once, for the cells the page admitted.
                    const auto schema_version = layout.schema().version;
                    const auto prefix_bytes = [&](std::size_t cells) {
                        return AreaReplyPrefixBytes(get.with_schema, schema_version, paged, cells);
                    };
                    // Zero and one row have the same array-header width.
                    const auto single_prefix = prefix_bytes(0U);
                    std::size_t prefix_size = single_prefix;
                    std::size_t suffix_size = AreaReplySuffixBytes(paged, false, {}, get.dims);
                    ChunkCoord last_coord{};
                    bool last_more = false;
                    if (prefix_size > budget || suffix_size > budget - prefix_size) throw too_large();
                    // An entry that cannot fit an otherwise empty page ends a
                    // page that already admitted a cell, so the next page starts
                    // at it; as the first cell it is refused with its coordinate.
                    bool first_cell = true;
                    const std::function<void(std::size_t)> reserve_file = indexed_selection && reserve_reply
                        ? std::function<void(std::size_t)>([&](std::size_t bytes) { lookup_capture.FileBuffer(bytes); })
                        : std::function<void(std::size_t)>{};
                    std::optional<ScopedChunkReadCapture> capture;
                    if (reserve_file) capture.emplace(&reserve_file);
                    if (index_page) {
                        if (auto* hook = hook_.load(std::memory_order_acquire))
                            hook->Run(CommandEngineTestHook::Point::kBeforeIndexedBlockRecheck, get.table);
                    }
                    const auto visit_area = [&](const ChunkAreaVisitor& visitor) {
                        (void)store.VisitChunkArea(selector, get.after, static_cast<std::size_t>(limit), visitor,
                            true, table != nullptr ? table->snapshot.get() : nullptr, read, may_match);
                    };
                    const auto visit_cell =
                        [&](const ChunkCoord& coord, std::optional<ChunkRangeEntry>&& entry, bool more) {
                            keep_blocks(coord, entry);
                            const auto next_count = count + static_cast<std::size_t>(entry.has_value());
                            const auto next_prefix = prefix_bytes(next_count);
                            const auto next_suffix = AreaReplySuffixBytes(paged, more, coord, get.dims);
                            // A wider cursor can exceed the limit even for an empty cell.
                            if (next_suffix > budget - single_prefix) {
                                if (paged && !first_cell) return false;
                                throw too_large();
                            }
                            const auto row_budget = budget - single_prefix - next_suffix;
                            const auto framing_begin = reply.text().size();
                            const auto reject_row = [&] {
                                reply.text().resize(framing_begin);
                                return false;
                            };
                            const auto fits_page = [&](std::size_t row_bytes) {
                                return next_prefix <= budget && next_suffix <= budget - next_prefix &&
                                    body_bytes <= budget - next_prefix - next_suffix &&
                                    row_bytes <= budget - next_prefix - next_suffix - body_bytes;
                            };
                            const auto page_full = [&] {
                                if (!paged) throw too_large();
                                return reject_row();
                            };
                            std::size_t row_bytes = 0U;
                            if (entry) {
                                Protocol::AppendArrayHeader(reply.text(), static_cast<std::size_t>(get.dims) + 1U);
                                Protocol::AppendInteger(reply.text(), coord.x);
                                Protocol::AppendInteger(reply.text(), coord.y);
                                if (get.dims == 3U) Protocol::AppendInteger(reply.text(), coord.z);
                                const auto row_framing = reply.text().size() - framing_begin;
                                const bool private_state = table != nullptr &&
                                    (table->writes.contains(coord) ||
                                        (table->blocks && table->blocks->writes.contains(coord)));
                                ChunkState state{.version = store.ReportedVersion(entry->version), .payload = std::move(entry->payload),
                                    .presence_bitmap = std::move(entry->presence_bitmap), .vars = std::move(entry->vars), .written = true,
                                    .commit_time_ms = entry->commit_time_ms, .chunk_columns = std::move(entry->chunk_columns)};
                                if (scaled) state = ScaleChunkState(store.geometry(), *scaled, *scale, columns, state);
                                const SectionedChunkStateEncoding encoding(form_geometry, state, kVarMaxChunkBytesLimit, columns, scale);
                                const auto form_size = encoding.size();
                                const auto bulk_overhead = RespUnsignedBytes(form_size) + 2U;
                                if (row_framing + bulk_overhead > row_budget ||
                                    form_size > row_budget - row_framing - bulk_overhead) {
                                    if (paged && !first_cell) return reject_row();
                                    throw AreaEntryTooLargeError(coord, get.dims, budget,
                                        single_prefix + next_suffix + row_framing + bulk_overhead + form_size);
                                }
                                row_bytes = row_framing + bulk_overhead + form_size;
                                if (!fits_page(row_bytes)) return page_full();
                                reply.AppendBulk(encoding.Encode(private_state, row_budget - row_framing));
                            } else if (!fits_page(0U)) return page_full();
                            body_bytes += row_bytes;
                            first_cell = false;
                            count = next_count;
                            prefix_size = next_prefix;
                            suffix_size = next_suffix;
                            last_coord = coord;
                            last_more = more;
                            return true;
                        };
                    if (index_page && read_only_index.owner) {
                        ReadIndexedSnapshot([&] { visit_area(visit_cell); }, [&] { store.ValidateReadOnlyIndex(read_only_index); });
                    } else visit_area(visit_cell);
                    if (index_page) {
                        if (read_only_index.owner) {
                            store.RequireStoreStillOnDisk();
                            store.ValidateReadOnlyIndex(read_only_index);
                        } else if (!table) ValidateBlockIndexPage(*index_page);
                        store.ThrowIfDurabilityPoisoned();
                    }
                    overlay.reset();
                    overlay_charge.Reset();
                    if (table != nullptr) TxnRead(*session.transaction, *table, store, covered);
                    if (info != nullptr) info->chunks = count;
                    const auto prefix = AreaReplyPrefix(get.with_schema, schema_version, paged, count);
                    const auto suffix = AreaReplySuffix(paged, last_more, last_coord, get.dims);
                    // The page was admitted by these sizes.
                    if (prefix.size() != prefix_size || suffix.size() != suffix_size)
                        throw std::logic_error("area reply framing differs from its measured size");
                    reply.Prepend(prefix);
                    reply.text() += suffix;
                    return FinishReply(std::move(reply), continuation);
                },
                [&](const cql::Aggregate& aggregate) {
                    command_class = read_class(MetricsRegistry::CommandClass::kRange);
                    RequireRight(session, aggregate.table, Right::kRead);
                    const auto lease = session.transaction != nullptr ? TxnLease(session, aggregate.table)
                                                                      : AcquireNamedTable(session, aggregate.table, Right::kRead);
                    ChunkStore& store = lease.store();
                    RequireDimensions(store.geometry(), aggregate.dims);
                    Aggregator aggregator(store.geometry().layout(), aggregate.functions);
                    std::optional<BlockFilter> filter;
                    if (aggregate.where) filter.emplace(WhereFilter(store.geometry(), *aggregate.where, parameters));
                    const AreaSelection selection = SelectArea(store.geometry(), aggregate.around, aggregate.blocks,
                        aggregate.dims, {aggregate.x0, aggregate.y0, aggregate.z0},
                        {aggregate.x1, aggregate.y1, aggregate.z1}, aggregate.radius, aggregate.within);
                    const ChunkAreaSelector& selector = selection.chunks;
                    const auto& limits = store.query_limits();
                    const auto max_chunks = limits.max_area_chunks;
                    if (detail::AreaRequestedExceeds(selector, max_chunks))
                        throw std::invalid_argument("AGGREGATE covers at most " + std::to_string(max_chunks) +
                            " chunks; aggregate smaller areas and combine their results");
                    if (parsed.explain)
                        return ExplainReply(StatementOf(line), store.geometry().layout(), {}, {.statement = "AGGREGATE",
                            .table = aggregate.table, .where = aggregate.where.get(), .scan = {.reason = "statement_scans"}});
                    const auto budget = limits.max_area_response_bytes;
                    const auto too_large = [budget] {
                        return std::out_of_range("aggregate response exceeds the " + std::to_string(budget) +
                            "-byte limit; aggregate a smaller area or fewer functions");
                    };
                    // A row is its header, its coordinates and the results;
                    // a map entry is the function's name and its result.
                    const std::size_t row_bytes = 8U + 23U * aggregate.dims + aggregator.ResultBytesBound();
                    std::size_t map_bytes = 8U + aggregator.ResultBytesBound();
                    for (const auto& function : aggregate.functions)
                        map_bytes += cql::AggregateFunctionName(function).size() + 8U;
                    if (reserve_reply) {
                        const auto rows = AreaCellBound(selector, max_chunks);
                        (*reserve_reply)(std::min(budget, !aggregate.by_chunk ? map_bytes
                            : rows > budget / row_bytes ? budget : 8U + rows * row_bytes));
                    }
                    std::vector<ChunkCoord> covered;
                    TxnAreaRead read;
                    auto* table = session.transaction != nullptr ? &TxnTable(*session.transaction, aggregate.table) : nullptr;
                    TxnOverlayCharge overlay_charge;
                    std::optional<ChunkState> overlay;
                    if (table != nullptr) {
                        read.overlay = [&](const ChunkCoord& coord) {
                            return TxnAreaOverlay(*table, store, coord, overlay, overlay_charge);
                        };
                        read.covered = &covered;
                    }
                    std::string rows;
                    std::size_t row_count = 0U;
                    std::size_t chunks = 0U;
                    const auto page = store.VisitChunkArea(selector, std::nullopt, max_chunks,
                        [&](const ChunkCoord& coord, std::optional<ChunkRangeEntry>&& entry, bool) {
                            if (!entry) return true;
                            ++chunks;
                            if (aggregate.by_chunk) aggregator.Reset();
                            if (selection.blocks)
                                (void)ClipToBox(store.geometry(), *selection.blocks, coord, entry->presence_bitmap);
                            if (filter) (void)filter->Apply(coord, entry->payload, entry->presence_bitmap, entry->vars,
                                entry->chunk_columns.get());
                            aggregator.Add(entry->payload, entry->presence_bitmap, entry->vars);
                            if (!aggregate.by_chunk || aggregator.blocks() == 0U) return true;
                            Protocol::AppendArrayHeader(rows, aggregate.dims + aggregator.functions());
                            Protocol::AppendInteger(rows, coord.x);
                            Protocol::AppendInteger(rows, coord.y);
                            if (aggregate.dims == 3U) Protocol::AppendInteger(rows, coord.z);
                            aggregator.AppendResults(rows);
                            ++row_count;
                            if (rows.size() > budget) throw too_large();
                            return true;
                        }, aggregator.needs_vars() || (filter && filter->needs_vars()),
                        table != nullptr ? table->snapshot.get() : nullptr, read);
                    if (page.has_more) throw std::logic_error("AGGREGATE left cells of its selector unvisited");
                    if (info != nullptr) info->chunks = chunks;
                    std::string reply;
                    if (aggregate.by_chunk) {
                        Protocol::AppendArrayHeader(reply, row_count);
                        reply += rows;
                    } else {
                        Protocol::AppendMapHeader(reply, aggregator.functions());
                        for (std::size_t index = 0U; index < aggregator.functions(); ++index) {
                            Protocol::AppendBulk(reply, cql::AggregateFunctionName(aggregate.functions[index]));
                            aggregator.AppendResult(reply, index);
                        }
                    }
                    if (reply.size() > budget) throw too_large();
                    overlay.reset();
                    overlay_charge.Reset();
                    if (table != nullptr) TxnRead(*session.transaction, *table, store, covered);
                    return reply;
                },
                [&](const cql::CreateTable& create) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    change_directory(CatalogChange::kTable, create.table, [&] { RequireCreateRight(session, create.table); }, [&] {
                        cql::CreateTable plain = create;
                        const auto follower = TakeFollowerOption(plain);
                        if (follower) RequireReplication(session);
                        catalog_->RequireDiskRoom();
                        if (create.map) {
                            MigrationRequest change;
                            change.recorded = false;
                            change.kind = MigrationRequest::Kind::kCreate;
                            change.table = create.table;
                            change.map = create.map;
                            change.table_id = create.id;
                            change.if_not_exists = create.if_not_exists;
                            change.statement = StatementDigest(StatementOf(line));
                            // The flags of one server are no part of a definition that
                            // every group has to have.
                            change.definition = [&] {
                                auto definition = DefinitionFrom(plain, TableOptions{});
                                definition.follower_epoch = follower;
                                return definition;
                            };
                            (void)catalog_->ChangeSharded(change);
                            return;
                        }
                        (void)catalog_->Create(create.table, [&] {
                            auto definition = DefinitionFrom(plain, catalog_->default_options());
                            definition.follower_epoch = follower;
                            return definition;
                        }, create.if_not_exists);
                    });
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::AlterTable& alter) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    if (session.route.sharded || alter.at_definition)
                        return change_sharded(CatalogChange::kTable, alter.table,
                            [&](MigrationRequest& change) { FillAlterStep(alter, change); });
                    const auto require = [&] {
                        RequireRight(session, alter.table, Right::kAdmin);
                        // Grants move with the table: the new name must be one the user
                        // administers, through its name, a matching prefix or `*`.
                        if (const auto* rename = std::get_if<cql::RenameTable>(&alter.change))
                            RequireCreateRight(session, rename->new_name);
                    };
                    const auto kind = std::holds_alternative<cql::RenameTable>(alter.change) ? CatalogChange::kRename : CatalogChange::kTable;
                    change_directory(kind, alter.table, require, [&] { std::visit(
                        Overloaded{
                            [&](const cql::AddColumn& add) {
                                if (add.chunk_column) {
                                    (void)catalog_->ChangeChunkColumnsIfNeeded(alter.table, [&add](const TableSchema& current) -> std::optional<TableSchema> {
                                        if (add.if_not_exists && HasColumn(current, add.column.name)) return std::nullopt;
                                        return chunkdb::AddChunkColumn(current, ColumnFrom(add.column, current.next_column_id), true);
                                    });
                                    return;
                                }
                                (void)catalog_->ChangeColumnsIfNeeded(alter.table, [&add](const TableSchema& current) -> std::optional<TableSchema> {
                                    if (add.if_not_exists && HasColumn(current, add.column.name)) return std::nullopt;
                                    return chunkdb::AddColumn(current, ColumnFrom(add.column, current.next_column_id), true);
                                });
                            },
                            [&](const cql::DropColumn& drop) {
                                if (drop.chunk_column) {
                                    (void)catalog_->ChangeChunkColumnsIfNeeded(alter.table, [&drop](const TableSchema& current) -> std::optional<TableSchema> {
                                        if (drop.if_exists && !HasColumn(current, drop.column)) return std::nullopt;
                                        return chunkdb::DropChunkColumn(current, drop.column);
                                    });
                                    return;
                                }
                                (void)catalog_->ChangeColumnsIfNeeded(alter.table, [&drop](const TableSchema& current) -> std::optional<TableSchema> {
                                    if (drop.if_exists && !HasColumn(current, drop.column)) return std::nullopt;
                                    return chunkdb::DropColumn(current, drop.column);
                                });
                            },
                            [&](const cql::RenameColumn& rename) {
                                if (rename.chunk_column) {
                                    catalog_->ChangeChunkColumns(alter.table, [&rename](const TableSchema& current) {
                                        return chunkdb::RenameChunkColumn(current, rename.column, rename.new_name);
                                    });
                                    return;
                                }
                                catalog_->ChangeColumns(alter.table, [&rename](const TableSchema& current) {
                                    return chunkdb::RenameColumn(current, rename.column, rename.new_name);
                                });
                            },
                            [&](const cql::AlterColumnType& change) {
                                std::optional<Conversion> conversion = change.conversion;
                                if (!conversion.has_value()) {
                                    // A type that holds every value changes at
                                    // once; a narrower one after checking them.
                                    const auto table = catalog_->Require(alter.table);
                                    const auto info = table->Info();
                                    const auto at = std::find_if(
                                        info.schema.columns.begin(), info.schema.columns.end(),
                                        [&change](const Column& column) { return column.name == change.column; });
                                    if (at == info.schema.columns.end()) {
                                        throw std::invalid_argument("the table has no column " + change.column);
                                    }
                                    if (!HoldsEveryValue(at->type, change.type)) {
                                        catalog_->NarrowColumn(alter.table, change.column, change.type);
                                        return;
                                    }
                                    conversion = Conversion::kExact;
                                }
                                catalog_->ChangeColumns(alter.table, [&](const TableSchema& current) {
                                    return ChangeColumnType(current, change.column, change.type, *conversion);
                                });
                            },
                            [&](const cql::SetOption& set) {
                                catalog_->SetOptions(alter.table, OptionsFrom({set.option}));
                            },
                            [&](const cql::AlterColumnAttribute& attribute) {
                                if (attribute.change == cql::AlterColumnAttribute::Change::kDropNull) {
                                    // Only after checking every stored value.
                                    catalog_->DropColumnNull(alter.table, attribute.column);
                                    return;
                                }
                                catalog_->ChangeColumns(alter.table, [&attribute](const TableSchema& current) {
                                    return ChangeColumnAttributes(current, attribute.column, AttributesFrom(current, attribute));
                                });
                            },
                            [&](const cql::RenameTable& rename) {
                                std::stop_source cancelled;
                                const auto request_stop = [&] { cancelled.request_stop(); };
                                std::stop_callback shutdown(session.backup_cancelled, request_stop);
                                std::stop_callback statement(StatementStopToken(), request_stop);
                                catalog_->RenameTable(alter.table, rename.new_name, config_.users.get(), cancelled.get_token());
                            },
                            [&](const cql::AddCheck& add) {
                                // Only after evaluating it for every stored block.
                                catalog_->AddCheck(alter.table, [&add](const TableSchema& current) { return CheckFrom(add.check, current); });
                            },
                            [&](const cql::DropCheck& drop) {
                                (void)catalog_->ChangeColumnsIfNeeded(alter.table, [&drop](const TableSchema& current) -> std::optional<TableSchema> {
                                    if (drop.if_exists && !HasCheck(current, drop.name)) return std::nullopt;
                                    return chunkdb::DropCheck(current, drop.name);
                                });
                            },
                        },
                        alter.change); });
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::CreateIndex& create) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    if (session.route.sharded || create.at_definition) {
                        MigrationRequest change;
                        change.recorded = false;
                        change.kind = MigrationRequest::Kind::kCreateIndex;
                        change.cancelled = StatementStopToken();
                        change.table = create.table;
                        change.statement = StatementDigest(StatementOf(line));
                        change.at_definition = create.at_definition;
                        change.index = create.name;
                        change.index_column = create.column;
                        change.index_prefix = create.prefix;
                        change.if_not_exists = create.if_not_exists;
                        change_catalog(create.table, [&] { RequireRight(session, create.table, Right::kAdmin); },
                            [&] { catalog_->CreateShardedIndex(change, session.replication_term); });
                        return Protocol::SimpleString("OK");
                    }
                    // In a group only the publication takes its turn among the
                    // changes of the log, so the catalog enters it by itself.
                    change_catalog(create.table, [&] { RequireRight(session, create.table, Right::kAdmin); }, [&] {
                        catalog_->CreateIndex(create.table, create.name, create.column, create.if_not_exists,
                            [&](bool uncertain) { catalog_refresh.Publish(uncertain); }, create.prefix, session.replication_term);
                    });
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::DropIndex& drop) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    if (session.route.sharded || drop.at_definition)
                        return change_sharded(CatalogChange::kIndex, drop.table, [&](MigrationRequest& change) {
                            change.kind = MigrationRequest::Kind::kDropIndex;
                            change.index = drop.name;
                            change.if_exists = drop.if_exists;
                            change.at_definition = drop.at_definition;
                        });
                    change_directory(CatalogChange::kIndex, drop.table, [&] { RequireRight(session, drop.table, Right::kAdmin); }, [&] {
                        catalog_->DropIndex(drop.table, drop.name, drop.if_exists,
                            [&](bool uncertain) { catalog_refresh.Publish(uncertain); });
                    });
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::DropTable& drop) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    if (session.route.sharded || drop.id)
                        return change_sharded(CatalogChange::kTable, drop.table, [&](MigrationRequest& change) {
                            change.kind = MigrationRequest::Kind::kDrop;
                            change.if_exists = drop.if_exists;
                            change.table_id = drop.id;
                        });
                    change_directory(CatalogChange::kTable, drop.table, [&] { RequireRight(session, drop.table, Right::kAdmin); },
                        [&] { catalog_->Drop(drop.table, config_.users.get(), drop.if_exists); });
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::RecoverTable& recover) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    std::stop_source cancelled;
                    const auto request_stop = [&] { cancelled.request_stop(); };
                    std::stop_callback shutdown(session.backup_cancelled, request_stop);
                    std::stop_callback statement(StatementStopToken(), request_stop);
                    change_catalog(recover.table, [&] { RequireRight(session, recover.table, Right::kAdmin); },
                        [&] { catalog_->RecoverTable(recover.table, cancelled.get_token()); });
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::CompactTombstones& compact) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    auto name = compact.table;
                    if (session.route.range || compact.range) {
                        RequireRight(session, compact.table, Right::kAdmin);
                        const auto table = RequireNamedTable(session, compact.table, Right::kAdmin);
                        RequireRangeOf(table->part(), compact.range, compact.table);
                        name = table->name();
                    }
                    std::uint64_t floor = 0U;
                    change_catalog(compact.table, [&] { RequireRight(session, compact.table, Right::kAdmin); },
                        [&] { floor = catalog_->CompactTombstones(name, compact.before, session.replication_term); });
                    std::string reply;
                    Protocol::AppendInteger(reply, floor);
                    return reply;
                },
                [&](const cql::ShowTableStats& stats) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    // MONITOR sees every table, as SHOW STATUS lists them.
                    const auto needed = HasServerRight(session, ServerRight::kMonitor) ? std::nullopt : std::optional<Right>(Right::kRead);
                    if (needed) RequireRight(session, stats.table, *needed);
                    std::string reply;
                    std::filesystem::path dir;
                    StoreId epoch{};
                    std::optional<Geometry> geometry;
                    std::shared_ptr<Table> table;
                    Table::FeedCounts feeds;
                    // The directory is listed after the lease ends: an exclusive section
                    // waiting for the lease would stop every statement on the table.
                    {
                        const auto lease = AcquireNamedTable(session, stats.table, needed);
                        auto& store = lease.store();
                        RequireRangeOf(store.part(), stats.range, stats.table);
                        table = session.table;
                        feeds = table->CountFeeds(lease);
                        dir = store.data_dir();
                        epoch = store.store_id();
                        geometry.emplace(store.geometry());
                        const auto revision = store.CompletedRevision();
                        const auto coordinates = store.CoordinateStats();
                        const auto* const part = store.part();
                        Protocol::AppendMapHeader(reply, part != nullptr ? 23U : 22U);
                        if (part != nullptr) {
                            Protocol::AppendBulk(reply, "range");
                            Protocol::AppendInteger(reply, part->range);
                        }
                        Protocol::AppendBulk(reply, "epoch");
                        Protocol::AppendBulk(reply, StoreIdHex(epoch));
                        Protocol::AppendBulk(reply, "revision");
                        if (revision) Protocol::AppendInteger(reply, *revision);
                        else Protocol::AppendNull(reply);
                        Protocol::AppendBulk(reply, "dims");
                        Protocol::AppendInteger(reply, static_cast<std::uint64_t>(store.geometry().dims()));
                        Protocol::AppendBulk(reply, "chunks");
                        Protocol::AppendInteger(reply, coordinates.chunks);
                        Protocol::AppendBulk(reply, "present_blocks");
                        Protocol::AppendInteger(reply, coordinates.present_blocks);
                        Protocol::AppendBulk(reply, "tombstones");
                        Protocol::AppendInteger(reply, coordinates.tombstones);
                        Protocol::AppendBulk(reply, "retained_deletion_floor");
                        Protocol::AppendInteger(reply, coordinates.retained_deletion_floor);
                        Protocol::AppendBulk(reply, "loaded_chunks");
                        Protocol::AppendInteger(reply, static_cast<std::uint64_t>(store.ApproxLoadedChunkCount()));
                        Protocol::AppendBulk(reply, "cache_bytes");
                        Protocol::AppendInteger(reply, store.LoadedChunkBytes());
                        Protocol::AppendBulk(reply, "history_bytes");
                        Protocol::AppendInteger(reply, static_cast<std::uint64_t>(store.TxnHistoryBytes()));
                        Protocol::AppendBulk(reply, "open_transactions");
                        Protocol::AppendInteger(reply, static_cast<std::uint64_t>(store.OpenTransactionCount()));
                    }
                    if (auto* hook = hook_.load(std::memory_order_acquire))
                        hook->Run(CommandEngineTestHook::Point::kBeforeTableStatsListing, stats.table);
                    const auto files = ReadTableFileUsage(dir, stats.table, *geometry, epoch, /*include_totals=*/true);
                    const auto archive = catalog_->SampledWalArchiveUsage(epoch);
                    if (catalog_->Find(table->name()) != table)
                        throw TableNotFoundError("table '" + stats.table + "' changed while reading its file stats");
                    Protocol::AppendBulk(reply, "files");
                    Protocol::AppendInteger(reply, files.files);
                    Protocol::AppendBulk(reply, "disk_bytes");
                    Protocol::AppendInteger(reply, files.bytes);
                    Protocol::AppendBulk(reply, "image_bytes");
                    Protocol::AppendInteger(reply, files.image_bytes);
                    Protocol::AppendBulk(reply, "wal_bytes");
                    Protocol::AppendInteger(reply, files.wal_bytes);
                    Protocol::AppendBulk(reply, "archive_bytes");
                    Protocol::AppendInteger(reply, files.archive_bytes);
                    Protocol::AppendBulk(reply, "index_bytes");
                    Protocol::AppendInteger(reply, files.index_bytes);
                    Protocol::AppendBulk(reply, "slots");
                    Protocol::AppendInteger(reply, static_cast<std::uint64_t>(feeds.slots));
                    Protocol::AppendBulk(reply, "watches");
                    Protocol::AppendInteger(reply, static_cast<std::uint64_t>(feeds.watches));
                    Protocol::AppendBulk(reply, "feed_bytes");
                    Protocol::AppendInteger(reply, static_cast<std::uint64_t>(feeds.feed_bytes));
                    Protocol::AppendBulk(reply, "wal_archive_bytes");
                    if (archive.bytes) Protocol::AppendInteger(reply, *archive.bytes);
                    else Protocol::AppendNull(reply);
                    Protocol::AppendBulk(reply, "wal_archive_state");
                    Protocol::AppendBulk(reply, archive.state);
                    return reply;
                },
                [&](const cql::CheckTable& check) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    const auto needed = HasServerRight(session, ServerRight::kMonitor) ? std::nullopt : std::optional<Right>(Right::kAdmin);
                    if (needed) RequireRight(session, check.table, *needed);
                    // Before any listing: a read-only server leaves file checks to chunkdb_verify.
                    if (catalog_->access_mode() == AccessMode::kReadOnly)
                        throw std::invalid_argument("CHECK TABLE needs a server started without --read-only; use chunkdb_verify");
                    const auto stop = [&] {
                        if (session.backup_cancelled.stop_requested()) throw CheckTableShutdownError();
                        CheckStatementCancellation();
                    };
                    const std::function<void()> checkpoint = std::cref(stop);
                    StoreId epoch{};
                    std::filesystem::path dir;
                    std::optional<Geometry> geometry;
                    std::optional<detail::AreaCursor> area;
                    {
                        const auto lease = AcquireNamedTable(session, check.table, needed);
                        auto& store = lease.store();
                        RequireRangeOf(store.part(), check.range, check.table);
                        if (check.area) {
                            RequireDimensions(store.geometry(), check.area->dims);
                            area.emplace(*check.area);
                        }
                        epoch = store.store_id();
                        dir = store.data_dir();
                        geometry.emplace(store.geometry());
                    }
                    // Listed and checked one chunk per lease: a lease held for the
                    // whole table would make DDL, and every statement queued
                    // behind it, wait for the check.
                    auto coordinates = ChunkFileCoordinates(dir, *geometry, checkpoint);
                    if (area) std::erase_if(coordinates, [&](const ChunkCoord& coord) {
                        stop();
                        return !area->Contains(coord);
                    });
                    std::vector<std::pair<ChunkCoord, ChunkStore::ChunkFileDamage>> damaged;
                    std::uint64_t checked = 0U;
                    for (const auto& coord : coordinates) {
                        stop();
                        ReportStatementProgress({.files_done = checked, .files_total = coordinates.size()});
                        // The epoch ties this lease to the table checked above.
                        const auto lease = AcquireNamedTable(session, check.table, std::nullopt);
                        if (lease.store().store_id() != epoch)
                            throw std::runtime_error("table '" + check.table + "' was replaced during CHECK TABLE; run it again");
                        if (auto damage = lease.store().CheckChunkFiles(coord, checkpoint))
                            damaged.emplace_back(coord, std::move(*damage));
                        ++checked;
                    }
                    const auto dims = geometry->dims();
                    std::string reply;
                    Protocol::AppendMapHeader(reply, 2U);
                    Protocol::AppendBulk(reply, "chunks");
                    Protocol::AppendInteger(reply, checked);
                    Protocol::AppendBulk(reply, "damaged");
                    Protocol::AppendArrayHeader(reply, damaged.size());
                    for (const auto& [coord, damage] : damaged) {
                        stop();
                        Protocol::AppendMapHeader(reply, 4U);
                        Protocol::AppendBulk(reply, "chunk");
                        Protocol::AppendArrayHeader(reply, dims);
                        Protocol::AppendInteger(reply, coord.x);
                        Protocol::AppendInteger(reply, coord.y);
                        if (dims == 3U) Protocol::AppendInteger(reply, coord.z);
                        Protocol::AppendBulk(reply, "file");
                        Protocol::AppendBulk(reply, damage.path.generic_string());
                        Protocol::AppendBulk(reply, "code");
                        Protocol::AppendBulk(reply, damage.code);
                        Protocol::AppendBulk(reply, "detail");
                        Protocol::AppendBulk(reply, damage.detail);
                    }
                    stop();
                    return reply;
                },
                [&](const cql::ShowTables&) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    // Only the tables the user has a right on, fenced ones too. A
                    // sharded table counts once, by its own name.
                    std::set<std::string> listed;
                    for (const auto& info : catalog_->List())
                        if (!info.part) listed.insert(info.name);
                    for (const auto& fence : catalog_->Fences())
                        if (!ParsePartName(fence.table)) listed.insert(fence.table);
                    // The cluster has them, whether or not a range of them is here.
                    if (const auto* const routes = RoutesOf(session))
                        for (const auto& [name, _] : routes->records().tables) listed.insert(name);
                    std::vector<std::string> names;
                    for (const auto& name : listed) {
                        if (RightOnTable(session, name).has_value()) {
                            names.push_back(name);
                        }
                    }
                    std::string reply;
                    Protocol::AppendArrayHeader(reply, names.size());
                    for (const auto& name : names) {
                        Protocol::AppendBulk(reply, name);
                    }
                    return reply;
                },
                [&](const cql::Describe& describe) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    RequireRight(session, describe.table, Right::kRead);
                    if (session.route.sharded && !session.route.range) return DescribeSharded(session, describe.table);
                    if (session.transaction != nullptr) {
                        const auto lease = TxnLease(session, describe.table);
                        auto& table = TxnTable(*session.transaction, describe.table);
                        RequireRangeOf(table.table->part(), describe.range, describe.table);
                        auto reply = DescribeReply(table.table->Info(), &lease.store(), nullptr, true, table.snapshot.get());
                        session.transaction->Touch(table);
                        return reply;
                    }
                    const auto held = session.route.range ? PartName(describe.table, *session.route.range) : describe.table;
                    const auto fenced = [&]() -> std::optional<std::string> {
                        const auto fence = catalog_->Fence(held);
                        if (!fence || !fence->info) return std::nullopt;
                        RecheckRight(session, describe.table, Right::kRead);
                        return DescribeReply(*fence->info, nullptr, &fence->reason);
                    };
                    if (auto reply = fenced()) return std::move(*reply);
                    const auto table = RequireNamedTable(session, describe.table, Right::kRead);
                    RequireRangeOf(table->part(), describe.range, describe.table);
                    if (const auto lease = table->Acquire())
                        return DescribeReply(table->Info(/*include_build=*/true), &lease->store(), nullptr);
                    // Fenced or dropped since the first look.
                    if (auto reply = fenced()) return std::move(*reply);
                    throw TableNotFoundError("table '" + describe.table + "' does not exist");
                },
                [&](const cql::FlushWal&) {
                    command_class = MetricsRegistry::CommandClass::kBarrier;
                    if (const User* user = CurrentUser(session); config_.require_auth &&
                        (user == nullptr || !HasAnyGrant(*user, Right::kWrite))) {
                        throw PermissionDeniedError("WRITE", {}, "WRITE on a table");
                    }
                    // Every table: a connection may have written to several.
                    if (auto* writes = ManagedWrites()) writes->MakeAppliedDurable();
                    else catalog_->WalBarrier();
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::Ping&) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    return Protocol::SimpleString("PONG");
                },
                [&](const cql::Apply& apply) {
                    command_class = MetricsRegistry::CommandClass::kChunkWrite;
                    RequireReplication(session);
                    if (apply.kind == cql::Apply::Kind::kCatalog) {
                        command_class = MetricsRegistry::CommandClass::kAdmin;
                        const auto& frame = parameters[apply.push.index - 1U];
                        if (!frame) throw std::invalid_argument("the catalog push cannot be NULL");
                        std::string reply;
                        AppendAppliedPosition(reply, catalog_->ApplyCatalog(*frame));
                        return reply;
                    }
                    return ApplyPushes(parameters, apply.kind == cql::Apply::Kind::kGroup);
                },
                [&](const cql::Backup& backup) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    if (config_.require_auth && !HasServerRight(session, ServerRight::kBackup)) {
                        if (const User* user = CurrentUser(session); user == nullptr || !user->manages_users)
                            throw PermissionDeniedError("BACKUP or MANAGES USERS");
                    }
                    // An installed directory waits for this hold, and reads
                    // wait behind it, so a long copy must not keep it.
                    const auto linked = [publication] {
                        if (publication && publication->owns_lock()) publication->unlock();
                    };
                    try {
                        if (!backup.path) {
                            if (!backup_stream) throw std::invalid_argument("BACKUP STREAM requires a streaming connection");
                            backup_stream->Prepare([&] {
                                return catalog_->BackupStream({
                                    .cancelled = StatementStopToken(),
                                    .progress = [this](std::uint64_t files, std::uint64_t bytes, std::uint64_t total_files,
                                                    std::uint64_t total_bytes) {
                                        ReportStatementProgress({.files_done = files, .files_total = total_files,
                                            .bytes_done = bytes, .bytes_total = total_bytes});
                                        if (auto* hook = hook_.load(std::memory_order_acquire))
                                            hook->Run(CommandEngineTestHook::Point::kAfterBackupStreamProgress, {});
                                    },
                                    .shutdown = session.backup_cancelled,
                                    .linked = linked,
                                    .users = config_.users.get(),
                                });
                            });
                            return std::string{};
                        }
                        if (config_.backup_dir.empty())
                            throw std::invalid_argument("BACKUP is disabled: set --backup-dir <path>");
                        const auto target = ResolveBackupTarget(config_.backup_dir, *backup.path);
                        BackupOptions options;
                        std::stop_source cancelled;
                        const auto request_stop = [&] { cancelled.request_stop(); };
                        std::stop_callback shutdown(session.backup_cancelled, request_stop);
                        std::stop_callback statement(StatementStopToken(), request_stop);
                        options.cancelled = cancelled.get_token();
                        options.backup_directory = config_.backup_dir;
                        options.skip_damaged = backup.skip_damaged;
                        options.linked = linked;
                        options.users = config_.users.get();
                        std::string reply;
                        options.before_publish = [&](const BackupResult& result) {
                            if (reserve_reply) {
                                if (result.tables.size() > (std::numeric_limits<std::size_t>::max() - 1024U) / 512U)
                                    throw ReplyAdmissionError("backup reply bound overflows");
                                std::size_t reply_bound = 1024U + 512U * result.tables.size();
                                for (const auto& chunk : result.skipped) {
                                    const auto add = [&](std::size_t size) {
                                        if (size > std::numeric_limits<std::size_t>::max() - reply_bound)
                                            throw ReplyAdmissionError("backup reply bound overflows");
                                        reply_bound += size;
                                    };
                                    add(256U);
                                    add(chunk.table.size());
                                    add(chunk.file.generic_string().size());
                                    add(chunk.code.size());
                                    add(chunk.detail.size());
                                }
                                if (result.replication) reply_bound += 256U + result.replication->member.size();
                                (*reserve_reply)(reply_bound);
                            }
                            Protocol::AppendMapHeader(reply, 4U + (backup.skip_damaged ? 1U : 0U) + (result.replication ? 1U : 0U));
                            Protocol::AppendBulk(reply, "tables");
                            Protocol::AppendInteger(reply, static_cast<std::uint64_t>(result.tables.size()));
                            Protocol::AppendBulk(reply, "files");
                            Protocol::AppendInteger(reply, result.files_count);
                            Protocol::AppendBulk(reply, "bytes");
                            Protocol::AppendInteger(reply, result.bytes);
                            Protocol::AppendBulk(reply, "cuts");
                            Protocol::AppendArrayHeader(reply, result.tables.size());
                            for (const auto& cut : result.tables) {
                                Protocol::AppendMapHeader(reply, ParsePartName(cut.name) ? 4U : 3U);
                                AppendTableName(reply, "table", cut.name);
                                Protocol::AppendBulk(reply, "epoch");
                                Protocol::AppendBulk(reply, StoreIdHex(cut.epoch));
                                Protocol::AppendBulk(reply, "revision");
                                Protocol::AppendInteger(reply, cut.revision);
                            }
                            if (backup.skip_damaged) {
                                Protocol::AppendBulk(reply, "skipped");
                                Protocol::AppendArrayHeader(reply, result.skipped.size());
                            }
                            for (const auto& chunk : result.skipped) {
                                Protocol::AppendMapHeader(reply, ParsePartName(chunk.table) ? 6U : 5U);
                                AppendTableName(reply, "table", chunk.table);
                                Protocol::AppendBulk(reply, "chunk");
                                Protocol::AppendArrayHeader(reply, chunk.dims);
                                Protocol::AppendInteger(reply, chunk.coord.x);
                                Protocol::AppendInteger(reply, chunk.coord.y);
                                if (chunk.dims == 3U) Protocol::AppendInteger(reply, chunk.coord.z);
                                Protocol::AppendBulk(reply, "file");
                                Protocol::AppendBulk(reply, chunk.file.generic_string());
                                Protocol::AppendBulk(reply, "code");
                                Protocol::AppendBulk(reply, chunk.code);
                                Protocol::AppendBulk(reply, "detail");
                                Protocol::AppendBulk(reply, chunk.detail);
                            }
                            if (!result.replication) return;
                            Protocol::AppendBulk(reply, "replication");
                            Protocol::AppendMapHeader(reply, 4U);
                            Protocol::AppendBulk(reply, "group_id");
                            Protocol::AppendBulk(reply, StoreIdHex(result.replication->group));
                            Protocol::AppendBulk(reply, "member_id");
                            Protocol::AppendBulk(reply, result.replication->member);
                            Protocol::AppendBulk(reply, "term");
                            Protocol::AppendInteger(reply, result.replication->term);
                            Protocol::AppendBulk(reply, "index");
                            Protocol::AppendInteger(reply, result.replication->index);
                        };
                        (void)catalog_->BackupTo(target, options);
                        return reply;
                    } catch (const ReplicationWriteRefused& refused) {
                        // Its text is about a write, which a backup is not.
                        ReportBackupFailure(refused);
                        CheckStatementCancellation();
                        throw TableArgumentError(refused.reason(), "no backup was made: this member could not apply its "
                            "replication log, so its tables are no cut of it; restart the server or back up another member");
                    } catch (const std::exception& error) {
                        ReportBackupFailure(error);
                        CheckStatementCancellation();
                        throw;
                    }
                },
                [&](const cql::RestoreTable& restore) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    // MANAGES USERS or ADMIN on `*`: the backup may hold any table. BACKUP,
                    // the right BACKUP TO also takes, needs ADMIN on the new name as
                    // CREATE TABLE does: the restored table falls under its grants.
                    // Every check reads this one user: another CurrentUser call
                    // replaces it after a user change and frees it.
                    const User* user = CurrentUser(session);
                    if (auto* hook = hook_.load(std::memory_order_acquire))
                        hook->Run(CommandEngineTestHook::Point::kAfterRestoreUserRead, restore.name);
                    if (config_.require_auth && (user == nullptr || !user->manages_users) && !HasAdminOnEveryTable(user)) {
                        if (user == nullptr || !chunkdb::HasServerRight(*user, ServerRight::kBackup))
                            throw PermissionDeniedError("MANAGES USERS or ADMIN on * or (BACKUP and ADMIN on table)", restore.name,
                                "BACKUP, MANAGES USERS or ADMIN on *");
                        if (const auto right = RightOn(*user, restore.name); !right.has_value() || *right < Right::kAdmin)
                            throw PermissionDeniedError("ADMIN", restore.name);
                    }
                    if (config_.backup_dir.empty())
                        throw std::invalid_argument("RESTORE TABLE is disabled: set --backup-dir <path>");
                    catalog_->RequireDiskRoom();
                    TableRestoreRequest request;
                    request.backup = ResolveBackupSource(config_.backup_dir, restore.path);
                    request.table = restore.table;
                    request.name = restore.name;
                    request.allow_split = restore.allow_split;
                    std::stop_source cancelled;
                    const auto request_stop = [&] { cancelled.request_stop(); };
                    std::stop_callback shutdown(session.backup_cancelled, request_stop);
                    std::stop_callback statement(StatementStopToken(), request_stop);
                    request.cancelled = cancelled.get_token();
                    // SHOW CONNECTIONS lists the copy's progress.
                    request.progress = [&](std::uint64_t files, std::uint64_t bytes, std::uint64_t total_files,
                                           std::uint64_t total_bytes) {
                        ReportStatementProgress({.files_done = files, .files_total = total_files,
                            .bytes_done = bytes, .bytes_total = total_bytes});
                        if (auto* hook = hook_.load(std::memory_order_acquire))
                            hook->Run(CommandEngineTestHook::Point::kAfterRestoreProgress, restore.name);
                    };
                    const auto result = catalog_->RestoreTable(request);
                    std::string reply;
                    Protocol::AppendMapHeader(reply, result.split_transactions.empty() ? 6U : 7U);
                    Protocol::AppendBulk(reply, "table");
                    Protocol::AppendBulk(reply, result.name);
                    Protocol::AppendBulk(reply, "epoch");
                    Protocol::AppendBulk(reply, StoreIdHex(result.epoch));
                    Protocol::AppendBulk(reply, "parent_epoch");
                    Protocol::AppendBulk(reply, StoreIdHex(result.parent_epoch));
                    Protocol::AppendBulk(reply, "fork_revision");
                    Protocol::AppendInteger(reply, result.fork_revision);
                    Protocol::AppendBulk(reply, "files");
                    Protocol::AppendInteger(reply, result.files);
                    Protocol::AppendBulk(reply, "bytes");
                    Protocol::AppendInteger(reply, result.bytes);
                    if (!result.split_transactions.empty()) {
                        Protocol::AppendBulk(reply, "split_transactions");
                        Protocol::AppendArrayHeader(reply, result.split_transactions.size());
                        for (const auto txn : result.split_transactions) Protocol::AppendInteger(reply, txn);
                    }
                    return reply;
                },
                [&](const cql::PromoteTable& promote) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    std::stop_source cancelled;
                    const auto request_stop = [&] { cancelled.request_stop(); };
                    std::stop_callback shutdown(session.backup_cancelled, request_stop);
                    std::stop_callback statement(StatementStopToken(), request_stop);
                    std::string reply;
                    const auto describe = [&](const TablePromotionResult& result) {
                        if (auto* hook = hook_.load(std::memory_order_acquire))
                            hook->Run(CommandEngineTestHook::Point::kBeforePromotionReply, promote.table);
                        Protocol::AppendMapHeader(reply, 4U);
                        Protocol::AppendBulk(reply, "table");
                        Protocol::AppendBulk(reply, promote.table);
                        Protocol::AppendBulk(reply, "epoch");
                        Protocol::AppendBulk(reply, StoreIdHex(result.epoch));
                        Protocol::AppendBulk(reply, "parent_epoch");
                        Protocol::AppendBulk(reply, StoreIdHex(result.parent_epoch));
                        Protocol::AppendBulk(reply, "fork_revision");
                        Protocol::AppendInteger(reply, result.fork_revision);
                    };
                    change_catalog(promote.table, [&] { RequireRight(session, promote.table, Right::kAdmin); },
                        [&] { (void)catalog_->PromoteTable(promote.table, cancelled.get_token(), describe); });
                    return reply;
                },
                [&](const cql::SwapTables& swap) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    std::stop_source cancelled;
                    const auto request_stop = [&] { cancelled.request_stop(); };
                    std::stop_callback shutdown(session.backup_cancelled, request_stop);
                    std::stop_callback statement(StatementStopToken(), request_stop);
                    // Grants stay with names: each table moves under a name the user administers.
                    change_directory(CatalogChange::kSwap, swap.first, [&] {
                        RequireRight(session, swap.first, Right::kAdmin);
                        RequireRight(session, swap.second, Right::kAdmin);
                    }, [&] { catalog_->SwapTables(swap.first, swap.second, cancelled.get_token()); });
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::Begin& begin) {
                    std::unique_ptr<SessionTxnRequest> request;
                    if (begin.id.index != 0U) {
                        (void)catalog_->Requests();
                        request = std::make_unique<SessionTxnRequest>();
                        request->id = RequestIdParameter(begin.id, parameters);
                        request->transcript.AddStatement(StatementOf(line), parameters);
                    }
                    return TxnBegin(session, begin.read_only, TagParameter(begin.tag, parameters), std::move(request));
                },
                [&](const cql::ShowCommit& show) {
                    command_class = MetricsRegistry::CommandClass::kOther;
                    const TxnRequestHold::Key key{RequestUser(session), RequestIdParameter(show.id, parameters)};
                    const auto deadline = std::chrono::steady_clock::now() + config_.txn_max_duration;
                    auto found = catalog_->Requests().Find(key, deadline, StatementStopToken());
                    if (auto* writes = ManagedWrites(); writes && !found) {
                        // Its statement can have ended before its entry was decided.
                        writes->AwaitRequest(key, deadline);
                        found = catalog_->Requests().Find(key, deadline, StatementStopToken());
                    }
                    if (!found) return NullReply();
                    std::string reply;
                    Protocol::AppendMapHeader(reply, 3U);
                    Protocol::AppendBulk(reply, "txn");
                    Protocol::AppendInteger(reply, found->txn);
                    Protocol::AppendBulk(reply, "versions");
                    AppendTxnVersions(reply, *found);
                    Protocol::AppendBulk(reply, "durability");
                    Protocol::AppendBulk(reply, found->durability == CommitGroupDurability::kSynced ? "synced" : "relaxed");
                    return reply;
                },
                [&](const cql::Commit&) {
                    command_class = MetricsRegistry::CommandClass::kConditional;
                    if (info != nullptr && session.transaction != nullptr && session.transaction->writer != nullptr) {
                        info->chunks = session.transaction->written_chunks;
                        if (!session.transaction->multiple_writers)
                            info->table = session.transaction->writer->table->table_name();
                    }
                    return TxnCommit(session);
                },
                [&](const cql::Rollback&) {
                    EnterStatementDecision();
                    session.transaction.reset();
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::ScanChunks& scan) {
                    command_class = read_class(MetricsRegistry::CommandClass::kScan);
                    RequireRight(session, scan.table, Right::kRead);
                    const std::uint64_t limit = scan.limit.value_or(kMaxChunkScanLimit);
                    if (limit == 0U || limit > kMaxChunkScanLimit) {
                        throw std::invalid_argument(
                            "LIMIT must be between 1 and " + std::to_string(kMaxChunkScanLimit));
                    }
                    // Inside a transaction (only READ ONLY runs SCAN) the page
                    // reads the snapshot; SINCE follows the current changes.
                    if (session.transaction != nullptr && scan.since)
                        throw std::invalid_argument("SCAN CHUNKS SINCE does not run inside a transaction");
                    const auto lease = session.transaction != nullptr ? TxnLease(session, scan.table)
                                                                      : AcquireNamedTable(session, scan.table, Right::kRead);
                    const auto& geometry = lease.store().geometry();
                    RequireRangeOf(lease.store().part(), scan.range, scan.table);
                    if (scan.after) RequireDimensions(geometry, scan.dims);
                    if (scan.has_area) RequireDimensions(geometry, scan.area.dims);
                    const ChunkAreaSelector* area = scan.has_area ? &scan.area : nullptr;
                    if (!scan.with_data && !scan.columns.empty())
                        throw std::invalid_argument("SCAN COLUMNS requires WITH DATA");
                    const auto columns = ColumnsOf(geometry.layout(), scan.columns);
                    const ChunkCoord cursor =
                        scan.after.has_value() ? ChunkCoord{scan.after->first, scan.after->second, scan.after_z} : ChunkCoord{};
                    // A page with data retains chunk states up to the response byte limit.
                    if (reserve_reply && scan.with_data && !parsed.explain)
                        (*reserve_reply)(ChunkReplyCaptureBound(geometry.layout(),
                            ChunkReplyStateBytes(geometry, static_cast<std::size_t>(limit), 128U)));
                    // AREA seeks through the index. BLOCKS counts candidates
                    // in its chunk x range before reading the ones it covers.
                    std::optional<AreaSelection> block_selection;
                    std::optional<detail::AreaCursor> block_cells;
                    std::optional<BlockFilter> filter;
                    std::optional<ChunkScanFilter> scan_filter;
                    if (scan.where || scan.blocks) {
                        if (scan.where) filter.emplace(WhereFilter(geometry, *scan.where, parameters));
                        scan_filter.emplace();
                        if (scan.blocks) {
                            const auto& blocks = *scan.blocks;
                            RequireDimensions(geometry, blocks.dims);
                            block_selection = SelectArea(geometry, false, true, blocks.dims, blocks.first, blocks.last, 0, {});
                            const auto& chunks = block_selection->chunks;
                            block_cells.emplace(chunks);
                            scan_filter->x_range = std::make_pair(chunks.first.x, chunks.last.x);
                            scan_filter->covers = [&block_cells](const ChunkCoord& coord) {
                                return block_cells->Contains(coord);
                            };
                        }
                        // SINCE retains a changed identity with no matching
                        // blocks as null data so a consumer drops its copy.
                        scan_filter->needs_vars = filter && filter->needs_vars();
                        scan_filter->keep = [&](const ChunkCoord& coord, ChunkRangeEntry& state) {
                            if (state.presence_bitmap.empty()) return scan.since.has_value();
                            std::size_t kept = block_selection
                                ? ClipToBox(geometry, *block_selection->blocks, coord, state.presence_bitmap) : 1U;
                            if (kept != 0U && filter)
                                kept = filter->Apply(coord, state.payload, state.presence_bitmap, state.vars,
                                    state.chunk_columns.get());
                            if (kept == 0U) {
                                if (!scan.since) return false;
                                state.presence_bitmap.clear();
                                state.vars = ChunkVars{};
                                return true;
                            }
                            DropAbsentBlocks(geometry, state.presence_bitmap, &state.payload, &state.vars);
                            return true;
                        };
                    }
                    if (parsed.explain) {
                        // The scan makes this check for the read.
                        if (area) (void)detail::AreaCursor(*area);
                        return ExplainReply(StatementOf(line), geometry.layout(), {}, {.statement = "SCAN CHUNKS",
                            .table = scan.table, .where = scan.where.get(), .scan = {.reason = "statement_scans"}});
                    }
                    ChunkIdentityScanPage page;
                    try {
                        page = session.transaction != nullptr
                            ? lease.store().ScanChunkIdentitiesAt(*TxnTable(*session.transaction, scan.table).snapshot, scan.after.has_value(),
                                  cursor, static_cast<std::size_t>(limit), scan.with_data,
                                  scan_filter ? &*scan_filter : nullptr, area)
                            : lease.store().ScanChunkIdentities(scan.after.has_value(), cursor,
                                  static_cast<std::size_t>(limit), scan.since, scan.with_data,
                                  scan_filter ? &*scan_filter : nullptr, area);
                    } catch (const TombstoneHistoryLostError& error) {
                        const auto floor = std::to_string(error.retained_deletion_floor());
                        const auto epoch = StoreIdHex(lease.store().store_id());
                        if (const auto position = error.position())
                            return Protocol::Error("RESYNC_REQUIRED", "requested scan history is no longer retained",
                                {{"reason", "history_lost"}, {"floor", floor}, {"epoch", epoch}, {"current", std::to_string(*position)}});
                        return Protocol::Error("RESYNC_REQUIRED", "requested scan history is no longer retained",
                            {{"reason", "history_lost"}, {"floor", floor}, {"epoch", epoch}});
                    }
                    if (session.transaction != nullptr) TxnTable(*session.transaction, scan.table).touched = true;
                    if (info != nullptr) info->chunks = page.entries.size();
                    ReplyParts reply;
                    // WHERE and BLOCKS add `after`, since a page can end
                    // with identities they left out.
                    const bool filtered = scan.where || scan.blocks;
                    Protocol::AppendMapHeader(reply.text(), filtered ? 6U : 5U);
                    Protocol::AppendBulk(reply.text(), "chunks");
                    Protocol::AppendArrayHeader(reply.text(), page.entries.size());
                    for (auto& entry : page.entries) {
                        CheckStatementCancellation();
                        Protocol::AppendArrayHeader(reply.text(), static_cast<std::size_t>(geometry.dims()) + 1U + (scan.with_data ? 1U : 0U));
                        Protocol::AppendInteger(reply.text(), entry.coord.x);
                        Protocol::AppendInteger(reply.text(), entry.coord.y);
                        if (geometry.dims() == 3U) Protocol::AppendInteger(reply.text(), entry.coord.z);
                        const auto version = lease.store().ReportedVersion(entry.version);
                        Protocol::AppendInteger(reply.text(), version);
                        if (scan.with_data) {
                            if (entry.data) {
                                entry.data->version = version;
                                AppendChunkState(reply, geometry, *entry.data, columns, false);
                            } else Protocol::AppendNull(reply.text());
                        }
                        if (reply.size() > kMaxChunkRangeResponseBytes)
                            throw std::out_of_range("scan response exceeds its byte limit");
                    }
                    Protocol::AppendBulk(reply.text(), "more");
                    Protocol::AppendBoolean(reply.text(), page.has_more);
                    if (filtered) {
                        Protocol::AppendBulk(reply.text(), "after");
                        if (!page.has_more || !page.after) Protocol::AppendNull(reply.text());
                        else {
                            Protocol::AppendArrayHeader(reply.text(), geometry.dims());
                            Protocol::AppendInteger(reply.text(), page.after->x);
                            Protocol::AppendInteger(reply.text(), page.after->y);
                            if (geometry.dims() == 3U) Protocol::AppendInteger(reply.text(), page.after->z);
                        }
                    }
                    Protocol::AppendBulk(reply.text(), "epoch");
                    Protocol::AppendBulk(reply.text(), StoreIdHex(lease.store().store_id()));
                    Protocol::AppendBulk(reply.text(), "position");
                    if (page.position) Protocol::AppendInteger(reply.text(), *page.position);
                    else Protocol::AppendNull(reply.text());
                    Protocol::AppendBulk(reply.text(), "retained_deletion_floor");
                    Protocol::AppendInteger(reply.text(), page.retained_deletion_floor);
                    return FinishReply(std::move(reply), continuation);
                },
                [&](const cql::CreateUser& create) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    change_users([&] { RequireManagesUsers(session); }, [&] {
                        if (create.if_not_exists)
                            config_.users->Create(create.user, [&] { return VerifierFrom(create.verifier, parameters); },
                                                  create.manages_users, true, create.requires_channel_binding);
                        else config_.users->Create(create.user, VerifierFrom(create.verifier, parameters), create.manages_users,
                                                   false, create.requires_channel_binding);
                    });
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::AlterUser& alter) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    if (alter.verifier.has_value() || alter.added_verifier.has_value() || alter.drop_old_verifier) {
                        const auto verifier = [&] {
                            return VerifierFrom(alter.verifier ? *alter.verifier : *alter.added_verifier, parameters);
                        };
                        // A user may change their own password: the incarnation
                        // it logged in as, not a user created again under its name.
                        if (config_.require_auth && alter.user == session.user) {
                            const std::uint64_t incarnation = session.user_incarnation;
                            // Of itself it needs no right. The change checks
                            // that it is still the same user.
                            change_users([] {}, [&] {
                                const bool current = alter.verifier
                                    ? config_.users->SetOwnVerifier(alter.user, incarnation, verifier())
                                    : alter.added_verifier ? config_.users->AddOwnVerifier(alter.user, incarnation, verifier())
                                    : config_.users->DropOwnOldVerifier(alter.user, incarnation);
                                if (!current) throw UserDroppedError();
                            });
                            return Protocol::SimpleString("OK");
                        }
                        change_users([&] { RequireManagesUsers(session); }, [&] {
                            if (alter.verifier) config_.users->SetVerifier(alter.user, verifier());
                            else if (alter.added_verifier) config_.users->AddVerifier(alter.user, verifier());
                            else config_.users->DropOldVerifier(alter.user);
                        });
                        return Protocol::SimpleString("OK");
                    }
                    change_users([&] { RequireManagesUsers(session); }, [&] {
                        if (alter.max_connections || alter.statements_per_sec)
                            config_.users->SetLimits(alter.user, alter.max_connections, alter.statements_per_sec);
                        else if (alter.requires_channel_binding.has_value())
                            config_.users->SetRequiresChannelBinding(alter.user, *alter.requires_channel_binding);
                        else config_.users->SetManagesUsers(alter.user, *alter.manages_users);
                    });
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::DropUser& drop) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    change_users([&] { RequireManagesUsers(session); }, [&] { config_.users->Drop(drop.user, drop.if_exists); });
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::GrantRight& grant) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    change_users([&] { RequireManagesUsers(session); }, [&] {
                        // Inside catalog admission: a RENAME TO moving the
                        // table's grants sees this change before or after it.
                        catalog_->ChangeGrants([&] {
                            if (grant.revoke) {
                                config_.users->Revoke(grant.user, grant.table, grant.right, grant.server_rights);
                            } else {
                                config_.users->Grant(grant.user, grant.table, grant.right, grant.server_rights);
                            }
                        });
                    });
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::ShowUsers&) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    RequireManagesUsers(session);
                    const Users users = config_.users->Snapshot();
                    std::string reply;
                    Protocol::AppendArrayHeader(reply, users.users.size());
                    for (const auto& [name, user] : users.users) AppendUserMap(reply, name, user);
                    return reply;
                },
                [&](const cql::EnableFeature& enable) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    change_directory(CatalogChange::kFeature, {}, [&] { RequireRightOnEveryTable(session, Right::kAdmin); },
                        [&] { (void)catalog_->EnableFeature(enable.name); });
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::ShowReplicationGroup&) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    RequireMonitor(session);
                    std::string reply;
                    if (config_.waiting) {
                        config_.waiting->AppendStatus(reply);
                        return reply;
                    }
                    // The users of a group have one random secret, which no statement shows, but
                    // a backup has it. Whoever may take one and has only MONITOR could test
                    // guesses of a weak peer secret with these digests. ADMIN on `*` may change
                    // the members anyway. A member without its first copy has a secret of its own,
                    // so its digests would look like those of another peer secret. The copy
                    // brings the users before it clears `joining`. A key of zeros is no secret, and
                    // digests with it would be open to anybody's guesses.
                    const auto* const group = catalog_->replication_group();
                    std::optional<std::vector<std::string>> secrets;
                    if (group != nullptr && !group->joining.load() && config_.peer_secret && config_.users &&
                        (!config_.require_auth || HasAdminOnEveryTable(CurrentUser(session)))) {
                        const auto key = config_.users->Secret();
                        if (std::ranges::any_of(key, [](std::uint8_t byte) { return byte != 0U; }))
                            secrets = config_.peer_secret->Digests(key);
                    }
                    AppendReplicationGroup(reply, group, ReplicationGroupReply::kShow, secrets);
                    return reply;
                },
                [&](const cql::CreateCluster& create) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    change_directory(CatalogChange::kParts, {}, [&] { RequireRightOnEveryTable(session, Right::kAdmin); },
                        [&] { catalog_->CreateCluster(create.group, create.if_not_exists); });
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::CreateRangeMap& create) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    change_directory(CatalogChange::kParts, {}, [&] { RequireRightOnEveryTable(session, Right::kAdmin); },
                        [&] { catalog_->CreateRangeMap(create.map, create.dims, create.if_not_exists); });
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::ShowCluster&) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    RequireMonitor(session);
                    std::string reply;
                    AppendCluster(reply, *catalog_->Ranges(), catalog_->replication_group());
                    return reply;
                },
                [&](const cql::ClusterProbe&) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    if (!session.cluster_login)
                        return Protocol::Error("AUTH_FAILED", "a probe of the cluster requires a login with the cluster secret",
                            {{"reason", "cluster_required"}});
                    const auto* const group = catalog_->replication_group();
                    if (!group)
                        return Protocol::Error("INVALID_ARGUMENT", "this server is in no replication group",
                            {{"reason", "replication_fenced"}});
                    std::string reply;
                    AppendClusterProbe(reply, *group, *catalog_->Ranges());
                    return reply;
                },
                [&](const cql::ShowRangeMap& show) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    return RangeMapReply(session, show.map, show.table);
                },
                [&](const cql::ReplicationProbe&) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    if (!session.peer_login)
                        return Protocol::Error("AUTH_FAILED", "a probe requires a login with the peer secret",
                            {{"reason", "peer_required"}});
                    std::string reply;
                    if (config_.waiting) {
                        config_.waiting->AppendProbe(reply);
                        return reply;
                    }
                    const auto* group = catalog_->replication_group();
                    const auto directory = ReadDataDirManifest(catalog_->data_dir());
                    if (!group || !directory)
                        return Protocol::Error("INVALID_ARGUMENT", "this server is in no replication group",
                            {{"reason", "replication_fenced"}});
                    AppendReplicationProbe(reply, *group, directory->features.incompat);
                    return reply;
                },
                [&](const cql::ReplicationJoin& join) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    if (!session.peer_login)
                        return Protocol::Error("AUTH_FAILED", "a request to join requires a login with the peer secret",
                            {{"reason", "peer_required"}});
                    const auto* group = catalog_->replication_group();
                    if (!group)
                        return Protocol::Error("INVALID_ARGUMENT", "this server is in no replication group",
                            {{"reason", "replication_fenced"}});
                    auto answer = HandleReplicationJoin(*group, catalog_->data_dir(), join, parameters);
                    if (std::exchange(session.replication_join, answer) == answer && info != nullptr)
                        info->audit_event = nullptr;
                    return answer;
                },
                [&](const cql::AlterReplicationGroup& change) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    RequireRightOnEveryTable(session, Right::kAdmin);
                    const auto* group = catalog_->replication_group();
                    if (!group)
                        return Protocol::Error("INVALID_ARGUMENT", "this server is in no replication group",
                            {{"reason", "replication_fenced"}});
                    using Change = cql::AlterReplicationGroup::Change;
                    if (change.change == Change::kTransfer) {
                        HandoverRequest asked;
                        asked.term = session.replication_term;
                        asked.target = change.successor;
                        auto result = group->writes->HandOver(asked, session.backup_cancelled);
                        if (result.state == HandoverResult::State::kUnknown)
                            return Protocol::Error("OUTCOME_UNKNOWN", "another member was asked to lead and no new leader "
                                "is known yet; look at SHOW REPLICATION GROUP on the members", {{"stage", "replication_transfer"}});
                        if (result.state == HandoverResult::State::kFailed)
                            return Protocol::Error("INVALID_ARGUMENT", result.detail, {{"reason", result.reason}});
                        // Another voter won. A repeat there can still move it to the target.
                        if (change.successor && result.leader != *change.successor)
                            throw ReplicationWriteRefused("not_leader", std::move(result.leader), std::move(result.endpoint));
                        std::string reply;
                        Protocol::AppendMapHeader(reply, 3U);
                        Protocol::AppendBulk(reply, "leader_id");
                        Protocol::AppendBulk(reply, result.leader);
                        Protocol::AppendBulk(reply, "leader_endpoint");
                        Protocol::AppendBulk(reply, result.endpoint);
                        Protocol::AppendBulk(reply, "term");
                        Protocol::AppendInteger(reply, result.term);
                        return reply;
                    }
                    using Kind = MembershipChange::Kind;
                    MembershipChange asked;
                    asked.kind = change.change == Change::kAdd ? Kind::kAdd
                        : change.change == Change::kRemove ? Kind::kRemove : Kind::kReplace;
                    asked.member = change.member;
                    asked.successor = change.successor;
                    asked.configuration = change.configuration;
                    const auto proposal = group->election->Propose(session.replication_term, asked);
                    const auto reason = group->election->Result(proposal, true);
                    if (reason == "outcome_unknown")
                        return Protocol::Error("OUTCOME_UNKNOWN", "check the committed group membership",
                            {{"stage", "replication_membership"}});
                    if (!reason.empty())
                        return Protocol::Error("INVALID_ARGUMENT", "membership change refused", {{"reason", reason}});
                    return Protocol::SimpleString("OK");
                },
                [&](const cql::ReplicationRpc& rpc) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    if (!session.replication_peer)
                        return Protocol::Error("AUTH_FAILED", "replication control requires an admitted peer",
                            {{"reason", "peer_required"}});
                    const auto* group = catalog_->replication_group();
                    if (!group || !group->election->Status().enabled)
                        return Protocol::Error("INVALID_ARGUMENT", "replication elections are fenced",
                            {{"reason", "replication_fenced"}});
                    return HandleReplicationRpc(*group->election, *session.replication_peer, rpc, parameters);
                },
                [&](const cql::ReplicationPrepare& prepare) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    if (!session.replication_peer)
                        return Protocol::Error("AUTH_FAILED", "replication control requires an admitted peer",
                            {{"reason", "peer_required"}});
                    const auto* group = catalog_->replication_group();
                    if (!group)
                        return Protocol::Error("INVALID_ARGUMENT", "this member takes no offer of an index",
                            {{"reason", "replication_fenced"}});
                    return HandleReplicationPrepare(*group, *session.replication_peer, prepare, parameters);
                },
                [&](const cql::ReplicationHello& hello) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    const auto* group = catalog_->replication_group();
                    if (!group)
                        return Protocol::Error("INVALID_ARGUMENT", "replication peer admission is fenced",
                            {{"reason", "replication_fenced"}});
                    if (!session.peer_login)
                        return Protocol::Error("AUTH_FAILED", "replication control requires a login with the peer secret",
                            {{"reason", "peer_required"}});
                    std::string reply;
                    AppendReplicationGroup(reply, group, ReplicationGroupReply::kPeerHello);
                    const auto& record = parameters[hello.member.index - 1U];
                    const auto admitted = group->AdmitPeer(hello.group, hello.identity, hello.genesis,
                        record ? crypto::Bytes(*record) : std::span<const std::uint8_t>{}, session.replication_peer);
                    if (admitted == ReplicationGroup::Admission::kRemoved)
                        return Protocol::Error("AUTH_FAILED", "this member was removed from the group",
                            {{"reason", "member_removed"}});
                    if (admitted == ReplicationGroup::Admission::kMismatch)
                        return Protocol::Error("AUTH_FAILED", "peer identity or group does not match",
                            {{"reason", "peer_mismatch"}});
                    if (admitted == ReplicationGroup::Admission::kFull)
                        return Protocol::Error("BUSY", "too many members that this log does not name yet",
                            {{"reason", "peer_introductions"}});
                    if (admitted == ReplicationGroup::Admission::kDuplicate)
                        return Protocol::Error("INVALID_ARGUMENT", "a peer connection already holds this member",
                            {{"reason", "duplicate_peer"}});
                    return reply;
                },
                [&](const cql::ReplicationFetch& fetch) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    if (!session.replication_peer)
                        return Protocol::Error("AUTH_FAILED", "a directory copy requires an admitted peer",
                            {{"reason", "peer_required"}});
                    const auto* group = catalog_->replication_group();
                    if (!group)
                        return Protocol::Error("INVALID_ARGUMENT", "a directory copy is fenced",
                            {{"reason", "replication_fenced"}});
                    // An open connection outlives the removal of its member and
                    // a change of the peer secret.
                    if (auto refused = RefuseRemovedPeer(*group->election, *session.replication_peer))
                        return std::move(*refused);
                    if (!fetch.tree.empty()) {
                        const auto limit = std::min<std::uint64_t>(fetch.limit, kReplicationPieceBytes);
                        // Admit the piece before reading it.
                        if (reserve_reply) (*reserve_reply)(static_cast<std::size_t>(limit) + 512U);
                        return group->FetchTree(fetch.tree, fetch.record, fetch.offset, limit);
                    }
                    return group->FetchSnapshot(fetch.term, fetch.index, fetch.offset, session.replication_snapshot);
                },
                [&](const cql::ShowStatus&) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    RequireMonitor(session);
                    std::string reply;
                    const auto uptime = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started_);
                    const auto status = catalog_->FeatureStatus();
                    const auto flags = [&](const FeatureFlags& value) {
                        Protocol::AppendBulk(reply, "enabled");
                        std::size_t count = 0U;
                        for (const auto& feature : kFeatureRegistry)
                            if ((value.incompat & feature.incompat) != 0U) ++count;
                        Protocol::AppendArrayHeader(reply, count);
                        for (const auto& feature : kFeatureRegistry)
                            if ((value.incompat & feature.incompat) != 0U) Protocol::AppendBulk(reply, feature.name);
                        Protocol::AppendBulk(reply, "compat"); Protocol::AppendInteger(reply, static_cast<std::uint64_t>(value.compat));
                        Protocol::AppendBulk(reply, "ro_compat"); Protocol::AppendInteger(reply, static_cast<std::uint64_t>(value.ro_compat));
                        Protocol::AppendBulk(reply, "incompat"); Protocol::AppendInteger(reply, static_cast<std::uint64_t>(value.incompat));
                    };
                    const auto readable = static_cast<std::size_t>(std::count_if(status.tables.begin(), status.tables.end(),
                        [](const auto& table) { return table.features.has_value(); }));
                    // The archive key is there only while WAL archiving is on.
                    const auto archive = catalog_->ArchiveStatus();
                    const auto txn = catalog_->last_txn_.load();
                    Protocol::AppendMapHeader(reply, (archive ? 9U : 8U) + (txn ? 1U : 0U));
                    Protocol::AppendBulk(reply, "version"); Protocol::AppendBulk(reply, config_.server_version);
                    Protocol::AppendBulk(reply, "uptime_ms"); Protocol::AppendInteger(reply, static_cast<std::uint64_t>(uptime.count()));
                    Protocol::AppendBulk(reply, "read_only"); Protocol::AppendBoolean(reply, catalog_->access_mode() == AccessMode::kReadOnly);
                    Protocol::AppendBulk(reply, "directory"); Protocol::AppendMapHeader(reply, 4U); flags(status.directory);
                    const auto header = [&](const std::string& name, std::size_t fields) {
                        const auto part = ParsePartName(name);
                        Protocol::AppendMapHeader(reply, fields + (part ? 1U : 0U));
                        AppendTableName(reply, "name", name);
                    };
                    // Tables whose features can be read; `fenced` lists the others.
                    Protocol::AppendBulk(reply, "tables"); Protocol::AppendArrayHeader(reply, readable);
                    for (const auto& table : status.tables) {
                        if (!table.features) continue;
                        header(table.name, 9U);
                        // A frozen table is fenced too; its slots' durable frontier stopped with it.
                        const bool frozen = table.frontier_frozen && table.fence;
                        Protocol::AppendBulk(reply, "state");
                        Protocol::AppendBulk(reply, frozen ? "frozen" : table.fence ? "fenced" : "ok");
                        Protocol::AppendBulk(reply, "reason");
                        if (frozen) Protocol::AppendBulk(reply, "its slots' durable frontier stopped because " + *table.fence);
                        else if (table.fence) Protocol::AppendBulk(reply, *table.fence);
                        else Protocol::AppendNull(reply);
                        flags(*table.features);
                        Protocol::AppendBulk(reply, "role"); Protocol::AppendBulk(reply, table.follower ? "follower" : "primary");
                        Protocol::AppendBulk(reply, "epoch"); Protocol::AppendBulk(reply, StoreIdHex(*table.epoch));
                    }
                    Protocol::AppendBulk(reply, "fenced"); Protocol::AppendArrayHeader(reply, status.tables.size() - readable);
                    for (const auto& table : status.tables) {
                        if (table.features) continue;
                        if (!table.fence) throw std::logic_error("a table without features must be fenced");
                        header(table.name, 2U);
                        Protocol::AppendBulk(reply, "reason"); Protocol::AppendBulk(reply, *table.fence);
                    }
                    Protocol::AppendBulk(reply, "activation_pending"); Protocol::AppendBoolean(reply, status.activation_pending);
                    if (archive) {
                        Protocol::AppendBulk(reply, "archive");
                        Protocol::AppendMapHeader(reply, 6U);
                        Protocol::AppendBulk(reply, "mode"); Protocol::AppendBulk(reply, archive->mode);
                        Protocol::AppendBulk(reply, "last_seal_ms"); Protocol::AppendInteger(reply, archive->last_seal_ms);
                        Protocol::AppendBulk(reply, "last_txn"); Protocol::AppendInteger(reply, archive->last_txn);
                        Protocol::AppendBulk(reply, "error");
                        if (archive->error) Protocol::AppendBulk(reply, *archive->error); else Protocol::AppendNull(reply);
                        Protocol::AppendBulk(reply, "staged_bytes"); Protocol::AppendInteger(reply, archive->staged_bytes);
                        Protocol::AppendBulk(reply, "tables"); Protocol::AppendArrayHeader(reply, archive->tables.size());
                        for (const auto& table : archive->tables) {
                            Protocol::AppendMapHeader(reply, 3U);
                            Protocol::AppendBulk(reply, "name"); Protocol::AppendBulk(reply, table.name);
                            Protocol::AppendBulk(reply, "revision"); Protocol::AppendInteger(reply, table.revision);
                            Protocol::AppendBulk(reply, "time_bound_ms"); Protocol::AppendInteger(reply, table.time_bound_ms);
                        }
                    }
                    if (txn) {
                        Protocol::AppendBulk(reply, "txn");
                        Protocol::AppendInteger(reply, txn);
                    }
                    Protocol::AppendBulk(reply, "applied_catalog");
                    if (const auto position = catalog_->AppliedCatalog()) AppendAppliedPosition(reply, *position);
                    else Protocol::AppendNull(reply);
                    return reply;
                },
                [&](const cql::ShowAppliedCatalog&) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    RequireReplication(session);
                    const auto position = catalog_->AppliedCatalog();
                    std::string reply;
                    if (position) AppendAppliedPosition(reply, *position);
                    else Protocol::AppendNull(reply);
                    return reply;
                },
                [&](const cql::ShowMetrics&) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    RequireMonitor(session);
                    return HandleMetrics();
                },
                [&](const cql::ReloadTls&) {
                    command_class = MetricsRegistry::CommandClass::kAdmin;
                    RequireRightOnEveryTable(session, Right::kAdmin);
                    std::lock_guard lock(tls_reload_mutex_);
                    if (!tls_reload_) {
                        throw std::invalid_argument("this server has no TLS listener to reload");
                    }
                    tls_reload_();
                    return Protocol::SimpleString("OK");
                },
            },
            parsed.statement);
    } catch (const TransactionConflictError& e) {
        // The transaction ended without writing anything. A COMMIT closed
        // it; after any other statement it answers CONFLICT until COMMIT or
        // ROLLBACK.
        std::string reply = ErrorReply(e);
        if (session.transaction != nullptr) {
            session.transaction->Abort(reply);
        }
        return reply;
    } catch (const UserDroppedError& e) {
        session.close_after_reply = true;
        return ErrorReply(e);
    } catch (const std::exception& e) {
        return ErrorReply(e);
    }
}


SessionTransaction::SessionTransaction(TxnBudget* budget, std::chrono::steady_clock::time_point started)
    : budget(budget), started(started) {
    std::lock_guard lock(budget->mutex);
    entry = budget->open.insert(budget->open.end(), this);
}

void SessionTransaction::Touch(SessionTxnTable& table, bool writing) noexcept {
    table.touched = true;
    if (!writing) return;
    if (writer != nullptr && writer != &table) multiple_writers = true;
    writer = &table;
}

void SessionTransaction::SetMessage(std::optional<FeedMessage> value) noexcept {
    message = std::move(value);
    message_table = writer;
}

SessionTransaction::~SessionTransaction() {
    std::lock_guard lock(budget->mutex);
    for (auto& [_, table] : tables) {
        table.writes.clear();
        table.blocks.reset();
    }
    budget->open.erase(entry);
    budget->bytes.fetch_sub(bytes);
}

SessionTransaction::Released SessionTransaction::Detach(std::string reply) {
    // Charged storage must be destroyed while its transaction account lives.
    for (auto& [_, table] : tables) {
        if (!table.blocks) continue;
        std::erase_if(table.writes, [](const auto& entry) {
            return detail::ChunkVarsStorageAccess::Policy(entry.second.vars).get() != nullptr;
        });
        table.blocks.reset();
    }
    multiple_writers = false;
    writer = nullptr;
    message_table = nullptr;
    written_chunks = 0;
    read_chunks = 0;
    Released released{std::exchange(tables, {}), std::exchange(message, std::nullopt)};
    budget->bytes.fetch_sub(bytes);
    bytes = 0U;
    aborted = std::move(reply);
    return released;
}

TransactionConflictError CommandEngine::TxnDurationConflict() const {
    return TransactionConflictError(
        TxnConflictReason::kDuration,
        "the transaction ran longer than " + std::to_string(config_.txn_max_duration.count()) + " ms");
}

bool CommandEngine::TxnPastDuration(const SessionTransaction& txn, std::chrono::steady_clock::time_point now) const {
    return std::chrono::duration_cast<std::chrono::milliseconds>(now - txn.started) >= config_.txn_max_duration;
}

bool CommandEngine::TxnHoldsBudget(const SessionTransaction& txn) {
    return txn.captured && !txn.aborted.has_value();
}

bool CommandEngine::TxnStatementStart(SessionState& session) {
    SessionTransaction* const txn = session.transaction.get();
    if (txn == nullptr) {
        return false;
    }
    const bool expired = TxnPastDuration(*txn, std::chrono::steady_clock::now());
    std::string reply = expired ? ErrorReply(TxnDurationConflict()) : std::string{};
    // Destroyed after the mutex is released.
    SessionTransaction::Released released;
    // Ended under the mutex, like EndExpiredTransactions, so a write that
    // finds the budget full sees the bytes released once it holds it.
    std::lock_guard lock(txn_budget_.mutex);
    if (expired && TxnHoldsBudget(*txn)) {
        released = txn->Detach(std::move(reply));
    }
    txn->in_statement = true;
    return true;
}

void CommandEngine::TxnStatementDone(SessionState& session, bool started) noexcept {
    // COMMIT and ROLLBACK destroy the transaction, which unregisters it.
    if (!started || session.transaction == nullptr) {
        return;
    }
    std::lock_guard lock(txn_budget_.mutex);
    session.transaction->in_statement = false;
}

void CommandEngine::EndExpiredTransactions() {
    const auto now = std::chrono::steady_clock::now();
    const std::string reply = ErrorReply(TxnDurationConflict());
    // The snapshots and private copies of the ended transactions, destroyed
    // after the mutex is released.
    std::vector<SessionTransaction::Released> released;
    // While this holds the mutex no session starts a statement on its
    // transaction or destroys it.
    std::lock_guard lock(txn_budget_.mutex);
    for (SessionTransaction* txn : txn_budget_.open) {
        // A statement using the transaction changes it without the mutex:
        // check `in_statement` first.
        if (!txn->in_statement && TxnHoldsBudget(*txn) && TxnPastDuration(*txn, now)) {
            released.push_back(txn->Detach(reply));
        }
    }
}

std::string CommandEngine::ReplaceWatchAreas(SessionState& session, const std::vector<FeedArea>& areas) const {
    if (session.slot_watch)
        return Protocol::Error("INVALID_ARGUMENT", "a slot watch keeps the areas of its slot", {{"reason", "slot_filters"}});
    if (session.catalog_watch) return Protocol::Error("INVALID_ARGUMENT", "WATCH CATALOG has no areas");
    if (!session.watch) return Protocol::Error("INVALID_ARGUMENT", "no watch is open");
    if (const auto& part = session.watch_part) {
        // A watch gets no change of another range, so an area there would look quiet.
        const auto* const routes = RoutesOf(session);
        const auto& group = catalog_->replication_group()->membership.group;
        if (routes == nullptr || !routes->Reads(part->range, group))
            return ErrorReply(RangeRoutes::Refusal(*catalog_->Ranges(), group, part->range, /*writes=*/false));
        for (const auto& area : areas)
            if (!part->box.Contains(RangeBox{area.first, area.last}))
                return ErrorReply(RangeRefusedError("cross_range", "the watch follows range " + std::to_string(part->range) +
                    ", and an area leaves it; the areas stay as they were"));
    }
    FeedPosition position;
    try {
        position = session.watch->SetAreas(areas);
    } catch (const std::invalid_argument& error) {
        // The watch keeps its areas.
        return ErrorReply(error);
    }
    std::string reply;
    Protocol::AppendMapHeader(reply, 2U);
    Protocol::AppendBulk(reply, "epoch");
    Protocol::AppendBulk(reply, StoreIdHex(position.epoch));
    Protocol::AppendBulk(reply, "revision");
    Protocol::AppendInteger(reply, position.revision);
    return reply;
}

const std::string& CommandEngine::RequestUser(const SessionState& session) const noexcept {
    static const std::string anonymous;
    return config_.require_auth ? session.user : anonymous;
}

TxnRequestHold CommandEngine::AdmitWrite(const SessionState& session, std::string_view line, const std::string& id,
    std::span<const std::optional<std::string>> parameters, const std::string* tag) const {
    CommitRequestFingerprint transcript;
    transcript.AddStatement(StatementOf(line), parameters);
    return catalog_->Requests().Admit({.user = RequestUser(session), .id = {id.begin(), id.end()},
        .fingerprint = transcript.Finish(tag != nullptr ? std::optional(crypto::Bytes(*tag)) : std::nullopt)},
        std::chrono::steady_clock::now() + config_.txn_max_duration, StatementStopToken());
}

TxnRequestHold CommandEngine::AdmitCommit(const SessionState& session, const SessionTransaction& txn) const {
    const auto& id = txn.request->id;
    const auto& transcript = txn.request->transcript;
    // A statement never ran or its frames were cut off while they drained, so
    // a repeat cannot be told from another transaction.
    if (!txn.request->comparable())
        throw TableArgumentError("id_transcript",
            "a statement of this transaction was refused before it ran, so its ID cannot be compared; nothing was written");
    return catalog_->Requests().Admit({.user = RequestUser(session), .id = {id.begin(), id.end()},
        .fingerprint = transcript.Finish(txn.tag ? std::optional(crypto::Bytes(*txn.tag)) : std::nullopt)},
        std::chrono::steady_clock::now() + config_.txn_max_duration, StatementStopToken());
}

ReplicationWrites* CommandEngine::ManagedWrites() const noexcept {
    const auto* group = catalog_->replication_group();
    return group ? group->writes.get() : nullptr;
}

std::optional<CommitGroupDecision> CommandEngine::CommitReplicated(SessionState& session, ReplicationWrites& writes,
    std::vector<TxnGroupTable> tables, std::chrono::milliseconds remaining, const CommitRequestBinding* request,
    const std::string* source) const {
    std::vector<std::string> written;
    for (const auto& table : tables)
        if (table.writer) written.push_back(table.name);
    const std::function<void()> require = [&] {
        for (const auto& table : written) RequireRight(session, table, Right::kWrite);
        if (source) RequireRight(session, *source, Right::kRead);
    };
    const StageCheck at_stage(require);
    return writes.Commit(std::move(tables), remaining, request, session.replication_term);
}

void CommandEngine::CommitEdit(SessionState& session, ChunkStore& store, const std::string& table,
    const TxnRequestHold* once, bool publishes_message, TxnGroupEdit& edit) {
    std::vector<TxnGroupTable> tables;
    tables.push_back(TxnGroupTable{.store = &store, .snapshot = nullptr, .name = table, .reads = {}, .writer = true,
        .publishes_message = publishes_message, .edit = &edit});
    const auto* request = once ? &once->request() : nullptr;
    if (auto* writes = ManagedWrites())
        (void)CommitReplicated(session, *writes, std::move(tables), config_.txn_max_duration, request);
    else (void)catalog_->CommitTxnGroup(std::move(tables), config_.txn_max_duration, request);
}

std::string CommandEngine::TxnBegin(SessionState& session, bool read_only, const std::string* tag,
    std::unique_ptr<SessionTxnRequest> request) {
    if (session.transaction != nullptr) {
        throw std::invalid_argument("a transaction is already open; COMMIT or ROLLBACK it first");
    }
    auto transaction = std::make_unique<SessionTransaction>(&txn_budget_, std::chrono::steady_clock::now());
    transaction->read_only = read_only;
    transaction->request = std::move(request);
    if (!read_only) {
        if (tag != nullptr) transaction->tag = *tag;
        else transaction->tag = session.hello_options.default_tag;
    }
    EnterStatementDecision();
    session.transaction = std::move(transaction);
    return Protocol::SimpleString("OK");
}

std::chrono::milliseconds CommandEngine::TxnRemaining(const SessionTransaction& txn) const {
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - txn.started);
    if (elapsed >= config_.txn_max_duration) throw TxnDurationConflict();
    return std::min(config_.txn_max_duration - elapsed, kMaxTxnDuration);
}

SessionTxnTable& CommandEngine::TxnTable(SessionTransaction& txn, const std::string& table) {
    const auto found = txn.tables.find(table);
    if (found == txn.tables.end())
        throw TransactionConflictError(TxnConflictReason::kTableChanged,
            "table '" + table + "' was not present in the transaction snapshot");
    return found->second;
}

Table::Lease CommandEngine::LeaseTxnEntry(const SessionTransaction& txn, const SessionTxnTable& entry) {
    if (entry.unavailable) std::rethrow_exception(entry.unavailable);
    const auto remaining = TxnRemaining(txn);
    auto lease = catalog_->AcquireTxnTable({entry.table, entry.snapshot.get()},
        std::chrono::steady_clock::now() + remaining, StatementStopToken());
    // A private copy can serve the entire statement without a history read.
    lease.store().RequireRegisteredTxnSnapshot(*entry.snapshot);
    return lease;
}

Table::Lease CommandEngine::TxnLease(SessionState& session, const std::string& table) {
    auto& txn = *session.transaction;
    const auto& entry = TxnTable(txn, table);
    auto lease = LeaseTxnEntry(txn, entry);
    RequireRoutedChunks(session, table, *entry.table);
    return lease;
}

Table::Lease CommandEngine::WriteLease(SessionState& session, const std::string& table, std::string_view verb) {
    if (session.transaction != nullptr) {
        auto lease = TxnLease(session, table);
        RequireLocalWrites(lease.store(), table, verb);
        return lease;
    }
    auto lease = AcquireNamedTable(session, table, Right::kWrite);
    RequireLocalWrites(lease.store(), table, verb);
    catalog_->RequireDiskRoom(session.table.get());
    return lease;
}

namespace {
[[nodiscard]] std::invalid_argument TxnReadChunksError(std::size_t limit) {
    return std::invalid_argument("a transaction reads at most " + std::to_string(limit) + " chunks");
}
}

void CommandEngine::RequireTxnPointReadRoom(
    const SessionTransaction& txn, const SessionTxnTable& table, const ChunkCoord& coord) const {
    const auto limit = catalog_->query_limits().txn_max_read_chunks;
    if (!txn.read_only && txn.read_chunks >= limit && !table.read_set.contains(coord) &&
        (!table.blocks || !table.blocks->reads.contains(coord)))
        throw TxnReadChunksError(limit);
}

void CommandEngine::RequireTxnReadRoom(const SessionTransaction& txn, const SessionTxnTable& source,
    std::span<const ChunkCoord> reads, const SessionTxnTable* target, std::span<const TxnChunkWrite> writes) const {
    const auto read = [](const SessionTxnTable& table, const ChunkCoord& coord) {
        return table.read_set.contains(coord) || (table.blocks && table.blocks->reads.contains(coord));
    };
    std::size_t added = 0U;
    for (const auto& coord : reads) added += read(source, coord) ? 0U : 1U;
    for (const auto& write : writes) {
        // In one table the statement can read what it writes.
        const bool counted = target == nullptr && std::binary_search(reads.begin(), reads.end(), write.coord);
        added += counted || read(target ? *target : source, write.coord) ? 0U : 1U;
    }
    const auto limit = catalog_->query_limits().txn_max_read_chunks;
    if (txn.read_chunks > limit || added > limit - txn.read_chunks) throw TxnReadChunksError(limit);
}

std::optional<ChunkState> CommandEngine::TxnBlockOverlay(SessionTxnTable& table, ChunkStore& store, ChunkCoord coord,
    TxnOverlayCharge& charge) {
    if (!table.blocks) return std::nullopt;
    const auto write = table.blocks->writes.find(coord);
    if (write == table.blocks->writes.end()) return std::nullopt;
    const auto& geometry = store.geometry();
    const auto& rows = table.blocks->deltas.rows();
    const auto first = rows.lower_bound({coord, 0U});
    const auto& before = first->second.before;
    const auto& defaults = geometry.default_chunk_columns();
    const auto metadata = write->second.written && before.chunk_metadata_bytes == 0U && defaults
        ? defaults->bytes.size() : before.chunk_metadata_bytes;
    // OverlayTxnBlockRow makes the bitmaps for the first unset time.
    bool unset = false;
    for (auto it = first; !unset && it != rows.end() && it->first.chunk == coord; ++it)
        unset = std::any_of(it->second.after.cells.begin(), it->second.after.cells.end(),
            [](const TxnBlockCell& cell) { return cell.unset; });
    charge.Reserve(table.blocks->memory, geometry.ChunkPayloadBytes() + ChunkPresenceBitmapBytes(geometry) + metadata +
        (unset ? geometry.layout().UnsetTimeBytes() : 0U));
    charge.SetPolicy(detail::ChunkStoragePolicy::Create(MakeTxnBlockStorageAccount(table.blocks->memory)));
    auto state = store.ReadChunkStateAt(*table.snapshot, coord, charge.policy());
    for (auto it = first; it != rows.end() && it->first.chunk == coord; ++it) {
        if (it->second.action != TxnBlockAction::kObserve)
            OverlayTxnBlockRow(geometry.layout(), state, it->first.index, it->second.after);
    }
    state.written = write->second.written;
    if (state.written && !state.chunk_columns) state.chunk_columns = defaults;
    return state;
}

const ChunkState* CommandEngine::TxnAreaOverlay(SessionTxnTable& table, ChunkStore& store, ChunkCoord coord,
    std::optional<ChunkState>& scratch, TxnOverlayCharge& charge) {
    scratch.reset();
    charge.Reset();
    const auto own = table.writes.find(coord);
    if (own != table.writes.end()) return &own->second;
    scratch = TxnBlockOverlay(table, store, coord, charge);
    return scratch ? &*scratch : nullptr;
}

std::string CommandEngine::GetBlocksByValue(SessionState& session, const cql::GetBlockValues& get,
    std::span<const std::optional<std::string>> parameters, const std::function<void(std::size_t)>* reserve_reply,
    std::optional<std::string_view> explain) {
    RequireRight(session, get.table, Right::kRead);
    auto* txn = session.transaction.get();
    const auto lease = txn != nullptr ? TxnLease(session, get.table) : AcquireNamedTable(session, get.table, Right::kRead);
    auto& store = lease.store();
    const auto& geometry = store.geometry();
    const auto& layout = geometry.layout();
    RequireRangeOf(store.part(), get.range, get.table);
    auto* table = txn != nullptr ? &TxnTable(*txn, get.table) : nullptr;
    const auto limit = get.limit.value_or(kBlockLookupRows);
    if (limit == 0U || limit > kBlockLookupRows)
        throw std::invalid_argument("GET BLOCKS lookup LIMIT must be between 1 and 1024");
    const auto columns = ColumnsOf(layout, get.columns);
    const auto column_count = columns.empty() ? layout.schema().columns.size() : columns.size();
    BlockLookupCapture lookup_capture(reserve_reply);
    if (reserve_reply)
        lookup_capture.Add(BlockReplyCaptureBound(layout, columns, columns.empty()) +
            BlockLookupFilterBytes(*get.where, parameters));
    auto filter = WhereFilter(geometry, *get.where, parameters);
    const bool with_vars = filter.needs_vars() || (columns.empty() ? layout.has_var_columns() :
        std::any_of(columns.begin(), columns.end(), [&](const auto column) { return layout.FixedColumnAt(column) == nullptr; }));
    const auto after = get.after ? std::optional(DecodeLookupCursor(store, *get.after)) : std::nullopt;

    const auto definitions = store.index_definitions_
        ? std::span<const TableIndexDefinition>(*store.index_definitions_) : std::span<const TableIndexDefinition>{};
    std::string_view no_plan;
    const auto plan = filter.IndexPlan(definitions, [&](std::size_t bytes) { lookup_capture.Add(bytes); }, &no_plan);
    BlockIndexPage index_page;
    ReadOnlyIndexLookup read_only_index;
    const bool scan_cursor = after && after->index_id == 0U;
    const bool indexed_cursor = after && !scan_cursor;
    // An indexed cursor continues only on the index it came from.
    const bool cursor_fits = !indexed_cursor || (plan && after->index_id == plan->index_id && after->prefix == plan->prefix &&
        after->column_id == layout.schema().columns[plan->column].id &&
        after->position.key.empty() == (table != nullptr));
    if (indexed_cursor && cursor_fits && !table && (after->position.key.size() != plan->key_bytes ||
        (plan->prefix != 0U && !IsPrefixIndexKey(after->position.key, plan->prefix))))
        throw std::invalid_argument("invalid GET BLOCKS lookup cursor key");
    const bool index_fits = plan && !scan_cursor && cursor_fits;
    TableSecondaryIndexes* owner = nullptr;
    if (index_fits) {
        owner = store.secondary_indexes_.get();
        if (store.access_mode() == AccessMode::kReadOnly) {
            read_only_index = store.OpenReadOnlyIndex(plan->index_id);
            owner = read_only_index.owner.get();
        }
    }
    const auto choose = [&](bool serves, bool over_limit) {
        return ChooseScan({.planned = plan && !scan_cursor, .indexed_cursor = indexed_cursor, .serves = serves,
            .over_limit = over_limit, .allow_scan = get.allow_scan});
    };
    if (explain) {
        // A current page ends at its limit and returns a cursor. A page of a
        // transaction cannot.
        return ExplainReply(*explain, layout, definitions, {.statement = "GET BLOCKS", .table = get.table,
            .where = get.where.get(), .index = plan ? &*plan : nullptr,
            .scan = choose(index_fits && IndexServes(owner, *plan, read_only_index.owner != nullptr), false),
            .detail = scan_cursor ? "AFTER continues a page that was a scan"
                : cursor_fits ? no_plan : "AFTER continues a page of an index that this read cannot use",
            .may_exceed_limit = table != nullptr});
    }

    const auto* snapshot = table ? table->snapshot.get() : nullptr;
    const auto start = after ? after->position.coord : ChunkCoord{};
    std::vector<ChunkCoord> coords;
    bool coordinate_more = false;
    const auto collect_coords = [&] {
        if (snapshot != nullptr) store.WaitForTxnSnapshotWrites(*snapshot);
        else (void)store.CompletedRevision();
        const auto index = store.CoordinateIndexForArea(snapshot);
        if (index == nullptr) throw std::logic_error("the snapshot's coordinate index is unavailable");
        auto page = snapshot != nullptr
            ? index->SnapshotPage(after.has_value(), start, kBlockLookupReadChunks + 1U, snapshot->version())
            : index->Page(after.has_value(), start, kBlockLookupReadChunks + 1U);
        coordinate_more = page.more;
        coords = std::move(page.coords);
        const auto add_own = [&](const auto& writes) {
            auto it = after ? writes.upper_bound(start) : writes.begin();
            for (std::size_t i = 0U; i <= kBlockLookupReadChunks && it != writes.end(); ++i, ++it)
                coords.push_back(it->first);
        };
        if (table != nullptr) {
            add_own(table->writes);
            if (table->blocks) add_own(table->blocks->writes);
        }
        if (after && after->position.block + 1U < layout.block_count()) coords.push_back(start);
        std::sort(coords.begin(), coords.end());
        coords.erase(std::unique(coords.begin(), coords.end()), coords.end());
    };
    bool collected = false;
    if (owner && table) {
        if (reserve_reply) lookup_capture.Add(BlockLookupIndexCaptureBytes(true, plan->key_bytes) +
            SnapshotIndexCaptureBytes(3U * (kBlockLookupReadChunks + 1U) + 1U));
        collect_coords();
        collected = true;
        const auto window = coords.empty() ? IndexChunkWindow{} : IndexChunkWindow{coords.front(), coords.back()};
        index_page = ReadBlockIndexPage(owner, *plan, nullptr, &window, [&](const IndexEntry& pos) {
            return (!after || pos.coord != start || pos.block > after->position.block) &&
                std::binary_search(coords.begin(), coords.end(), pos.coord);
        }, &coords);
    } else if (owner) {
        if (reserve_reply) lookup_capture.Add(BlockLookupIndexCaptureBytes(false, plan->key_bytes));
        index_page = ReadBlockIndexPage(owner, *plan, after ? &after->position : nullptr,
            nullptr, {}, nullptr, read_only_index.owner != nullptr);
    }
    const auto scan = choose(index_page.available(), table && index_page.more);
    if (scan.refused) return BlockLookupPlanError(scan.reason, *get.where);
    // A transaction past its limit goes on as a scan. Its indexed pages
    // already use scan order.
    if (!scan.reason.empty()) index_page = {};

    const auto budget = store.query_limits().max_area_response_bytes;
    const auto response_limit = [] {
        return Protocol::Error("OUT_OF_RANGE", "a GET BLOCKS lookup page exceeds the response byte limit; request fewer columns",
            {{"reason", "response_limit"}});
    };
    BlockLookupCursor last;
    std::size_t key_bytes = 0U;
    if (index_page.available()) {
        store.ThrowIfDurabilityPoisoned();
        last.index_id = plan->index_id;
        last.column_id = layout.schema().columns[plan->column].id;
        last.prefix = plan->prefix;
        if (!table) key_bytes = plan->key_bytes;
    }
    // The cursor's encoded size depends only on the plan.
    const auto cursor_bytes = (kLookupCursorFixedBytes + key_bytes + 2U) / 3U * 4U;
    const auto framing = [&](std::size_t count, bool more) {
        // %3, bulk "rows", its array header, bulk "more", a bool, bulk "after", cursor or null.
        return 4U + 10U + RespUnsignedBytes(count) + 10U + 4U + 11U +
            (more ? RespUnsignedBytes(cursor_bytes) + cursor_bytes + 2U : 3U);
    };
    if (framing(0U, false) > budget) return response_limit();
    if (reserve_reply) lookup_capture.Add(BlockLookupWorkingBytes(geometry));

    std::string rows;
    std::size_t count = 0U;
    bool first_row_too_large = false;
    bool terminal_only = false;
    const auto page_at_limit = [&] { return count == limit && !terminal_only; };
    const std::function<void(std::size_t)> reserve_file = [&](std::size_t bytes) { lookup_capture.FileBuffer(bytes); };
    const ScopedChunkReadCapture capture(reserve_reply ? &reserve_file : nullptr);
    const auto append = [&](const IndexEntry& position, const auto& state, bool more) {
        const auto block = position.block;
        if (block >= layout.block_count() || state.presence_bitmap.empty() || !BlockPresent(state.presence_bitmap, block))
            return true;
        const auto point = LookupBlockPoint(geometry, position.coord, block);
        if (!point || !filter.Matches(position.coord, block, state.payload, state.vars)) return true;
        // A committed unlisted run can shadow an older layer. An old key
        // cannot return a row twice or move its cursor position.
        if (!table && index_page.available() && !filter.MatchesIndexKey(*plan, position.key)) return true;
        if (terminal_only) {
            first_row_too_large = true;
            return false;
        }
        const auto values = columns.empty() ? DecodeBlockColumns(layout, state.payload, state.vars, block)
            : DecodeBlockSlots(layout, state.payload, state.vars, block, columns);
        std::string head;
        Protocol::AppendArrayHeader(head, geometry.dims() + column_count);
        Protocol::AppendInteger(head, point->x);
        Protocol::AppendInteger(head, point->y);
        if (geometry.dims() == 3U) Protocol::AppendInteger(head, point->z);
        const auto refuse = [&] {
            first_row_too_large = count == 0U;
            return false;
        };
        const auto terminal_frame = framing(count + 1U, false);
        if (terminal_frame > budget || rows.size() > budget - terminal_frame ||
            head.size() > budget - terminal_frame - rows.size()) return refuse();
        auto remaining = budget - terminal_frame - rows.size() - head.size();
        for (std::size_t slot = 0U; slot < column_count; ++slot) {
            CheckStatementCancellation();
            const auto bytes = ValueReplyBytes(values[columns.empty() ? slot : columns[slot]]);
            if (bytes > remaining) return refuse();
            remaining -= bytes;
        }
        const auto wanted = budget - terminal_frame - remaining;
        if (more && framing(count + 1U, true) - terminal_frame > remaining) {
            if (count != 0U) return false;
            // The first row fits only on a terminal page. Finish the
            // bounded candidate walk to prove there is no next match.
            terminal_only = true;
        }
        if (wanted > rows.capacity()) {
            const auto doubled = rows.capacity() > budget / 2U ? budget : rows.capacity() * 2U;
            const auto capacity = std::max(wanted, doubled);
            if (reserve_reply) lookup_capture.Reply(capacity);
            rows.reserve(capacity);
        }
        rows += head;
        for (std::size_t slot = 0U; slot < column_count; ++slot)
            Protocol::AppendValue(rows, values[columns.empty() ? slot : columns[slot]]);
        ++count;
        return true;
    };

    std::vector<ChunkCoord> covered;
    bool more = false;
    ChunkRangeEntry loaded;
    if (index_page.available()) {
        if (auto* hook = hook_.load(std::memory_order_acquire))
            hook->Run(CommandEngineTestHook::Point::kBeforeIndexedBlockRecheck, get.table);
    }
    if (index_page.available() && !table) {
        if (read_only_index.owner) store.ValidateReadOnlyIndex(read_only_index);
        const auto& candidates = index_page.candidates;
        std::optional<ChunkCoord> loaded_coord;
        bool present = false;
        more = index_page.more;
        std::size_t chunk_reads = 0U;
        for (std::size_t i = 0U; i < candidates.size(); ++i) {
            CheckStatementCancellation();
            const auto& candidate = candidates[i];
            const auto& pos = candidate.position;
            const bool remaining = i + 1U < candidates.size() || index_page.more;
            if (candidate.effective && (!loaded_coord || *loaded_coord != pos.coord)) {
                if (chunk_reads == kBlockLookupReadChunks) {
                    more = true;
                    break;
                }
                ++chunk_reads;
                loaded_coord = pos.coord;
                loaded = {};
                const auto read = [&] { return store.ReadPopulatedChunkStateNoCache(pos.coord, &loaded, with_vars); };
                present = read_only_index.owner
                    ? ReadIndexedSnapshot(read, [&] { store.ValidateReadOnlyIndex(read_only_index); }) : read();
                if (present) filter.PrepareChunk(loaded.chunk_columns.get());
            }
            if (candidate.effective && present && !append(pos, loaded, remaining)) {
                more = true;
                break;
            }
            last.position = pos;
            if (page_at_limit()) {
                more = remaining;
                break;
            }
        }
        if (read_only_index.owner) {
            store.RequireStoreStillOnDisk();
            store.ValidateReadOnlyIndex(read_only_index);
        } else ValidateBlockIndexPage(index_page);
        store.ThrowIfDurabilityPoisoned();
    } else {
        if (!collected) collect_coords();
        std::optional<ChunkState> overlay;
        TxnOverlayCharge overlay_charge;
        std::size_t chunks = 0U;
        std::size_t positions = 0U;
        bool full = false;
        more = coordinate_more;
        for (auto it = coords.begin(); it != coords.end(); ++it) {
            if (chunks == kBlockLookupReadChunks || positions == kBlockLookupCandidates || page_at_limit()) {
                more = true;
                break;
            }
            CheckStatementCancellation();
            ++chunks;
            const auto& coord = *it;
            if (txn != nullptr && !txn->read_only) covered.push_back(coord);
            const auto* own = table != nullptr ? TxnAreaOverlay(*table, store, coord, overlay, overlay_charge) : nullptr;
            loaded = {};
            const bool present = own != nullptr || store.ReadPopulatedChunkStateNoCache(coord, &loaded, with_vars, snapshot);
            if (!present) {
                last.position = {.coord = coord, .block = static_cast<std::uint32_t>(layout.block_count() - 1U)};
                continue;
            }
            filter.PrepareChunk((own != nullptr ? own->chunk_columns : loaded.chunk_columns).get());
            const auto* blocks = own == nullptr && table && index_page.available()
                ? index_page.SnapshotBlocks(coord, loaded.version) : nullptr;
            const bool more_chunks = coordinate_more || std::next(it) != coords.end();
            const auto begin = after && coord == start ? after->position.block + 1U : 0U;
            for (std::size_t block = begin; block < layout.block_count(); ++block) {
                if (positions == kBlockLookupCandidates || page_at_limit()) {
                    full = true;
                    break;
                }
                CheckStatementCancellation();
                ++positions;
                const IndexEntry pos{.coord = coord, .block = static_cast<std::uint32_t>(block)};
                const bool remaining = more_chunks || block + 1U < layout.block_count();
                if ((!blocks || std::binary_search(blocks->begin(), blocks->end(), pos.block)) &&
                    !(own != nullptr ? append(pos, *own, remaining) : append(pos, loaded, remaining))) {
                    full = true;
                    break;
                }
                last.position = pos;
            }
            if (full) {
                more = true;
                break;
            }
        }
        overlay.reset();
        overlay_charge.Reset();
        if (snapshot != nullptr) store.RequireRegisteredTxnSnapshot(*snapshot);
        if (store.access_mode() == AccessMode::kReadOnly) store.RequireStoreStillOnDisk();
    }

    if (first_row_too_large || framing(count, more) > budget - rows.size()) return response_limit();
    std::string reply;
    reply.reserve(framing(count, more) + rows.size());
    Protocol::AppendMapHeader(reply, 3U);
    Protocol::AppendBulk(reply, "rows");
    Protocol::AppendArrayHeader(reply, count);
    reply += rows;
    Protocol::AppendBulk(reply, "more");
    Protocol::AppendBoolean(reply, more);
    Protocol::AppendBulk(reply, "after");
    if (more) Protocol::AppendBulk(reply, EncodeLookupCursor(store, last));
    else Protocol::AppendNull(reply);
    CheckStatementCancellation();
    if (table != nullptr) TxnRead(*txn, *table, store, covered, /*decide=*/true);
    return reply;
}

void CommandEngine::TxnRead(SessionTransaction& txn, SessionTxnTable& table, ChunkStore& store,
    std::span<const ChunkCoord> coords, bool decide) {
    // COMMIT of a READ ONLY transaction checks no chunk: no read set, no
    // read limit.
    if (txn.read_only) {
        if (decide && !table.touched) EnterStatementDecision();
        table.touched = true;
        return;
    }
    const auto limit = catalog_->query_limits().txn_max_read_chunks;
    auto count = txn.read_chunks;
    std::set<ChunkCoord, ChunkCoordLess> additions;
    for (const auto& coord : coords) {
        if (table.read_set.contains(coord) || additions.contains(coord)) continue;
        if (!table.blocks || !table.blocks->reads.contains(coord)) {
            if (count >= limit) throw TxnReadChunksError(limit);
            ++count;
        }
        additions.insert(coord);
    }
    // Build the entire promotion before publishing any part of an area read.
    std::size_t charged = 0U;
    struct ReleaseOnFailure {
        SessionTransaction& txn;
        std::size_t& charged;
        ~ReleaseOnFailure() {
            if (charged == 0U) return;
            txn.bytes -= charged;
            txn.budget->bytes.fetch_sub(charged);
        }
    } release{txn, charged};
    std::map<ChunkCoord, ChunkState, ChunkCoordLess> promoted;
    if (table.blocks) {
        for (const auto& coord : additions) {
            TxnOverlayCharge charge;
            if (auto state = TxnBlockOverlay(table, store, coord, charge)) {
                promoted.emplace(coord, std::move(*state));
                charged += charge.bytes();
                charge.Transfer();
            }
        }
    }
    if (decide && (!additions.empty() || !table.touched)) EnterStatementDecision();
    if (table.blocks) {
        for (const auto& coord : additions) {
            table.blocks->reads.erase(coord);
            table.blocks->writes.erase(coord);
            table.blocks->deltas.ForgetRows(coord);
        }
    }
    table.writes.merge(promoted);
    table.read_set.merge(additions);
    txn.read_chunks = count;
    txn.Touch(table);
    charged = 0U;
}

namespace {

[[nodiscard]] std::invalid_argument TxnWrittenChunksError(std::size_t limit) {
    return std::invalid_argument("a transaction writes at most " + std::to_string(limit) + " chunks");
}

[[nodiscard]] std::invalid_argument TxnMaxBytesError(std::size_t bytes, std::size_t limit) {
    return std::invalid_argument(
        "the transaction would take " + std::to_string(bytes) + " bytes, more than --txn-max-bytes (" +
        std::to_string(limit) + ")");
}

[[nodiscard]] std::invalid_argument TxnTotalBytesError(std::size_t limit) {
    return std::invalid_argument(
        "open transactions hold more than --txn-total-bytes (" + std::to_string(limit) +
        ") for snapshots and changes; try again later");
}

struct SnapshotBudgetFull final : std::invalid_argument {
    explicit SnapshotBudgetFull(std::size_t limit) : std::invalid_argument(TxnTotalBytesError(limit)) {}
};

}  // namespace

void CommandEngine::CaptureTxnTables(SessionState& session, SessionTransaction& txn, std::optional<std::uint64_t> range) {
    const User* user = CurrentUser(session);
    struct Reservation {
        TxnBudget& budget;
        std::size_t bytes = 0U;
        ~Reservation() { budget.bytes.fetch_sub(bytes); }
    };
    const auto capture = [&] {
        Reservation reserved{txn_budget_};
        const auto reserve_entry = [&](const std::string& name) {
            if (config_.require_auth && (!user || !RightOn(*user, name))) return false;
            const auto amount = SessionTransaction::SnapshotTableBytes(name);
            if (amount > config_.txn_max_bytes || reserved.bytes > config_.txn_max_bytes - amount)
                throw std::invalid_argument("the transaction's snapshot would exceed --txn-max-bytes (" +
                    std::to_string(config_.txn_max_bytes) + ")");
            if (!txn_budget_.TryReserve(amount, config_.txn_total_bytes))
                throw SnapshotBudgetFull(config_.txn_total_bytes);
            reserved.bytes += amount;
            return true;
        };
        SessionTransaction::Tables tables;
        for (auto& captured : catalog_->CaptureTxnSnapshots(TxnRemaining(txn), StatementStopToken(), reserve_entry, range)) {
            auto& entry = tables[std::move(captured.name)];
            entry.table = std::move(captured.table);
            entry.snapshot = std::move(captured.snapshot);
            entry.unavailable = std::move(captured.unavailable);
        }
        CheckStatementCancellation();
        (void)TxnRemaining(txn);
        txn.tables.swap(tables);
        txn.bytes += std::exchange(reserved.bytes, 0U);
        txn.captured = true;
    };
    try { capture(); }
    catch (const SnapshotBudgetFull&) {
        // Expired attempts can release history and large private copies.
        // Do that outside the directory lock before trying the reservation again.
        EndExpiredTransactions();
        capture();
    }
}

BlockReadMetadata CommandEngine::TxnGetBlock(const SessionTxnTable& table, ChunkStore& store, TxnBlockKey key) {
    if (const auto own = table.writes.find(key.chunk); own != table.writes.end()) {
        store.RequireRegisteredTxnSnapshot(*table.snapshot);
        return {.version = std::nullopt, .values = store.BlockInStateAtIndex(own->second, key.index)};
    }
    if (table.blocks) {
        if (const auto* row = table.blocks->deltas.Read(key)) {
            store.RequireRegisteredTxnSnapshot(*table.snapshot);
            const auto& before = table.blocks->deltas.rows().find(key)->second.before;
            return {.version = before.written && !table.blocks->writes.contains(key.chunk)
                        ? std::optional{store.ReportedVersion(before.version)} : std::nullopt,
                .values = DecodeTxnBlockRow(store.geometry().layout(), *row)};
        }
    }
    auto read = store.ReadBlockAtAddress(key.chunk, key.index, true, table.snapshot.get());
    if (table.blocks && table.blocks->writes.contains(key.chunk)) read.version.reset();
    return read;
}

void CommandEngine::TxnEditBlock(SessionTransaction& txn, SessionTxnTable& table, ChunkStore& store, TxnBlockKey key,
    TxnBlockAction action, const std::vector<ColumnAssignment>* assignments, bool count_read,
    const std::function<void(const BlockReadMetadata&)>& prepare_reply) {
    const bool observe = action == TxnBlockAction::kObserve;
    count_read = count_read || observe;
    const auto& geometry = store.geometry();
    const auto& layout = geometry.layout();
    if (count_read) RequireTxnPointReadRoom(txn, table, key.chunk);
    if (txn.read_only || table.read_set.contains(key.chunk) || table.writes.contains(key.chunk)) {
        if (prepare_reply) prepare_reply(TxnGetBlock(table, store, key));
        else store.RequireRegisteredTxnSnapshot(*table.snapshot);
        if (count_read) TxnRead(txn, table, store, std::span<const ChunkCoord>(&key.chunk, 1U), /*decide=*/observe);
        if (observe) return;
        TxnWrite(txn, table, store, key.chunk, [&](ChunkState& state) {
            if (assignments) store.SetTxnBlockInState(state, key.chunk, key.index, *assignments);
            else store.UnsetBlockInStateAtIndex(state, key.index);
        });
        return;
    }
    std::unique_ptr<SessionTxnBlocks> pending;
    if (!table.blocks) pending = std::make_unique<SessionTxnBlocks>(txn, store, config_);
    auto& blocks = pending ? *pending : *table.blocks;
    const auto& limits = store.query_limits();
    if (!observe && !blocks.writes.contains(key.chunk) &&
        txn.written_chunks >= limits.txn_max_written_chunks)
        throw TxnWrittenChunksError(limits.txn_max_written_chunks);

    const auto prepare_and_publish = [&] {
        std::pmr::set<ChunkCoord> read_admission(&blocks.memory);
        if (count_read && !blocks.reads.contains(key.chunk)) read_admission.insert(key.chunk);
        std::pmr::map<ChunkCoord, SessionTxnBlocks::WrittenChunk> write_admission(&blocks.memory);
        auto written_chunk = blocks.writes.find(key.chunk);
        const bool new_write = !observe && written_chunk == blocks.writes.end();
        if (new_write) written_chunk = write_admission.try_emplace(key.chunk).first;
        const auto& rows = blocks.deltas.rows();
        const auto found = rows.find(key);
        std::optional<TxnBlockSnapshot> snapshot;
        if (found == rows.end()) snapshot.emplace(store.ReadBlockAtSnapshot(*table.snapshot, key.chunk, key.index, &blocks.memory));
        else store.RequireRegisteredTxnSnapshot(*table.snapshot);
        const auto& before = snapshot ? *snapshot : found->second.before;
        const auto& current = snapshot ? snapshot->row : *blocks.deltas.Read(key);
        std::optional<TxnBlockRow> replacement;
        SessionTxnBlocks::WrittenChunk next;
        if (!observe) {
            next = new_write ? SessionTxnBlocks::WrittenChunk{
                .variable_bytes = before.block_variable_bytes + before.chunk_variable_bytes, .written = before.written}
                : written_chunk->second;
            next.variable_bytes -= TxnBlockVariableBytes(layout, current);
        }
        if (!observe && assignments) {
            replacement.emplace(AssignTxnBlockRow(layout, current, *assignments, &blocks.memory));
            if (!before.written && geometry.chunk_columns_require_initialization())
                throw std::invalid_argument("a first write must supply the REQUIRED chunk columns");
            if (const auto* checks = geometry.checks())
                checks->RequireTxnBlock(key.chunk, key.index, *replacement, nullptr, /*defer_commit_time=*/true);
            // Validate the private view against the same growth rule as SET BLOCK.
            const auto previous = next.variable_bytes + TxnBlockVariableBytes(layout, current);
            const auto& defaults = geometry.default_chunk_columns();
            next.variable_bytes += TxnBlockVariableBytes(layout, *replacement);
            if (!next.written && defaults) next.variable_bytes += defaults->variable_bytes;
            next.written = true;
            if (next.variable_bytes > kVarMaxChunkBytesLimit ||
                (next.variable_bytes > previous && next.variable_bytes > store.var_max_chunk_bytes()))
                throw std::invalid_argument("the text and bytes values of the chunk would take " + std::to_string(next.variable_bytes) +
                    " bytes, more than var_max_chunk_bytes (" + std::to_string(store.var_max_chunk_bytes()) + ")");
        }
        auto edit = blocks.deltas.Prepare(key, before, action, replacement ? &*replacement : nullptr);
        if (prepare_reply) {
            prepare_reply({.version = before.written && !blocks.writes.contains(key.chunk)
                    ? std::optional{store.ReportedVersion(before.version)} : std::nullopt,
                .values = DecodeTxnBlockRow(layout, current)});
        }
        EnterStatementDecision();
        blocks.deltas.Publish(std::move(edit));
        txn.read_chunks += read_admission.size();
        blocks.reads.merge(read_admission);
        txn.Touch(table, !observe);
        if (!observe) {
            if (new_write) ++txn.written_chunks;
            written_chunk->second = next;
            if (new_write) blocks.writes.merge(write_admission);
        }
        if (pending) table.blocks = std::move(pending);
    };
    try {
        prepare_and_publish();
    } catch (const TxnBlockGlobalLimit&) {
        if (auto* hook = hook_.load(std::memory_order_acquire))
            hook->Run(CommandEngineTestHook::Point::kBeforeTxnBudgetReclaim, table.table->name());
        EndExpiredTransactions();
        prepare_and_publish();
    }
}

void CommandEngine::RequireTxnRoom(
    const SessionTransaction& txn,
    const SessionTxnTable& table,
    const ChunkCoord& coord,
    std::size_t after) {
    const auto own = table.writes.find(coord);
    const auto limit = catalog_->query_limits().txn_max_written_chunks;
    if (own == table.writes.end() && (!table.blocks || !table.blocks->writes.contains(coord)) &&
        txn.written_chunks >= limit) {
        throw TxnWrittenChunksError(limit);
    }
    const std::size_t before = own == table.writes.end() ? 0U : StateBytes(own->second);
    if (txn.bytes - before + after > config_.txn_max_bytes) {
        throw TxnMaxBytesError(txn.bytes - before + after, config_.txn_max_bytes);
    }
    // TxnWrite reserves the growth; this only refuses one that cannot fit
    // now, after ending expired transactions as TxnWrite does.
    if (after > before) {
        const auto fits = [&] {
            const auto used = txn_budget_.bytes.load();
            return used <= config_.txn_total_bytes && after - before <= config_.txn_total_bytes - used;
        };
        if (!fits()) {
            EndExpiredTransactions();
            if (!fits()) {
                throw TxnTotalBytesError(config_.txn_total_bytes);
            }
        }
    }
}

void CommandEngine::ReserveTxnGrowth(const SessionTxnTable& table, std::size_t growth) {
    const auto charge = [&] {
        return txn_budget_.TryReserve(growth, config_.txn_total_bytes);
    };
    if (charge()) return;
    // An expired transaction can release its bytes before its next statement.
    if (auto* hook = hook_.load(std::memory_order_acquire))
        hook->Run(CommandEngineTestHook::Point::kBeforeTxnBudgetReclaim, table.table->name());
    EndExpiredTransactions();
    if (!charge()) throw TxnTotalBytesError(config_.txn_total_bytes);
}

void CommandEngine::StageTxnChunkBatch(SessionTransaction& txn, SessionTxnTable& table, ChunkStore& store,
    const ChunkCoord& coord, const std::function<void(ChunkState&)>& edit, std::optional<FeedMessage> message) {
    const auto& geometry = store.geometry();
    RequireTxnRoom(txn, table, coord, geometry.ChunkPayloadBytes() + ChunkPresenceBitmapBytes(geometry));
    const auto own = table.writes.find(coord);
    const bool created = own == table.writes.end();
    const auto policy = created ? detail::ChunkStoragePolicyPtr{} : detail::ChunkVarsStorageAccess::Policy(own->second.vars);
    const bool managed = policy.get() || (created && table.blocks && table.blocks->writes.contains(coord));
    const auto before = created ? 0U : managed ? NonVariableStateBytes(own->second) : StateBytes(own->second);
    TxnOverlayCharge overlay;
    std::optional<ChunkState> next;
    if (managed) {
        next = TxnBlockOverlay(table, store, coord, overlay);
        if (!next) {
            overlay.Reserve(table.blocks->memory, before);
            overlay.SetPolicy(policy);
            next.emplace(ViewTxnState(own->second).CopyState(policy));
        }
    } else {
        next.emplace(created ? store.ReadChunkStateAt(*table.snapshot, coord) : own->second);
    }
    {
        const auto& working_policy = overlay.policy();
        const auto current_vars = working_policy.get()
            ? detail::ChunkVarsStorageAccess::Clone(next->vars, working_policy) : next->vars;
        if (!next->written && geometry.chunk_columns_require_initialization()) next->chunk_columns.reset();
        const auto current_metadata = next->chunk_columns;
        // Each SET validates its block checks. COMMIT checks again with the final time.
        edit(*next);
        store.PrepareTxnChunkState(*next, current_vars, current_metadata.get());
        next->written = true;
    }
    const auto after = managed ? NonVariableStateBytes(*next) : CompactTxnState(*next);
    if (managed) overlay.Resize(after);
    else if (txn.bytes - before + after > config_.txn_max_bytes)
        throw TxnMaxBytesError(txn.bytes - before + after, config_.txn_max_bytes);

    // Allocate the map node and reserve any extra bytes while cancellation
    // can still win. Publishing the staged write and message only moves ownership.
    static_assert(std::is_nothrow_move_assignable_v<ChunkState>);
    static_assert(std::is_nothrow_move_assignable_v<std::optional<FeedMessage>>);
    decltype(table.writes)::node_type pending;
    if (created) {
        decltype(table.writes) staging;
        staging.emplace(coord, std::move(*next));
        pending = staging.extract(staging.begin());
    }
    struct PendingCharge {
        std::atomic<std::size_t>& budget;
        std::size_t bytes = 0U;
        ~PendingCharge() { if (bytes != 0U) budget.fetch_sub(bytes); }
    } charge{txn_budget_.bytes};
    if (!managed && after > before) {
        ReserveTxnGrowth(table, after - before);
        charge.bytes = after - before;
    }
    EnterStatementDecision();
    if (created) table.writes.insert(std::move(pending));
    else own->second = std::move(*next);
    if (created && (!table.blocks || !table.blocks->writes.contains(coord))) ++txn.written_chunks;
    charge.bytes = 0U;
    if (managed) {
        overlay.Transfer();
        txn.bytes -= before;
        txn_budget_.bytes.fetch_sub(before);
    } else {
        if (after < before) txn_budget_.bytes.fetch_sub(before - after);
        txn.bytes = txn.bytes - before + after;
    }
    if (table.blocks) {
        table.blocks->writes.erase(coord);
        table.blocks->deltas.ForgetRows(coord);
    }
    txn.Touch(table, true);
    if (message) txn.SetMessage(std::move(message));
}

void CommandEngine::TxnWrite(
    SessionTransaction& txn,
    SessionTxnTable& table,
    ChunkStore& store,
    const ChunkCoord& coord,
    const std::function<void(ChunkState&)>& change) {
    auto own = table.writes.find(coord);
    const bool created = own == table.writes.end();
    if (created) {
        const auto limit = catalog_->query_limits().txn_max_written_chunks;
        if ((!table.blocks || !table.blocks->writes.contains(coord)) && txn.written_chunks >= limit) {
            throw TxnWrittenChunksError(limit);
        }
    }
    const auto policy = created ? detail::ChunkStoragePolicyPtr{} : detail::ChunkVarsStorageAccess::Policy(own->second.vars);
    if (policy.get() || (created && table.blocks && table.blocks->writes.contains(coord))) {
        TxnOverlayCharge charge;
        auto next = TxnBlockOverlay(table, store, coord, charge);
        const auto before = created ? 0U : NonVariableStateBytes(own->second);
        if (!next) {
            charge.Reserve(table.blocks->memory, before);
            charge.SetPolicy(policy);
            next.emplace(ViewTxnState(own->second).CopyState(policy));
        }
        const bool was_written = next->written;
        EnterStatementDecision();
        change(*next);
        next->written = next->written || was_written ||
            ChunkPopulated(store.geometry(), next->presence_bitmap, next->chunk_columns.get());
        charge.Resize(NonVariableStateBytes(*next));
        // Whole forms may replace the variable section with a decoded value.
        // Admit its retained buffers through the same policy before publishing it.
        if (detail::ChunkVarsStorageAccess::Policy(next->vars).get() != charge.policy().get())
            next->vars = detail::ChunkVarsStorageAccess::Clone(next->vars, charge.policy());
        if (created) table.writes.emplace(coord, std::move(*next));
        else own->second = std::move(*next);
        charge.Transfer();
        txn.bytes -= before;
        txn_budget_.bytes.fetch_sub(before);
        table.blocks->writes.erase(coord);
        table.blocks->deltas.ForgetRows(coord);
        txn.Touch(table, true);
        return;
    }

    if (created) own = table.writes.emplace(coord, store.ReadChunkStateAt(*table.snapshot, coord)).first;
    ChunkState& state = own->second;
    const bool was_written = state.written;
    const std::size_t before = created ? 0U : StateBytes(state);
    // The copy as it was, put back when the change or a limit throws.
    std::optional<ChunkState> saved;
    if (!created) {
        saved = state;
    }
    const auto undo = [&] {
        if (created) {
            table.writes.erase(own);
        } else {
            state = std::move(*saved);
        }
    };
    try {
        EnterStatementDecision();
        change(state);
        state.written = state.written || was_written ||
            ChunkPopulated(store.geometry(), state.presence_bitmap, state.chunk_columns.get());
        const std::size_t after = CompactTxnState(state);
        if (txn.bytes - before + after > config_.txn_max_bytes) {
            throw TxnMaxBytesError(txn.bytes - before + after, config_.txn_max_bytes);
        }
        if (after > before) {
            ReserveTxnGrowth(table, after - before);
        } else {
            txn_budget_.bytes.fetch_sub(before - after);
        }
        txn.bytes = txn.bytes - before + after;
        if (table.blocks) {
            table.blocks->writes.erase(coord);
            table.blocks->deltas.ForgetRows(coord);
        }
        if (created) ++txn.written_chunks;
        txn.Touch(table, true);
    } catch (...) {
        undo();
        throw;
    }
}

namespace {

// Use the stored bits, including validity, so adjacent packed values, NaNs
// and signed zero count in exactly the blocks that changed.
template <class Before, class Visit>
void VisitGroupChanges(const ChunkLayout& layout, const Before& before, const ChunkState& after, Visit visit) {
    const auto variables = VarChangedBlocks(before.vars, after.vars, layout.block_count());
    std::vector<std::uint8_t> old_bits, new_bits;
    for (std::size_t block = 0U; block < layout.block_count(); ++block) {
        if (block % 1024U == 0U) CheckStatementCancellation();
        const bool present = BlockPresent(before.presence_bitmap, block);
        if (present == BlockPresent(after.presence_bitmap, block)) {
            if (!present) continue;
            const auto differs = [&](const ChunkLayout::FixedColumn& column) {
                if (column.validity != ChunkLayout::kNoValidity &&
                    ((before.payload[column.validity + block / 8U] ^ after.payload[column.validity + block / 8U]) &
                        (1U << (block % 8U))) != 0U) return true;
                const auto offset = column.values * 8U + block * column.width;
                old_bits.resize((column.width + 7U) / 8U);
                new_bits.resize(old_bits.size());
                ReadValueBits(before.payload.data(), offset, old_bits.data(), column.width);
                ReadValueBits(after.payload.data(), offset, new_bits.data(), column.width);
                return old_bits != new_bits;
            };
            const auto& fixed = layout.fixed_columns();
            if (!variables[block] && !std::any_of(fixed.begin(), fixed.end(), differs)) continue;
        }
        visit(block, present);
    }
}

// Without a version the chunks are a transaction's own until COMMIT, and
// `versions` is null.
std::string GroupReplyPrefix(std::uint8_t dims, std::optional<std::uint64_t> version, std::span<const ChunkCoord> chunks,
    std::uint64_t blocks, bool returning) {
    std::string out;
    Protocol::AppendMapHeader(out, returning ? 4U : 3U);
    Protocol::AppendBulk(out, "chunks");
    Protocol::AppendInteger(out, static_cast<std::uint64_t>(chunks.size()));
    Protocol::AppendBulk(out, "blocks");
    Protocol::AppendInteger(out, blocks);
    Protocol::AppendBulk(out, "versions");
    if (version) {
        Protocol::AppendArrayHeader(out, chunks.size());
        for (const auto& coord : chunks) {
            Protocol::AppendArrayHeader(out, dims + 1U);
            Protocol::AppendInteger(out, coord.x);
            Protocol::AppendInteger(out, coord.y);
            if (dims == 3U) Protocol::AppendInteger(out, coord.z);
            Protocol::AppendInteger(out, *version);
        }
    } else {
        Protocol::AppendNull(out);
    }
    if (returning) Protocol::AppendBulk(out, "rows");
    return out;
}

struct ChunkConditionFailure final : std::runtime_error {
    using std::runtime_error::runtime_error;
};

template <class Chunk>
[[nodiscard]] CopiedChunk BorrowChunk(const Chunk& chunk) {
    return {.payload = chunk.payload, .presence = chunk.presence_bitmap, .vars = &chunk.vars,
        .chunk_columns = chunk.chunk_columns.get()};
}

}  // namespace

std::pair<std::vector<CatalogTxnLease>, std::size_t> CommandEngine::LeaseCopyTables(SessionState& session, const cql::CopyArea& copy) {
    auto* const txn = session.transaction.get();
    const auto participant = [&](const std::string& name, Right right) -> CatalogTxnParticipant {
        if (!txn) return {.table = RequireNamedTable(session, name, right), .snapshot = nullptr};
        const auto& entry = TxnTable(*txn, name);
        if (entry.unavailable) std::rethrow_exception(entry.unavailable);
        RequireRoutedChunks(session, name, *entry.table);
        return {.table = entry.table, .snapshot = entry.snapshot.get()};
    };
    const std::array<CatalogTxnParticipant, 2U> participants{
        participant(copy.source, Right::kRead), participant(copy.target, Right::kWrite)};
    // A swap or rename between the two lookups gives one table for both names.
    if (participants.front().table->store_id() == participants.back().table->store_id())
        throw TransactionConflictError(TxnConflictReason::kTableChanged,
            "table '" + copy.source + "' or '" + copy.target + "' was renamed while the statement started; send it again");
    // A change of both tables can drain them in either order, so this waits for
    // one of them without a lease on the other.
    auto leases = catalog_->AcquireTxnTables(participants, txn ? TxnRemaining(*txn) : config_.txn_max_duration,
        StatementStopToken());
    // They come in epoch order.
    const std::size_t source = leases.front().table == participants.front().table ? 0U : 1U;
    for (std::size_t i = 0U; i < leases.size(); ++i) {
        const auto& store = leases[i == 0U ? source : 1U - source].lease.store();
        store.ThrowIfDurabilityPoisoned();
        if (txn) store.RequireRegisteredTxnSnapshot(*participants[i].snapshot);
    }
    if (!txn) {
        // The rights can have changed during the wait.
        RecheckRight(session, copy.source, Right::kRead);
        RecheckRight(session, copy.target, Right::kWrite);
    }
    return {std::move(leases), source};
}

std::string CommandEngine::GroupWrite(SessionState& session, const cql::WriteArea* area,
    const cql::SetChunks* batch, const cql::CopyArea* copy, std::span<const std::optional<std::string>> parameters,
    StatementLogInfo* info, std::unique_ptr<ReplyContinuation>* continuation,
    const std::function<void(std::size_t)>* reserve_reply) {
    const auto& table = area ? area->table : batch ? batch->table : copy->target;
    const bool two_tables = copy && copy->source != table;
    if (two_tables) RequireRight(session, copy->source, Right::kRead);
    RequireRight(session, table, Right::kWrite);
    auto* const txn = session.transaction.get();
    if (batch && txn) {
        for (const auto& input : batch->chunks) {
            RequireNoVersionInTxn(session, input.if_version);
            if (input.if_absent) throw std::invalid_argument("IF ABSENT is not used inside a transaction");
        }
    }
    const auto* tag = WriteTagFor(session, area ? area->tag : batch ? batch->tag : copy->tag, parameters);
    const auto* verb = batch ? "SET CHUNKS" : copy ? (copy->move ? "MOVE" : "COPY") : area->remove ? "DELETE" : "SET";
    std::optional<Table::Lease> lease;
    std::optional<std::pair<std::vector<CatalogTxnLease>, std::size_t>> leases;
    if (two_tables) {
        leases.emplace(LeaseCopyTables(session, *copy));
        const auto& target = leases->first[1U - leases->second];
        RequireLocalWrites(target.lease.store(), table, verb);
        if (!txn) catalog_->RequireDiskRoom(target.table.get());
    } else {
        lease.emplace(WriteLease(session, table, verb));
    }
    auto& store = leases ? leases->first[1U - leases->second].lease.store() : lease->store();
    // Of COPY and MOVE.
    auto& source_store = leases ? leases->first[leases->second].lease.store() : store;
    const auto& geometry = store.geometry();
    const auto& layout = geometry.layout();
    const auto& limits = store.query_limits();
    RequireDimensions(geometry, area ? area->dims : batch ? batch->dims : copy->dims);
    RequireWriteTag(store, tag);

    // Charge private copies to the same limits as whole-chunk transactions.
    std::size_t bytes_held = 0U;
    TxnBlockMemoryResource memory(txn ? txn->bytes : bytes_held, txn_budget_.bytes, config_.txn_max_bytes,
        config_.txn_total_bytes);
    struct ReleaseCopies {
        TxnBlockMemoryResource& memory;
        ~ReleaseCopies() { memory.Release(memory.allocated_bytes()); }
    } release{memory};
    // Before any chunk is locked, transactions past their duration give up
    // what they hold, as for a transaction's own edits.
    const auto reserve = [&](std::size_t bytes) {
        try {
            memory.Reserve(bytes);
        } catch (const TxnBlockGlobalLimit&) {
            EndExpiredTransactions();
            memory.Reserve(bytes);
        }
    };
    // A standalone write evaluates under its chunk locks, a transaction
    // holds none before COMMIT.
    const auto charge = [&](std::size_t bytes) {
        if (txn) reserve(bytes);
        else memory.Reserve(bytes);
    };
    std::vector<TxnChunkWrite> writes;
    std::map<ChunkCoord, const cql::ChunkInput*> inputs;
    AreaSelection selection;
    std::optional<BlockFilter> filter;
    std::optional<AreaCopy> transfer;
    const auto* returning = area ? area->returning.get() : copy ? copy->returning.get() : nullptr;
    BlockWritePlan plan;
    std::vector<ColumnValue> values;
    std::optional<ReturningRows> rows;
    std::vector<std::size_t> returned;
    std::vector<std::size_t> return_slots;
    // The returned columns as places in `return_slots`. Empty when they are
    // the same list.
    std::vector<std::size_t> projection;
    const auto budget = limits.max_area_response_bytes;
    const auto select = [&](const auto& from, const Geometry& shape) {
        selection = SelectArea(shape, from.around, from.blocks, from.dims,
            {from.x0, from.y0, from.z0}, {from.x1, from.y1, from.z1}, from.radius, from.within);
        if (detail::AreaRequestedExceeds(selection.chunks, limits.max_area_chunks))
            throw std::invalid_argument("area exceeds its limit of " + std::to_string(limits.max_area_chunks) + " requested chunks");
    };
    if (batch) {
        if (batch->chunks.size() > limits.txn_max_written_chunks) throw TxnWrittenChunksError(limits.txn_max_written_chunks);
        const auto bound = ChunkFormBytes(geometry, false);
        const auto current = layout.schema().version;
        writes.reserve(batch->chunks.size());
        for (const auto& input : batch->chunks) {
            CheckStatementCancellation();
            if (!inputs.emplace(input.coord, &input).second)
                throw std::invalid_argument("a chunk appears twice in SET CHUNKS");
            const auto& frame = parameters[input.state.index - 1U];
            if (!frame) throw std::invalid_argument("the chunk cannot be NULL");
            const std::span<const std::uint8_t> bytes(reinterpret_cast<const std::uint8_t*>(frame->data()), frame->size());
            const auto form = ParseChunkFormSections(bytes, bound, ChunkFormReadMode::kMutation);
            if (form.header.schema_version != current)
                return Protocol::Error("SCHEMA_MISMATCH", "encode every chunk with the current schema",
                    {{"current", std::to_string(current)}, {"actual", std::to_string(form.header.schema_version)}, {"table", table}});
            const auto admitted = DecodedStateBytesAtLeast(geometry, form, false);
            reserve(admitted);
            auto state = DecodeSectionedChunkState(geometry, bytes, kVarMaxChunkBytesLimit, {}, bound);
            if (const auto held = CompactTxnState(state); held > admitted) reserve(held - admitted);
            writes.push_back({input.coord, std::move(state)});
        }
    } else if (copy) {
        const auto& source_geometry = source_store.geometry();
        RequireDimensions(source_geometry, copy->dims);
        select(*copy, source_geometry);
        if (copy->where) filter.emplace(WhereFilter(source_geometry, *copy->where, parameters));
        transfer.emplace(source_geometry, geometry, selection, AreaCopyOptions{.at = copy->at, .move = copy->move,
            .clear_absent = copy->clear_absent, .max_targets = limits.txn_max_written_chunks}, filter ? &*filter : nullptr);
        if (transfer->sources().size() > limits.txn_max_read_chunks) throw TxnReadChunksError(limits.txn_max_read_chunks);
        reserve(transfer->sources().size() * transfer->LoadedBytes());
        for (const auto& coord : transfer->Targets()) {
            reserve(ChunkStateBytes(geometry));
            writes.push_back({coord, {}});
        }
    } else {
        select(*area, geometry);
        const detail::AreaCursor cells(selection.chunks);
        for (auto coord = cells.First(); coord; coord = cells.Next(*coord)) {
            CheckStatementCancellation();
            if (writes.size() == limits.txn_max_written_chunks) throw TxnWrittenChunksError(limits.txn_max_written_chunks);
            // Admit the fixed footprint before pinning the entire selection.
            reserve(ChunkStateBytes(geometry));
            writes.push_back({*coord, {}});
        }
        plan = PlanBlockWrite(*area->expressions, geometry);
        values = ExpressionParameters(plan, parameters);
        // The commit time of a transaction is known only at COMMIT.
        if (txn && plan.reads_now)
            throw std::invalid_argument("NOW() is not used in a transaction's writes; pass the time as a parameter");
    }
    if (returning) {
        returned = ReturnedColumns(layout, *returning);
        if (txn && returning->new_values &&
            std::any_of(returned.begin(), returned.end(),
                [&](std::size_t index) { return layout.schema().columns[index].default_commit_time; }))
            throw std::invalid_argument("RETURNING NEW of a DEFAULT COMMIT_TIME column is not used in a "
                                        "transaction: its commit time is known only at COMMIT");
        return_slots = returned;
        std::sort(return_slots.begin(), return_slots.end());
        return_slots.erase(std::unique(return_slots.begin(), return_slots.end()), return_slots.end());
        if (returned != return_slots) {
            projection.reserve(returned.size());
            for (const auto slot : returned) {
                const auto place = std::lower_bound(return_slots.begin(), return_slots.end(), slot);
                projection.push_back(static_cast<std::size_t>(place - return_slots.begin()));
            }
        }
        rows.emplace(geometry.dims(), kMaxReturningRows, budget, 0U);
    }
    if (info) info->chunks = writes.size();
    auto row_capture = rows && reserve_reply ? BlockReplyCaptureBound(layout, returned, false, budget) : 0U;
    if (row_capture) (*reserve_reply)(row_capture);

    // `chunk` is the locked chunk, or the transaction's view of it.
    const auto prepare = [&](const auto& chunk, std::uint64_t time, TxnChunkWrite& write) {
        const auto coord = write.coord;
        if (batch) {
            const auto& input = *inputs.at(coord);
            const auto current = store.ReportedVersion(chunk.version);
            if ((input.if_version && *input.if_version != current) ||
                (input.if_absent && ChunkPopulated(geometry, chunk.presence_bitmap, chunk.chunk_columns.get()))) {
                auto name = std::to_string(coord.x) + "," + std::to_string(coord.y);
                if (geometry.dims() == 3U) name += "," + std::to_string(coord.z);
                throw ChunkConditionFailure(Protocol::Error("VERSION_MISMATCH", "",
                    {{"reason", input.if_absent ? "if_absent" : "if_version"}, {"chunk", name},
                        {"current", std::to_string(current)}}));
            }
            return true;
        }
        // Without WHERE only present blocks participate. A SET predicate
        // can also select absent positions, for example WHERE NOT EXISTS.
        const bool include_absent = area && !area->remove && plan.condition.has_value();
        std::vector<std::uint8_t> candidates;
        if (area) {
            if (!include_absent && !ChunkPresent(chunk.presence_bitmap)) return false;
            candidates = include_absent ? FullPresenceBitmap(geometry) : chunk.presence_bitmap;
            if (selection.blocks && ClipToBox(geometry, *selection.blocks, coord, candidates) == 0U) return false;
        }
        std::vector<ColumnValue> metadata;
        const auto& columns = chunk.chunk_columns ? chunk.chunk_columns : geometry.default_chunk_columns();
        if (plan.reads_chunk_columns && columns) metadata = DecodeChunkColumns(geometry.chunk_schema(), columns->bytes);
        auto& state = write.state;
        bool editing = false;
        std::vector<ColumnAssignment> assignments;
        // The text and bytes changes of the whole chunk, merged once below:
        // applied one block at a time, each would move every later value
        // under the lock.
        std::vector<VarChange> var_changes;
        std::size_t deferred_bytes = 0U;
        // What the copy's values take with their offsets.
        std::size_t vars_held = 0U;
        const auto edit = [&]() -> ChunkState& {
            if (editing) return state;
            vars_held = chunk.vars.encoded_size() + chunk.vars.size() * sizeof(std::uint32_t);
            charge(vars_held + (columns ? columns->bytes.size() : 0U));
            state = ChunkState{.version = chunk.version, .payload = chunk.payload, .presence_bitmap = chunk.presence_bitmap,
                .vars = chunk.vars, .written = chunk.written, .commit_time_ms = chunk.commit_time_ms,
                .chunk_columns = chunk.chunk_columns};
            // A private view of a transaction can hold blocks it created.
            if constexpr (std::is_same_v<std::decay_t<decltype(chunk)>, ChunkState>) state.unset_times = chunk.unset_times;
            editing = true;
            return state;
        };
        if (copy)
            transfer->Write(coord, BorrowChunk(chunk), edit, [&](VarChange change) {
                const auto added = sizeof(VarChange) + (change.value ? change.value->size() : 0U);
                charge(added);
                deferred_bytes += added;
                var_changes.push_back(std::move(change));
            });
        for (std::size_t block = 0U; area && block < layout.block_count(); ++block) {
            if (block % 1024U == 0U) CheckStatementCancellation();
            if (!BlockPresent(candidates, block)) continue;
            const bool present = BlockPresent(chunk.presence_bitmap, block);
            std::vector<ColumnValue> old;
            if (present && !plan.block_slots.empty())
                old = DecodeBlockSlots(layout, chunk.payload, chunk.vars, block, plan.block_slots);
            expr::Inputs row{.exists = present, .block = old, .chunk = metadata, .now = time, .parameters = values};
            if (plan.reads_position) {
                const auto point = LookupBlockPoint(geometry, coord, block);
                if (!point) throw std::out_of_range("expression reads a block position outside the 64-bit coordinate range");
                row.x = point->x;
                row.y = point->y;
                row.z = point->z;
            }
            if (plan.condition && !expr::EvaluateCondition(*plan.condition, row)) continue;
            (void)edit();
            const auto first_change = var_changes.size();
            if (area->remove) {
                store.UnsetBlockInStateAtIndex(state, block, &var_changes);
            } else {
                auto computed = expr::EvaluateAssignments(*plan.assignments, row);
                const auto& targets = plan.assignments->targets();
                assignments.clear();
                for (std::size_t i = 0U; i < targets.size(); ++i)
                    assignments.push_back({layout.schema().columns[targets[i].slot].name, std::move(computed[i])});
                store.SetTxnBlockInState(state, coord, block, assignments, &var_changes);
            }
            auto added = (var_changes.size() - first_change) * sizeof(VarChange);
            for (auto at = first_change; at < var_changes.size(); ++at)
                if (var_changes[at].value) added += var_changes[at].value->size();
            if (added != 0U) charge(added);
            deferred_bytes += added;
        }
        if (!var_changes.empty()) {
            std::sort(var_changes.begin(), var_changes.end(),
                [](const VarChange& lhs, const VarChange& rhs) { return lhs.key < rhs.key; });
            VarUpdate update{.changes = std::move(var_changes), .replace = std::nullopt};
            const auto size = state.vars.encoded_size();
            const auto next = VarsSizeAfter(state.vars, update);
            const auto metadata_bytes = columns ? columns->variable_bytes : 0U;
            store.RequireVarWriteSize(size, next, metadata_bytes, chunk.written ? metadata_bytes : 0U);
            if (next > size) {
                charge(next - size);
                vars_held += next - size;
            }
            (void)ApplyVarUpdate(&state.vars, std::move(update));
            memory.Release(deferred_bytes);
            // The allocation can exceed the values: offsets and spare room.
            if (const auto held = detail::ChunkVarsStorageAccess::BufferAllocationBytes(state.vars); held > vars_held)
                charge(held - vars_held);
        }
        return editing;
    };

    std::uint64_t changed = 0U;
    const auto count_changed = [&](const auto& before, const TxnChunkWrite& write) {
        const auto& after = write.state;
        VisitGroupChanges(layout, before, after, [&](std::size_t block, bool present) {
            ++changed;
            // NEW omits a block that is gone, OLD one that was not there.
            if (!rows || !(returning->new_values ? BlockPresent(after.presence_bitmap, block) : present)) return;
            const auto point = LookupBlockPoint(geometry, write.coord, block);
            if (!point) throw std::out_of_range("RETURNING block position outside the 64-bit coordinate range");
            auto decoded = returning->new_values
                ? DecodeBlockSlots(layout, after.payload, after.vars, block, return_slots)
                : DecodeBlockSlots(layout, before.payload, before.vars, block, return_slots);
            // The wire size covers strings and bytes. Bits are held as
            // digits, and even NULL fields retain a ColumnValue. A column
            // named twice is held once and repeats only on the wire.
            auto retained = 3U * sizeof(ReturningRows::Row) + return_slots.size() * sizeof(ColumnValue) +
                projection.size() * sizeof(std::size_t);
            std::vector<ColumnValue> held;
            held.reserve(return_slots.size());
            for (const auto slot : return_slots) {
                if (const auto* bits = std::get_if<BitsValue>(&decoded[slot])) retained += bits->digits.size();
                held.push_back(std::move(decoded[slot]));
            }
            rows->Add(point->x, point->y, point->z, std::move(held), projection);
            if (reserve_reply) {
                if (retained > std::numeric_limits<std::size_t>::max() - row_capture)
                    throw ReplyAdmissionError("reply capture bound overflows");
                row_capture += retained;
                (*reserve_reply)(BlockBatchReplyCaptureBound(row_capture, rows->encoded_bytes()));
            }
        });
    };
    // Hold the continuation privately until the decision succeeds. An
    // append failure must discard the entire success reply as well.
    std::string result;
    std::unique_ptr<ReplyContinuation> pending;
    const auto build_reply = [&](std::optional<std::uint64_t> version, std::span<const ChunkCoord> chunks) {
        auto head = GroupReplyPrefix(geometry.dims(), version, chunks, changed, rows.has_value());
        if (head.size() > budget || (rows && rows->encoded_bytes() > budget - head.size())) {
            if (rows) throw ReturningLimitError("max_response_bytes", budget);
            throw std::out_of_range("group write reply exceeds the response byte limit");
        }
        if (reserve_reply)
            (*reserve_reply)(BlockBatchReplyCaptureBound(row_capture, head.size() + (rows ? rows->encoded_bytes() : 0U)));
        result = rows ? std::move(*rows).Reply(std::move(head), {}, continuation ? &pending : nullptr) : std::move(head);
    };
    if (txn) {
        auto& entry = TxnTable(*txn, table);
        // Every chunk is evaluated before any private copy changes, so a
        // refused statement leaves the transaction's writes as they were.
        decltype(entry.writes) staged;
        std::vector<ChunkCoord> targets;
        std::vector<ChunkCoord> changed_chunks;
        targets.reserve(writes.size());
        // Private views of the chunks to copy, all as they were before the statement.
        struct SourceView {
            std::optional<ChunkState> state{};
            TxnOverlayCharge charge{};
        };
        std::map<ChunkCoord, SourceView> views;
        auto* const source_entry = !copy ? nullptr : two_tables ? &TxnTable(*txn, copy->source) : &entry;
        if (copy) {
            RequireTxnReadRoom(*txn, *source_entry, transfer->sources(), two_tables ? &entry : nullptr, writes);
            for (const auto& coord : transfer->sources()) {
                CheckStatementCancellation();
                auto& held = views[coord];
                const auto* view = TxnAreaOverlay(*source_entry, source_store, coord, held.state, held.charge);
                if (!view) {
                    reserve(ChunkStateBytes(source_store.geometry()));
                    view = &held.state.emplace(source_store.ReadChunkStateAt(*source_entry->snapshot, coord));
                    reserve(view->vars.encoded_size() + view->vars.size() * sizeof(std::uint32_t));
                }
                transfer->Load(coord, BorrowChunk(*view));
            }
        }
        std::size_t staged_bytes = 0U;
        std::size_t created = 0U;
        for (auto& target : writes) {
            CheckStatementCancellation();
            const auto coord = target.coord;
            targets.push_back(coord);
            std::optional<ChunkState> scratch;
            TxnOverlayCharge scratch_charge;
            const auto* view = TxnAreaOverlay(entry, store, coord, scratch, scratch_charge);
            if (!view) {
                scratch.emplace(store.ReadChunkStateAt(*entry.snapshot, coord));
                view = &*scratch;
            }
            if (!prepare(*view, 0U, target)) continue;
            auto& state = target.state;
            store.PrepareTxnChunkState(state, view->vars,
                !view->written && geometry.chunk_columns_require_initialization() ? nullptr : view->chunk_columns.get());
            // A failing block refuses the statement. COMMIT checks again.
            if (const auto* checks = geometry.checks())
                checks->RequireChanged(coord, state.payload, state.presence_bitmap, state.vars, view->payload,
                    view->presence_bitmap, view->vars, /*defer_commit_time=*/true);
            state.version = view->version;
            state.commit_time_ms = view->commit_time_ms;
            state.written = true;
            const bool same_columns = state.chunk_columns
                ? view->chunk_columns && state.chunk_columns->bytes == view->chunk_columns->bytes : !view->chunk_columns;
            const bool changes = !view->written || !same_columns || state.payload != view->payload ||
                state.presence_bitmap != view->presence_bitmap || !(state.vars == view->vars);
            if (changes) {
                count_changed(*view, target);
                changed_chunks.push_back(coord);
            } else if (!batch && state.unset_times == view->unset_times) {
                continue;
            }
            // An equal form is still a write: COMMIT leaves the chunk so. A
            // given time that equals the default is one too.
            staged_bytes += CompactTxnState(state);
            if (!entry.writes.contains(coord) && (!entry.blocks || !entry.blocks->writes.contains(coord))) ++created;
            staged.emplace(coord, std::move(state));
        }
        if (created > limits.txn_max_written_chunks || txn->written_chunks > limits.txn_max_written_chunks - created)
            throw TxnWrittenChunksError(limits.txn_max_written_chunks);
        if (staged_bytes > memory.allocated_bytes()) reserve(staged_bytes - memory.allocated_bytes());
        build_reply(std::nullopt, changed_chunks);
        // WriteLease checked the snapshot. Private copies can have served the
        // evaluation since, without a history read.
        store.RequireRegisteredTxnSnapshot(*entry.snapshot);
        // An area write depends on every chunk it selected, also on those
        // it left alone. This can still refuse the statement, which then
        // adds no dependency.
        if (two_tables) {
            source_store.RequireRegisteredTxnSnapshot(*source_entry->snapshot);
            // If memory runs out for the target below, the dependency on the
            // source stays. It can only add a conflict.
            TxnRead(*txn, *source_entry, source_store, transfer->sources());
        } else if (copy) {
            targets.insert(targets.end(), transfer->sources().begin(), transfer->sources().end());
        }
        if (!batch) TxnRead(*txn, entry, store, targets, /*decide=*/true);
        EnterStatementDecision();
        // Only ownership moves from here.
        static_assert(std::is_nothrow_move_assignable_v<ChunkState>);
        while (!staged.empty()) {
            auto node = staged.extract(staged.begin());
            const auto coord = node.key();
            if (const auto own = entry.writes.find(coord); own != entry.writes.end()) {
                const auto before = detail::ChunkVarsStorageAccess::Policy(own->second.vars).get() != nullptr
                    ? NonVariableStateBytes(own->second) : StateBytes(own->second);
                own->second = std::move(node.mapped());
                txn->bytes -= before;
                txn_budget_.bytes.fetch_sub(before);
            } else {
                entry.writes.insert(std::move(node));
            }
            if (entry.blocks) {
                entry.blocks->writes.erase(coord);
                entry.blocks->deltas.ForgetRows(coord);
            }
            txn->Touch(entry, true);
        }
        memory.Transfer(staged_bytes);
        txn->written_chunks += created;
        if (continuation) *continuation = std::move(pending);
        return result;
    }
    ChunkStore::StatementGroup group;
    group.prepare = prepare;
    group.changed = count_changed;
    group.reply = build_reply;
    std::vector<ChunkCoord> reads;
    if (copy) {
        reads = transfer->sources();
        // Without a snapshot: under one set of locks every chunk is as the
        // last commit left it.
        group.locked = [&](const ChunkStore& owner, const ChunkCoord& coord, const auto& chunk) {
            if (&owner == &source_store && std::binary_search(reads.begin(), reads.end(), coord))
                transfer->Load(coord, BorrowChunk(chunk));
        };
    }
    std::optional<ScopedWriteMetadata> write_metadata;
    if (tag) write_metadata.emplace(WriteMetadata{.tag = tag});
    try {
        if (auto* replicated = ManagedWrites()) {
            std::vector<TxnGroupTable> tables;
            if (two_tables)
                tables.push_back(TxnGroupTable{.store = &source_store, .snapshot = nullptr, .name = copy->source,
                    .reads = reads});
            tables.push_back(TxnGroupTable{.store = &store, .snapshot = nullptr, .name = table,
                .reads = two_tables ? std::vector<ChunkCoord>{} : reads,
                .writes = std::move(writes), .writer = true, .statement = &group});
            // A group takes its tables in epoch order.
            if (two_tables && store.store_id() < source_store.store_id()) std::swap(tables.front(), tables.back());
            (void)CommitReplicated(session, *replicated, std::move(tables), config_.txn_max_duration, nullptr,
                two_tables ? &copy->source : nullptr);
        } else if (two_tables) {
            store.CommitStatementGroup(std::move(writes), group, {},
                {TxnTableReads{.store = &source_store, .snapshot = nullptr, .coords = reads}});
        } else {
            store.CommitStatementGroup(std::move(writes), group, reads);
        }
    } catch (const ChunkConditionFailure& failure) {
        // As for a write that changes nothing.
        if (auto* replicated = ManagedWrites()) replicated->ConfirmLeadership(session.replication_term);
        return failure.what();
    }
    if (continuation) *continuation = std::move(pending);
    return result;
}

std::string CommandEngine::BlockWriteWithExpressions(
    SessionState& session,
    const cql::SetBlock* set,
    const cql::DeleteBlock* del,
    std::span<const std::optional<std::string>> parameters,
    MetricsRegistry::CommandClass& command_class,
    std::unique_ptr<ReplyContinuation>* continuation,
    const std::function<void(std::size_t)>* reserve_reply,
    const TxnRequestHold* once) {
    static const expr::WriteExpressions kNoExpressions;
    const auto& written = set != nullptr ? set->expressions : del->expressions;
    const auto& expressions = written ? *written : kNoExpressions;
    const cql::Returning* returning = set != nullptr ? set->returning.get() : del->returning.get();
    const std::string& table = set != nullptr ? set->table : del->table;
    std::optional<std::uint64_t> if_version = set != nullptr ? set->if_version : del->if_version;
    const std::int64_t x = set != nullptr ? set->x : del->x;
    const std::int64_t y = set != nullptr ? set->y : del->y;
    const std::int64_t z = set != nullptr ? set->z : del->z;
    if (expressions.version_parameter != 0U) {
        // IF VERSION $n: a u64 frame.
        Column version;
        version.type = ColumnType{.kind = ColumnKind::kUnsigned, .size = 64};
        const auto value = ParameterValue(version, expressions.version_parameter, parameters[expressions.version_parameter - 1U]);
        if (std::holds_alternative<std::monostate>(value)) throw std::invalid_argument("IF VERSION cannot be NULL");
        if_version = std::get<std::uint64_t>(value);
    }
    command_class = expressions.condition || if_version ? MetricsRegistry::CommandClass::kConditional
                                                        : MetricsRegistry::CommandClass::kPointWrite;
    // A condition reads the block and needs READ and WRITE (docs/DESIGN-2.0.md
    // E3); WRITE includes READ.
    RequireRight(session, table, Right::kWrite);
    RequireNoVersionInTxn(session, if_version);
    const auto* tag = WriteTagFor(session, set != nullptr ? set->tag : del->tag, parameters);
    const auto lease = WriteLease(session, table, set != nullptr ? "SET BLOCK" : "DELETE BLOCK");
    ChunkStore& store = lease.store();
    const Geometry& geometry = store.geometry();
    RequireDimensions(geometry, set != nullptr ? set->dims : del->dims);
    RequireWriteTag(store, tag);
    const auto& layout = geometry.layout();
    BlockWritePlan plan = PlanBlockWrite(expressions, geometry);
    const std::vector<ColumnValue> values = ExpressionParameters(plan, parameters);
    // RETURNING reads the returned columns with the block, and its rows
    // are kept until the reply is written (docs/DESIGN-2.0.md E4).
    std::vector<std::size_t> returned;
    std::vector<std::size_t> distinct;
    std::optional<ReturningRows> rows;
    if (returning != nullptr) {
        returned = ReturnedColumns(layout, *returning);
        distinct = returned;
        std::sort(distinct.begin(), distinct.end());
        distinct.erase(std::unique(distinct.begin(), distinct.end()), distinct.end());
        plan.block_slots.insert(plan.block_slots.end(), distinct.begin(), distinct.end());
        // NEW of a DEFAULT COMMIT_TIME column is the commit time when another
        // value changes: the given columns are read too, to compare.
        if (set != nullptr && returning->new_values &&
            std::any_of(distinct.begin(), distinct.end(),
                [&](std::size_t index) { return layout.schema().columns[index].default_commit_time; })) {
            if (session.transaction != nullptr)
                throw std::invalid_argument("RETURNING NEW of a DEFAULT COMMIT_TIME column is not used in a "
                                            "transaction: its commit time is known only at COMMIT");
            if (plan.assignments) {
                for (const auto& target : plan.assignments->targets()) plan.block_slots.push_back(target.slot);
            } else {
                for (const auto& assignment : set->values) plan.block_slots.push_back(RequireColumn(layout, assignment.column));
            }
        }
        std::sort(plan.block_slots.begin(), plan.block_slots.end());
        plan.block_slots.erase(std::unique(plan.block_slots.begin(), plan.block_slots.end()), plan.block_slots.end());
        plan.reads_chunk = true;
        // Admitted before the write, so a refusal changes nothing.
        const auto budget = store.query_limits().max_area_response_bytes;
        if (reserve_reply) (*reserve_reply)(BlockReplyCaptureBound(layout, returned, false, budget));
        rows.emplace(geometry.dims(), kMaxReturningRows, budget,
            ReturningPrefix(false, true, std::numeric_limits<std::uint64_t>::max()).size());
    }
    // Single values with IF <expr> are decoded as without it.
    std::vector<ColumnAssignment> single;
    if (set != nullptr && !plan.assignments) {
        single.reserve(set->values.size());
        for (const auto& assignment : set->values) {
            const Column& column = layout.schema().columns[RequireColumn(layout, assignment.column)];
            const auto* parameter = std::get_if<cql::Parameter>(&assignment.value);
            single.push_back(ColumnAssignment{
                .column = assignment.column,
                .value = parameter != nullptr ? ParameterValue(column, parameter->index, parameters[parameter->index - 1U])
                                              : LiteralValue(column, assignment.value),
            });
        }
    }
    bool version_mismatch = false;
    const auto decide_write = [&](const BlockWriteView& block, std::vector<ColumnAssignment>& out) {
        if (if_version && block.version != *if_version) {
            version_mismatch = true;
            return false;
        }
        const expr::Inputs inputs{
            .exists = block.values != nullptr,
            .block = block.values != nullptr ? std::span<const ColumnValue>(*block.values) : std::span<const ColumnValue>{},
            .chunk = block.chunk_columns,
            .x = x,
            .y = y,
            .z = z,
            .now = block.commit_time_ms,
            .parameters = values,
        };
        if (plan.condition && !expr::EvaluateCondition(*plan.condition, inputs)) return false;
        if (!plan.assignments) {
            out = std::move(single);
            return true;
        }
        auto computed = expr::EvaluateAssignments(*plan.assignments, inputs);
        const auto& targets = plan.assignments->targets();
        out.reserve(targets.size());
        for (std::size_t i = 0; i < targets.size(); ++i) {
            out.push_back(ColumnAssignment{.column = layout.schema().columns[targets[i].slot].name, .value = std::move(computed[i])});
        }
        return true;
    };
    // The row of an applied write: OLD of a present block, or NEW. Made
    // before the write, so a row past a bound changes nothing.
    bool chunk_written = false;
    const auto decide = [&](const BlockWriteView& block, std::vector<ColumnAssignment>& out) {
        chunk_written = block.written;
        if (!decide_write(block, out)) return false;
        if (!rows || (!returning->new_values && block.values == nullptr)) return true;
        // Evaluate each requested slot once. Only the wire projection repeats.
        if (returning->new_values) {
            auto after = store.BlockAfterSet(block.values, out, distinct, block.commit_time_ms);
            rows->Add(x, y, z, std::move(after), std::move(returned));
        } else {
            rows->AddOld(x, y, z, *block.values, distinct, std::move(returned));
        }
        return true;
    };
    // A refused write with RETURNING answers applied false; the metrics
    // still count it as the error it stands for.
    const auto refused = [&]() -> std::string_view {
        return version_mismatch ? "VERSION_MISMATCH" : "CONDITION_FAILED";
    };

    auto message = PublishedMessage(set != nullptr ? set->publish.get() : del->publish.get(), store, parameters);
    if (session.transaction == nullptr) {
        std::optional<ScopedWriteMetadata> write_metadata;
        if (message || tag != nullptr)
            write_metadata.emplace(WriteMetadata{.message = message ? &*message : nullptr, .tag = tag});
        bool repeated = false;
        const auto result = [&]() -> ChunkMutationResult {
            if (once == nullptr && ManagedWrites() == nullptr) [[likely]]
                return store.WriteBlockDecided(x, y, z, del != nullptr, plan.block_slots, plan.reads_chunk_columns, decide);
            TxnGroupEdit edit{.coord = BlockCoord(geometry, x, y, z), .apply = [&](ChunkState& state, std::uint64_t now) {
                return store.DecideBlockInState(state, x, y, z, del != nullptr, plan.block_slots, plan.reads_chunk_columns,
                    now, decide);
            }};
            CommitEdit(session, store, table, once, message.has_value(), edit);
            repeated = edit.repeated;
            return {.ok = edit.applied, .version = edit.revision};
        }();
        write_metadata.reset();
        if (rows && repeated) {
            // As for any repeat: the rows were not retained.
            std::string reply = ReturningPrefix(true, true, result.version);
            Protocol::AppendNull(reply);
            return reply;
        }
        // With RETURNING, a refused write answers applied false (E4); a
        // never-written chunk has no version, as for GET BLOCK WITH VERSION.
        if (rows) {
            if (!result.ok) session.refused_write = refused();
            return std::move(*rows).Reply(
                ReturningPrefix(result.ok, result.ok || chunk_written, result.version), {}, continuation);
        }
        if (version_mismatch) return Protocol::Error("VERSION_MISMATCH", "", {{"current", std::to_string(result.version)}});
        if (!result.ok) return ErrorReply(ConditionFailedError(result.version));
        std::string reply;
        Protocol::AppendInteger(reply, result.version);
        return reply;
    }
    // The commit time of a transaction is known only at COMMIT.
    if (plan.reads_now) throw std::invalid_argument("NOW() is not used in a transaction's writes; pass the time as a parameter");
    auto& txn = *session.transaction;
    auto& entry = TxnTable(txn, table);
    const auto key = BlockKey(geometry, x, y, z);
    const auto coord = key.chunk;
    RequireTxnMessageRoom(txn, message);
    if (plan.reads_chunk) RequireTxnPointReadRoom(txn, entry, coord);
    // Capture the view before admitting any read dependency. RETURNING can
    // still refuse the row on its byte bound while evaluating the write.
    auto read = plan.reads_chunk ? TxnGetBlock(entry, store, key) : BlockReadMetadata{};
    auto& block = read.values;
    std::vector<ColumnValue> chunk_columns;
    auto version = read.version.value_or(0U);
    const auto visible_version = read.version;
    if (const auto own = entry.writes.find(coord); own != entry.writes.end()) {
        const ChunkState& state = own->second;
        if (plan.reads_chunk_columns) chunk_columns = store.ChunkColumnValues(state.chunk_columns.get());
        version = store.ReportedVersion(state.version);
    } else {
        if (plan.reads_chunk_columns)
            chunk_columns = store.ChunkColumnValues(store.ReadChunkStateAt(*entry.snapshot, coord).chunk_columns.get());
        if (plan.reads_chunk && entry.blocks && entry.blocks->writes.contains(coord))
            version = store.ReportedVersion(entry.blocks->deltas.rows().lower_bound({coord, 0U})->second.before.version);
    }
    std::vector<ColumnAssignment> assignments;
    const BlockWriteView view{.values = block ? &*block : nullptr, .chunk_columns = chunk_columns, .version = version,
        .written = visible_version.has_value()};
    const bool applied = decide(view, assignments);
    if (plan.reads_chunk_columns) TxnRead(txn, entry, store, std::span<const ChunkCoord>(&coord, 1U));
    if (!applied) {
        if (plan.reads_chunk && !plan.reads_chunk_columns) TxnEditBlock(txn, entry, store, key, TxnBlockAction::kObserve);
        if (rows) {
            session.refused_write = refused();
            return std::move(*rows).Reply(ReturningPrefix(false, visible_version.has_value(), visible_version.value_or(0U)), {}, continuation);
        }
        return ErrorReply(ConditionFailedError(version));
    }
    TxnEditBlock(txn, entry, store, key, del == nullptr ? TxnBlockAction::kReplace : TxnBlockAction::kDelete,
        del == nullptr ? &assignments : nullptr, plan.reads_chunk && !plan.reads_chunk_columns);
    if (message) txn.SetMessage(std::move(message));
    // The chunk is the transaction's own until COMMIT: no version yet.
    if (rows) return std::move(*rows).Reply(ReturningPrefix(true, false, 0U), {}, continuation);
    return NullReply();
}

std::string CommandEngine::TxnCommit(SessionState& session) {
    if (session.transaction == nullptr) {
        throw std::invalid_argument("no transaction is open");
    }
    // COMMIT ends the transaction whatever it answers.
    const std::unique_ptr<SessionTransaction> txn = std::move(session.transaction);
    // A repeated COMMIT answers the first one's result before it is checked
    // against tables that have moved on.
    std::optional<TxnRequestHold> once;
    if (txn->request) {
        once.emplace(AdmitCommit(session, *txn));
        if (once->retained()) return TxnGroupReply(*once->retained());
    }
    if (txn->range && txn->writer != nullptr) {
        const auto* const routes = RoutesOf(session);
        if (routes == nullptr || !routes->Reads(*txn->range, catalog_->replication_group()->membership.group))
            throw TransactionConflictError(TxnConflictReason::kRangeMoved,
                "range " + std::to_string(*txn->range) + " of the transaction went to another group; nothing was written");
    }
    std::vector<CatalogTxnParticipant> participants;
    for (const auto& [_, table] : txn->tables)
        if (table.touched) participants.push_back({table.table, table.snapshot.get()});
    const auto remaining = TxnRemaining(*txn);
    if (participants.empty()) return NullReply();
    const auto leases = catalog_->AcquireTxnTables(participants, remaining, StatementStopToken());
    if (txn->writer == nullptr) {
        for (const auto& held : leases)
            (void)held.lease.store().CommitTransaction(*TxnTable(*txn, held.table->table_name()).snapshot, {}, {});
        return NullReply();
    }
    std::optional<ScopedWriteMetadata> write_metadata;
    const auto* tag = txn->tag ? &*txn->tag : nullptr;
    if (txn->message || tag != nullptr)
        write_metadata.emplace(WriteMetadata{.message = txn->message ? &*txn->message : nullptr, .tag = tag});
    auto* const replicated = ManagedWrites();
    if (txn->multiple_writers || once || replicated) {
        // The complete lease cohort excludes name changes through publication.
        std::vector<TxnGroupTable> tables;
        tables.reserve(leases.size());
        for (const auto& held : leases) {
            const auto& name = held.table->table_name();
            auto& table = TxnTable(*txn, name);
            const bool writing = TxnWrittenChunkCount(table) != 0U;
            if (writing) {
                RequireRight(session, name, Right::kWrite);
                catalog_->RequireDiskRoom(held.table.get());
            }
            auto& participant = tables.emplace_back(TxnGroupTable{
                .store = &held.lease.store(), .snapshot = table.snapshot.get(), .name = name,
                .reads = {table.read_set.begin(), table.read_set.end()},
                .deltas = table.blocks ? &table.blocks->deltas : nullptr,
                .memory = table.blocks ? &table.blocks->memory : nullptr,
                .writer = writing, .publishes_message = txn->message_table == &table});
            participant.writes.reserve(table.writes.size());
            for (auto& [coord, state] : table.writes)
                participant.writes.push_back({.coord = coord, .state = std::move(state)});
        }
        const auto* request = once ? &once->request() : nullptr;
        if (replicated == nullptr) return catalog_->CommitTxnGroup(std::move(tables), TxnRemaining(*txn), request);
        const auto decision = [&] {
            try {
                return CommitReplicated(session, *replicated, std::move(tables), TxnRemaining(*txn), request);
            } catch (const RangeRefusedError& error) {
                // The transaction is gone in both cases, so the client runs all of it
                // again: here later, or at the new owner.
                throw TransactionConflictError(error.busy() ? TxnConflictReason::kRangeFrozen : TxnConflictReason::kRangeMoved,
                    error.what());
            }
        }();
        if (!decision) return NullReply();
        if (txn->multiple_writers || request) return TxnGroupReply(*decision);
        std::string reply;
        Protocol::AppendInteger(reply, decision->versions.front().revision);
        return reply;
    }
    auto& writer = *txn->writer;
    RequireRight(session, writer.table->name(), Right::kWrite);
    // Refused like a plain write; the transaction ends unapplied.
    catalog_->RequireDiskRoom(writer.table.get());
    ChunkStore* store = nullptr;
    std::vector<TxnTableReads> other_reads;
    other_reads.reserve(leases.size() - 1U);
    for (const auto& held : leases) {
        auto& table = TxnTable(*txn, held.table->name());
        if (&table == &writer) store = &held.lease.store();
        else other_reads.push_back({.store = &held.lease.store(), .snapshot = table.snapshot.get(),
            .coords = {table.read_set.begin(), table.read_set.end()},
            .deltas = table.blocks ? &table.blocks->deltas : nullptr});
    }
    if (store == nullptr) throw std::logic_error("transaction writer has no table lease");
    const std::vector<ChunkCoord> read_set(writer.read_set.begin(), writer.read_set.end());
    std::vector<TxnChunkWrite> writes;
    writes.reserve(writer.writes.size());
    for (auto& [coord, state] : writer.writes) {
        writes.push_back(TxnChunkWrite{.coord = coord, .state = std::move(state)});
    }
    const std::uint64_t version = store->CommitTransactionImpl(*writer.snapshot, read_set, std::move(writes), nullptr,
        std::move(other_reads), writer.blocks ? &writer.blocks->deltas : nullptr,
        writer.blocks ? &writer.blocks->memory : nullptr);
    if (version == 0) {
        return NullReply();
    }
    std::string reply;
    Protocol::AppendInteger(reply, version);
    return reply;
}

}  // namespace chunkdb
