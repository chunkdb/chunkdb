#include "wal_writer.hpp"
#include "request_storage_timing.hpp"

#include <algorithm>
#include <chrono>
#include <cerrno>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <functional>
#include <limits>
#include <new>
#include <stdexcept>
#include <system_error>
#include <string>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include "checkpoint.hpp"
#include "chunkdb/change_feed.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/file_layout.hpp"
#include "chunkdb/logging.hpp"
#include "durability_io.hpp"
#include "shared_durability_log.hpp"
#include "wal_stream_pool.hpp"
#include "wal_path.hpp"
#include "feed_slots.hpp"
#include "feed_prefix.hpp"

namespace chunkdb {

bool ResizeWalPreservingLinks(const std::filesystem::path& path, std::uint64_t size, bool durable) {
    if (std::filesystem::hard_link_count(path) > 1U) {
        auto bytes = LoadFile(path);
        if (size > bytes.size()) throw std::runtime_error("WAL trim exceeds its current length: " + path.string());
        bytes.resize(static_cast<std::size_t>(size));
        // The original prefix can already be durable even in relaxed mode.
        // Persist its replacement before publishing a new inode; directory
        // synchronization still follows the caller's durability contract.
        AtomicWrite(path, bytes, true, false, nullptr, nullptr, false);
        CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_WAL_REPLACE_AFTER_RENAME_ONCE");
        if (durable) SyncDirectoryPath(path.parent_path());
        return true;
    } else {
        std::filesystem::resize_file(path, size);
        return false;
    }
}

[[nodiscard]] const char* ErrnoName(int err) {
    switch (err) {
#ifdef EACCES
        case EACCES:
            return "EACCES";
#endif
#ifdef EMFILE
        case EMFILE:
            return "EMFILE";
#endif
#ifdef ENFILE
        case ENFILE:
            return "ENFILE";
#endif
#ifdef ENOSPC
        case ENOSPC:
            return "ENOSPC";
#endif
#ifdef EROFS
        case EROFS:
            return "EROFS";
#endif
        default:
            return "UNKNOWN";
    }
}

[[nodiscard]] std::system_error BuildWalOpenError(
    NativeFilePath path,
    int err) {
    return std::system_error(err, std::generic_category(),
        "failed to open WAL file for append: " + path.string() +
        " (errno=" + std::to_string(err) +
        ", code=" + ErrnoName(err) +
        ", msg='" + std::strerror(err) + "')");
}
WalFrameBuilder::WalFrameBuilder(
    std::vector<std::uint8_t>* batch,
    std::uint64_t schema_version,
    const std::vector<std::uint8_t>& tag,
    std::optional<std::string_view> user,
    bool gc,
    const FeedMessage* message,
    const std::string* write_tag,
    std::span<const std::uint8_t> txn)
    : batch_(batch), header_index_(batch == nullptr ? 0 : batch->size()), records_begin_(0),
      frame_flags_(gc ? kWalFrameGc : 0U) {
    if (batch_ == nullptr) {
        throw std::invalid_argument("WAL batch must not be null");
    }
    // Validate the entire TLV area before changing the caller's batch.
    if (tag.size() > std::numeric_limits<std::uint16_t>::max() - 2U * kWalTlvHeaderSize - 8U) {
        throw std::invalid_argument("WAL frame tag is too long");
    }
    const std::size_t user_size = user.has_value() ? user->size() : 0U;
    if (user_size > std::numeric_limits<std::uint16_t>::max()) {
        throw std::invalid_argument("WAL frame user is too long");
    }
    if (message != nullptr && (gc || !IsValidFeedChannel(message->channel) ||
            message->payload.size() > kMaxFeedMessageBytes)) {
        throw std::invalid_argument("WAL frame message is invalid");
    }
    const std::size_t message_size = message == nullptr ? 0U : 1U + message->channel.size() + message->payload.size();
    if (write_tag != nullptr && (gc || write_tag->size() > kMaxWriteTagBytes))
        throw std::invalid_argument("WAL frame write tag is invalid");
    if (gc && !txn.empty()) throw std::invalid_argument("WAL collection frame cannot carry a transaction");
    const std::size_t tlv_bytes = (tag.empty() ? 0U : kWalTlvHeaderSize + tag.size()) +
        (schema_version > 1U ? kWalTlvHeaderSize + 8U : 0U) +
        (user_size == 0U ? 0U : kWalTlvHeaderSize + user_size) +
        (message == nullptr ? 0U : kWalTlvHeaderSize + message_size) +
        (write_tag == nullptr ? 0U : kWalTlvHeaderSize + write_tag->size()) +
        (txn.empty() ? 0U : kWalTlvHeaderSize + txn.size());
    if (tlv_bytes > std::numeric_limits<std::uint16_t>::max()) {
        throw std::invalid_argument("WAL frame TLV area is too long");
    }
    // Reserve the fixed header; Finish() fills it once the body is known.
    batch_->resize(batch_->size() + kWalFrameFixedHeaderSize, 0U);
    if (!tag.empty()) {
        WriteLe16(*batch_, kWalTlvTag);
        WriteLe16(*batch_, static_cast<std::uint16_t>(tag.size()));
        batch_->insert(batch_->end(), tag.begin(), tag.end());
        tlv_size_ = static_cast<std::uint16_t>(kWalTlvHeaderSize + tag.size());
    }
    if (schema_version > 1U) {
        WriteLe16(*batch_, kWalTlvSchema);
        WriteLe16(*batch_, 8U);
        WriteLe64(*batch_, schema_version);
        tlv_size_ = static_cast<std::uint16_t>(tlv_size_ + kWalTlvHeaderSize + 8U);
    }
    if (user_size != 0U) {
        WriteLe16(*batch_, kWalTlvUser);
        WriteLe16(*batch_, static_cast<std::uint16_t>(user_size));
        batch_->insert(batch_->end(), user->begin(), user->end());
        tlv_size_ = static_cast<std::uint16_t>(tlv_size_ + kWalTlvHeaderSize + user_size);
    }
    if (message != nullptr) {
        WriteLe16(*batch_, kWalTlvMessage);
        WriteLe16(*batch_, static_cast<std::uint16_t>(message_size));
        batch_->push_back(static_cast<std::uint8_t>(message->channel.size()));
        batch_->insert(batch_->end(), message->channel.begin(), message->channel.end());
        batch_->insert(batch_->end(), message->payload.begin(), message->payload.end());
        tlv_size_ = static_cast<std::uint16_t>(tlv_size_ + kWalTlvHeaderSize + message_size);
    }
    if (write_tag != nullptr) {
        WriteLe16(*batch_, kWalTlvWriteTag);
        WriteLe16(*batch_, static_cast<std::uint16_t>(write_tag->size()));
        batch_->insert(batch_->end(), write_tag->begin(), write_tag->end());
        tlv_size_ = static_cast<std::uint16_t>(tlv_size_ + kWalTlvHeaderSize + write_tag->size());
    }
    if (!txn.empty()) {
        WriteLe16(*batch_, kWalTlvTxn);
        WriteLe16(*batch_, static_cast<std::uint16_t>(txn.size()));
        batch_->insert(batch_->end(), txn.begin(), txn.end());
        tlv_size_ = static_cast<std::uint16_t>(tlv_size_ + kWalTlvHeaderSize + txn.size());
    }
    // The header CRC slot follows the TLV area.
    batch_->resize(batch_->size() + kWalFrameHeaderCrcSize, 0U);
    records_begin_ = batch_->size();
}

namespace {
std::vector<std::uint8_t>* PrepareGroupedBatch(std::vector<std::uint8_t>* batch,
    std::uint64_t schema_version, const std::vector<std::uint8_t>& tag,
    std::optional<std::string_view> user, const WalGroupRef& group) {
    if (batch == nullptr) throw std::invalid_argument("WAL batch must not be null");
    if (&tag == batch) throw std::invalid_argument("grouped WAL tag must not alias its staging batch");
    (void)SerializeWalGroupRef(group);
    if (tag.size() > std::numeric_limits<std::uint16_t>::max() - 2U * kWalTlvHeaderSize - 8U)
        throw std::invalid_argument("WAL frame tag is too long");
    const auto user_size = user ? user->size() : 0U;
    if (user_size > std::numeric_limits<std::uint16_t>::max())
        throw std::invalid_argument("WAL frame user is too long");
    if (user_size != 0U && !batch->empty()) {
        const auto* first = reinterpret_cast<const std::uint8_t*>(user->data());
        const auto* end = first + user_size;
        const auto* batch_end = batch->data() + batch->size();
        const std::less<const std::uint8_t*> before;
        if (before(first, batch_end) && before(batch->data(), end))
            throw std::invalid_argument("grouped WAL user must not alias its staging batch");
    }
    const auto tlv_bytes = (tag.empty() ? 0U : kWalTlvHeaderSize + tag.size()) +
        (schema_version > 1U ? kWalTlvHeaderSize + 8U : 0U) +
        (user_size == 0U ? 0U : kWalTlvHeaderSize + user_size) + kWalTlvHeaderSize + kWalGroupRefBytes;
    if (tlv_bytes > std::numeric_limits<std::uint16_t>::max())
        throw std::invalid_argument("WAL frame TLV area is too long");
    const auto header_bytes = kWalFrameFixedHeaderSize + tlv_bytes + kWalFrameHeaderCrcSize;
    if (header_bytes > batch->max_size() - batch->size())
        throw std::length_error("WAL batch header exceeds its byte limit");
    // Allocate before even the ordinary constructor can mutate this batch.
    batch->reserve(batch->size() + header_bytes);
    return batch;
}
}  // namespace

WalFrameBuilder::WalFrameBuilder(std::vector<std::uint8_t>* batch, std::uint64_t schema_version,
    const std::vector<std::uint8_t>& tag, std::optional<std::string_view> user,
    bool gc, const WalGroupRef& group)
    : WalFrameBuilder(PrepareGroupedBatch(batch, schema_version, tag, user, group), schema_version, tag, user, gc) {
    const auto bytes = SerializeWalGroupRef(group);
    batch_->resize(records_begin_ - kWalFrameHeaderCrcSize);
    WriteLe16(*batch_, kWalTlvGroup);
    WriteLe16(*batch_, static_cast<std::uint16_t>(bytes.size()));
    batch_->insert(batch_->end(), bytes.begin(), bytes.end());
    tlv_size_ = static_cast<std::uint16_t>(tlv_size_ + kWalTlvHeaderSize + bytes.size());
    batch_->resize(batch_->size() + kWalFrameHeaderCrcSize, 0U);
    records_begin_ = batch_->size();
}

void WalFrameBuilder::Reserve(std::size_t record_bytes) {
    if (finished_) {
        throw std::logic_error("WAL frame already finished");
    }
    // The records would be refused once appended; nothing is reserved for them.
    const auto held = batch_->size() - header_index_;
    if (held > kMaxWalFrameBytes - kWalFrameTrailerSize ||
        record_bytes > kMaxWalFrameBytes - kWalFrameTrailerSize - held)
        throw std::invalid_argument("WAL frame exceeds its byte limit");
    batch_->reserve(batch_->size() + record_bytes + kWalFrameTrailerSize);
}

std::size_t WalFrameBuilder::SpanRecordBytes(std::size_t size) noexcept {
    return kWalRecordHeaderSize + kWalSpanOffsetSize + size;
}

std::size_t WalFrameBuilder::ChunkColumnsRecordBytes(const ChunkColumnState& state) noexcept {
    return kWalRecordHeaderSize + state.bytes.size();
}

std::size_t WalFrameBuilder::VarUpdateRecordBytes(const ChunkVars& vars, const VarUndo& undo) {
    if (undo.replaced) {
        return kWalRecordHeaderSize + vars.encoded_size();
    }
    std::size_t bytes = 0;
    for (const auto key : undo.keys) {
        const auto value = vars.Find(key);
        bytes += kWalRecordHeaderSize + (value.has_value() ? kVarEntryHeaderBytes + value->size() : 8U);
    }
    return bytes;
}

void WalFrameBuilder::AppendSpan(
    std::uint32_t byte_offset,
    const std::uint8_t* bytes,
    std::size_t size) {
    if (finished_) {
        throw std::logic_error("WAL frame already finished");
    }
    if (bytes == nullptr || size == 0) {
        throw std::invalid_argument("WAL delta payload must not be empty");
    }
    if (size > std::numeric_limits<std::uint32_t>::max() - kWalSpanOffsetSize ||
        size > std::numeric_limits<std::uint32_t>::max() - byte_offset) {
        throw std::invalid_argument("WAL span too large");
    }
    RequireRecordSize(kWalSpanOffsetSize + size);
    batch_->reserve(batch_->size() + kWalRecordHeaderSize + kWalSpanOffsetSize + size);
    BeginRecord(kWalRecordSpan, kWalSpanOffsetSize + size);
    WriteLe32(*batch_, byte_offset);
    batch_->insert(batch_->end(), bytes, bytes + size);
}

void WalFrameBuilder::RequireRecordSize(std::size_t body_size) const {
    if (finished_) {
        throw std::logic_error("WAL frame already finished");
    }
    if (body_size > std::numeric_limits<std::uint32_t>::max()) {
        throw std::invalid_argument("WAL record too large");
    }
    if (record_count_ >= std::numeric_limits<std::uint32_t>::max()) {
        throw std::invalid_argument("WAL frame record count overflow");
    }
    const auto held = batch_->size() - header_index_;
    if (held > kMaxWalFrameBytes - kWalRecordHeaderSize - kWalFrameTrailerSize ||
        body_size > kMaxWalFrameBytes - kWalRecordHeaderSize - kWalFrameTrailerSize - held)
        throw std::invalid_argument("WAL frame exceeds its byte limit");
}

void WalFrameBuilder::BeginRecord(std::uint8_t type, std::size_t body_size) {
    RequireRecordSize(body_size);
    batch_->push_back(type);
    WriteLe32(*batch_, static_cast<std::uint32_t>(body_size));
    record_count_ += 1;
}

void WalFrameBuilder::RequireVarOrder(VarKey key) {
    if (has_var_replace_ || (last_var_key_.has_value() && key <= *last_var_key_)) {
        throw std::logic_error("value records of a WAL frame out of order");
    }
    last_var_key_ = key;
}

void WalFrameBuilder::AppendVarPut(VarKey key, std::span<const std::uint8_t> value) {
    RequireVarOrder(key);
    BeginRecord(kWalRecordVarPut, kVarEntryHeaderBytes + value.size());
    WriteLe32(*batch_, key.column_id);
    WriteLe32(*batch_, key.block_index);
    WriteLe32(*batch_, static_cast<std::uint32_t>(value.size()));
    batch_->insert(batch_->end(), value.begin(), value.end());
}

void WalFrameBuilder::AppendVarDel(VarKey key) {
    RequireVarOrder(key);
    BeginRecord(kWalRecordVarDel, 8U);
    WriteLe32(*batch_, key.column_id);
    WriteLe32(*batch_, key.block_index);
}

void WalFrameBuilder::AppendVarReplace(const ChunkVars& vars) {
    if (has_var_replace_ || last_var_key_.has_value()) {
        throw std::logic_error("value records of a WAL frame out of order");
    }
    has_var_replace_ = true;
    BeginRecord(kWalRecordVarReplace, vars.encoded_size());
    batch_->insert(batch_->end(), vars.Encode().begin(), vars.Encode().end());
}

void WalFrameBuilder::AppendVarUpdate(const ChunkVars& vars, const VarUndo& undo) {
    if (undo.replaced) {
        AppendVarReplace(vars);
        return;
    }
    // One reservation for all records, so a large update does not copy the
    // batch once per record.
    const std::size_t bytes = VarUpdateRecordBytes(vars, undo);
    const auto held = batch_->size() - header_index_;
    if (held > kMaxWalFrameBytes - kWalFrameTrailerSize ||
        bytes > kMaxWalFrameBytes - kWalFrameTrailerSize - held)
        throw std::invalid_argument("WAL frame exceeds its byte limit");
    batch_->reserve(batch_->size() + bytes);
    for (const auto key : undo.keys) {
        if (const auto value = vars.Find(key); value.has_value()) {
            AppendVarPut(key, *value);
        } else {
            AppendVarDel(key);
        }
    }
}

void WalFrameBuilder::AppendChunkColumns(const ChunkColumnState& state) {
    if (has_chunk_columns_) throw std::logic_error("a WAL frame replaces chunk columns at most once");
    if (state.bytes.empty() || state.bytes.size() > kMaxChunkColumnsSectionBytes)
        throw std::invalid_argument("WAL chunk columns have an invalid section size");
    BeginRecord(kWalRecordChunkColumns, state.bytes.size());
    batch_->insert(batch_->end(), state.bytes.begin(), state.bytes.end());
    has_chunk_columns_ = true;
}

std::size_t WalFrameBuilder::Finish(std::uint64_t revision, std::uint64_t commit_time_ms) {
    if (finished_) {
        throw std::logic_error("WAL frame already finished");
    }
    if (record_count_ == 0) {
        throw std::invalid_argument("WAL frame must contain at least one record");
    }
    const std::size_t body_size = batch_->size() - records_begin_;
    if (batch_->size() - header_index_ > kMaxWalFrameBytes - kWalFrameTrailerSize)
        throw std::invalid_argument("WAL frame exceeds its byte limit");
    if (body_size > std::numeric_limits<std::uint32_t>::max()) {
        throw std::invalid_argument("WAL frame body too large");
    }

    auto* out = std::copy_n(kWalFrameMagic, kWalFrameMagicSize, batch_->data() + header_index_);
    const auto write_le = [&out](auto value) {
        for (std::size_t i = 0; i < sizeof(value); ++i)
            *out++ = static_cast<std::uint8_t>(value >> (8U * i));
    };
    write_le(revision);
    write_le(commit_time_ms);
    write_le(frame_flags_);
    write_le(tlv_size_);
    write_le(static_cast<std::uint32_t>(record_count_));
    write_le(static_cast<std::uint32_t>(body_size));

    // The header CRC covers everything after the magic up to the end of the
    // TLV area, so a tag is as protected as the revision.
    const std::size_t crc_at = records_begin_ - kWalFrameHeaderCrcSize;
    const std::uint32_t header_crc = Crc32(
        batch_->data() + header_index_ + kWalFrameMagicSize,
        crc_at - header_index_ - kWalFrameMagicSize);
    out = batch_->data() + crc_at;
    write_le(header_crc);

    WriteLe32(*batch_, Crc32(batch_->data() + records_begin_, body_size));
    finished_ = true;
    return batch_->size() - header_index_;
}
std::uint64_t ChunkStore::CurrentWalFileSize(
    const RegularChunk& chunk, NativeFilePath wal_path) const {
    // While the chunk's append stream is open it is the only writer of the
    // WAL: whatever truncates, replaces or removes the file closes the stream
    // first. Its size then needs no lookup of the path, which every
    // group-commit flush would otherwise pay.
    if (chunk.wal_append_stream != nullptr) {
        if (const auto size = chunk.wal_append_stream->size()) {
            if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WAL_SIZE_STAT_FAIL_ONCE")) {
                throw std::runtime_error(
                    "injected WAL size inspection failure: " + wal_path.string());
            }
            return *size;
        }
    }
    stats_chunk_file_probes_.fetch_add(1, std::memory_order_relaxed);
    std::error_code ec;
    const auto size = WalFileSize(wal_path, ec);
    if (ec == std::errc::no_such_file_or_directory || ec == std::errc::not_a_directory) {
        // Definitively absent: there is no committed WAL to preserve.
        return 0;
    }
    if (!ec && ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WAL_SIZE_STAT_FAIL_ONCE")) {
        throw std::runtime_error(
            "injected WAL size inspection failure: " + wal_path.string());
    }
    if (ec) {
        // Never interpret an inspection failure as an empty WAL: doing so would
        // let a failed rollback remove or under-truncate a WAL that still holds
        // committed records. Fail closed so the caller can neutralize safely.
        throw std::runtime_error(
            "failed to determine WAL size for rollback baseline: " + wal_path.string() +
            " (ec=" + std::to_string(ec.value()) + ", msg='" + ec.message() + "')");
    }
    return static_cast<std::uint64_t>(size);
}

void ChunkStore::TruncateWalTail(
    const ChunkCoord& chunk_coord,
    const std::shared_ptr<RegularChunk>& chunk,
    std::uint64_t committed_size,
    bool force_sync,
    NativeFilePath wal_path) {
    if (chunk->checkpoint_io) {
        throw std::logic_error("chunk files are owned by a running background checkpoint");
    }
    SnapshotGenerationWriteGuard snapshot_write(this, chunk_coord);
    chunk->wal_size_needs_probe = true;
    chunk->wal_boundary_durable = false;

    // Close the append stream so its buffered position cannot resurrect the
    // truncated tail on the next write.
    CloseWalAppendStream(chunk);

    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WAL_EXISTS_STAT_FAIL_ONCE")) {
        throw std::runtime_error(
            "injected WAL existence inspection failure during rollback: " + wal_path.string());
    }

    std::error_code exists_ec;
    const bool present = WalFileExists(wal_path, exists_ec);
    if (exists_ec) {
        // An errored stat is not proof of absence. Treating it as "nothing to
        // neutralize" would leave the rejected record on disk while the caller
        // reports a clean rollback, so fail closed instead.
        throw std::runtime_error(
            "failed to stat WAL during rollback: " + wal_path.string() +
            " (ec=" + std::to_string(exists_ec.value()) + ", msg='" + exists_ec.message() + "')");
    }
    if (committed_size == 0) {
        if (present) {
            if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WAL_REMOVE_FAIL_ONCE")) {
                throw std::runtime_error(
                    "injected WAL removal failure during rollback: " + wal_path.string());
            }
            std::error_code remove_ec;
            std::filesystem::remove(wal_path.path(), remove_ec);
            if (remove_ec) {
                throw std::runtime_error(
                    "failed to remove WAL during rollback: " + wal_path.string() +
                    " (ec=" + std::to_string(remove_ec.value()) + ", msg='" + remove_ec.message() + "')");
            }
        }
        chunk->wal_header_written = false;
        if (force_sync) {
#ifdef CHUNKDB_FAILPOINTS
            SyncRemovedWalDirectory(wal_path,
                ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WAL_ROLLBACK_SYNC_FAIL_ONCE"));
#else
            SyncRemovedWalDirectory(wal_path);
#endif
        } else if (present) {
            NoteUnsyncedDir(wal_path.parent_path());
        }
        if (feed_slots_) feed_slots_->prefix_index().Truncate(chunk_coord, 0U);
        snapshot_write.Finish();
        return;
    }
    if (!present) {
        throw std::runtime_error("WAL required by the rollback boundary is missing: " + wal_path.string());
    }

    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WAL_RESIZE_FAIL_ONCE")) {
        throw std::runtime_error(
            "injected WAL truncation failure during rollback: " + wal_path.string());
    }
    {
        // A WAL with other links is replaced by a new file under its name,
        // so this follows the rule of every other step that replaces a WAL:
        // under the publish lock, and with its entry synced once a barrier
        // has set the durability floor. A barrier that drained this WAL may
        // sync either file, and only a durable rename leaves the
        // acknowledged prefix in the one a power loss keeps.
        std::lock_guard publish_lock(checkpoint_publish_mutex_);
        const bool strict = force_sync || barrier_durability_floor_.load(std::memory_order_acquire);
        if (ResizeWalPreservingLinks(wal_path.path(), committed_size, strict) && !strict) {
            NoteUnsyncedDir(wal_path.parent_path());
        }
    }
    chunk->wal_header_written = committed_size >= ChunkWalHeaderBytes(geometry_.dims());
    if (force_sync) {
#ifdef CHUNKDB_FAILPOINTS
        SyncNativeFilePath(wal_path, ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WAL_ROLLBACK_SYNC_FAIL_ONCE"));
#else
        SyncNativeFilePath(wal_path);
#endif
    } else {
        NoteUnsyncedFile(wal_path);
    }
    if (feed_slots_) feed_slots_->prefix_index().Truncate(chunk_coord, committed_size);
    snapshot_write.Finish();
}

void ChunkStore::FlushWalBatch(
    const ChunkCoord& chunk_coord,
    const std::shared_ptr<RegularChunk>& chunk,
    bool force_sync,
    bool allow_pool,
    WalFlushMode mode,
    const NativeFilePath* known_path) {
    if (chunk->wal_batch.empty()) {
        return;
    }
    const RequestStorageTimer wal_timing(RequestStoragePhase::kWalDrain);
    const ScopedIoPhaseTimer timing(measure_io_phases_ ? &stats_wal_batch_flush_us_ : nullptr);
    if (mode == WalFlushMode::kLive || mode == WalFlushMode::kOrdinary || mode == WalFlushMode::kConditional)
        ThrowIfDurabilityPoisoned();
    if (mode == WalFlushMode::kEviction &&
        (durability_poisoned_.load(std::memory_order_acquire) || SnapshotGenerationFailed())) return;
    if (chunk->checkpoint_io) {
        throw std::logic_error("chunk files are owned by a running background checkpoint");
    }

    // An eviction or transaction boundary can use an existing stream, but
    // can flush through a temporary one when the pool has no slot to spare.
    const bool stream_open = WalAppendStreamOpen(*chunk);
    const bool temporary = !allow_pool && !stream_open;
    std::optional<WalPathBuffer> path_buffer;
    const NativeFilePath wal_path = known_path ? *known_path
        : WalPathName(path_buffer.emplace(data_dir_, geometry_, chunk_coord));
    if (temporary) chunk->wal_size_needs_probe = true;
    // Captured before any file mutation: on a failed or torn append the WAL
    // is truncated back to this boundary, so a later retry of the retained
    // batch can never duplicate records behind partial bytes, and a rejected
    // ordinary mutation cannot leave its records durable.
    const std::uint64_t pre_flush_size = chunk->wal_size_needs_probe
        ? CurrentWalFileSize(*chunk, wal_path)
        : 0U;
    const bool share_sync = mode == WalFlushMode::kOrdinary && force_sync && shared_durability_log_ != nullptr;
    if (share_sync) {
        if (chunk->pending_wal_flush_updates != 1U)
            throw std::logic_error("shared durability requires one ordinary mutation per chunk append");
        auto& frame = chunk->wal_batch;
        frame[20U] |= static_cast<std::uint8_t>(kWalFrameSharedDurability);
        const auto crc_at = kWalFrameFixedHeaderSize + ReadLe16(frame, 22U);
        auto crc = Crc32(frame.data() + kWalFrameMagicSize, crc_at - kWalFrameMagicSize);
        for (std::size_t byte = 0U; byte < kWalFrameHeaderCrcSize; ++byte) {
            frame[crc_at + byte] = static_cast<std::uint8_t>(crc);
            crc >>= 8U;
        }
    }

    std::optional<FeedWalPrefixIndex::Prepared> prefix;
    if (feed_slots_ && feed_slots_->ArchiveRequired())
        prefix.emplace(feed_slots_->prefix_index().Prepare(chunk_coord, pre_flush_size, chunk->wal_batch, geometry_.dims()));

    SnapshotGenerationWriteGuard snapshot_write(this, chunk_coord);
    bool first_create = false;
    bool stream_artifact_touched = false;
    bool batch_write_started = false;
    // Closing a fenced store only appends safe batches without certifying them.
    const ScopedDurabilitySync sync_scope(
        mode == WalFlushMode::kClose && durability_poisoned_.load(std::memory_order_acquire)
            ? nullptr : durability_sync_state_.get());
    try {
        std::filesystem::path wal_parent;
        std::optional<WalAppendStream> local;
        WalAppendStream* output;
        const auto kind = temporary ? WalAppendKind::kTemporaryBatch : WalAppendKind::kPooledBatch;
        if (temporary) {
            first_create = !chunk->wal_header_written;
            wal_parent = wal_path.parent_path();
            EnsureWalParentDirectoryCached(wal_parent, false, durability_mode_ != DurabilityMode::kRelaxed);
            output = &local.emplace();
            OpenWalAppendFile(chunk_coord, *output, wal_path, first_create, kind, stream_artifact_touched, {}, &wal_parent);
            if (first_create) chunk->wal_header_written = true;
        } else {
            EnsureWalAppendStream(chunk_coord, chunk, wal_path, first_create, wal_parent, stream_artifact_touched);
            output = chunk->wal_append_stream.get();
        }
        batch_write_started = true;
        {
            const ScopedIoPhaseTimer append_timing(measure_io_phases_ ? &stats_wal_batch_append_us_ : nullptr);
            AppendWalRecords(*output, wal_path, chunk->wal_batch, kind);
        }
        if (mode == WalFlushMode::kConditional) {
            PauseConditionalMutationForTests(ConditionalMutationPausePoint::kAfterWalAppend);
            CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_CONDITIONAL_AFTER_WAL_APPEND_ONCE");
        }

        // A new WAL's directory's own entry, or bytes written without a
        // sync, are not known durable.
        if (!force_sync || share_sync || first_create) {
            chunk->wal_boundary_durable = false;
        }
        if (force_sync && !share_sync) {
            auto* const timing = mode == WalFlushMode::kOrdinary ? wal_durability_timing_.get() : nullptr;
            const auto sync_started = timing ? WalDurabilityTiming::Clock::now() : WalDurabilityTiming::Clock::time_point{};
            SyncWalAppend(wal_path, first_create ? &wal_parent : nullptr);
            if (timing) timing->RecordSync(sync_started, WalDurabilityTiming::Clock::now());
            stats_wal_batch_synced_updates_.fetch_add(chunk->pending_wal_flush_updates, std::memory_order_relaxed);
            stats_wal_batch_syncs_.fetch_add(1, std::memory_order_relaxed);
        } else {
            NoteUnsyncedFile(wal_path);
            if (first_create) {
                NoteUnsyncedDir(wal_parent);
            }
            if (share_sync) shared_durability_log_->Append(chunk_coord, pre_flush_size, chunk->wal_batch);
        }
    } catch (const std::exception&) {
        if (!temporary) CloseWalAppendStream(chunk);
        if (!stream_artifact_touched && !batch_write_started) {
            // Capacity and injected pre-open failures have not changed image,
            // WAL, or intent state. They can close this generation normally
            // without masking another overlapping successful transition.
            snapshot_write.Finish();
            throw;
        }
        // Bytes may have reached the file (fully or torn). Neutralize the
        // appended tail while still inside this odd generation so no reader
        // and no later retry can observe records that were never
        // acknowledged. The batch itself is retained for the caller.
        try {
            if (mode == WalFlushMode::kConditional)
                PauseConditionalMutationForTests(ConditionalMutationPausePoint::kBeforeWalRollback);
            // Undo the append even if its sync fenced the store. This sync
            // only persists the removal of the rejected tail. It neither
            // clears the fence nor credits any earlier bytes as durable.
            const ScopedDurabilitySync rollback_sync(
                durability_poisoned_.load(std::memory_order_acquire) ? nullptr : durability_sync_state_.get());
            // A refused conditional write stays refused after a power loss,
            // so its cut is synced even where the append is not.
            TruncateWalTail(chunk_coord, chunk, pre_flush_size,
                force_sync || mode == WalFlushMode::kConditional, wal_path);
            snapshot_write.Finish();
        } catch (const std::exception& repair_error) {
            chunk->wal_repair_failed = true;
            durability_poisoned_.store(true, std::memory_order_release);
            const std::string reason =
                "WAL append repair failed for chunk (" + std::to_string(chunk_coord.x) + "," +
                std::to_string(chunk_coord.y) + "): " + repair_error.what();
            PoisonDurability(reason);
            throw WriteOutcomeUnknownError(
                "the records of this flush may or may not be applied: " + reason +
                "; the store is fail-closed until RECOVER TABLE or a restart", WriteOutcomeUnknownError::Stage::kWalAppendRepair);
        }
        throw;
    }

    if (prefix) feed_slots_->prefix_index().Commit(std::move(*prefix));
    stats_wal_batch_flushes_.fetch_add(1, std::memory_order_relaxed);
    chunk->wal_batch.clear();
    chunk->pending_wal_flush_updates = 0;
    // The batch is appended and cleared. If durability was required, the
    // native WAL or its shared-log record has been synced.
    // Publishing the even snapshot generation is post-commit bookkeeping: if
    // it fails, the generation stays odd, which fail-closes the store on the
    // next transition (the designed recovery path). Surfacing that failure as
    // a throw here would make an ordinary-write caller roll back and return
    // -ERR for a write that is already durable, resurrecting it after
    // restart. Log and swallow instead; never contradict the commit.
    try {
        snapshot_write.Finish();
    } catch (const std::exception& publish_error) {
        try {
            LogMessage(
                LogLevel::kWarn,
                LogComponent::kStore,
                "WAL batch committed but snapshot generation could not be republished; "
                "store will fail closed until RECOVER TABLE or a writer restart",
                {
                    {"chunk_x", std::to_string(chunk_coord.x)},
                    {"chunk_y", std::to_string(chunk_coord.y)},
                    {"error", publish_error.what()},
                });
        } catch (...) {
            // Logging is best-effort; the appended batch stands.
        }
    }
}

void ChunkStore::SyncRemovedWalDirectory(
    NativeFilePath wal_path,
    [[maybe_unused]] bool inject_failure) {
    const auto directory = wal_path.parent_path();
    // An absent entry may be an unlink whose previous sync failed. If the
    // chunk directory is absent too, make that absence durable at its parent.
#ifdef CHUNKDB_FAILPOINTS
    if (!SyncDirectoryPathIfPresent(directory, inject_failure)) {
        SyncDirectoryPath(directory.parent_path(), inject_failure);
    }
#else
    if (!SyncDirectoryPathIfPresent(directory)) SyncDirectoryPath(directory.parent_path());
#endif
}

void ChunkStore::AppendWalRecords(
    WalAppendStream& stream,
    NativeFilePath path,
    std::span<const std::uint8_t> bytes,
    WalAppendKind kind) {
    if constexpr (kFailpointsCompiled) {
        if (const auto hold = ConsumeFailpointDelayMs("CHUNKDB_FAILPOINT_WAL_APPEND_HOLD_MS_ONCE");
            hold.count() > 0) {
            std::this_thread::sleep_for(hold);
        }
        if (const auto hold = wal_append_hold_ms_for_tests_.load(std::memory_order_relaxed); hold > 0) {
            std::this_thread::sleep_for(std::chrono::milliseconds(hold));
        }
        const bool crash = ConsumeFailpointEnv("CHUNKDB_FAILPOINT_CRASH_WAL_BATCH_TORN_WRITE_ONCE");
        if (crash || (kind == WalAppendKind::kTransaction &&
                ConsumeFailpointEnv("CHUNKDB_FAILPOINT_TXN_APPEND_ENOSPC_ONCE")) ||
            ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WAL_APPEND_ENOSPC_ONCE")) {
            stream.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size() / 2U));
            stream.flush();
            if (crash) ExitAbruptly(86);
            throw std::system_error(ENOSPC, std::generic_category(), "injected ENOSPC while appending to WAL: " + path.string());
        }
    }

    stream.write(reinterpret_cast<const char*>(bytes.data()), static_cast<std::streamsize>(bytes.size()));
    stream.flush();
    if (!stream.good()) {
        throw std::system_error(stream.error(), std::generic_category(), "failed to append WAL records: " + path.string());
    }
    CrashAtFailpoint("CHUNKDB_FAILPOINT_CRASH_WAL_BATCH_BEFORE_SYNC_ONCE");
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WAL_BATCH_SYNC_FAIL_ONCE")) {
        // This hook interrupts the append before its durability step.
        // WAL_BATCH_FSYNC_EIO_ONCE exercises the native sync failure.
        throw std::runtime_error("injected WAL batch sync failure: " + path.string());
    }

    if (kind != WalAppendKind::kPooledBatch) {
        stream.close();
        int close_error = stream.error();
        if constexpr (kFailpointsCompiled) {
            if (close_error == 0 && (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WAL_APPEND_CLOSE_ENOSPC_ONCE") ||
                (kind == WalAppendKind::kTransaction &&
                    ConsumeFailpointEnv("CHUNKDB_FAILPOINT_TXN_APPEND_CLOSE_ENOSPC_ONCE")))) {
                close_error = ENOSPC;
            }
        }
        if (close_error != 0) {
            throw std::system_error(close_error, std::generic_category(), "failed to close WAL after append: " + path.string());
        }
    }
}

void ChunkStore::SyncWalAppend(
    NativeFilePath path,
    const std::filesystem::path* new_wal_parent) {
#ifdef CHUNKDB_FAILPOINTS
    SyncNativeFilePath(path, ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WAL_BATCH_FSYNC_EIO_ONCE"));
#else
    SyncNativeFilePath(path);
#endif
    if (new_wal_parent == nullptr) return;
    if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WAL_AFTER_FILE_SYNC_BEFORE_DIR_SYNC_ONCE")) {
        throw std::runtime_error(
            "injected WAL sync failure after file sync before directory sync: " + path.string());
    }
    SyncDirectoryPath(*new_wal_parent);
}

ChunkStore::UnsyncedArtifacts ChunkStore::ForgetUnsynced(
    std::initializer_list<NativeFilePath> files,
    std::initializer_list<std::reference_wrapper<const std::filesystem::path>> dirs) {
    UnsyncedArtifacts forgotten;
    std::lock_guard lock(unsynced_mutex_);
    // Everything that can throw comes before the first erase, so a failure
    // (out of memory) leaves every entry tracked.
    for (const auto& file : files) {
        if (unsynced_files_.empty()) break;
        auto key = file.string();
        if (unsynced_files_.contains(key)) forgotten.files.insert(std::move(key));
    }
    for (const auto& dir : dirs) {
        auto key = dir.get().string();
        if (unsynced_dirs_.contains(key)) forgotten.dirs.insert(std::move(key));
    }
    std::vector<std::unordered_multiset<std::string>::iterator> added_files;
    std::vector<std::unordered_multiset<std::string>::iterator> added_dirs;
    added_files.reserve(forgotten.files.size());
    added_dirs.reserve(forgotten.dirs.size());
    try {
        for (const auto& file : forgotten.files) {
            added_files.push_back(unsynced_files_in_flight_.insert(file));
        }
        for (const auto& dir : forgotten.dirs) {
            added_dirs.push_back(unsynced_dirs_in_flight_.insert(dir));
        }
    } catch (const std::bad_alloc&) {
        for (const auto& it : added_files) {
            unsynced_files_in_flight_.erase(it);
        }
        for (const auto& it : added_dirs) {
            unsynced_dirs_in_flight_.erase(it);
        }
        throw;
    }
    for (const auto& file : forgotten.files) {
        unsynced_files_.erase(file);
    }
    for (const auto& dir : forgotten.dirs) {
        unsynced_dirs_.erase(dir);
    }
    return forgotten;
}

void ChunkStore::FinishForgottenUnsynced(const UnsyncedArtifacts& forgotten, bool restore) {
    std::lock_guard lock(unsynced_mutex_);
    // Tracked again before they leave the in-flight set, so a failure (out
    // of memory) leaves them covered by every drain.
    if (restore) {
        InsertUnsyncedLocked(forgotten);
    }
    for (const auto& file : forgotten.files) {
        if (const auto it = unsynced_files_in_flight_.find(file); it != unsynced_files_in_flight_.end()) {
            unsynced_files_in_flight_.erase(it);
        }
    }
    for (const auto& dir : forgotten.dirs) {
        if (const auto it = unsynced_dirs_in_flight_.find(dir); it != unsynced_dirs_in_flight_.end()) {
            unsynced_dirs_in_flight_.erase(it);
        }
    }
}

void ChunkStore::MakeWalBoundaryDurableLocked(
    const ChunkCoord& chunk_coord,
    const std::shared_ptr<RegularChunk>& chunk,
    bool own_stream,
    NativeFilePath wal_path) try {
    ThrowIfDurabilityPoisoned();
    const ScopedDurabilitySync sync_scope(durability_sync_state_.get());
    // A boundary starts a transaction, durable in every mode, or a
    // conditional write, which makes the chunk's earlier acknowledged writes
    // durable before it changes anything. From here on a checkpoint must not
    // replace a WAL with an unsynced image, as after a barrier. A later
    // checkpoint of this chunk takes its lock, held by the caller until the
    // commit ends, and sees the floor.
    barrier_durability_floor_.store(true, std::memory_order_release);
    chunk->wal_size_needs_probe = true;
    // Every acknowledged frame goes before the boundary. A relaxed flush
    // syncs nothing; the WAL is synced below, outside the flush's
    // snapshot-generation bracket, so read-only readers do not wait out an
    // fsync while the generation is odd.
    const bool synced_mode = durability_mode_ != DurabilityMode::kRelaxed;
    try {
        FlushWalBatch(chunk_coord, chunk, synced_mode, /*allow_pool=*/!own_stream, WalFlushMode::kLive, &wal_path);
    } catch (const WriteOutcomeUnknownError& error) {
        // The flush has already fenced the store. Its uncertainty concerns
        // earlier acknowledgements. This write has yet to append anything.
        throw std::runtime_error(
            "the write was not applied: could not establish a durable WAL boundary: " + std::string(error.what()));
    }
    if (synced_mode && chunk->wal_boundary_durable) {
        ThrowIfDurabilityPoisoned();
        return;
    }
    const auto sync_wal = [&]([[maybe_unused]] bool inject_failure = false) {
        // Exercise the completion gate before a fence is visible. The
        // separate WAL_BOUNDARY_SYNC_FAIL_ONCE hook fails the native sync.
        if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WAL_BOUNDARY_FSYNC_EIO_ONCE")) {
            throw SyncFailedError(std::system_error(EIO, std::generic_category(), "injected WAL boundary fsync failure"));
        }
#ifdef CHUNKDB_FAILPOINTS
        SyncNativeFilePath(wal_path, inject_failure);
#else
        SyncNativeFilePath(wal_path);
#endif
    };
    const auto sync_boundary = [&](const auto& sync) {
        std::shared_lock lock(wal_boundary_sync_mutex_);
        ThrowIfDurabilityPoisoned();
        try {
            sync();
        } catch (const SyncFailedError&) {
            if constexpr (kFailpointsCompiled) PauseWalBoundarySyncForTests(/*failed=*/true);
            // Publish failure before a barrier or slot pass can complete.
            durability_poisoned_.store(true, std::memory_order_release);
            throw;
        }
    };
    const auto wal_exists = [&] {
        std::error_code ec;
        const bool present = WalFileExists(wal_path, ec);
        if (ec) {
            throw std::runtime_error(
                "failed to inspect " + wal_path.string() + " before a rollback boundary: " + ec.message());
        }
        return present;
    };
    if (chunk->wal_boundary_durable) {
        if (wal_exists()) sync_boundary(sync_wal);
        ThrowIfDurabilityPoisoned();
        return;
    }
    // An earlier relaxed write, checkpoint or empty-chunk collection (in
    // this process, or in one that crashed) may have left any of these
    // without a sync: the image a frame applies over, the WAL's bytes and
    // entry, an image or WAL removal, the large-chunk directory's entry.
    const auto image_path = ChunkDataPath(data_dir_, geometry_, chunk_coord);
    const auto directory = wal_path.parent_path();
    // Dropped from the unsynced set before the syncs, so a change noted
    // after this point stays tracked. Until the syncs end they are in flight:
    // a barrier draining meanwhile syncs them too, rather than relying on
    // syncs it does not wait for.
    const auto forgotten = ForgetUnsynced({image_path, wal_path}, {directory, data_dir_});
    try {
        const auto exists = [](const std::filesystem::path& path) {
            std::error_code ec;
            const bool present = std::filesystem::exists(path, ec);
            if (ec) {
                throw std::runtime_error(
                    "failed to inspect " + path.string() + " before a rollback boundary: " + ec.message());
            }
            return present;
        };
        if constexpr (kFailpointsCompiled) PauseWalBoundarySyncForTests();
        sync_boundary([&] {
#ifdef CHUNKDB_FAILPOINTS
            bool inject_failure = ConsumeFailpointEnv("CHUNKDB_FAILPOINT_WAL_BOUNDARY_SYNC_FAIL_ONCE");
#endif
            if (exists(image_path)) {
#ifdef CHUNKDB_FAILPOINTS
                SyncFilePath(image_path, std::exchange(inject_failure, false));
#else
                SyncFilePath(image_path);
#endif
            }
            if (wal_exists()) {
#ifdef CHUNKDB_FAILPOINTS
                sync_wal(std::exchange(inject_failure, false));
#else
                sync_wal();
#endif
            }
            if (exists(directory)) SyncDirectoryPath(directory);
#ifdef CHUNKDB_FAILPOINTS
            SyncDirectoryPath(data_dir_, inject_failure);
#else
            SyncDirectoryPath(data_dir_);
#endif
        });
        ThrowIfDurabilityPoisoned();
    } catch (const std::exception&) {
        try {
            // A failed store keeps no work for a later durability retry.
            FinishForgottenUnsynced(forgotten, !durability_poisoned_.load(std::memory_order_acquire));
        } catch (const std::bad_alloc&) {
            // The entries stay in flight, where every drain still includes
            // them; the sync failure is the error to report.
        }
        throw;
    }
    FinishForgottenUnsynced(forgotten, /*restore=*/false);
    chunk->wal_boundary_durable = true;
} catch (const SyncFailedError& error) {
    if constexpr (kFailpointsCompiled) PauseWalBoundaryFailureAfterUnlockForTests();
    chunk->wal_repair_failed = true;
    durability_poisoned_.store(true, std::memory_order_release);
    throw std::runtime_error("the write was not applied: a WAL boundary sync failed: " +
        std::string(error.what()) + "; the table is fail-closed until RECOVER TABLE or a restart");
}

void ChunkStore::FlushWalBatchesForReopen() {
    std::vector<std::shared_ptr<LargeChunk>> large_chunks;
    {
        std::lock_guard lock(large_chunks_mutex_);
        large_chunks.reserve(large_chunks_.size());
        for (const auto& [_, large_chunk] : large_chunks_) {
            large_chunks.push_back(large_chunk);
        }
    }
    for (const auto& large_chunk : large_chunks) {
        std::vector<std::pair<ChunkCoord, std::shared_ptr<RegularChunk>>> chunks;
        {
            std::lock_guard lock(large_chunk->mutex);
            chunks.reserve(large_chunk->chunks.size());
            for (const auto& [coord, chunk] : large_chunk->chunks) {
                chunks.emplace_back(coord, chunk);
            }
        }
        for (const auto& [coord, chunk] : chunks) {
            std::unique_lock chunk_lock(chunk->mutex);
            AwaitChunkFilesLocked(chunk_lock, *chunk);
            FlushWalBatch(coord, chunk, durability_mode_ != DurabilityMode::kRelaxed);
        }
    }
}

void ChunkStore::FlushAllPendingWalBatches() noexcept {
    std::vector<std::shared_ptr<LargeChunk>> large_chunks;
    {
        std::lock_guard lock(large_chunks_mutex_);
        large_chunks.reserve(large_chunks_.size());
        for (const auto& [_, large_chunk] : large_chunks_) {
            large_chunks.push_back(large_chunk);
        }
    }

    for (const auto& large_chunk : large_chunks) {
        std::vector<std::pair<ChunkCoord, std::shared_ptr<RegularChunk>>> chunks;
        {
            std::lock_guard lock(large_chunk->mutex);
            chunks.reserve(large_chunk->chunks.size());
            for (const auto& [coord, chunk] : large_chunk->chunks) {
                chunks.emplace_back(coord, chunk);
            }
        }

        for (const auto& [coord, chunk] : chunks) {
            std::unique_lock chunk_lock(chunk->mutex);
            AwaitChunkFilesLocked(chunk_lock, *chunk);
            if (chunk->wal_repair_failed) continue;
            try {
                // An orderly close drains safe batches, even on a fenced
                // store. Its failed durability operations remain unconfirmed.
                FlushWalBatch(
                    coord,
                    chunk,
                    durability_mode_ != DurabilityMode::kRelaxed &&
                        !durability_poisoned_.load(std::memory_order_acquire),
                    /*allow_pool=*/true, WalFlushMode::kClose);
            } catch (const std::exception& e) {
                try {
                    LogMessage(
                        LogLevel::kError,
                        LogComponent::kStore,
                        "shutdown WAL flush failed; durability may be violated",
                        {
                            {"chunk_x", std::to_string(coord.x)},
                            {"chunk_y", std::to_string(coord.y)},
                            {"wal_path", ChunkWalPath(data_dir_, geometry_, coord).string()},
                            {"pending_batch_bytes", std::to_string(chunk->wal_batch.size())},
                            {"durability_mode", DurabilityModeName(durability_mode_)},
                            {"error", e.what()},
                        });
                } catch (...) {
                }
            } catch (...) {
                try {
                    LogMessage(
                        LogLevel::kError,
                        LogComponent::kStore,
                        "shutdown WAL flush failed; durability may be violated",
                        {
                            {"chunk_x", std::to_string(coord.x)},
                            {"chunk_y", std::to_string(coord.y)},
                            {"wal_path", ChunkWalPath(data_dir_, geometry_, coord).string()},
                            {"pending_batch_bytes", std::to_string(chunk->wal_batch.size())},
                            {"durability_mode", DurabilityModeName(durability_mode_)},
                            {"error", "unknown"},
                        });
                } catch (...) {
                }
            }
            CloseWalAppendStream(chunk);
        }
    }
}

}  // namespace chunkdb
