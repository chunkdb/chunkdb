#pragma once

#include <filesystem>
#include <optional>
#include <span>
#include <stdexcept>
#include <string>
#include <system_error>
#include <string_view>
#include <vector>

#include "chunk_store_internal.hpp"
#include "commit_group_identity.hpp"
#include "native_file_path.hpp"

namespace chunkdb {

struct FeedMessage;

// Destructive trims preserve hard-linked snapshot readers by replacing the
// live inode. The replacement file is synced before rename in every mode;
// `durable` also syncs its directory. Single-link WALs retain truncation.
[[nodiscard]] bool ResizeWalPreservingLinks(const std::filesystem::path& path, std::uint64_t size, bool durable);

[[nodiscard]] std::system_error BuildWalOpenError(
    NativeFilePath path,
    int err);
// Stages one mutation as a WAL frame at the end of `batch`. Construct (with
// the mutation's tag, if any), append every changed span, then Finish() with
// the mutation's revision and commit time; a caller that abandons the frame
// truncates the batch back to its previous size (the ordinary rollback path
// already does).
class WalFrameBuilder {
  public:
    // `schema_version` is the version the records are laid out by; above 1
    // it is written as the frame's SCHEMA TLV. A non-null `message` is
    // written as its MESSAGE TLV; the caller has checked the table's
    // `messages` feature. A non-null `write_tag` is written as WRITE_TAG;
    // the caller has checked the table's `write_tags` feature. A nonempty
    // `txn` is an encoded TXN value (EncodeCommitTxn); the caller has checked
    // the table's `commit_groups` feature.
    WalFrameBuilder(
        std::vector<std::uint8_t>* batch,
        std::uint64_t schema_version,
        const std::vector<std::uint8_t>& tag = {},
        std::optional<std::string_view> user = std::nullopt,
        bool gc = false,
        const FeedMessage* message = nullptr,
        const std::string* write_tag = nullptr,
        std::span<const std::uint8_t> txn = {});
    WalFrameBuilder(std::vector<std::uint8_t>* batch, std::uint64_t schema_version,
        const std::vector<std::uint8_t>& tag, std::optional<std::string_view> user,
        bool gc, const WalGroupRef& group);

    // Makes room for records of `record_bytes` together and the frame
    // trailer, so a frame whose size is known is staged without growing
    // (and copying) the batch once per record.
    void Reserve(std::size_t record_bytes);
    // The bytes of one SPAN record of `size` bytes.
    [[nodiscard]] static std::size_t SpanRecordBytes(std::size_t size) noexcept;
    // The bytes of the record AppendChunkColumns(state) appends.
    [[nodiscard]] static std::size_t ChunkColumnsRecordBytes(const ChunkColumnState& state) noexcept;
    // The bytes of the records AppendVarUpdate(vars, undo) appends.
    [[nodiscard]] static std::size_t VarUpdateRecordBytes(const ChunkVars& vars, const VarUndo& undo);

    // Appends one SPAN record writing `size` bytes at `byte_offset` of the
    // chunk state.
    void AppendSpan(std::uint32_t byte_offset, const std::uint8_t* bytes, std::size_t size);
    // Value records (kWalRecordVar*). A frame takes VAR_PUT and VAR_DEL in
    // strictly ascending key order, or one VAR_REPLACE.
    void AppendVarPut(VarKey key, std::span<const std::uint8_t> value);
    void AppendVarDel(VarKey key);
    void AppendVarReplace(const ChunkVars& vars);
    // The records of an applied value update: `vars` is the chunk's values
    // afterwards, `undo` what ApplyVarUpdate returned.
    void AppendVarUpdate(const ChunkVars& vars, const VarUndo& undo);
    void AppendChunkColumns(const ChunkColumnState& state);

    // Writes the frame header and trailer; returns the total bytes the frame
    // added to the batch. Requires at least one record.
    [[nodiscard]] std::size_t Finish(std::uint64_t revision, std::uint64_t commit_time_ms);

    [[nodiscard]] std::size_t record_count() const noexcept { return record_count_; }

  private:
    void RequireRecordSize(std::size_t body_size) const;
    void BeginRecord(std::uint8_t type, std::size_t body_size);
    void RequireVarOrder(VarKey key);

    std::vector<std::uint8_t>* batch_;
    std::size_t header_index_;
    std::size_t records_begin_;
    std::uint16_t tlv_size_ = 0;
    std::uint16_t frame_flags_ = 0;
    std::size_t record_count_ = 0;
    bool finished_ = false;
    bool has_var_replace_ = false;
    bool has_chunk_columns_ = false;
    std::optional<VarKey> last_var_key_;
};

}  // namespace chunkdb
