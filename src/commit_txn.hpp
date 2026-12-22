#pragma once

#include <cstddef>
#include <cstdint>
#include <span>
#include <string>
#include <vector>

#include "chunkdb/change_feed.hpp"

namespace chunkdb {

// The TXN WAL TLV (docs/storage-format/wal-tlvs.md) and the feed fields of a
// cross-table commit. The list and the other metadata of a frame together
// stay below the frame's 65535-byte TLV area.
inline constexpr std::size_t kMaxCommitTxnTables = 512U;

// Throws std::invalid_argument unless the id is nonzero and the tables are
// 1 to kMaxCommitTxnTables valid names in ascending order with distinct
// nonzero epochs.
void ValidateCommitTxn(const CommitTxn& txn);
[[nodiscard]] std::vector<std::uint8_t> EncodeCommitTxn(const CommitTxn& txn);
// Throws std::invalid_argument for anything EncodeCommitTxn does not write.
[[nodiscard]] CommitTxn ParseCommitTxn(std::span<const std::uint8_t> bytes);
[[nodiscard]] std::size_t CommitTxnRetainedBytes(const CommitTxn& txn);
// The `txn_tables` element of a push: [[source_table, epoch], ...].
void AppendCommitTxnTables(std::string& out, const CommitTxn& txn);
// The same checked frame without its TXN TLV. Only the header changes.
[[nodiscard]] std::vector<std::uint8_t> FrameWithoutCommitTxn(std::span<const std::uint8_t> frame);

}  // namespace chunkdb
