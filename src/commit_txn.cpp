#include "commit_txn.hpp"

#include <algorithm>
#include <set>
#include <stdexcept>
#include <string_view>

#include "chunk_store_internal.hpp"
#include "chunkdb/crc32.hpp"
#include "chunkdb/protocol.hpp"
#include "chunkdb/table_catalog.hpp"
#include "store_manifest.hpp"

namespace chunkdb {
namespace {

constexpr std::size_t kFixedBytes = 8U + 2U;
constexpr std::size_t kEntryBytes = StoreId{}.size() + 1U;
// GROUP, MESSAGE, WRITE_TAG, USER and SCHEMA share the area with the list.
static_assert(kFixedBytes + kMaxCommitTxnTables * (kEntryBytes + kMaxTableNameLength) + kMaxFeedMessageBytes +
    kMaxFeedChannelBytes + kMaxWriteTagBytes + 256U < 65536U);

[[noreturn]] void Bad(const char* reason) {
    throw std::invalid_argument(std::string("invalid transaction identity: ") + reason);
}

}  // namespace

void ValidateCommitTxn(const CommitTxn& txn) {
    if (txn.id == 0U) Bad("the id is zero");
    if (txn.tables.empty() || txn.tables.size() > kMaxCommitTxnTables) Bad("it names no table or more than 512 tables");
    std::set<StoreId> epochs;
    const CommitTxnTable* previous = nullptr;
    for (const auto& table : txn.tables) {
        if (!IsValidTableName(table.name)) Bad("a table name is invalid");
        if (previous != nullptr && previous->name >= table.name) Bad("table names are repeated or out of order");
        if (table.epoch == StoreId{} || !epochs.insert(table.epoch).second) Bad("a table epoch is zero or repeated");
        previous = &table;
    }
}

std::vector<std::uint8_t> EncodeCommitTxn(const CommitTxn& txn) {
    ValidateCommitTxn(txn);
    std::vector<std::uint8_t> bytes;
    bytes.reserve(kFixedBytes + txn.tables.size() * (kEntryBytes + kMaxTableNameLength));
    WriteLe64(bytes, txn.id);
    WriteLe16(bytes, static_cast<std::uint16_t>(txn.tables.size()));
    for (const auto& table : txn.tables) {
        bytes.insert(bytes.end(), table.epoch.begin(), table.epoch.end());
        bytes.push_back(static_cast<std::uint8_t>(table.name.size()));
        bytes.insert(bytes.end(), table.name.begin(), table.name.end());
    }
    return bytes;
}

CommitTxn ParseCommitTxn(std::span<const std::uint8_t> bytes) {
    if (bytes.size() < kFixedBytes) Bad("it is too short");
    CommitTxn txn;
    for (unsigned i = 0U; i < 8U; ++i) txn.id |= static_cast<std::uint64_t>(bytes[i]) << (8U * i);
    const auto count = static_cast<std::size_t>(bytes[8U]) | (static_cast<std::size_t>(bytes[9U]) << 8U);
    bytes = bytes.subspan(kFixedBytes);
    if (count > kMaxCommitTxnTables || count > bytes.size() / kEntryBytes) Bad("its table count does not fit");
    txn.tables.reserve(count);
    for (std::size_t i = 0U; i < count; ++i) {
        if (bytes.size() < kEntryBytes) Bad("a table is cut short");
        auto& table = txn.tables.emplace_back();
        std::copy_n(bytes.begin(), table.epoch.size(), table.epoch.begin());
        const auto length = static_cast<std::size_t>(bytes[kEntryBytes - 1U]);
        bytes = bytes.subspan(kEntryBytes);
        if (length > bytes.size()) Bad("a table name is cut short");
        table.name.assign(bytes.begin(), bytes.begin() + static_cast<std::ptrdiff_t>(length));
        bytes = bytes.subspan(length);
    }
    if (!bytes.empty()) Bad("bytes follow its tables");
    ValidateCommitTxn(txn);
    return txn;
}

std::size_t CommitTxnRetainedBytes(const CommitTxn& txn) {
    std::size_t bytes = sizeof(CommitTxn) + 2U * sizeof(void*) + txn.tables.capacity() * sizeof(CommitTxnTable);
    for (const auto& table : txn.tables) bytes += table.name.capacity();
    return bytes;
}

void AppendCommitTxnTables(std::string& out, const CommitTxn& txn) {
    Protocol::AppendArrayHeader(out, txn.tables.size());
    for (const auto& table : txn.tables) {
        Protocol::AppendArrayHeader(out, 2U);
        Protocol::AppendBulk(out, table.name);
        Protocol::AppendBulk(out, StoreIdHex(table.epoch));
    }
}

std::vector<std::uint8_t> FrameWithoutCommitTxn(std::span<const std::uint8_t> frame) {
    std::vector<std::uint8_t> bytes(frame.begin(), frame.end());
    if (bytes.size() < kWalFrameFixedHeaderSize + kWalFrameHeaderCrcSize)
        throw std::invalid_argument("WAL frame is shorter than its header");
    constexpr std::size_t length_at = 22U;
    const std::size_t end = kWalFrameFixedHeaderSize + ReadLe16(bytes, length_at);
    if (end + kWalFrameHeaderCrcSize > bytes.size()) throw std::invalid_argument("WAL frame metadata is cut short");
    for (std::size_t at = kWalFrameFixedHeaderSize; at + kWalTlvHeaderSize <= end;) {
        const std::size_t size = kWalTlvHeaderSize + ReadLe16(bytes, at + 2U);
        if (size > end - at) break;
        if (ReadLe16(bytes, at) != kWalTlvTxn) {
            at += size;
            continue;
        }
        bytes.erase(bytes.begin() + static_cast<std::ptrdiff_t>(at), bytes.begin() + static_cast<std::ptrdiff_t>(at + size));
        const auto left = end - size;
        const auto length = left - kWalFrameFixedHeaderSize;
        bytes[length_at] = static_cast<std::uint8_t>(length);
        bytes[length_at + 1U] = static_cast<std::uint8_t>(length >> 8U);
        const auto crc = Crc32(bytes.data() + kWalFrameMagicSize, left - kWalFrameMagicSize);
        for (unsigned i = 0U; i < 4U; ++i) bytes[left + i] = static_cast<std::uint8_t>(crc >> (8U * i));
        return bytes;
    }
    return bytes;
}

}  // namespace chunkdb
