#pragma once

#include <cstddef>
#include <cstdint>
#include <memory_resource>
#include <vector>

namespace chunkdb {

struct TxnBlockCell {
    std::uint32_t column_id = 0U;
    bool null = false;
    // The default of a DEFAULT COMMIT_TIME column in a new block: no write gave
    // a value, so COMMIT stamps the column.
    bool unset = false;
    std::pmr::vector<std::uint8_t> bytes;

    explicit TxnBlockCell(std::pmr::memory_resource* resource);
    TxnBlockCell(TxnBlockCell&&) noexcept = default;
    TxnBlockCell& operator=(TxnBlockCell&& other);
    TxnBlockCell(const TxnBlockCell&) = delete;
    TxnBlockCell& operator=(const TxnBlockCell&) = delete;
    friend bool operator==(const TxnBlockCell&, const TxnBlockCell&) = default;
};

// The resource outlives the row and every nested value buffer.
// Fixed values retain raw bits, including NaN payloads and signed zero.
struct TxnBlockRow {
    std::uint64_t schema_version = 0U;
    bool present = false;
    std::pmr::vector<TxnBlockCell> cells;

    explicit TxnBlockRow(std::pmr::memory_resource* resource = std::pmr::get_default_resource());
    TxnBlockRow(TxnBlockRow&&) noexcept = default;
    TxnBlockRow& operator=(TxnBlockRow&& other);
    TxnBlockRow(const TxnBlockRow&) = delete;
    TxnBlockRow& operator=(const TxnBlockRow&) = delete;
    [[nodiscard]] std::pmr::memory_resource* resource() const noexcept { return cells.get_allocator().resource(); }
    friend bool operator==(const TxnBlockRow&, const TxnBlockRow&) = default;
};

struct TxnBlockSnapshot {
    TxnBlockRow row;
    std::uint64_t version = 0U;
    std::uint64_t commit_time_ms = 0U;
    bool written = false;
    std::size_t block_variable_bytes = 0U;
    std::size_t chunk_variable_bytes = 0U;
    std::size_t chunk_metadata_bytes = 0U;

    explicit TxnBlockSnapshot(std::pmr::memory_resource* resource = std::pmr::get_default_resource()) : row(resource) {}
    TxnBlockSnapshot(TxnBlockSnapshot&&) noexcept = default;
    TxnBlockSnapshot& operator=(TxnBlockSnapshot&& other);
    TxnBlockSnapshot(const TxnBlockSnapshot&) = delete;
    TxnBlockSnapshot& operator=(const TxnBlockSnapshot&) = delete;
};

}  // namespace chunkdb
