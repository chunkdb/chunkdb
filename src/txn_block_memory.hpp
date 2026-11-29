#pragma once

#include <atomic>
#include <cstddef>
#include <memory>
#include <memory_resource>
#include <stdexcept>

#include "chunkdb/chunk_storage_allocator.hpp"

namespace chunkdb {

class TxnBlockGlobalLimit final : public std::invalid_argument {
  public:
    using std::invalid_argument::invalid_argument;
};

// Counter owners and this resource outlive every allocation it supplies.
// The transaction serializes its private counter; the global counter is shared.
class TxnBlockMemoryResource final : public std::pmr::memory_resource {
  public:
    TxnBlockMemoryResource(std::size_t& private_bytes, std::atomic<std::size_t>& global_bytes,
        std::size_t private_limit, std::size_t global_limit,
        std::pmr::memory_resource* upstream = std::pmr::new_delete_resource());
    ~TxnBlockMemoryResource() override;
    TxnBlockMemoryResource(const TxnBlockMemoryResource&) = delete;
    TxnBlockMemoryResource& operator=(const TxnBlockMemoryResource&) = delete;
    [[nodiscard]] std::size_t allocated_bytes() const noexcept { return allocated_; }
    void Reserve(std::size_t bytes);
    void Release(std::size_t bytes) noexcept;
    // Hand a logical whole-chunk reservation to the session's existing
    // accounting without returning its private or global bytes.
    void Transfer(std::size_t bytes) noexcept;

  private:
    void* do_allocate(std::size_t bytes, std::size_t alignment) override;
    void do_deallocate(void* memory, std::size_t bytes, std::size_t alignment) override;
    [[nodiscard]] bool do_is_equal(const std::pmr::memory_resource& other) const noexcept override;

    std::size_t& private_bytes_;
    std::atomic<std::size_t>& global_bytes_;
    const std::size_t private_limit_;
    const std::size_t global_limit_;
    std::pmr::memory_resource* const upstream_;
    std::size_t allocated_ = 0U;
};

// All charged buffers either die before the transaction resource or hand
// their charge off to regular storage or retained history.
class TxnBlockStorageAccount final : public detail::ChunkStorageAccount {
  public:
    explicit TxnBlockStorageAccount(TxnBlockMemoryResource& memory) noexcept : memory_(memory) {}
    void Reserve(std::size_t bytes) override { memory_.Reserve(bytes); }
    void Release(std::size_t bytes) noexcept override { memory_.Release(bytes); }

  private:
    TxnBlockMemoryResource& memory_;
};

[[nodiscard]] inline std::shared_ptr<TxnBlockStorageAccount> MakeTxnBlockStorageAccount(TxnBlockMemoryResource& memory) {
    return std::allocate_shared<TxnBlockStorageAccount>(
        std::pmr::polymorphic_allocator<TxnBlockStorageAccount>(&memory), memory);
}

}  // namespace chunkdb
