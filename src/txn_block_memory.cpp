#include "txn_block_memory.hpp"

#include <cassert>
#include <stdexcept>
#include <string>

namespace chunkdb {

TxnBlockMemoryResource::TxnBlockMemoryResource(std::size_t& private_bytes,
    std::atomic<std::size_t>& global_bytes, std::size_t private_limit, std::size_t global_limit,
    std::pmr::memory_resource* upstream)
    : private_bytes_(private_bytes), global_bytes_(global_bytes), private_limit_(private_limit),
      global_limit_(global_limit), upstream_(upstream) {
    if (!upstream || upstream == this)
        throw std::invalid_argument("invalid transaction block memory budget");
}

TxnBlockMemoryResource::~TxnBlockMemoryResource() { assert(allocated_ == 0U); }

void TxnBlockMemoryResource::Reserve(std::size_t bytes) {
    if (private_bytes_ > private_limit_ || bytes > private_limit_ - private_bytes_)
        throw std::invalid_argument("the transaction's changes would take more than --txn-max-bytes (" +
            std::to_string(private_limit_) + ")");
    auto current = global_bytes_.load(std::memory_order_acquire);
    for (;;) {
        if (current > global_limit_ || bytes > global_limit_ - current)
            throw TxnBlockGlobalLimit("open transactions hold more than --txn-total-bytes (" +
                std::to_string(global_limit_) + ") of changes; try again later");
        if (global_bytes_.compare_exchange_weak(current, current + bytes,
                std::memory_order_acq_rel, std::memory_order_acquire)) break;
    }
    private_bytes_ += bytes;
    allocated_ += bytes;
}

void TxnBlockMemoryResource::Release(std::size_t bytes) noexcept {
    assert(bytes <= allocated_ && bytes <= private_bytes_);
    Transfer(bytes);
    private_bytes_ -= bytes;
    const auto previous = global_bytes_.fetch_sub(bytes, std::memory_order_acq_rel);
    assert(previous >= bytes);
    (void)previous;
}

void TxnBlockMemoryResource::Transfer(std::size_t bytes) noexcept {
    assert(bytes <= allocated_);
    allocated_ -= bytes;
}

void* TxnBlockMemoryResource::do_allocate(std::size_t bytes, std::size_t alignment) {
    Reserve(bytes);
    struct UndoReservation {
        TxnBlockMemoryResource& owner;
        std::size_t bytes;
        bool committed = false;
        ~UndoReservation() { if (!committed) owner.Release(bytes); }
    } reservation{*this, bytes};
    void* memory = upstream_->allocate(bytes, alignment);
    reservation.committed = true;
    return memory;
}

void TxnBlockMemoryResource::do_deallocate(void* memory, std::size_t bytes, std::size_t alignment) {
    upstream_->deallocate(memory, bytes, alignment);
    Release(bytes);
}

bool TxnBlockMemoryResource::do_is_equal(const std::pmr::memory_resource& other) const noexcept {
    return this == &other;
}

}  // namespace chunkdb
