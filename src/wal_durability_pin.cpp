#include "chunkdb/wal_durability_pin.hpp"

#include <cerrno>
#include <system_error>
#include <utility>

#include "durability_io.hpp"

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#else
#include <unistd.h>
#endif

namespace chunkdb {

WalDurabilityPin::~WalDurabilityPin() { Close(); }

WalDurabilityPin::WalDurabilityPin(WalDurabilityPin&& other) noexcept
    : native_(std::exchange(other.native_, -1)) {}

WalDurabilityPin& WalDurabilityPin::operator=(WalDurabilityPin&& other) noexcept {
    if (this != &other) {
        Close();
        native_ = std::exchange(other.native_, -1);
    }
    return *this;
}

void WalDurabilityPin::Close() noexcept {
    if (!is_open()) return;
#ifdef _WIN32
    (void)CloseHandle(reinterpret_cast<HANDLE>(native_));
#else
    (void)::close(static_cast<int>(native_));
#endif
    native_ = -1;
}

void WalDurabilityPin::Sync() const {
    if (!is_open())
        throw std::system_error(EBADF, std::generic_category(), "cannot sync an empty WAL generation pin");
    static const std::filesystem::path label("pinned WAL generation");
#ifdef _WIN32
    SyncOwnerFileHandle(reinterpret_cast<HANDLE>(native_), label);
#else
    SyncOwnerFileDescriptor(static_cast<int>(native_), label, /*sync_metadata=*/true);
#endif
}

}  // namespace chunkdb
