#include "chunkdb/checked_shared_mutex.hpp"

#if defined(__MINGW32__) && defined(__GLIBCXX__) && _GLIBCXX_USE_PTHREAD_RWLOCK_T && \
    defined(PTHREAD_RWLOCK_INITIALIZER)

#include <new>
#include <type_traits>

#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>

namespace chunkdb::detail {

namespace {

SRWLOCK* NativeLock(std::byte* storage) noexcept {
    return std::launder(reinterpret_cast<SRWLOCK*>(storage));
}

}  // namespace

PlatformSharedMutex::PlatformSharedMutex() noexcept {
    static_assert(sizeof(lock_storage_) == sizeof(SRWLOCK));
    static_assert(alignof(PlatformSharedMutex) == alignof(SRWLOCK));
    static_assert(std::is_trivially_destructible_v<SRWLOCK>);
    (void)::new (lock_storage_) SRWLOCK SRWLOCK_INIT;
}

void PlatformSharedMutex::lock() noexcept { ::AcquireSRWLockExclusive(NativeLock(lock_storage_)); }

bool PlatformSharedMutex::try_lock() noexcept { return ::TryAcquireSRWLockExclusive(NativeLock(lock_storage_)) != 0; }

void PlatformSharedMutex::unlock() noexcept { ::ReleaseSRWLockExclusive(NativeLock(lock_storage_)); }

void PlatformSharedMutex::lock_shared() noexcept { ::AcquireSRWLockShared(NativeLock(lock_storage_)); }

bool PlatformSharedMutex::try_lock_shared() noexcept { return ::TryAcquireSRWLockShared(NativeLock(lock_storage_)) != 0; }

void PlatformSharedMutex::unlock_shared() noexcept { ::ReleaseSRWLockShared(NativeLock(lock_storage_)); }

}  // namespace chunkdb::detail

#endif
