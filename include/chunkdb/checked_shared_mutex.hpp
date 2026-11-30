#pragma once

#include <shared_mutex>

#ifdef CHUNKDB_CHECK_SHARED_MUTEX_OWNERS
#include <atomic>
#include <cstdio>
#include <cstdlib>
#endif

#if defined(__MINGW32__) && defined(__GLIBCXX__) && _GLIBCXX_USE_PTHREAD_RWLOCK_T && \
    defined(PTHREAD_RWLOCK_INITIALIZER)
#pragma push_macro("NOMINMAX")
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <sdkddkver.h>
#include <windef.h>
#include <synchapi.h>
#pragma pop_macro("NOMINMAX")
#endif

namespace chunkdb::detail {

#if defined(__MINGW32__) && defined(__GLIBCXX__) && _GLIBCXX_USE_PTHREAD_RWLOCK_T && \
    defined(PTHREAD_RWLOCK_INITIALIZER)
// The winpthreads rwlock can race during lazy initialization. An SRW lock
// starts in its unlocked state and needs no teardown, even if never acquired.
class PlatformSharedMutex {
  public:
    constexpr PlatformSharedMutex() noexcept = default;
    PlatformSharedMutex(const PlatformSharedMutex&) = delete;
    PlatformSharedMutex& operator=(const PlatformSharedMutex&) = delete;

    void lock() noexcept { ::AcquireSRWLockExclusive(&lock_); }
    bool try_lock() noexcept { return ::TryAcquireSRWLockExclusive(&lock_) != 0; }
    void unlock() noexcept { ::ReleaseSRWLockExclusive(&lock_); }
    void lock_shared() noexcept { ::AcquireSRWLockShared(&lock_); }
    bool try_lock_shared() noexcept { return ::TryAcquireSRWLockShared(&lock_) != 0; }
    void unlock_shared() noexcept { ::ReleaseSRWLockShared(&lock_); }

  private:
    friend struct SharedMutexTestAccess;
    SRWLOCK lock_ = SRWLOCK_INIT;
};
#else
using PlatformSharedMutex = std::shared_mutex;
#endif

#ifdef CHUNKDB_CHECK_SHARED_MUTEX_OWNERS
// Check exclusive re-entry before passing it to the platform rwlock.
class CheckedSharedMutex {
  public:
    explicit CheckedSharedMutex(const char* name) : name_(name) {}

    void lock() {
        CheckNotExclusiveOwner("lock");
        mutex_.lock();
        owner_.store(&thread_token_, std::memory_order_relaxed);
    }

    bool try_lock() {
        CheckNotExclusiveOwner("try_lock");
        if (!mutex_.try_lock()) return false;
        owner_.store(&thread_token_, std::memory_order_relaxed);
        return true;
    }

    void unlock() {
        owner_.store(nullptr, std::memory_order_relaxed);
        mutex_.unlock();
    }

    void lock_shared() {
        CheckNotExclusiveOwner("lock_shared");
        mutex_.lock_shared();
    }

    bool try_lock_shared() {
        CheckNotExclusiveOwner("try_lock_shared");
        return mutex_.try_lock_shared();
    }

    void unlock_shared() { mutex_.unlock_shared(); }

  private:
    friend struct SharedMutexTestAccess;

    void CheckNotExclusiveOwner(const char* operation) const {
        // Use the address of this thread's token as its identity. The mutex
        // synchronizes normal access. The atomic lets contenders inspect the
        // token, and the owner must see its own prior store.
        if (owner_.load(std::memory_order_relaxed) == &thread_token_) {
            std::fprintf(stderr, "shared mutex %s: %s called by its exclusive owner\n", name_, operation);
            std::fflush(stderr);
            std::abort();
        }
    }

    static inline thread_local char thread_token_ = 0;
    const char* const name_;
    PlatformSharedMutex mutex_;
    std::atomic<const char*> owner_{nullptr};
};

inline CheckedSharedMutex MakeCheckedSharedMutex(const char* name) { return CheckedSharedMutex(name); }
#else
using CheckedSharedMutex = PlatformSharedMutex;

inline CheckedSharedMutex MakeCheckedSharedMutex(const char*) { return CheckedSharedMutex{}; }
#endif

}  // namespace chunkdb::detail
