#pragma once

#include <cstdio>
#include <cstdlib>
#include <shared_mutex>

#ifdef CHUNKDB_CHECK_SHARED_MUTEX_OWNERS
#include <atomic>
#endif

#if defined(__MINGW32__) && defined(__GLIBCXX__) && _GLIBCXX_USE_PTHREAD_RWLOCK_T && \
    defined(PTHREAD_RWLOCK_INITIALIZER)
#include <pthread.h>
#include <system_error>
#include <type_traits>
#endif

namespace chunkdb::detail {

#if defined(__MINGW32__) && defined(__GLIBCXX__) && _GLIBCXX_USE_PTHREAD_RWLOCK_T && \
    defined(PTHREAD_RWLOCK_INITIALIZER)
// libstdc++ leaves this rwlock at the winpthreads static initializer. Replace
// the sentinel before publication so a contender cannot see it mid-init.
class PlatformSharedMutex : private std::shared_mutex {
  public:
    PlatformSharedMutex() {
        if (const int error = pthread_rwlock_init(NativeLock(), nullptr); error != 0) {
            throw std::system_error(error, std::generic_category(), "pthread_rwlock_init");
        }
    }

    ~PlatformSharedMutex() {
        // In the static-initializer branch libstdc++ supplies no teardown.
        static_assert(std::is_trivially_destructible_v<std::shared_mutex>,
                      "libstdc++ must leave this rwlock's destruction to the wrapper");
        if (const int error = pthread_rwlock_destroy(NativeLock()); error != 0) {
            std::fprintf(stderr, "pthread_rwlock_destroy failed: %d\n", error);
            std::fflush(stderr);
            std::abort();
        }
    }

    using std::shared_mutex::lock;
    using std::shared_mutex::try_lock;
    using std::shared_mutex::unlock;
    using std::shared_mutex::lock_shared;
    using std::shared_mutex::try_lock_shared;
    using std::shared_mutex::unlock_shared;

  private:
    pthread_rwlock_t* NativeLock() { return static_cast<pthread_rwlock_t*>(native_handle()); }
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
