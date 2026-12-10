/**
 *    Copyright (C) 2025 EloqData Inc.
 *
 *    This program is free software: you can redistribute it and/or  modify
 *    it under either of the following two licenses:
 *    1. GNU Affero General Public License, version 3, as published by the Free
 *    Software Foundation.
 *    2. GNU General Public License as published by the Free Software
 *    Foundation; version 2 of the License.
 *
 *    This program is distributed in the hope that it will be useful,
 *    but WITHOUT ANY WARRANTY; without even the implied warranty of
 *    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 *    GNU Affero General Public License or GNU General Public License for more
 *    details.
 *
 *    You should have received a copy of the GNU Affero General Public License
 *    and GNU General Public License V2 along with this program.  If not, see
 *    <http://www.gnu.org/licenses/>.
 *
 */
#pragma once

#include <pthread.h>

#include <atomic>

namespace txservice
{
class SimpleSpinlock
{
public:
    void Lock() noexcept
    {
        for (;;)
        {
            // Optimistically assume the lock is free on the first try
            if (!lock_.exchange(true, std::memory_order_acquire))
            {
                return;
            }
            // Wait for lock to be released without generating cache misses
            while (lock_.load(std::memory_order_relaxed))
            {
                // Issue X86 PAUSE or ARM YIELD instruction to reduce contention
                // between hyper-threads
#if defined(__x86_64__)
                __builtin_ia32_pause();
#elif defined(__aarch64__)
                __asm__ __volatile__("yield");
#endif
            }
        }
    }

    bool TryLock() noexcept
    {
        // First do a relaxed load to check if lock is free in order to prevent
        // unnecessary cache misses if someone does while(!try_lock())
        return !lock_.load(std::memory_order_relaxed) &&
               !lock_.exchange(true, std::memory_order_acquire);
    }

    void Unlock() noexcept
    {
        lock_.store(false, std::memory_order_release);
    }

    /** @brief Lock(), under the name std::lock_guard expects. */
    void lock() noexcept
    {
        Lock();
    }

    /** @brief Unlock(), under the name std::lock_guard expects. */
    void unlock() noexcept
    {
        Unlock();
    }

private:
    std::atomic<bool> lock_{false};
};

class WritePreferSharedMutex
{
public:
    WritePreferSharedMutex()
    {
        pthread_rwlockattr_t attr;
        pthread_rwlockattr_init(&attr);
        pthread_rwlockattr_setkind_np(
            &attr, PTHREAD_RWLOCK_PREFER_WRITER_NONRECURSIVE_NP);
        pthread_rwlock_init(&rw_, &attr);
        pthread_rwlockattr_destroy(&attr);
    }

    ~WritePreferSharedMutex()
    {
        pthread_rwlock_destroy(&rw_);
    }

    void lock_shared()
    {
        pthread_rwlock_rdlock(&rw_);
    }
    void unlock_shared()
    {
        pthread_rwlock_unlock(&rw_);
    }

    void lock()
    {
        pthread_rwlock_wrlock(&rw_);
    }
    void unlock()
    {
        pthread_rwlock_unlock(&rw_);
    }

    bool try_lock()
    {
        return pthread_rwlock_trywrlock(&rw_) == 0;
    }
    bool try_lock_shared()
    {
        return pthread_rwlock_tryrdlock(&rw_) == 0;
    }

private:
    pthread_rwlock_t rw_;
};

}  // namespace txservice
