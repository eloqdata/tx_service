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

/**
 * @file
 * @brief Read-copy update (RCU): data that is read all the time and changed
 * rarely is read without a lock and without a write to anything shared.
 *
 * The interface follows C++26 <rcu> in project style, so that these calls
 * can forward to the standard library once the toolchains provide it (GCC
 * 15 and 16 do not): RcuDomain is std::rcu_domain, RcuDefaultDomain,
 * RcuSynchronize, RcuRetire and RcuBarrier are std::rcu_default_domain,
 * rcu_synchronize, rcu_retire and rcu_barrier. RcuPoll has no standard
 * counterpart and would do nothing there.
 *
 * The file is rcu_domain.h and not rcu.h, because it is included by its bare
 * name and a project that embeds the data substrate may put a directory
 * with an rcu.h of its own first on the include path (EloqKV does).
 *
 * Use:
 *  - The data is reached through one pointer, a std::atomic<T *>. The object
 *    it points to is never modified once published.
 *  - A reader enters a read section (std::lock_guard<RcuDomain> on
 *    RcuDefaultDomain()), loads the pointer and uses the object. Nothing
 *    reached through it may be used after the section ends.
 *  - A writer builds a new object, stores the pointer, and then gets rid of
 *    the old object: RcuRetire(), which returns at once and has the deleter
 *    run once no reader can still be using the object, or RcuSynchronize()
 *    and delete, which blocks until then. Writers exclude each other by
 *    their own means.
 *
 * How: each thread has a slot holding 0 outside a read section and, inside,
 * the domain's epoch when the section began. A grace period raises the
 * epoch after the pointers of the objects it covers were stored; one that
 * began at epoch e is over when every slot holds 0 or at least e. A reader
 * whose slot holds less entered before and may have loaded an old pointer;
 * one whose slot holds e or more loaded the epoch, and so the pointers,
 * after they were stored. Starting a grace period is the expensive step
 * (with membarrier() it interrupts every core that runs a thread of the
 * process), so RcuRetire does not start one: RcuPoll starts a single one
 * for everything retired since its last call.
 *
 * Rules:
 *  - A read section must not span a bthread suspension: the slot belongs to
 *    the thread, and a bthread may resume on another.
 *  - RcuSynchronize and RcuBarrier block the calling thread: not on a thread
 *    that must not block (a TxProcessor), and never inside a read section.
 *    Such a writer calls RcuRetire.
 *  - The domain has no thread of its own, and RcuRetire only queues:
 *    deleters run inside RcuPoll and RcuBarrier, on the thread that calls
 *    them. In the tx service the timer thread calls RcuPoll on every tick
 *    (100 ms, LocalCcShards::TimerRun) and ~LocalCcShards calls RcuBarrier,
 *    so a writer there retires and is done, at the cost of an allocation
 *    and a push under a mutex; the grace period, and its membarrier(), is
 *    the timer thread's, at most one per tick. Each tick is an attempt, not
 *    a deadline: a pass that meets a reader that entered before it started
 *    the object's grace period, or another thread reclaiming (RcuPoll then
 *    gives up at once), leaves the object for a later tick. A process
 *    without that thread polls by its own means.
 *  - A deleter runs on the polling thread, not on the writer's, and may
 *    take locks and time there: writes to the shared data are rare, and a
 *    late deletion costs only the old copy's memory for that long.
 *  - A deleter uses only what the retired object owns and what lives as
 *    long as the process. In the tx service it must not use a CcShard, a
 *    TxProcessor or a service of the Sharder: the timer thread owns none of
 *    them and polls outside the mutex that guards the shards against being
 *    freed, and at shutdown the workers have freed their shards and the
 *    services are stopped before ~LocalCcShards runs the deleters that are
 *    left. Reclamation that needs a shard is not a deleter's work.
 */

#include <pthread.h>

#include <atomic>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>
#include <vector>

#if defined(__linux__)
#include <sys/syscall.h>
#include <unistd.h>
#endif

namespace txservice
{
class RcuDomain;
RcuDomain &RcuDefaultDomain() noexcept;

/**
 * @brief The readers and the retired objects that belong together; as
 * std::rcu_domain, a lock that any number of readers hold at once and that
 * costs them no shared write.
 *
 * There is one domain, RcuDefaultDomain(). Lock it with std::lock_guard.
 *
 * @note Thread-safe. Read sections nest. Neither copyable nor movable.
 */
class RcuDomain
{
public:
    RcuDomain(const RcuDomain &) = delete;
    RcuDomain &operator=(const RcuDomain &) = delete;

    /**
     * @brief Enters a read section: a pointer loaded from now on stays valid
     * until the matching Unlock().
     *
     * Costs a store to the thread's own slot; a thread's first call also
     * registers the slot, under a mutex.
     */
    void Lock() noexcept
    {
        ReaderSlot *slot = tls_slot_;
        if (__builtin_expect(slot == nullptr, 0))
        {
            slot = AcquireSlot();
        }
        if (slot->depth_++ == 0)
        {
            // The acquire load orders the caller's load of the pointer after
            // it: a section that sees a writer's epoch sees its pointer too.
            // The release store orders this thread's earlier read sections
            // before a writer that reads the slot: a writer may see this
            // epoch without ever having seen the 0 that Unlock() stored in
            // between, and a store that is not a release would not continue
            // that one's ordering (since C++20 a release sequence is only
            // continued by read-modify-write operations).
            slot->epoch_.store(epoch_.load(std::memory_order_acquire),
                               std::memory_order_release);
            if (membarrier_)
            {
                // A writer's membarrier() makes this thread run a full
                // barrier; only the compiler must keep the store before the
                // loads that follow.
                CompilerBarrier();
            }
            else
            {
                // The slot must be visible to a writer before this thread
                // loads the pointer.
                std::atomic_thread_fence(std::memory_order_seq_cst);
            }
        }
    }

    /**
     * @brief Lock(); never fails. As std::rcu_domain::try_lock, it is there
     * for std::scoped_lock with several locks.
     * @return true.
     */
    bool TryLock() noexcept
    {
        Lock();
        return true;
    }

    /** @brief Leaves the read section the last Lock() entered. */
    void Unlock() noexcept
    {
        ReaderSlot *slot = tls_slot_;
        assert(slot != nullptr && slot->depth_ > 0);
        if (--slot->depth_ == 0)
        {
            slot->epoch_.store(0, std::memory_order_release);
        }
    }

    /** @brief Lock(), under the name std::lock_guard expects. */
    void lock() noexcept
    {
        Lock();
    }

    /** @brief TryLock(), under the name std::scoped_lock expects. */
    bool try_lock() noexcept
    {
        return TryLock();
    }

    /** @brief Unlock(), under the name std::lock_guard expects. */
    void unlock() noexcept
    {
        Unlock();
    }

    /**
     * @brief Blocks until every read section that was open when this was
     * called has ended. See RcuSynchronize.
     */
    void Synchronize() noexcept
    {
        assert(!InReadSection());
        const uint64_t epoch = StartGracePeriod();
        for (int tries = 0; MinReaderEpoch() < epoch; ++tries)
        {
            // Read sections are short: a reader that is still inside is
            // most likely descheduled.
            if (tries < 16)
            {
                std::this_thread::yield();
            }
            else
            {
                std::this_thread::sleep_for(std::chrono::microseconds(50));
            }
        }
    }

    /**
     * @brief Starts one grace period for the objects retired since the last
     * call, and runs the deleters of the retired objects that no reader can
     * still be using. Never waits for a reader. See RcuPoll.
     */
    void Poll() noexcept
    {
        if (pending_.load(std::memory_order_acquire) == 0)
        {
            return;
        }
        std::vector<Retired> due;
        {
            std::unique_lock<std::mutex> poll_lk(poll_mutex_, std::try_to_lock);
            if (!poll_lk.owns_lock())
            {
                // Another thread is reclaiming: this pass is skipped, and
                // what is due waits for the next call.
                return;
            }
            std::vector<Retired> fresh;
            {
                std::lock_guard<std::mutex> lk(retire_mutex_);
                fresh.swap(queued_);
            }
            if (!fresh.empty())
            {
                // One grace period, and so one barrier, for all of them.
                // Each writer stored its pointer before it queued its object
                // under retire_mutex_, and so before the epoch rises here.
                const uint64_t epoch = StartGracePeriod();
                for (Retired &retired : fresh)
                {
                    retired.epoch_ = epoch;
                    waiting_.push_back(std::move(retired));
                }
            }
            if (waiting_.empty())
            {
                return;
            }
            // One pass over the readers judges every grace period that has
            // started.
            const uint64_t min_epoch = MinReaderEpoch();
            size_t kept = 0;
            for (Retired &retired : waiting_)
            {
                if (retired.epoch_ <= min_epoch)
                {
                    due.push_back(std::move(retired));
                }
                else
                {
                    waiting_[kept++] = std::move(retired);
                }
            }
            waiting_.resize(kept);
        }
        // Outside the mutexes: a deleter may retire, and take its time.
        for (Retired &retired : due)
        {
            retired.reclaimer_->Run();
            retired.reclaimer_.reset();
            pending_.fetch_sub(1, std::memory_order_acq_rel);
        }
    }

    /**
     * @brief Blocks until no retired object is left whose deleter has not
     * run, running those that are due. See RcuBarrier.
     */
    void Barrier() noexcept
    {
        assert(!InReadSection());
        for (int tries = 0;; ++tries)
        {
            Poll();
            if (pending_.load(std::memory_order_acquire) == 0)
            {
                return;
            }
            if (tries < 16)
            {
                std::this_thread::yield();
            }
            else
            {
                std::this_thread::sleep_for(std::chrono::microseconds(50));
            }
        }
    }

    /**
     * @brief Queues an object for its deleter to run once no reader can
     * still be using it. Starts no grace period and runs no deleter: it
     * costs the caller an allocation and a push under a mutex. See
     * RcuRetire.
     * @param object The object, already unreachable for new readers.
     * @param deleter Called with the object.
     */
    template <typename T, typename D>
    void Retire(T *object, D deleter)
    {
        std::unique_ptr<Reclaimer> reclaimer =
            std::make_unique<ReclaimerOf<T, D>>(object, std::move(deleter));
        std::lock_guard<std::mutex> lk(retire_mutex_);
        queued_.push_back(Retired{kNoGracePeriod, std::move(reclaimer)});
        pending_.fetch_add(1, std::memory_order_release);
    }

    /**
     * @brief Whether the calling thread is inside a read section.
     * @return true if it is.
     */
    bool InReadSection() const noexcept
    {
        const ReaderSlot *slot = tls_slot_;
        return slot != nullptr && slot->depth_ > 0;
    }

    /**
     * @brief How many reader slots exist, in use or free (for tests: slots
     * of threads that exited are reused, so the count stays bounded).
     * @return The count.
     */
    size_t TEST_ReaderSlots()
    {
        std::lock_guard<std::mutex> lk(registry_mutex_);
        return slots_.size();
    }

    /**
     * @brief The domain's epoch (for tests: every grace period started
     * raises it by one).
     * @return The epoch.
     */
    uint64_t TEST_Epoch() const noexcept
    {
        return epoch_.load(std::memory_order_acquire);
    }

    /**
     * @brief Whether writers use membarrier() (for tests).
     * @return true if they do; false if readers run a full barrier instead.
     */
    bool TEST_UsesMembarrier() const noexcept
    {
        return membarrier_;
    }

private:
    friend RcuDomain &RcuDefaultDomain() noexcept;

    /** The size data is aligned to so as not to share a cache line. */
    static constexpr size_t kCacheLineSize = 64;

    /**
     * One thread's reader state. Only its thread writes it; writers read
     * epoch_. On a cache line of its own, so that entering a read section
     * never contends with another thread.
     */
    struct alignas(kCacheLineSize) ReaderSlot
    {
        /** 0 outside a read section; inside, the epoch when it began. */
        std::atomic<uint64_t> epoch_{0};
        uint32_t depth_{0};           ///< Open read sections of the thread.
        RcuDomain *domain_{nullptr};  ///< The slot's domain.
    };

    /** Runs a retired object's deleter. */
    class Reclaimer
    {
    public:
        virtual ~Reclaimer() = default;
        /** @brief Calls the deleter with the object. */
        virtual void Run() noexcept = 0;
    };

    /** A retired object of type T and its deleter of type D. */
    template <typename T, typename D>
    class ReclaimerOf final : public Reclaimer
    {
    public:
        /**
         * @brief Holds an object until its deleter may run.
         * @param object The object.
         * @param deleter Its deleter.
         */
        ReclaimerOf(T *object, D deleter)
            : object_(object), deleter_(std::move(deleter))
        {
        }

        void Run() noexcept override
        {
            deleter_(object_);
        }

    private:
        T *object_;  ///< The retired object.
        D deleter_;  ///< Called with it.
    };

    /** The epoch of a retired object whose grace period has not started. */
    static constexpr uint64_t kNoGracePeriod = 0;

    /** A retired object waiting for its grace period. */
    struct Retired
    {
        /**
         * Its grace period: the object is due once every reader's epoch is
         * 0 or at least this. kNoGracePeriod until Poll() starts one.
         */
        uint64_t epoch_;
        std::unique_ptr<Reclaimer> reclaimer_;  ///< Runs the deleter.
    };

    /**
     * membarrier(2): which commands the kernel has. The commands are ABI
     * constants, spelled out so that the build needs no kernel headers that
     * have them.
     */
    static constexpr int kMembarrierQuery = 0;
    /** membarrier(2): a full barrier on every running thread, at once. */
    static constexpr int kMembarrierPrivateExpedited = 1 << 3;
    /** membarrier(2): the process will use kMembarrierPrivateExpedited. */
    static constexpr int kMembarrierRegisterPrivateExpedited = 1 << 4;

    /**
     * @brief Creates the domain and chooses how readers and writers order
     * their accesses: membarrier() in the writer where the kernel has it,
     * a full barrier in every reader otherwise.
     *
     * ELOQ_RCU_MEMBARRIER=0 in the environment selects the reader barrier;
     * the tests use it to cover that path.
     */
    RcuDomain()
    {
        if (pthread_key_create(&slot_key_, &RcuDomain::OnThreadExit) != 0)
        {
            std::abort();
        }
#if defined(__linux__) && defined(SYS_membarrier)
        const char *setting = std::getenv("ELOQ_RCU_MEMBARRIER");
        const bool allowed = setting == nullptr || setting[0] != '0';
        const long commands = ::syscall(SYS_membarrier, kMembarrierQuery, 0, 0);
        membarrier_ =
            allowed && commands > 0 &&
            (commands & kMembarrierPrivateExpedited) != 0 &&
            ::syscall(
                SYS_membarrier, kMembarrierRegisterPrivateExpedited, 0, 0) == 0;
#endif
    }

    /** Never destroyed: threads may read until the process ends. */
    ~RcuDomain() = default;

    /** @brief Keeps the compiler from moving memory accesses across it. */
    static void CompilerBarrier() noexcept
    {
#if defined(__GNUC__) || defined(__clang__)
        __asm__ __volatile__("" ::: "memory");
#else
        std::atomic_thread_fence(std::memory_order_seq_cst);
#endif
    }

    /**
     * @brief Gives the calling thread a reader slot: a free one, else a new
     * one, and has it returned when the thread exits.
     * @return The slot.
     */
    ReaderSlot *AcquireSlot() noexcept
    {
        ReaderSlot *slot = nullptr;
        {
            std::lock_guard<std::mutex> lk(registry_mutex_);
            if (!free_slots_.empty())
            {
                slot = free_slots_.back();
                free_slots_.pop_back();
            }
            else
            {
                slot = new ReaderSlot();
                slot->domain_ = this;
                slots_.push_back(slot);
                // Room to return every slot without allocating.
                free_slots_.reserve(slots_.capacity());
            }
        }
        // A pthread key, not a thread_local object: its destructor runs after
        // the thread's thread_local destructors, which may still read.
        if (pthread_setspecific(slot_key_, slot) != 0)
        {
            std::abort();
        }
        tls_slot_ = slot;
        return slot;
    }

    /**
     * @brief Returns an exiting thread's slot to its domain.
     * @param arg The slot.
     */
    static void OnThreadExit(void *arg)
    {
        ReaderSlot *slot = static_cast<ReaderSlot *>(arg);
        assert(slot->depth_ == 0);
        // A thread that exits inside a read section must not hold back
        // every grace period from then on.
        slot->depth_ = 0;
        slot->epoch_.store(0, std::memory_order_release);
        tls_slot_ = nullptr;
        RcuDomain *domain = slot->domain_;
        std::lock_guard<std::mutex> lk(domain->registry_mutex_);
        domain->free_slots_.push_back(slot);
    }

    /**
     * @brief Starts a grace period: call after the pointers of the objects
     * it is to cover were stored. With membarrier() it interrupts every core
     * that runs a thread of the process and waits for them.
     * @return Its epoch: it is over once MinReaderEpoch() is at least that.
     */
    uint64_t StartGracePeriod() noexcept
    {
        // The writer's half of the ordering a reader's barrier completes:
        // its store of the pointer is ordered before its reads of the slots.
        std::atomic_thread_fence(std::memory_order_seq_cst);
        const uint64_t epoch =
            epoch_.fetch_add(1, std::memory_order_seq_cst) + 1;
#if defined(__linux__) && defined(SYS_membarrier)
        if (membarrier_)
        {
            // Every running thread of the process executes a full barrier
            // before this returns. A reader that has stored its slot by then
            // is seen by any later pass over the slots; one that has not
            // loads the pointer after the barrier, and so the new one.
            if (::syscall(SYS_membarrier, kMembarrierPrivateExpedited, 0, 0) !=
                0)
            {
                // Readers run no barrier of their own: nothing can replace
                // this one.
                std::abort();
            }
        }
#endif
        return epoch;
    }

    /**
     * @brief The lowest epoch any reader is inside a read section of.
     * @return The epoch, or UINT64_MAX if no reader is inside one.
     */
    uint64_t MinReaderEpoch() noexcept
    {
        uint64_t min_epoch = UINT64_MAX;
        std::lock_guard<std::mutex> lk(registry_mutex_);
        for (const ReaderSlot *slot : slots_)
        {
            const uint64_t epoch = slot->epoch_.load(std::memory_order_seq_cst);
            if (epoch != 0 && epoch < min_epoch)
            {
                min_epoch = epoch;
            }
        }
        return min_epoch;
    }

    /** The calling thread's slot; null until its first Lock(). */
    static inline thread_local ReaderSlot *tls_slot_ = nullptr;

    /**
     * Raised by every grace period; never 0, which marks an idle slot.
     *
     * Every Lock() reads it and membarrier_. They start a cache line that
     * holds nothing written more often than a grace period starts: the
     * alignment also aligns the domain itself, so that the line is not
     * shared with a neighbour on the heap, and the mutexes and lists, which
     * writers and the polling thread write, start on the next line.
     */
    alignas(kCacheLineSize) std::atomic<uint64_t> epoch_{1};
    /** Whether writers call membarrier(); fixed at construction. */
    bool membarrier_{false};
    pthread_key_t slot_key_{};  ///< Returns a thread's slot at its exit.

    /** Guards slots_ and free_slots_. Not on the line every Lock() reads. */
    alignas(kCacheLineSize) std::mutex registry_mutex_;
    /** Every slot ever made; slots are reused, never freed. */
    std::vector<ReaderSlot *> slots_;
    std::vector<ReaderSlot *> free_slots_;  ///< Slots of exited threads.

    /** Guards queued_; held for one push or one swap, never longer. */
    std::mutex retire_mutex_;
    /** Retired objects whose grace period has not started. */
    std::vector<Retired> queued_;
    /** One Poll() at a time; guards waiting_. */
    std::mutex poll_mutex_;
    /** Retired objects whose grace period has started and is not over. */
    std::vector<Retired> waiting_;
    /**
     * Objects retired whose deleter has not returned yet. One counter, so
     * that a deleter that retires another object never lets it read 0.
     */
    std::atomic<size_t> pending_{0};
};

/**
 * @brief The process's RCU domain; as std::rcu_default_domain.
 * @return The domain.
 */
inline RcuDomain &RcuDefaultDomain() noexcept
{
    // Leaked on purpose: no destructor runs at exit while threads still read.
    static RcuDomain *const domain = new RcuDomain();
    return *domain;
}

/**
 * @brief Blocks until every read section that was open when this was called
 * has ended; as std::rcu_synchronize.
 *
 * After a writer stored a new pointer, no reader can still be using the old
 * object when this returns.
 *
 * @param domain The domain.
 * @warning Blocks the calling thread, and deadlocks inside a read section.
 */
inline void RcuSynchronize(RcuDomain &domain = RcuDefaultDomain()) noexcept
{
    domain.Synchronize();
}

/**
 * @brief Has a deleter run on an object once no reader can still be using
 * it; as std::rcu_retire. Returns without waiting for readers.
 *
 * Only queues the object, which costs an allocation and a push under a
 * mutex: it starts no grace period (no membarrier(), no pass over the
 * readers) and runs no deleter, the object's own included, even if no
 * reader is in a read section. The grace period starts in the next RcuPoll
 * or RcuBarrier, so a reader that enters before that call still holds the
 * object back. The deleter runs inside a later RcuPoll or RcuBarrier, on
 * the thread that calls it: in the tx service, the timer thread, which
 * tries on every tick; there is no bound on how many ticks that takes.
 * std::rcu_retire may run deleters itself; code written to this contract
 * stays correct there as long as its deleters are safe on the retiring
 * thread too.
 *
 * @param object The object; new readers can no longer reach it.
 * @param deleter Called with the object, on the polling thread.
 * @param domain The domain.
 */
template <typename T, typename D = std::default_delete<T>>
void RcuRetire(T *object,
               D deleter = D(),
               RcuDomain &domain = RcuDefaultDomain())
{
    domain.Retire(object, std::move(deleter));
}

/**
 * @brief Starts one grace period for all objects retired since the last
 * call, and runs the deleters of the retired objects that no reader can
 * still be using. Never waits for a reader: for the thread that drives
 * reclamation, periodically (the tx service's timer thread).
 *
 * An attempt: it does nothing and returns at once if another thread is
 * reclaiming at that moment, so an object that is due may stay for a later
 * call. RcuBarrier is the call that does not return before the deleters
 * have run.
 *
 * Starting a grace period runs membarrier() where the kernel has it, which
 * interrupts every core that runs a thread of the process, and every call
 * reads every reader's slot: not for a tight loop, and not for a thread
 * whose time matters. No std counterpart: a standard library reclaims on
 * its own.
 *
 * @param domain The domain.
 */
inline void RcuPoll(RcuDomain &domain = RcuDefaultDomain()) noexcept
{
    domain.Poll();
}

/**
 * @brief Blocks until every retired object has had its deleter run; as
 * std::rcu_barrier, which may wait for more than it must. For shutdown and
 * tests.
 *
 * It waits not only for the objects retired before the call but also for
 * those retired while it waits, by a deleter or by another thread: it
 * returns when none is left.
 *
 * @param domain The domain.
 * @warning Blocks the calling thread, and deadlocks inside a read section.
 * @warning Does not return while other threads keep retiring objects: call
 * it once they have stopped.
 */
inline void RcuBarrier(RcuDomain &domain = RcuDefaultDomain()) noexcept
{
    domain.Barrier();
}
}  // namespace txservice
