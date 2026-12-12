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
// Let Catch provide main():
#include <atomic>
#include <catch2/catch_all.hpp>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <future>
#include <memory>
#include <mutex>
#include <thread>
#include <vector>

#include "rcu_domain.h"

/**
 * @file
 * @brief RCU (rcu_domain.h): a grace period waits for exactly the read sections
 * that may still see the old object, deleters run only after it, and
 * readers under concurrent writers never see a reclaimed object.
 *
 * All cases share the process's one domain, so each leaves it without
 * retired objects. CTest runs the cases a second time with
 * ELOQ_RCU_MEMBARRIER=0, which covers the reader-barrier path.
 */

namespace
{
using txservice::RcuBarrier;
using txservice::RcuDefaultDomain;
using txservice::RcuDomain;
using txservice::RcuPoll;
using txservice::RcuRetire;
using txservice::RcuSynchronize;

/**
 * @brief A thread that enters nested read sections when told and leaves
 * them one by one when told.
 */
class HeldReader
{
public:
    /**
     * @brief Starts the thread.
     * @param sections How many nested read sections it opens.
     */
    explicit HeldReader(size_t sections = 1)
        : leave_(sections),
          left_(sections),
          thread_(
              [this, sections]
              {
                  enter_.get_future().wait();
                  for (size_t i = 0; i < sections; ++i)
                  {
                      RcuDefaultDomain().Lock();
                  }
                  entered_.set_value();
                  for (size_t i = 0; i < sections; ++i)
                  {
                      leave_[i].get_future().wait();
                      RcuDefaultDomain().Unlock();
                      left_[i].set_value();
                  }
              })
    {
    }

    ~HeldReader()
    {
        if (!entered_called_)
        {
            Enter();
        }
        while (LeaveOne())
        {
        }
        thread_.join();
    }

    /** @brief Has the thread enter its read sections; returns once inside. */
    void Enter()
    {
        entered_called_ = true;
        enter_.set_value();
        entered_.get_future().wait();
    }

    /**
     * @brief Has the thread leave its innermost open read section; returns
     * once it has.
     * @return false if it had none left to leave.
     */
    bool LeaveOne()
    {
        if (next_ == leave_.size())
        {
            return false;
        }
        leave_[next_].set_value();
        left_[next_].get_future().wait();
        ++next_;
        return true;
    }

private:
    std::promise<void> enter_;               ///< Tells the thread to enter.
    std::promise<void> entered_;             ///< The thread is inside.
    std::vector<std::promise<void>> leave_;  ///< Tell it to leave a section.
    std::vector<std::promise<void>> left_;   ///< It has left that section.
    bool entered_called_{false};             ///< Enter() was called.
    size_t next_{0};                         ///< Sections left so far.
    std::thread thread_;                     ///< The reader; declared last.
};

/**
 * @brief Runs RcuSynchronize on another thread.
 * @return A future that is ready when it has returned.
 */
std::future<void> SynchronizeAsync()
{
    return std::async(std::launch::async, [] { RcuSynchronize(); });
}

/**
 * @brief Whether a future becomes ready within a time.
 * @param future The future.
 * @param ms The time, in milliseconds.
 * @return true if it is ready.
 */
bool ReadyWithin(std::future<void> &future, int ms)
{
    return future.wait_for(std::chrono::milliseconds(ms)) ==
           std::future_status::ready;
}
}  // namespace

TEST_CASE("ELOQ_RCU_MEMBARRIER=0 selects the reader barrier", "[Rcu]")
{
    const char *setting = std::getenv("ELOQ_RCU_MEMBARRIER");
    if (setting != nullptr && setting[0] == '0')
    {
        REQUIRE_FALSE(RcuDefaultDomain().TEST_UsesMembarrier());
    }
    else
    {
        // Where the kernel has no membarrier(), the reader barrier is used
        // and every other case covers that path.
        SUCCEED(
            "membarrier in use: " << RcuDefaultDomain().TEST_UsesMembarrier());
    }
}

TEST_CASE("A read section holds back a grace period until it ends", "[Rcu]")
{
    HeldReader reader;
    reader.Enter();

    std::future<void> synchronized = SynchronizeAsync();
    REQUIRE_FALSE(ReadyWithin(synchronized, 100));

    reader.LeaveOne();
    REQUIRE(ReadyWithin(synchronized, 10000));
}

TEST_CASE("Nested read sections end with the outermost", "[Rcu]")
{
    HeldReader reader(2);
    reader.Enter();

    std::future<void> synchronized = SynchronizeAsync();
    REQUIRE_FALSE(ReadyWithin(synchronized, 100));
    reader.LeaveOne();
    REQUIRE_FALSE(ReadyWithin(synchronized, 100));
    reader.LeaveOne();
    REQUIRE(ReadyWithin(synchronized, 10000));
}

TEST_CASE("A grace period with no reader inside ends at once", "[Rcu]")
{
    std::future<void> synchronized = SynchronizeAsync();
    REQUIRE(ReadyWithin(synchronized, 10000));
}

TEST_CASE("Lock, TryLock and the std lock guards open a read section", "[Rcu]")
{
    RcuDomain &domain = RcuDefaultDomain();
    REQUIRE_FALSE(domain.InReadSection());
    {
        std::lock_guard<RcuDomain> guard(domain);
        REQUIRE(domain.InReadSection());
        REQUIRE(domain.TryLock());
        domain.Unlock();
        REQUIRE(domain.InReadSection());
    }
    REQUIRE_FALSE(domain.InReadSection());
    {
        // std::scoped_lock takes the second lock with try_lock.
        std::mutex other;
        std::scoped_lock both(other, domain);
        REQUIRE(domain.InReadSection());
    }
    REQUIRE_FALSE(domain.InReadSection());
}

TEST_CASE(
    "A retired object's deleter waits for the readers that may see it, "
    "and RcuPoll runs it",
    "[Rcu]")
{
    HeldReader reader;
    reader.Enter();

    std::atomic<int> deleted{0};
    int object = 0;
    // Returns at once although a reader is inside.
    RcuRetire(&object, [&deleted](int *) { deleted.fetch_add(1); });
    REQUIRE(deleted.load() == 0);
    for (int i = 0; i < 100; ++i)
    {
        RcuPoll();
    }
    REQUIRE(deleted.load() == 0);

    reader.LeaveOne();
    RcuPoll();
    REQUIRE(deleted.load() == 1);
    // Once only.
    RcuPoll();
    RcuBarrier();
    REQUIRE(deleted.load() == 1);
}

TEST_CASE(
    "A reader that enters after an object's grace period started does not "
    "delay it",
    "[Rcu]")
{
    std::atomic<int> deleted{0};
    int object = 0;
    HeldReader early;
    HeldReader late;
    early.Enter();
    RcuRetire(&object, [&deleted](int *) { deleted.fetch_add(1); });
    // Starts the object's grace period; the early reader holds it back.
    RcuPoll();
    REQUIRE(deleted.load() == 0);

    // This reader can only have loaded the pointer stored before the retire.
    late.Enter();
    early.LeaveOne();
    RcuPoll();
    REQUIRE(deleted.load() == 1);
}

TEST_CASE("The domain does not share a cache line with its neighbours", "[Rcu]")
{
    // What every Lock() reads starts the domain; an unaligned domain would
    // share that line with whatever the heap put next to it.
    REQUIRE(alignof(RcuDomain) >= 64);
    REQUIRE(reinterpret_cast<uintptr_t>(&RcuDefaultDomain()) % 64 == 0);
    REQUIRE(sizeof(RcuDomain) % 64 == 0);
}

TEST_CASE("RcuRetire starts no grace period: one RcuPoll starts one for all",
          "[Rcu]")
{
    constexpr int kObjects = 100;
    std::atomic<int> deleted{0};
    static int objects[kObjects];
    RcuBarrier();
    const uint64_t epoch = RcuDefaultDomain().TEST_Epoch();

    for (int i = 0; i < kObjects; ++i)
    {
        RcuRetire(&objects[i], [&deleted](int *) { deleted.fetch_add(1); });
    }
    // No retire raised the epoch: none ran the writer's barrier.
    REQUIRE(RcuDefaultDomain().TEST_Epoch() == epoch);
    REQUIRE(deleted.load() == 0);

    RcuPoll();
    REQUIRE(RcuDefaultDomain().TEST_Epoch() == epoch + 1);
    REQUIRE(deleted.load() == kObjects);

    // Nothing retired since: no grace period to start.
    RcuPoll();
    REQUIRE(RcuDefaultDomain().TEST_Epoch() == epoch + 1);
}

TEST_CASE(
    "RcuRetire only queues: the deleter runs in RcuPoll, on the polling "
    "thread",
    "[Rcu]")
{
    std::atomic<int> deleted{0};
    std::atomic<bool> on_retiring_thread{true};
    const std::thread::id retiring_thread = std::this_thread::get_id();
    int first = 0;
    int second = 0;
    auto deleter = [&](int *)
    {
        on_retiring_thread.store(std::this_thread::get_id() == retiring_thread);
        deleted.fetch_add(1);
    };

    // No reader is inside a read section, and still neither retire runs a
    // deleter: not its own object's, not the one retired before.
    RcuRetire(&first, deleter);
    REQUIRE(deleted.load() == 0);
    RcuRetire(&second, deleter);
    REQUIRE(deleted.load() == 0);

    std::thread poller([] { RcuPoll(); });
    poller.join();
    REQUIRE(deleted.load() == 2);
    REQUIRE_FALSE(on_retiring_thread.load());
}

TEST_CASE(
    "RcuBarrier waits for every retired object, also those a deleter "
    "retires",
    "[Rcu]")
{
    constexpr int kObjects = 100;
    std::atomic<int> deleted{0};
    std::vector<int> objects(kObjects * 2);
    HeldReader reader;
    reader.Enter();
    for (int i = 0; i < kObjects; ++i)
    {
        int *second = &objects[kObjects + i];
        RcuRetire(&objects[i],
                  [&deleted, second](int *)
                  {
                      deleted.fetch_add(1);
                      RcuRetire(second,
                                [&deleted](int *) { deleted.fetch_add(1); });
                  });
    }
    REQUIRE(deleted.load() == 0);

    std::future<void> barrier =
        std::async(std::launch::async, [] { RcuBarrier(); });
    REQUIRE_FALSE(ReadyWithin(barrier, 100));
    reader.LeaveOne();
    REQUIRE(ReadyWithin(barrier, 10000));
    RcuBarrier();
    REQUIRE(deleted.load() == kObjects * 2);
}

TEST_CASE("The slot of a thread that exited is reused", "[Rcu]")
{
    RcuDomain &domain = RcuDefaultDomain();
    {
        // This thread and one earlier thread have their slots by now.
        std::lock_guard<RcuDomain> guard(domain);
    }
    std::thread([&domain] { std::lock_guard<RcuDomain> guard(domain); }).join();
    const size_t before = domain.TEST_ReaderSlots();
    for (int i = 0; i < 64; ++i)
    {
        std::thread([&domain] { std::lock_guard<RcuDomain> guard(domain); })
            .join();
    }
    REQUIRE(domain.TEST_ReaderSlots() == before);
    // A slot left behind by an exited thread must not hold a grace period.
    std::future<void> synchronized = SynchronizeAsync();
    REQUIRE(ReadyWithin(synchronized, 10000));
}

TEST_CASE("Readers under concurrent writers never see a reclaimed object",
          "[Rcu]")
{
    constexpr uint64_t kAlive = 0x600DF00D;
    constexpr uint64_t kReclaimed = 0xDEADBEEF;
    constexpr int kReaders = 4;
    constexpr int kRetires = 20000;
    constexpr int kSynchronizes = 2000;

    /** The shared object; reclaiming marks it instead of freeing it. */
    struct Node
    {
        std::atomic<uint64_t> state{kAlive};  ///< kAlive or kReclaimed.
    };
    // Reclaimed nodes are kept until the end, so that a reader that still
    // holds one reads the mark instead of freed memory.
    std::mutex graveyard_mutex;
    std::vector<std::unique_ptr<Node>> graveyard;
    std::atomic<int> reclaimed{0};
    auto reclaim = [&](Node *node)
    {
        node->state.store(kReclaimed);
        reclaimed.fetch_add(1);
        std::lock_guard<std::mutex> lk(graveyard_mutex);
        graveyard.emplace_back(node);
    };

    std::atomic<Node *> head{new Node()};
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> reads{0};
    std::atomic<uint64_t> bad_reads{0};
    std::vector<std::thread> readers;
    for (int i = 0; i < kReaders; ++i)
    {
        readers.emplace_back(
            [&]
            {
                uint64_t local_reads = 0;
                while (!stop.load(std::memory_order_relaxed))
                {
                    std::lock_guard<RcuDomain> guard(RcuDefaultDomain());
                    Node *node = head.load(std::memory_order_acquire);
                    bool alive = node->state.load() == kAlive;
                    // Stay inside for a while: a writer that reclaims too
                    // early is caught by the second look.
                    for (int spin = 0; spin < 64; ++spin)
                    {
                        alive = alive && node->state.load() == kAlive;
                    }
                    if (!alive)
                    {
                        bad_reads.fetch_add(1);
                    }
                    ++local_reads;
                }
                reads.fetch_add(local_reads);
            });
    }

    // One writer retires and polls, as a request on a worker would; the
    // other blocks in RcuSynchronize.
    std::thread retiring_writer(
        [&]
        {
            for (int i = 0; i < kRetires; ++i)
            {
                Node *old = head.exchange(new Node());
                RcuRetire(old, reclaim);
                RcuPoll();
            }
        });
    std::thread blocking_writer(
        [&]
        {
            for (int i = 0; i < kSynchronizes; ++i)
            {
                Node *old = head.exchange(new Node());
                RcuSynchronize();
                reclaim(old);
            }
        });
    retiring_writer.join();
    blocking_writer.join();
    stop.store(true);
    for (std::thread &reader : readers)
    {
        reader.join();
    }
    RcuBarrier();

    REQUIRE(bad_reads.load() == 0);
    REQUIRE(reads.load() > 0);
    REQUIRE(reclaimed.load() == kRetires + kSynchronizes);
    delete head.load();
}

/**
 * The case above marks reclaimed objects with an atomic and keeps them
 * allocated, so that an ordinary build can count a reader that outlived its
 * grace period; that also hides the object's lifetime from the sanitizers.
 * Here the object is plain memory that readers read without synchronization
 * and that reclaiming overwrites and frees: a reader that outlives its grace
 * period is a use after free for AddressSanitizer and a data race for
 * ThreadSanitizer. An ordinary build only counts the overwritten values it
 * happens to read.
 */
TEST_CASE("Readers under concurrent writers never touch a freed object",
          "[Rcu]")
{
    constexpr uint64_t kAlive = 0x600DF00D;
    constexpr uint64_t kFreed = 0xDEADBEEF;
    constexpr int kReaders = 4;
    constexpr int kRetires = 20000;
    constexpr int kSynchronizes = 2000;

    /** The shared object: plain memory, freed when reclaimed. */
    struct Node
    {
        uint64_t payload{kAlive};  ///< kAlive until the node is reclaimed.
    };
    std::atomic<int> freed{0};
    auto reclaim = [&freed](Node *node)
    {
        node->payload = kFreed;
        delete node;
        freed.fetch_add(1);
    };

    std::atomic<Node *> head{new Node()};
    std::atomic<bool> stop{false};
    std::atomic<uint64_t> reads{0};
    std::atomic<uint64_t> bad_reads{0};
    std::vector<std::thread> readers;
    for (int i = 0; i < kReaders; ++i)
    {
        readers.emplace_back(
            [&]
            {
                uint64_t local_reads = 0;
                uint64_t local_bad_reads = 0;
                while (!stop.load(std::memory_order_relaxed))
                {
                    // Two sections back to back: the second one's entry
                    // follows the first one's exit at once, which a writer
                    // may see as one change of the slot.
                    for (int section = 0; section < 2; ++section)
                    {
                        std::lock_guard<RcuDomain> guard(RcuDefaultDomain());
                        // Volatile: every pass reads the object again.
                        const volatile Node *node =
                            head.load(std::memory_order_acquire);
                        // Some sections last long enough for a writer to
                        // replace and reclaim the object meanwhile.
                        const int passes = local_reads % 8 == 0 ? 4096 : 64;
                        for (int pass = 0; pass < passes; ++pass)
                        {
                            if (node->payload != kAlive)
                            {
                                ++local_bad_reads;
                            }
                        }
                        ++local_reads;
                    }
                }
                reads.fetch_add(local_reads);
                bad_reads.fetch_add(local_bad_reads);
            });
    }

    std::thread retiring_writer(
        [&]
        {
            for (int i = 0; i < kRetires; ++i)
            {
                Node *old = head.exchange(new Node());
                RcuRetire(old, reclaim);
                RcuPoll();
            }
        });
    std::thread blocking_writer(
        [&]
        {
            for (int i = 0; i < kSynchronizes; ++i)
            {
                Node *old = head.exchange(new Node());
                RcuSynchronize();
                reclaim(old);
            }
        });
    retiring_writer.join();
    blocking_writer.join();
    stop.store(true);
    for (std::thread &reader : readers)
    {
        reader.join();
    }
    RcuBarrier();

    REQUIRE(bad_reads.load() == 0);
    REQUIRE(reads.load() > 0);
    REQUIRE(freed.load() == kRetires + kSynchronizes);
    delete head.load();
}
