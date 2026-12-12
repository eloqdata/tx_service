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
/**
 * @file
 * @brief Who reclaims RCU-retired objects in the tx service: the timer
 * thread of LocalCcShards on its tick, and ~LocalCcShards for what is left.
 */
#include <atomic>
#include <catch2/catch_all.hpp>
#include <chrono>
#include <cstdint>
#include <future>
#include <map>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "cc/local_cc_shards.h"
#include "rcu_domain.h"

namespace txservice
{
namespace
{
/** A LocalCcShards with one shard and no services, for its timer thread. */
struct ShardsFixture
{
    /** @brief Builds the shards; their timer thread starts ticking. */
    ShardsFixture()
        : shards(0,
                 0,
                 config,
                 factories,
                 nullptr,
                 &node_groups,
                 1,
                 nullptr,
                 nullptr,
                 false)
    {
    }

    /** The least configuration LocalCcShards reads. */
    const std::map<std::string, uint32_t> config{
        {"core_num", 1},
        {"node_memory_limit_mb", 1024},
        {"range_slice_memory_limit_percent", 1},
        {"realtime_sampling", 0},
        {"range_split_worker_num", 1},
        {"enable_shard_heap_defragment", 0}};
    CatalogFactory *factories[NUM_EXTERNAL_ENGINES]{};  ///< No engine.
    /** One node group of one node. */
    std::unordered_map<uint32_t, std::vector<NodeConfig>> node_groups{
        {0, {NodeConfig(0, "127.0.0.1", 0)}}};
    LocalCcShards shards;  ///< Owns the timer thread.
};

/** A thread that stays inside one read section until told to leave. */
class Reader
{
public:
    /** @brief Starts the thread and returns once it is inside a section. */
    Reader()
    {
        std::promise<void> inside;
        std::future<void> is_inside = inside.get_future();
        thread_ = std::thread(
            [this, entered = std::move(inside)]() mutable
            {
                std::lock_guard<RcuDomain> section(RcuDefaultDomain());
                entered.set_value();
                leave_.get_future().wait();
            });
        is_inside.wait();
    }

    /** @brief Has the thread leave its read section and exit. */
    void Leave()
    {
        leave_.set_value();
        thread_.join();
    }

private:
    std::promise<void> leave_;  ///< Set to end the read section.
    std::thread thread_;        ///< The reader.
};

/** What a retired object's deleter recorded. */
struct Reclaimed
{
    std::atomic<bool> done_{false};      ///< The deleter has run.
    std::atomic<bool> on_caller_{true};  ///< It ran on the retiring thread.
};

/**
 * @brief Retires an object whose deleter records that it ran, and on which
 * thread.
 * @param[out] reclaimed Written by the deleter.
 */
void RetireRecorded(Reclaimed *reclaimed)
{
    const std::thread::id retiring_thread = std::this_thread::get_id();
    RcuRetire(new int(0),
              [reclaimed, retiring_thread](int *object)
              {
                  delete object;
                  reclaimed->on_caller_.store(std::this_thread::get_id() ==
                                              retiring_thread);
                  reclaimed->done_.store(true);
              });
}
}  // namespace

TEST_CASE("The timer thread of LocalCcShards reclaims a retired object",
          "[RcuReclaim]")
{
    ShardsFixture fixture;
    Reclaimed reclaimed;
    Reader reader;

    // A reader is inside a section: no tick can reclaim before it leaves.
    RetireRecorded(&reclaimed);
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    REQUIRE_FALSE(reclaimed.done_.load());

    // This thread makes no further RCU call: only a tick can reclaim.
    reader.Leave();
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (!reclaimed.done_.load() &&
           std::chrono::steady_clock::now() < deadline)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    REQUIRE(reclaimed.done_.load());
    REQUIRE_FALSE(reclaimed.on_caller_.load());
}

TEST_CASE("Destroying LocalCcShards runs the deleters still pending",
          "[RcuReclaim]")
{
    std::optional<ShardsFixture> fixture;
    fixture.emplace();
    Reclaimed reclaimed;
    Reader reader;

    RetireRecorded(&reclaimed);
    REQUIRE_FALSE(reclaimed.done_.load());

    // The destructor joins the timer thread and then waits for the reader:
    // no tick can reclaim the object while the reader is inside.
    std::thread destroyer([&fixture] { fixture.reset(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    REQUIRE_FALSE(reclaimed.done_.load());

    reader.Leave();
    destroyer.join();
    REQUIRE(reclaimed.done_.load());
}
}  // namespace txservice
