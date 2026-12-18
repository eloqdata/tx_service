/**
 *    Copyright (C) 2026 EloqData Inc.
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
 * @brief What recovers a lock whose transaction was coordinated by a node
 * group that the lock's own node leads: the transaction's core only if it ran
 * in the term the lock records, else the log (RecoveryService).
 */
#include <atomic>
#include <catch2/catch_all.hpp>
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

// Recovery reads the Sharder's leaders and terms and a core's transactions,
// which only a running node sets. These headers also replace Catch2's CHECK
// with glog's: use REQUIRE.
#define protected public
#define private public
#include "cc/cc_shard.h"
#include "cc/local_cc_shards.h"
#include "fault/log_replay_service.h"
#include "sharder.h"
#undef private
#undef protected

#include "eloq_log_wrapper.h"

namespace txservice
{
namespace
{
constexpr NodeGroupId kTxNg = 0;    ///< The transaction's coordinator.
constexpr NodeGroupId kLockNg = 1;  ///< Where its lock is.
constexpr int64_t kTerm = 6;        ///< The coordinator's current term.
constexpr TxNumber kTxNumber = 42;  ///< On node group 0's first core.

/** A log that answers every question with "not committed" and counts them. */
struct CountingLog : public EloqLogAgent
{
    using EloqLogAgent::EloqLogAgent;

    RecoverTxStatus RecoverTx(uint64_t tx_number,
                              int64_t tx_term,
                              uint64_t,
                              uint32_t,
                              int64_t,
                              const std::string &,
                              uint16_t) override
    {
        REQUIRE(tx_number == kTxNumber);
        last_term = tx_term;
        ++asked;
        return RecoverTxStatus::NotCommitted;
    }

    int asked{0};          ///< How many times the log was asked.
    int64_t last_term{0};  ///< The term in the last question.
};

/**
 * A node with one core that leads both node groups, the core's requests
 * processed by a thread.
 */
struct Node
{
    Node()
        : shards(0,
                 0,
                 config,
                 factories,
                 nullptr,
                 &ng_configs,
                 1,
                 nullptr,
                 nullptr,
                 false)
    {
        Sharder &sharder = Sharder::Instance();
        sharder.node_id_ = 0;
        sharder.cc_nodes_init_.store(true);  // terms read as -1 before
        sharder.cluster_config_.ng_ids_ =
            std::make_shared<std::set<uint32_t>>(std::set<uint32_t>{0, 1});
        for (NodeGroupId ng : {kTxNg, kLockNg})
        {
            sharder.ng_leader_cache_[ng].store(0);
            sharder.SetLeaderTerm(ng, kTerm);
            sharder.SetCandidateTerm(ng, -1);
        }

        // CcShard::Init() fills the transaction slots; this node does not run
        // it.
        CcShard &shard = *shards.cc_shards_.front();
        shard.tx_vec_.emplace_back(0);
        worker = std::thread(
            [this, &shard]
            {
                while (!stop.load())
                {
                    shard.ProcessRequests();
                    std::this_thread::sleep_for(std::chrono::microseconds(50));
                }
            });
    }

    ~Node()
    {
        stop.store(true);
        worker.join();
        Sharder &sharder = Sharder::Instance();
        for (NodeGroupId ng : {kTxNg, kLockNg})
        {
            sharder.SetLeaderTerm(ng, -1);
        }
        sharder.cc_nodes_init_.store(false);
        sharder.cluster_config_.ng_ids_ = nullptr;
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
    std::unordered_map<NodeGroupId, std::vector<NodeConfig>> ng_configs{
        {kTxNg, {NodeConfig(0, "127.0.0.1", 8600)}},
        {kLockNg, {NodeConfig(0, "127.0.0.1", 8600)}}};
    LocalCcShards shards;
    std::atomic<bool> stop{false};
    std::thread worker;
};

/** Stops a recovery service's thread when a test ends, also by a failure. */
struct ShutdownOnExit
{
    ~ShutdownOnExit()
    {
        service.Shutdown();
    }

    fault::RecoveryService &service;  ///< The service to stop.
};
}  // namespace

TEST_CASE("The term decides who tells an orphaned lock's fate",
          "[OrphanLockRecovery]")
{
    Node node;
    CountingLog log(1);
    fault::RecoveryService service(node.shards, &log, "127.0.0.1", 8601);
    ShutdownOnExit shutdown{service};
    // Recovers the lock of kTxNumber, taken in a term of its coordinator.
    auto recover = [&service](int64_t tx_term)
    {
        fault::RecoverTxTask task(kTxNumber, tx_term, 1, kLockNg, kTerm);
        service.ProcessRecoverTxTask(task);
    };
    TEntry &entry = node.shards.cc_shards_.front()->tx_vec_.front();

    // The core has a transaction with the number, of the current term.
    entry.Reset(1, static_cast<uint32_t>(kTxNumber), kTerm);
    for (TxnStatus status : {TxnStatus::Ongoing, TxnStatus::Aborted})
    {
        CAPTURE(static_cast<int>(status));
        entry.status_ = status;
        log.asked = 0;
        // Its own lock: the core knows.
        recover(kTerm);
        REQUIRE(log.asked == 0);
        // The lock of an earlier transaction with the same number: the log
        // decides, whatever the new one does.
        recover(kTerm - 1);
        REQUIRE(log.asked == 1);
        REQUIRE(log.last_term == kTerm - 1);
    }

    // Committed, and gone from the core: the log ships the record.
    entry.status_ = TxnStatus::Committed;
    log.asked = 0;
    recover(kTerm);
    REQUIRE(log.asked == 1);
    entry.ident_ = 7;
    recover(kTerm);
    REQUIRE(log.asked == 2);
}
}  // namespace txservice
