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
 * @file The order of the steps in which a node becomes the leader of its node
 * group (fault::CcNode::OnLeaderStart): the log learns the new term before the
 * data store is opened at it, so that no older leader's checkpoint is recorded
 * after the store has loaded something. And which nodes may lead when each has
 * a data store of its own, which may not be complete.
 */
// clang-format off
// The mock log agent first: braft and brpc, which log_agent.h includes, clear
// their logging setup needs. Catch2 last: brpc's headers use the CHECK of the
// logging library.
#include "include/mock/mock_log_agent.h"

#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#define private public
#define protected public
#include "cc/cc_shard.h"
#include "cc/local_cc_shards.h"
#include "checkpointer.h"
#include "fault/cc_node.h"
#include "fault/log_replay_service.h"
#include "remote/cc_node_service.h"
#include "sharder.h"
#include "store/backup_pusher.h"
#include "store/snapshot_manager.h"
#undef protected
#undef private

#include "harness/test_node.h"
#include "include/mock/mock_catalog_factory.h"
#include "include/mock/mock_data_store_handler.h"
#include "tx_service_common.h"

#include <catch2/catch_all.hpp>
// clang-format on

namespace txservice
{
namespace
{
constexpr NodeGroupId kNodeGroup = 0;
constexpr int64_t kOldTerm = 5;           ///< The term it is a standby of.
constexpr int64_t kNewTerm = 6;           ///< The term it leads.
constexpr uint64_t kCheckpointTs = 1000;  ///< The last one in the log.

/** What a leader start did, in order. */
enum class Step
{
    TermRegistered,  ///< The log group has the new term.
    StoreOpened      ///< The data store was told to open at the new term.
};

/** A log with one log group that notes when it gets a term. */
struct RecordingLog : public MockLogAgent
{
    explicit RecordingLog(std::vector<Step> &steps)
        : MockLogAgent(/*lg_cnt=*/1, /*lg_rep_num=*/1), steps_(steps)
    {
    }

    uint32_t LogGroupCount() override
    {
        return 1;
    }

    bool RegisterTerm(uint32_t cc_node_group_id,
                      int64_t term,
                      const std::string &,
                      uint16_t,
                      uint32_t,
                      uint64_t &last_ckpt_ts,
                      uint64_t &last_multi_stage_op_ts) override
    {
        REQUIRE(cc_node_group_id == kNodeGroup);
        REQUIRE(term == kNewTerm);
        if (failures_ > 0)
        {
            --failures_;
            return false;
        }
        steps_.push_back(Step::TermRegistered);
        last_ckpt_ts = ckpt_ts_;
        last_multi_stage_op_ts = 0;
        return true;
    }

    bool ReplayLog(uint32_t,
                   int64_t,
                   const std::string &,
                   uint16_t,
                   uint32_t,
                   uint64_t) override
    {
        return true;
    }

    int failures_{0};  ///< How many requests to leave unanswered.
    uint64_t ckpt_ts_{kCheckpointTs};  ///< The last checkpoint it has.
    std::vector<Step> &steps_;         ///< Where it notes the registration.
};

/** A data store that notes the state in which the node opens it. */
struct RecordingStore : public RecordingDataStoreHandler
{
    explicit RecordingStore(std::vector<Step> &steps) : steps_(steps)
    {
    }

    bool OnLeaderStart(uint32_t, int64_t term, uint32_t *) override
    {
        REQUIRE(term == kNewTerm);
        steps_.push_back(Step::StoreOpened);
        standby_term_ = Sharder::Instance().StandbyNodeTerm();
        has_memory_ = shards_->HasMemory();
        return opens_;
    }

    bool IsSharedStorage() const override
    {
        return false;
    }

    bool PushesToBackups() const override
    {
        return own_copy_;
    }

    bool ReadHasFullCopy(uint32_t, std::optional<bool> &has_full_copy) override
    {
        has_full_copy = has_full_copy_;
        return true;
    }

    bool WriteHasFullCopy(uint32_t, bool has_full_copy) override
    {
        has_full_copy_ = has_full_copy;
        return true;
    }

    bool PrepareCopy(const std::string &copy_name) override
    {
        copy_name_ = copy_name;
        return true;
    }

    bool InstallPushed(uint32_t, const std::string &pushed) override
    {
        installed_ = pushed;
        return true;
    }

    bool HasStoredData(uint32_t) override
    {
        return has_data_;
    }

    void RestoreTxCache(NodeGroupId, int64_t) override
    {
        // Without cache replacement a node loads all data; there is none.
    }

    /** Tells whether the node still has the memory it had as a standby. */
    struct Memory
    {
        virtual ~Memory() = default;
        /** @return Whether a table is in memory. */
        virtual bool HasMemory() const = 0;
    };

    bool opens_{true};      ///< The result of opening the store.
    bool own_copy_{false};  ///< Whether each node has its own store.
    std::optional<bool> has_full_copy_;  ///< The record of that.
    bool has_data_{true};                ///< Whether it has any data.
    std::string copy_name_;              ///< Of the last PrepareCopy().
    std::string installed_;              ///< The last installed push.
    int64_t standby_term_{0};            ///< The node's standby term then.
    std::optional<bool> has_memory_;     ///< Whether it had a table then.
    const Memory *shards_{nullptr};      ///< The node's memory.
    std::vector<Step> &steps_;           ///< Where it notes the opening.
};

/**
 * One core with a table in memory, whose requests a thread processes. The node
 * is a standby of the old term. Everything else, such as the checkpointer,
 * comes from a TestNode.
 */
struct StandbyNode : public RecordingStore::Memory
{
    StandbyNode()
    {
        store_.shards_ = this;
        CcShard &shard = *shards_.GetCcShard(0);
        shard.native_ccms_.try_emplace(
            table_,
            factory_.CreatePkCcMap(table_, &schema_, true, &shard, kNodeGroup));
        StandbySequenceGroup &group =
            shard.GetStandbysequenceGrps().try_emplace(0).first->second;
        group.Subscribe(1);
        group.OnConsistentTs(0, kCheckpointTs, 1);

        Sharder &sharder = Sharder::Instance();
        saved_term_ = sharder.LeaderTerm(kNodeGroup);
        sharder.SetLeaderTerm(kNodeGroup, -1);
        sharder.SetCandidateTerm(kNodeGroup, -1);
        sharder.SetStandbyNodeTerm((kOldTerm << 32) + 1);
        node_.subscribed_config_version_ = sharder.ClusterConfigVersion();

        saved_skip_wal_ = txservice_skip_wal;
        saved_skip_kv_ = txservice_skip_kv;
        txservice_skip_wal = false;
        txservice_skip_kv = false;
        auto log = std::make_unique<RecordingLog>(steps_);
        log_ = log.get();
        sharder.log_agent_.swap(saved_log_);
        sharder.recovery_service_.swap(saved_recovery_);
        sharder.log_agent_ = std::move(log);
        sharder.recovery_service_ = std::make_unique<fault::RecoveryService>(
            shards_, log_, "127.0.0.1", 8601);
        sharder.GetCheckpointer()->backup_pusher_.swap(pusher_);

        worker_ = std::thread(
            [this, &shard]
            {
                while (!stop_.load())
                {
                    shard.ProcessRequests();
                    std::this_thread::sleep_for(std::chrono::microseconds(50));
                }
            });
    }

    ~StandbyNode() override
    {
        Sharder &sharder = Sharder::Instance();
        sharder.GetCheckpointer()->backup_pusher_.swap(pusher_);
        pusher_->Shutdown();
        sharder.recovery_service_->Shutdown();
        sharder.recovery_service_.swap(saved_recovery_);
        sharder.log_agent_.swap(saved_log_);
        stop_.store(true);
        worker_.join();
        txservice_skip_wal = saved_skip_wal_;
        txservice_skip_kv = saved_skip_kv_;
        sharder.SetStandbyNodeTerm(-1);
        sharder.SetCandidateTerm(kNodeGroup, -1);
        sharder.SetLeaderTerm(kNodeGroup, saved_term_);
    }

    StandbyNode(const StandbyNode &) = delete;
    StandbyNode &operator=(const StandbyNode &) = delete;

    bool HasMemory() const override
    {
        return !shards_.cc_shards_.front()->native_ccms_.empty();
    }

    /** @brief Makes the node the leader. @return Whether it became that. */
    bool Lead()
    {
        uint64_t replay_start_ts = 0;
        uint32_t next_leader = UINT32_MAX;
        return node_.OnLeaderStart(
            kNewTerm, replay_start_ts, retry_, &next_leader);
    }

    bool retry_{false};  ///< Whether the last Lead() was to retry.

    std::vector<Step> steps_;       ///< What the leader start did.
    RecordingStore store_{steps_};  ///< The node's data store.
    RecordingLog *log_{nullptr};    ///< The log, owned by the Sharder.
    const TableName table_{
        std::string("table"), TableType::Primary, TableEngine::EloqKv};
    MockTableSchema schema_{table_, "", 1};  ///< The table's schema.
    MockCatalogFactory factory_;             ///< Makes the table's map.
    std::array<CatalogFactory *, NUM_EXTERNAL_ENGINES> factories_{
        &factory_, &factory_, &factory_};
    const std::map<std::string, uint32_t> config_{
        {"node_memory_limit_mb", 128},
        {"range_slice_memory_limit_percent", 20},
        {"realtime_sampling", 0},
        {"range_split_worker_num", 1},
        {"core_num", 1},
        {"enable_key_cache", 0},
        {"enable_shard_heap_defragment", 0}};
    std::unordered_map<uint32_t, std::vector<NodeConfig>> nodes_{
        {kNodeGroup, {NodeConfig(0, "127.0.0.1", 8600)}}};
    LocalCcShards shards_{0,
                          kNodeGroup,
                          config_,
                          factories_.data(),
                          nullptr,
                          &nodes_,
                          1,
                          &store_,
                          nullptr,
                          false};
    fault::CcNode node_{kNodeGroup, 0, shards_, 1};  ///< The node under test.
    std::unique_ptr<store::BackupPusher> pusher_{
        std::make_unique<store::BackupPusher>(store::MakeBackupPusherIo(
            &store_))};  ///< Takes the place of the Checkpointer's meanwhile.
    std::unique_ptr<TxLog> saved_log_;  ///< The Sharder's own, put back.
    std::unique_ptr<fault::RecoveryService> saved_recovery_;  ///< Likewise.
    int64_t saved_term_{-1};                                  ///< Likewise.
    bool saved_skip_wal_{false};                              ///< Likewise.
    bool saved_skip_kv_{false};                               ///< Likewise.
    std::atomic<bool> stop_{false};  ///< Ends the worker thread.
    std::thread worker_;             ///< Processes the core's requests.
};
}  // namespace

// A process can start only one TestNode, so the scenarios share it.
TEST_CASE("The log learns the new term before the data store is opened",
          "[leader-start]")
{
    test::TestNode cluster(test::TestNodeOptions{}.EnableMvcc(false));
    Sharder &sharder = Sharder::Instance();
    const std::vector<Step> in_order{Step::TermRegistered, Step::StoreOpened};

    // The log may answer late.
    for (const int failures : {0, 2})
    {
        CAPTURE(failures);
        INFO("a standby keeps its memory");
        StandbyNode node;
        node.log_->failures_ = failures;
        REQUIRE(node.Lead());
        REQUIRE(node.steps_ == in_order);
        REQUIRE(node.HasMemory());
        REQUIRE(sharder.StandbyNodeTerm() == -1);
        REQUIRE(sharder.CandidateLeaderTerm(kNodeGroup) == kNewTerm);
    }
    {
        INFO("a standby misses a write before the log's last checkpoint");
        StandbyNode node;
        node.shards_.GetCcShard(0)
            ->GetStandbysequenceGrps()
            .at(0)
            .last_standby_consistent_ts_ = kCheckpointTs - 1;
        REQUIRE(node.Lead());
        REQUIRE(node.steps_ == in_order);
        REQUIRE_FALSE(node.HasMemory());
        REQUIRE(sharder.StandbyNodeTerm() == -1);
    }
    {
        INFO("a node that was no standby");
        StandbyNode node;
        sharder.SetStandbyNodeTerm(-1);
        REQUIRE(node.Lead());
        REQUIRE(node.steps_ == in_order);
    }
    {
        INFO("the data store does not open");
        StandbyNode node;
        node.store_.opens_ = false;
        REQUIRE_FALSE(node.Lead());
        REQUIRE(node.steps_ == in_order);
        REQUIRE(sharder.CandidateLeaderTerm(kNodeGroup) == -1);
    }
    {
        INFO(
            "the log does not get the term: nothing is in memory when the "
            "data store opens");
        StandbyNode node;
        // It lost the leadership again, so it gives up asking at once.
        node.node_.stopped_term_.store(kNewTerm);
        REQUIRE(node.Lead());
        REQUIRE(node.steps_ == std::vector<Step>{Step::StoreOpened});
        REQUIRE(node.store_.standby_term_ == -1);
        REQUIRE(node.store_.has_memory_ == false);
        REQUIRE_FALSE(node.HasMemory());
    }
    {
        INFO("without a log a standby keeps its memory");
        StandbyNode node;
        txservice_skip_wal = true;
        REQUIRE(node.Lead());
        REQUIRE(node.steps_ == std::vector<Step>{Step::StoreOpened});
        REQUIRE(node.HasMemory());
        REQUIRE(sharder.StandbyNodeTerm() == -1);
    }

    // From here on each node has a data store of its own, and another node may
    // lead.
    std::vector<NodeConfig> &members =
        sharder.cluster_config_.ng_configs_.at(kNodeGroup);
    members.emplace_back(1, "127.0.0.1", 8610, NodeRole::Standby);
    REQUIRE(sharder.OtherCandidates(kNodeGroup) == std::vector<uint32_t>{1});
    {
        INFO("the data store is complete, and so is the memory");
        StandbyNode node;
        node.store_.own_copy_ = true;
        node.store_.has_full_copy_ = true;
        REQUIRE(node.Lead());
        REQUIRE(node.steps_ == in_order);
        REQUIRE(node.HasMemory());
        node.node_.FinishLogGroupReplay(0, kNewTerm, 0, kCheckpointTs);
        REQUIRE(sharder.LeaderTerm(kNodeGroup) == kNewTerm);
        REQUIRE(node.node_.GetCkptTs() == kCheckpointTs);
    }
    {
        INFO("the memory is not complete: the data store and the log are");
        StandbyNode node;
        node.store_.own_copy_ = true;
        node.store_.has_full_copy_ = true;
        node.shards_.GetCcShard(0)
            ->GetStandbysequenceGrps()
            .at(0)
            .last_standby_consistent_ts_ = kCheckpointTs - 1;
        REQUIRE(node.Lead());
        REQUIRE(node.steps_ == in_order);
        REQUIRE_FALSE(node.HasMemory());
        REQUIRE(sharder.StandbyNodeTerm() == -1);
    }
    {
        INFO("a node that comes back leads while it gets a new copy");
        StandbyNode node;
        sharder.SetStandbyNodeTerm(-1);
        sharder.SetCandidateStandbyNodeTerm((kOldTerm << 32) + 1);
        node.store_.own_copy_ = true;
        node.store_.has_full_copy_ = true;
        // From an earlier time as the leader.
        node.node_.UpdateCkptTs(kCheckpointTs + 50);
        REQUIRE(node.Lead());
        REQUIRE(node.steps_ == in_order);
        REQUIRE_FALSE(node.store_.has_memory_.value());
        REQUIRE(sharder.CandidateStandbyNodeTerm() == -1);
        REQUIRE(node.node_.GetCkptTs() == kCheckpointTs);
    }
    {
        INFO("the first copy is not complete");
        for (const bool log_is_empty : {false, true})
        {
            CAPTURE(log_is_empty);
            StandbyNode node;
            sharder.SetStandbyNodeTerm(-1);
            sharder.SetCandidateStandbyNodeTerm((kOldTerm << 32) + 1);
            node.store_.own_copy_ = true;
            node.store_.has_full_copy_ = false;
            node.log_->ckpt_ts_ = log_is_empty ? 0 : kCheckpointTs;
            REQUIRE_FALSE(node.Lead());
            REQUIRE_FALSE(node.retry_);
            REQUIRE(node.steps_ == std::vector<Step>{Step::TermRegistered});
            REQUIRE(sharder.CandidateStandbyNodeTerm() == -1);
            REQUIRE(sharder.CandidateLeaderTerm(kNodeGroup) == -1);
        }
    }
    {
        INFO("the first start: only the preferred leader leads");
        for (const bool first : {true, false})
        {
            for (const bool has_data : {false, true})
            {
                CAPTURE(first, has_data);
                members.front().role_ =
                    first ? NodeRole::PreferredLeader : NodeRole::Standby;
                StandbyNode node;
                sharder.SetStandbyNodeTerm(-1);
                node.store_.own_copy_ = true;
                node.store_.has_data_ = has_data;
                node.log_->ckpt_ts_ = 0;
                REQUIRE(node.Lead() == first);
                REQUIRE(node.store_.has_full_copy_.has_value() == first);
                REQUIRE(node.store_.has_full_copy_.value_or(true));
            }
        }
    }
    {
        INFO("no record: data from before there was one, or a lost disk");
        members.front().role_ = NodeRole::PreferredLeader;
        for (const bool has_data : {true, false})
        {
            CAPTURE(has_data);
            StandbyNode node;
            sharder.SetStandbyNodeTerm(-1);
            node.store_.own_copy_ = true;
            node.store_.has_data_ = has_data;
            REQUIRE(node.Lead() == has_data);
            REQUIRE(node.store_.has_full_copy_.has_value() == has_data);
        }
    }
    {
        INFO("only the log can tell whether the disk is lost: try again");
        StandbyNode node;
        sharder.SetStandbyNodeTerm(-1);
        node.store_.own_copy_ = true;
        node.store_.has_data_ = false;
        node.node_.stopped_term_.store(kNewTerm);
        REQUIRE_FALSE(node.Lead());
        REQUIRE(node.retry_);
        REQUIRE(node.steps_.empty());
    }
    {
        INFO("the log does not answer: a complete data store opens anyway");
        StandbyNode node;
        node.store_.own_copy_ = true;
        node.store_.has_full_copy_ = true;
        node.node_.stopped_term_.store(kNewTerm);
        REQUIRE(node.Lead());
        REQUIRE(node.steps_ == std::vector<Step>{Step::StoreOpened});
        REQUIRE_FALSE(node.HasMemory());
    }
    {
        INFO("a standby installs what the primary pushed, in its term only");
        StandbyNode node;
        node.store_.own_copy_ = true;
        constexpr int64_t kStandbyTerm = (kOldTerm << 32) + 1;
        bool following = false;
        REQUIRE(
            node.node_.InstallCheckpoint(kStandbyTerm, "copy", "", following));
        REQUIRE(following);
        REQUIRE(node.store_.copy_name_ == "copy");
        REQUIRE(node.store_.installed_.empty());
        REQUIRE(
            node.node_.InstallCheckpoint(kStandbyTerm, "", "files", following));
        REQUIRE(node.store_.installed_ == "files");
        // Nothing has changed since the last push.
        REQUIRE(node.node_.InstallCheckpoint(kStandbyTerm, "", "", following));
        REQUIRE(node.store_.installed_ == "files");
        REQUIRE_FALSE(node.node_.InstallCheckpoint(
            kStandbyTerm + 1, "", "other files", following));
        REQUIRE_FALSE(following);
        REQUIRE(node.store_.installed_ == "files");
    }
    {
        INFO("a node starts to follow: which checkpoint it must wait for");
        for (const bool own_copy : {false, true})
        {
            CAPTURE(own_copy);
            StandbyNode node;
            node.store_.own_copy_ = own_copy;
            sharder.SetLeaderTerm(kNodeGroup, kNewTerm);
            // The last commit's time is ahead of the clock.
            node.shards_.UpdateTsBase(LocalCcShards::ClockTs() + 60'000'000);
            const uint64_t last_commit_ts = node.shards_.TsBase();

            constexpr uint32_t kFollower = 1;
            const int64_t standby_term = (kNewTerm << 32) + (own_copy ? 2 : 1);
            remote::ResetStandbySequenceIdRequest req;
            req.set_ng_id(kNodeGroup);
            req.set_node_id(kFollower);
            req.set_standby_node_term(standby_term);
            remote::ResetStandbySequenceIdResponse resp;
            remote::CcNodeService service(node.shards_);
            service.ResetStandbySequenceId(nullptr, &req, &resp, nullptr);
            sharder.GetLocalCcShards()->RemoveHeartbeatTargetNode(kFollower,
                                                                  standby_term);
            REQUIRE_FALSE(resp.error());

            uint64_t barrier_ts = 0;
            store::SnapshotManager &snapshots =
                store::SnapshotManager::Instance();
            REQUIRE(snapshots.GetSubscriptionBarrier(
                kFollower, standby_term, &barrier_ts));
            snapshots.EraseSubscriptionBarrier(kFollower, standby_term);
            // A snapshot has all commits up to its creation. A copy of the data
            // store lacks those that no checkpoint has.
            REQUIRE((barrier_ts >= last_commit_ts) == own_copy);
        }
    }
    members.pop_back();
    {
        INFO("no other node may lead: better a part of the data than none");
        StandbyNode node;
        sharder.SetStandbyNodeTerm(-1);
        node.store_.own_copy_ = true;
        node.store_.has_full_copy_ = false;
        REQUIRE(node.Lead());
        REQUIRE(node.store_.has_full_copy_ == false);
    }
}
}  // namespace txservice
