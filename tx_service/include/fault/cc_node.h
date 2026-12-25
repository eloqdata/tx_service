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

#include <brpc/channel.h>

#include <cstdint>
#include <functional>
#include <optional>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "cc_request.pb.h"
#include "log_replay_service.h"
#include "sharder.h"
#include "tx_id.h"

namespace txservice::fault
{
namespace txservice
{
class LocalCcShards;
}

/**
 * @brief A cc node is a member of a Raft group in which the leader holds a part
 * of distributed cc maps and the followers are empty. When a cc node becomes
 * the leader, either because the Raft group starts or because of a failover,
 * the leader recovers the committed, unflushed writes from all log groups,
 * before starting serving cc requests. On failover, the cc entries in the old
 * leader are invalidated. By default, given the port number of the local node,
 * the Raft group is on port_number+1.
 *
 */
class CcNode
{
public:
    CcNode(const uint32_t ng_id,
           const uint32_t node_id,
           LocalCcShards &local_shards,
           uint32_t log_group_cnt);

    bool CheckLogGroupReplayFinished(uint32_t log_group_id, int64_t ng_term);

    void FinishLogGroupReplay(uint32_t log_group_id,
                              int64_t ng_term,
                              uint32_t latest_committed_txn_no,
                              uint64_t last_ckpt_ts);

    /**
     * @brief Keeps the numbers of transactions that replay resumes from being
     * given to new ones: the counters start after them too.
     *
     * Call it before the FinishLogGroupReplay() of the log group that
     * replayed them. Ignored unless this is the native node group, recovering
     * at that term.
     * @param ng_term The term of the replay.
     * @param tx_numbers The resumed transactions, all this node group's
     * (ResumedPinnedTxs).
     */
    void CountResumedTxs(int64_t ng_term,
                         const std::vector<TxNumber> &tx_numbers);

    /**
     * Pin data of this node group if this ccnode is group leader.
     * Must be called in pair with UnpinData().
     *
     * @return leader term of this ccnode
     */
    int64_t PinData();

    int64_t StandbyPinData();

    /**
     * Unpin data of this node group so that ccmaps and catalogs can be cleared
     * if ccnode is no longer leader.
     * Must be called in pair with PinData().
     * waitToFinish: true - Wait until the UnpinData to finish
     */
    void UnpinData();

    /**
     * @brief Raises the timestamp up to which the node group's data is
     * checkpointed.
     *
     * On a standby the caller has made the checkpoint visible in this node's
     * data store first. Entries it covers become evictable, and the shards
     * look again at the writes that wait for memory.
     * @param new_ckpt_ts The new timestamp.
     * @return Whether the timestamp advanced.
     */
    bool UpdateCkptTs(uint64_t new_ckpt_ts);

    uint64_t GetCkptTs()
    {
        return last_ckpt_ts_.load(std::memory_order_relaxed);
    }

    /**
     * @brief Raises the checkpoint timestamp that every log group has
     * recorded.
     *
     * Never goes back: no replay by a node that starts from the data store
     * alone begins before a recorded timestamp, whichever node leads.
     * @param ckpt_ts The recorded timestamp. With the log off, that of a
     * finished checkpoint.
     */
    void UpdateLogCkptTs(uint64_t ckpt_ts);

    /**
     * @brief The latest checkpoint timestamp that every log group is known to
     * have recorded.
     * @return The timestamp; 0 if none is known.
     */
    uint64_t GetLogCkptTs() const
    {
        return log_ckpt_ts_.load(std::memory_order_relaxed);
    }

    /**
     * @brief The time by which the data store decides what has expired, when
     * this node writes the node group's data to it.
     *
     * An expiry leaves no log record. If the store dropped an expired object
     * that the log can still replay a command on, the replay would not find
     * the object, or would bring it back from an older record. So this clock
     * is not the machine's: it is the last checkpoint that both the log and
     * this node's data store have, before which nothing is replayed. Nothing
     * expires while the node group recovers.
     * @return The latest expiration time, in milliseconds, of the objects that
     * the data store may drop; 0 if it may drop none.
     */
    uint64_t ExpiryClock() const;

    bool OnLeaderStart(int64_t term,
                       uint64_t &replay_start_ts,
                       bool &retry,
                       uint32_t *next_leader_node = nullptr);
    bool OnLeaderStop(int64_t term);
    bool Failover(const std::string &target_host,
                  const uint16_t target_port,
                  std::string &error_message);

    void RecoverLeaderTerm(int64_t leader_term);
    // Only called when a standby node starts following
    void OnStartFollowing(uint32_t node_id, int64_t term, bool resubscribe);
    bool OnSnapshotReceived(const remote::OnSnapshotSyncedRequest *req);
    bool PromoteStandbyTermIfCandidate(int64_t standby_term);

    /**
     * @brief On a backup node, prepares for a copy of the primary's data store
     * or takes over what the primary has pushed (store::BackupPusher).
     *
     * Not while the node becomes the leader: from then on the data store is
     * its own.
     * @param standby_term The standby term the primary pushes in.
     * @param copy_name Prepares for a copy of all data under this name; empty
     * to take over what was pushed.
     * @param pushed What was pushed; empty if nothing was.
     * @param[out] following Whether this node still follows the primary in
     * that term.
     * @return Whether it is done, durably.
     */
    bool InstallCheckpoint(int64_t standby_term,
                           const std::string &copy_name,
                           const std::string &pushed,
                           bool &following);

private:
    /**
     * @brief Whether a log group's replay report carries this node group's
     * latest transaction identity.
     *
     * Under the hash rule every log group holds some of the node group's
     * transactions. Under --txlog_route_by_node_group only its own log group
     * does. Log group 0 then holds its pinned transactions, whose numbers
     * matter only while they run: CountResumedTxs() covers those.
     * @param log_group_id The reporting log group.
     * @return true if the report counts.
     */
    bool ReportsLatestTxIdentity(uint32_t log_group_id) const;

    /**
     * @brief Makes replay_latest_txn_no_ no older than an identity, allowing
     * for the counter wrapping around. The caller holds recovery_mux_.
     * @param identity An identity new transactions must start after.
     */
    void CountTxIdentity(uint32_t identity);

    void NotifyNewLeaderStart(uint32_t leader_ng_id,
                              uint32_t leader_node_id,
                              int64_t term);
    void SubscribePrimaryNode(uint32_t node_id, int64_t term, bool resubscribe);

    /**
     * @brief Runs a task on every shard and waits until all have run it.
     * @param task The task, given the shard it runs on.
     * @warning Must not be called from a shard's own thread.
     */
    void RunOnEveryShard(const std::function<void(CcShard &)> &task);

    /**
     * @brief Ends this standby's subscription on every shard.
     *
     * Unsubscribes the sequence groups, so that later messages are rejected,
     * and releases the received writes that wait for memory or for a newer
     * table schema. The caller first makes the change that decides what a
     * released write does (KeyObjectStandbyForwardCc): with no standby term
     * set it is discarded; with the becoming-leader term set it is applied, or
     * dropped if it waits for a newer schema
     * (CcShard::OnStandbyWriteDropped()). Returns once the writes are
     * re-enqueued or marked, not when they are finished.
     */
    void EndStandbySubscription();

    /**
     * @brief Tells every log group the new term of the node group, and waits
     * up to 30 s for their answers.
     *
     * From then on they refuse the checkpoints of an older leader, which may
     * still be writing to shared storage. The checkpoint they have recorded
     * stays the last one, and they replay all writes after it. So this comes
     * before the data store is opened at the new term: what the store loads
     * from then on includes that checkpoint.
     * @param term The new term.
     * @param[out] log_ckpt_ts The last checkpoint the log groups have
     * recorded.
     * @param[out] log_op_ts The commit timestamp of the newest multi-stage
     * operation they have on record; UINT64_MAX while one is unfinished.
     * @return true if every log group has registered the term; false also
     * without a log service.
     */
    bool RegisterTermWithLog(int64_t term,
                             uint64_t &log_ckpt_ts,
                             uint64_t &log_op_ts);

    /**
     * @brief Whether this node can lead with the data on its own disks: with
     * what the log replays, that must give all data.
     *
     * It does if this node has a full copy
     * (DataStoreHandler::ReadHasFullCopy()). The log keeps what is not in the
     * data store of every node that can lead, and a schema change or range
     * split ends only after it is in all of them.
     * @param log_ckpt_ts The last checkpoint the log groups have recorded; 0
     * if none, unset if unknown.
     * @return Whether it can, which it must if no other node can lead; unset
     * if only the log can tell.
     */
    std::optional<bool> CanLeadFromOwnStore(
        std::optional<uint64_t> log_ckpt_ts);

    /**
     * @brief Ends this node's time as a standby: it receives no more writes
     * from the primary, and those received are applied when this returns.
     * @param term The node group's new term, which this node leads.
     */
    void StopFollowing(int64_t term);

    /**
     * @brief Whether a standby that becomes the leader can keep its memory,
     * with the log on.
     *
     * The log groups drop the records up to the node group's last checkpoint
     * and replay the later ones. So the memory must hold every write up to
     * that checkpoint, and every schema change: these are replayed only while
     * unfinished. Otherwise the node starts from the data store and the log
     * alone.
     *
     * Call it after RegisterTermWithLog() and StopFollowing(). The node's data
     * store must have the checkpoint this node evicts by (GetCkptTs()), but may
     * miss later ones.
     * @param term The new term.
     * @param log_ckpt_ts The last checkpoint the log groups have recorded.
     * @param log_op_ts Their newest multi-stage operation.
     * @return Whether the memory holds all that the log does not replay.
     */
    bool CanKeepStandbyMemory(int64_t term,
                              uint64_t log_ckpt_ts,
                              uint64_t log_op_ts);

    /**
     * @brief Waits until no thread pins the node group's data (PinData()).
     */
    void WaitUntilUnpinned();

    void ClearCcNodeGroupData();
    bool WaitForShardSyncWithRetry(const size_t shard_idx,
                                   const uint32_t target_node_id,
                                   std::string &error_message);

    //  CcNode belongs to node group: ng_id_.
    const uint32_t ng_id_;
    // CcNode is located on node: node_id_.
    const uint32_t node_id_;

    std::atomic<bool> is_processing_{false};
    std::atomic<int64_t> requested_subscribe_primary_term_{-1};
    /** The latest term this node was told to step down from. A leader start at
     * that term need not wait for anything any more. */
    std::atomic<int64_t> stopped_term_{-1};
    /** The cluster configuration's version when this node last subscribed to
     * a primary. */
    uint64_t subscribed_config_version_{0};

    std::atomic<uint64_t> last_ckpt_ts_;
    /** See GetLogCkptTs(). */
    std::atomic<uint64_t> log_ckpt_ts_{0};

    // number of threads currently accessing data of this node group, this node
    // group's data cannot be cleared unless pinning_threads_ is 0
    int pinning_threads_;
    std::mutex pinning_threads_mux_;
    std::condition_variable pinning_threads_cv_;

    LocalCcShards &local_cc_shards_;

    // recovered_log_groups_ records the log groups which have finished the
    // recovery.
    std::unordered_set<uint32_t> recovered_log_groups_;
    /**
     * The latest transaction identity in use that the current recovery has
     * found: the latest committed one the log groups have reported for this
     * node group and those of the transactions replay resumes, combined with
     * TxIdentityNotBefore(). Empty until one counts; only the native node
     * group's recovery fills it. Guarded by recovery_mux_.
     */
    std::optional<uint32_t> replay_latest_txn_no_;
    // recovery_mux_ is used to protect recovered_log_groups_,
    // since it will be updated by replay thread and raft service thread
    // concurrently.
    std::mutex recovery_mux_;

    uint32_t log_group_cnt_;
};

}  // namespace txservice::fault
