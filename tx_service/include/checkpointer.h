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

#include <algorithm>
#include <atomic>
#include <chrono>
#include <iostream>
#include <memory>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cc/cc_request.h"
#include "cc/local_cc_shards.h"
#include "checkpoint_metrics_state.h"
#include "ckpt_schedule.h"
#include "metrics.h"
#include "sharder.h"
#include "store/backup_pusher.h"
#include "txlog.h"
#include "util.h"

using namespace std::chrono;

namespace txservice
{

class Checkpointer
{
public:
    static constexpr size_t continuous_ckpt_fail_threshold = 3;

    Checkpointer(LocalCcShards &shards,
                 store::DataStoreHandler *write_hd,
                 const uint32_t &checkpoint_interval,
                 TxLog *log_agent,
                 uint32_t ckpt_delay_seconds,
                 uint32_t min_ckpt_request_interval);

    ~Checkpointer() = default;

    /**
     * @brief Starts a checkpoint of every node group on this node.
     * @param is_last_ckpt Whether the node is about to stop: waits until the
     * checkpoint is done.
     * @param requested Whether someone asked for it (Notify()). The data store
     * then writes it as fast as it can, instead of spreading the writes over
     * the time until the next checkpoint.
     */
    void Ckpt(bool is_last_ckpt, bool requested = false);

    /**
     * @brief Lets the data store write the running checkpoint as fast as it
     * can (DataStoreHandler::HurryCheckpoint()), as someone waits for it. Does
     * something once per checkpoint. Can be called from any thread.
     * @param reason Why, for the server log.
     */
    void HurryCkpt(const char *reason);

    /**
     * @brief Computes the node group's new checkpoint ts and memory usage.
     * @param pinning_tx Out: the write-lock-holding tx that determined the
     * ts (txn_ == 0 when the ts came from the clock). Consumed by
     * WarnIfCkptStalled when the ts fails to advance.
     */
    std::pair<uint64_t, uint64_t> GetNewCheckpointTs(
        uint32_t node_group_id,
        bool is_last_ckpt,
        CkptTsCc::PinningTxInfo &pinning_tx);

    /**
     * @brief Checkpoint one Entry to KvStore synchronously.
     * Now, only used for test.
     */
    bool CkptEntryForTest(
        std::unordered_map<std::string_view,
                           std::vector<std::unique_ptr<FlushTaskEntry>>>
            &flush_task_entries);

    bool FlushArchiveForTest(
        std::unordered_map<std::string_view,
                           std::vector<std::unique_ptr<FlushTaskEntry>>>
            &flush_task_entries);

    /**
     * @brief The checkpointer thread: starts checkpoints on request and when
     * the schedule says so (CkptSchedule), until Terminate() is called. Then it
     * runs the last one.
     */
    void Run();

    /**
     * @brief Called by TxProcessor thread to notify checkpointer thread
     * to do checkpoint if there is no freeable entries to be kicked out
     * from ccmap. This will also be called by data sync worker thread when
     * it runs out of task.
     * @param  request_ckpt  If true, will request checkpoint immediately.
     * @param reason Diagnostic label logged only when a request is accepted;
     * consumed synchronously and ignored when request_ckpt is false.
     */
    void Notify(bool request_ckpt = true,
                const char *reason = "explicit_request");

    bool IsTerminated();

    /**
     * @brief The longest time between two checkpoints.
     *
     * @return The interval in seconds, after start-up raised it to the
     * minimum.
     */
    uint32_t CheckpointInterval() const
    {
        return checkpoint_interval_;
    }

    /**
     * @brief When TxService is stopping, this function will be called and
     * triggers checkpoint to flush data to KvStore.
     *
     */
    void Terminate();

    void Join();

    /** Records one eligible checkpoint attempt for interval telemetry. */
    void RecordCheckpointAttempt(NodeGroupId node_group_id, int64_t term);

    /** Records a successful local durable checkpoint-ts advance. */
    void RecordCheckpointAdvance(NodeGroupId node_group_id, int64_t term);

    /**
     * @brief Tells the log groups that a checkpoint of a node group has
     * finished, so that they truncate the log before it.
     *
     * Once all have recorded it, or if the log is off, the data store may
     * expire objects up to it (Sharder::NodeGroupExpiryClock).
     * @param node_group The node group, which this node leads.
     * @param term The leader term of the checkpoint.
     * @param ckpt_ts The timestamp of the checkpoint.
     */
    void NotifyLogOfCkptTs(uint32_t node_group, int64_t term, uint64_t ckpt_ts);

    /**
     * @brief A checkpoint of a node group is in this node's data store.
     *
     * Its entries become evictable. On the primary the checkpoint is then
     * declared (DeclareCheckpoint()): at once, or, if each node has a data
     * store of its own, when the backups have it too (store::BackupPusher).
     * @param node_group_id The node group.
     * @param term The leader or standby term of the checkpoint.
     * @param ckpt_ts The timestamp of the checkpoint.
     * @param is_primary Whether this node leads the node group.
     * @param has_data_store_write Whether the checkpoint wrote anything.
     * @param record_advance Whether to count it in the checkpoint metrics.
     */
    void FinishCheckpoint(NodeGroupId node_group_id,
                          int64_t term,
                          uint64_t ckpt_ts,
                          bool is_primary,
                          bool has_data_store_write,
                          bool record_advance);

    /**
     * @brief Tells the log and the backups that a checkpoint is done.
     * @param node_group_id The node group, which this node leads.
     * @param term The leader term of the checkpoint.
     * @param ckpt_ts The timestamp of the checkpoint.
     * @param has_data_store_write Whether the checkpoint wrote anything.
     */
    void DeclareCheckpoint(NodeGroupId node_group_id,
                           int64_t term,
                           uint64_t ckpt_ts,
                           bool has_data_store_write);

    /**
     * @brief The object that copies this node's data store to the backups.
     * @return The object; it does nothing with shared storage.
     */
    store::BackupPusher &GetBackupPusher()
    {
        return *backup_pusher_;
    }

    /** Applies one terminal checkpoint outcome to per-NG failure state. */
    void ReportCheckpointOutcome(
        NodeGroupId node_group_id,
        int64_t term,
        DataSyncStatus::CheckpointOutcome outcome,
        DataSyncStatus::CheckpointFailureReason failure_reason);

    /**
     * Drops leadership-tenure metrics state after this node loses an NG.
     * Cumulative failure counters are intentionally retained.
     */
    void ClearCheckpointMetricsForNodeGroup(NodeGroupId node_group_id);

    void IncrementOngoingDataSyncCnt()
    {
        ongoing_data_sync_cnt_.fetch_add(1, std::memory_order_relaxed);
    }

    void DecrementOngoingDataSyncCnt()
    {
        ongoing_data_sync_cnt_.fetch_sub(1, std::memory_order_relaxed);
    }

    bool IsOngoingDataSync() const
    {
        return ongoing_data_sync_cnt_.load(std::memory_order_relaxed) > 0;
    }

    /**
     * @brief Whether an accepted checkpoint request (Notify()) is waiting for
     * the checkpointer thread to take it.
     * @return true from the accepted request until the thread takes it.
     */
    bool CheckpointRequested() const
    {
        return request_ckpt_.load(std::memory_order_acquire);
    }

    /**
     * @brief Number of checkpoint cycles this node has concluded (see
     * CkptCycle).
     *
     * Shards stamp requests parked for memory with this count and reject them
     * after FLAGS_shard_memory_wait_ckpt_cycles more cycles.
     * @return The monotonically increasing count.
     */
    uint64_t ConcludedCkptCycles() const
    {
        return concluded_ckpt_cycles_.load(std::memory_order_acquire);
    }

    /**
     * @brief Records that one checkpoint cycle has concluded: advances the
     * count and the checkpoint_cycles_concluded_total metric. Tells the data
     * store if no other cycle is open.
     */
    void OnCkptCycleConcluded();

private:
    /**
     * @brief Tells the schedule how many keys are unsaved now, how fast more of
     * them appear and how much memory there is for them. Does nothing on a node
     * without data. For the checkpointer thread.
     * @return True if the running checkpoint now has to be written in less time
     * than planned.
     */
    bool SampleUnsavedKeys();

    /**
     * @brief Counts the start of a checkpoint in the schedule. For the
     * checkpointer thread, right before Ckpt().
     */
    void ScheduleNextCkpt();

    enum struct Status
    {
        Active,
        Terminating,
        Terminated
    };

    LocalCcShards &local_shards_;
    // protects status_
    std::mutex ckpt_mux_;
    std::condition_variable ckpt_cv_;
    std::atomic<bool> request_ckpt_{false};
    store::DataStoreHandler *store_hd_;
    std::thread thd_;
    Status ckpt_thd_status_;
    const uint32_t checkpoint_interval_;
    const uint32_t min_ckpt_request_interval_;
    // The next two belong to the checkpointer thread.
    CkptSchedule schedule_;
    /** Keys saved since the data store was last told of a checkpoint. */
    uint64_t saved_keys_{0};
    std::atomic<std::chrono::system_clock::time_point>
        last_checkpoint_request_ts_;
    /**
     * @brief The most a round's checkpoint timestamp is lowered below the
     * round's timestamp under MVCC, in microseconds: the
     * checkpointer_delay_seconds setting (5 s by default).
     *
     * A round at timestamp T checkpoints at T when no snapshot transaction
     * started below T, else at the oldest one's start, but never below T
     * minus this delay (GetNewCheckpointTs). Entries updated above the
     * checkpoint stay dirty, and the page cleaner evicts only checkpointed
     * entries (CcEntry::IsFree), so they stay in memory with their version
     * chains: a snapshot read in that window finds its version there instead
     * of fetching it from the archives table. It is a cache residency choice
     * only; recycling old versions follows the oldest snapshot transaction's
     * start alone (CcEntry::KickOutArchiveRecords).
     */
    uint32_t ckpt_delay_time_;
    std::atomic<uint64_t> ongoing_data_sync_cnt_{0};
    /** See ConcludedCkptCycles(). */
    std::atomic<uint64_t> concluded_ckpt_cycles_{0};
    /** Checkpoint cycles started so far, which is the number of the last. */
    std::atomic<uint64_t> started_ckpt_cycles_{0};
    /** The last cycle that the data store was told of (BeginCheckpoint()). */
    std::atomic<uint64_t> told_ckpt_cycle_{0};
    /** The last cycle that HurryCkpt() did something for. */
    std::atomic<uint64_t> hurried_ckpt_cycle_{0};
    TxService *tx_service_;
    TxLog *log_agent_;
    /** See GetBackupPusher(). */
    std::unique_ptr<store::BackupPusher> backup_pusher_;

    // Checkpoint callbacks and raft leadership callbacks run on different
    // threads. The term is revalidated while holding this mutex so a callback
    // from a failed-over term cannot recreate erased NG state.
    std::mutex checkpoint_metrics_mux_;
    CheckpointMetricsState checkpoint_metrics_state_{
        continuous_ckpt_fail_threshold};

    // Per-node-group checkpoint-stall tracking: how many consecutive Ckpt()
    // rounds the checkpoint ts failed to advance (reset to 0 whenever it
    // advances), and when a stall warning was last logged (rate-limits
    // WarnIfCkptStalled to one warning per node group per minute). The
    // default last_warn_time_ (epoch) never suppresses the first warning.
    struct CkptStallState
    {
        uint32_t stall_rounds_{0};
        std::chrono::steady_clock::time_point last_warn_time_;
    };
    // Node group id -> stall state. Only accessed from the checkpointer
    // thread.
    std::unordered_map<uint32_t, CkptStallState> ckpt_stall_states_;

    /**
     * @brief Tracks consecutive rounds in which @p node_group's checkpoint ts
     * failed to advance and, past a threshold, logs a rate-limited warning
     * naming the pinning transaction. Called from the checkpointer thread.
     */
    void WarnIfCkptStalled(uint32_t node_group,
                           uint64_t ckpt_ts,
                           uint64_t last_ckpt_ts,
                           const CkptTsCc::PinningTxInfo &pinning_tx);

    bool IsCurrentCheckpointTerm(NodeGroupId node_group_id, int64_t term) const;
    void ApplyCheckpointMetricsUpdateLocked(
        const CheckpointMetricsState::Update &update,
        const metrics::Name *interval_metric = nullptr);
    static const char *CheckpointFailureReasonLabel(
        DataSyncStatus::CheckpointFailureReason reason);
};
}  // namespace txservice
