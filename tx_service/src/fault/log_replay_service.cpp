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
#include "log_replay_service.h"

#include <brpc/stream.h>

#include <memory>
#include <mutex>
#include <unordered_set>
#include <vector>

#include "cc/cc_request.h"
#include "cc/local_cc_shards.h"
#include "fault/fault_inject.h"
#include "log.pb.h"
#include "log_type.h"
#include "proto/cc_request.pb.h"
#include "remote/cc_node_service.h"
#include "sharder.h"
#include "tx_number.h"
#include "type.h"

/**
 * RecoveryService serves three purposes:
 * replay log after a ccnode becomes leader; recover orphan lock's belonging
 * txn; check whether this node is preferred node group's leader periodically
 * and request leader transfer if not.
 *
 * Here is a brief replay protocol description:
 * 1. ccnode becomes a raft leader and, at the end of its leader start
 * (CcNode::OnLeaderStart), sends ReplayLogRequest to all the log groups; it is
 * the only node that asks. Each send is one bounded attempt (a leader lookup
 * and an RPC with a deadline): a lost request, a log group with no leader and
 * a lost reply look the same to the sender, so the proof that a log group got
 * the request is the replay stream it opens. A log group that has neither
 * finished the replay nor a replay stream kReplayCheckIntervalUs after the
 * last send to it is asked again, at that interval, until it does.
 * 2. Log group will connect to log_replay_service and send replay logs to
 * ccnode.
 * 3. ccnode receives and replays the logs from the stream.
 * 4. If ccnode fails to receive new logs after a timeout(2000ms), it will close
 * the stream and send a new ReplayLogRequest to log group leader. And replay
 * from the beginning. A replay that fails on the ccnode closes its streams;
 * the log groups still owing the replay are then asked again as in 1.
 * 5. ccnode finishes the log replay and become the actual leader from candidate
 * leader. Then it will close the log replay stream.
 * 6. Later when an orphan lock is detected, will send RecoveryTx request to log
 * service.
 * 7. log service will send the orphan lock replay log to log_replay_service if
 * the orphan lock tx is committed. Since the stream is closed, will reconnect
 * the stream and send the message. Note that the new connection will not set
 * idle_timeout since orphan lock will not happens in normal case.
 * 8. ccnode replay the orphan lock record and release the orphan lock.
 */

namespace txservice
{
namespace fault
{
thread_local CcRequestPool<ReplayLogCc> replay_cc_pool_;
thread_local CcRequestPool<ParseDataLogCc> parse_datalog_cc_pool_;

std::vector<TxNumber> ResumedPinnedTxs(const ::txlog::ReplayMessage &msg,
                                       uint64_t now_ts)
{
    const uint32_t ng_id = msg.cc_node_group_id();
    std::vector<TxNumber> resumed_txs;
    if (msg.has_cluster_scale_op_msg())
    {
        const ::txlog::ReplayClusterScaleMsg &scale =
            msg.cluster_scale_op_msg();
        if (TxNumberNodeGroup(scale.txn()) == ng_id)
        {
            resumed_txs.push_back(scale.txn());
        }
        // The conditions under which RangeBucketCcMap's replay restarts this
        // node group's migration transactions.
        ::txlog::ClusterScaleOpMessage scale_op;
        if (scale_op.ParseFromString(scale.cluster_scale_op_blob()))
        {
            const auto &migrations =
                scale_op.node_group_bucket_migrate_process();
            const auto it = migrations.find(ng_id);
            if (it != migrations.end() &&
                it->second.stage() ==
                    ::txlog::NodeGroupMigrateMessage_Stage_Prepared)
            {
                resumed_txs.insert(resumed_txs.end(),
                                   it->second.migration_txns().begin(),
                                   it->second.migration_txns().end());
            }
        }
    }
    if (msg.has_cluster_gate_msg())
    {
        const ::txlog::ReplayClusterGateMsg &gate = msg.cluster_gate_msg();
        if (TxNumberNodeGroup(gate.txn()) == ng_id &&
            now_ts < gate.commit_ts() + kGateTxResumeWindowUs)
        {
            resumed_txs.push_back(gate.txn());
        }
    }
    return resumed_txs;
}

RecoveryService::RecoveryService(LocalCcShards &local_shards,
                                 TxLog *log_agent,
                                 std::string ip,
                                 uint16_t port)
    : local_shards_(local_shards),
      log_agent_(log_agent),
      finish_(false),
      ip_(std::move(ip)),
      port_(port)
{
    notify_thread_ = std::thread(
        [this]
        {
            // LOG(INFO) << "replay service notify thread started";
            while (!finish_.load(std::memory_order_acquire))
            {
                std::unique_lock<std::mutex> lk(queue_mux_);
                bool timed_out = !queue_cv_.wait_for(
                    lk,
                    std::chrono::milliseconds(kReplayWatchPeriodMs),
                    [this]
                    {
                        return !replay_log_queue_.empty() ||
                               !recover_tx_queue_.empty() ||
                               finish_.load(std::memory_order_acquire);
                    });

                // Only check for orphaned ng recovery on timeout, not on notify
                if (timed_out)
                {
                    // A candidate leader's first replay request comes from its
                    // leader start (Sharder::RequestLogReplay). Ask a log
                    // group again only while it owes the replay -- it has
                    // neither finished this term's replay nor a recovering
                    // stream to this node -- kReplayCheckIntervalUs after the
                    // last send to it. The stream is the only proof that a log
                    // group got a request: a lost request, a log group with no
                    // leader and a lost reply look the same here. A stream
                    // that opened and then stalls is left to its idle timeout
                    // (on_idle_timeout).
                    //
                    // Only the node groups this node is recovering have a
                    // watch: a candidate term's first request creates it
                    // (ProcessReplayLogTask), and it is dropped here once the
                    // node is no longer a candidate leader of the node group.
                    lk.unlock();
                    uint64_t now_ts = LocalCcShards::ClockTs();
                    const uint32_t log_group_cnt =
                        log_agent_ != nullptr ? log_agent_->LogGroupCount() : 0;
                    for (auto watch_it = candidate_replay_watch_.begin();
                         watch_it != candidate_replay_watch_.end();)
                    {
                        const uint32_t ng_id = watch_it->first;
                        CandidateReplayWatch &watch = watch_it->second;
                        const int64_t candidate_term =
                            Sharder::Instance().CandidateLeaderTerm(ng_id);
                        if (candidate_term < 0)
                        {
                            watch_it = candidate_replay_watch_.erase(watch_it);
                            continue;
                        }
                        if (watch.term != candidate_term)
                        {
                            // A newer candidate term whose leader start's
                            // request is not sent yet.
                            ++watch_it;
                            continue;
                        }

                        std::unordered_set<uint32_t> streaming;
                        {
                            std::unique_lock<bthread::Mutex> inbound_lk(
                                inbound_mux_);
                            for (const auto &entry : inbound_connections_)
                            {
                                if (entry.second->cc_ng_id_ == ng_id &&
                                    entry.second->cc_ng_term_ ==
                                        candidate_term &&
                                    entry.second->recovering_)
                                {
                                    streaming.insert(
                                        entry.second->log_group_id_);
                                }
                            }
                        }
                        for (uint32_t lg_id = 0; lg_id < log_group_cnt; ++lg_id)
                        {
                            if (streaming.count(lg_id) > 0)
                            {
                                watch.last_send_ts[lg_id] = now_ts;
                                continue;
                            }
                            if (Sharder::Instance().CheckLogGroupReplayFinished(
                                    ng_id, lg_id, candidate_term) ||
                                now_ts - watch.last_send_ts[lg_id] <
                                    kReplayCheckIntervalUs)
                            {
                                continue;
                            }
                            LOG(INFO)
                                << "Requesting log replay for ng: " << ng_id
                                << " at term: " << candidate_term
                                << " from log group " << lg_id
                                << " again: the last request was not "
                                   "accepted, or no recovery connection "
                                << kReplayCheckIntervalUs / 1000
                                << " ms after it was";
                            ReplayLog(ng_id,
                                      candidate_term,
                                      static_cast<int>(lg_id),
                                      watch.replay_start_ts);
                            // Queued, not sent yet: ProcessReplayLogTask
                            // records the outcome when it sends.
                            watch.last_send_ts[lg_id] = now_ts;
                        }
                        ++watch_it;
                    }
                    lk.lock();
                }
                if (finish_.load(std::memory_order_acquire))
                {
                    LOG(INFO) << "replay service notify thread quits";
                    break;
                }
                if (!replay_log_queue_.empty())
                {
                    ReplayLogTask task = replay_log_queue_.front();
                    replay_log_queue_.pop_front();
                    lk.unlock();
                    LOG(INFO) << "replay service processes a ReplayLog task";
                    ProcessReplayLogTask(task);
                    continue;
                }
                if (!recover_tx_queue_.empty())
                {
                    RecoverTxTask task = recover_tx_queue_.front();
                    recover_tx_queue_.pop_front();
                    lk.unlock();
                    LOG(INFO)
                        << "replay service processes a RecoverTx task, txn: "
                        << task.tx_number_;
                    ProcessRecoverTxTask(task);
                    continue;
                }
            }
        });
    pthread_setname_np(notify_thread_.native_handle(), "replay_notify");
}

void RecoveryService::Shutdown()
{
    // reap background thread
    {
        std::unique_lock lk(queue_mux_);
        finish_.store(true, std::memory_order_release);
        queue_cv_.notify_one();
    }
    notify_thread_.join();

    // close all streams
    std::unique_lock<bthread::Mutex> lk(inbound_mux_);
    for (auto it = inbound_connections_.begin();
         it != inbound_connections_.end();
         it++)
    {
        brpc::StreamClose(it->first);
    }

    while (active_stream_cnt_ != 0)
    {
        inbound_cv_.wait(lk);
    }
}

void RecoveryService::Connect(::google::protobuf::RpcController *controller,
                              const ::txlog::LogReplayConnectRequest *request,
                              ::txlog::LogReplayConnectResponse *response,
                              ::google::protobuf::Closure *done)
{
    brpc::StreamId stream_socket;
    brpc::ClosureGuard done_guard(done);

    uint32_t cc_ng_id = request->cc_node_group_id();
    uint32_t log_group_id = request->log_group_id();
    int64_t cc_ng_term = request->cc_ng_term();
    uint64_t replay_start_ts = request->replay_start_ts();
    std::unique_lock lk(inbound_mux_);

    // indicates whether this connection (<cc_ng_id, lg_id> pair) is still
    // recovering.
    // It will affect the stream option. If recovering is true, then
    // the stream will set idle_timeout and try to resend ReplayLogRequest if
    // timeout happens.
    bool recovering = false;
    // First check if cc ng id has already finished replay.
    if (!Sharder::Instance().CheckLeaderTerm(cc_ng_id, cc_ng_term))
    {
        if (Sharder::Instance().CandidateLeaderTerm(cc_ng_id) != cc_ng_term)
        {
            // Invalid connection request.
            return;
        }

        // node group is trying to recover cc_ng_term. Check if this log group
        // has finished replay.
        if (Sharder::Instance().CheckLogGroupReplayFinished(
                cc_ng_id, log_group_id, cc_ng_term))
        {
            // This log group has already finished log replay, but cc node is
            // not node group leader yet. So this connection cannot be orphan
            // lock check. It must be an out dated log replay connection.
            return;
        }

        recovering = true;
        // Clean up old log group stream connection.
        for (auto &[stream_id, info] : inbound_connections_)
        {
            if (info->cc_ng_id_ == cc_ng_id &&
                info->log_group_id_ == log_group_id)
            {
                if (cc_ng_term > info->cc_ng_term_)
                {
                    // cc_ng_term > info.cc_ng_term_, the cc_ng has failed over
                }
                else if (cc_ng_term == info->cc_ng_term_)
                {
                    // the cc_ng is still recovering, and this request is a
                    // response for RecoveryService's stream timeout and resend
                    // ReplayLogRequest;
                }
                else
                {
                    // an outdated connect request, ignore
                    return;
                }
                // close old stream and remove entry
                brpc::StreamClose(stream_id);
                break;
            }
        }
    }

    // either no old connection found for <cc_ng_id, lg_id> pair, or old
    // connection has been removed. accept connect request and insert
    // ConnectionInfo.

    brpc::Controller *cntl = static_cast<brpc::Controller *>(controller);

    brpc::StreamOptions stream_options;
    stream_options.handler = this;
    // set idle_timeout_ms when this is a new term connection or a reconnect of
    // recovering connection
    stream_options.idle_timeout_ms = recovering ? timeout_ms_ : -1;
    if (brpc::StreamAccept(&stream_socket, *cntl, &stream_options) != 0)
    {
        cntl->SetFailed("Failed to accept stream");
        return;
    }

    auto conn_it =
        inbound_connections_
            .try_emplace(stream_socket,
                         std::make_unique<ConnectionInfo>(log_group_id,
                                                          cc_ng_id,
                                                          cc_ng_term,
                                                          replay_start_ts,
                                                          recovering))
            .first;

    // Initialize/refresh the global DDL barrier for recovering streams.
    if (recovering)
    {
        std::shared_ptr<NodeGroupReplayBarrier> barrier =
            GetReplayBarrier(cc_ng_id);
        barrier->UpdateBarrier(stream_socket,
                               log_group_id,
                               log_agent_->LogGroupCount(),
                               cc_ng_term);
        // The stream keeps the barrier it registered with alive.
        conn_it->second->barrier_ = std::move(barrier);
    }

    response->set_success(true);
    LOG(INFO) << "replay service accepting new stream: " << stream_socket
              << " from log group: " << log_group_id
              << " to cc_ng: " << cc_ng_id << " at term: " << cc_ng_term;

    active_stream_cnt_++;
}

void RecoveryService::UpdateLogGroupLeader(
    ::google::protobuf::RpcController *controller,
    const ::txlog::LogLeaderUpdateRequest *request,
    ::txlog::LogLeaderUpdateResponse *response,
    ::google::protobuf::Closure *done)
{
    brpc::ClosureGuard done_guard(done);
    uint32_t lg_id = request->lg_id();
    uint32_t node_id = request->node_id();
    Sharder::Instance().UpdateLogGroupLeader(lg_id, node_id);
    response->set_error(false);
    LOG(INFO) << "Update log group:" << lg_id
              << " leader to node_id:" << node_id;
}

void RecoveryService::NotifyCheckpointer(
    ::google::protobuf::RpcController *controller,
    const ::txlog::NotifyCheckpointerRequest *request,
    ::txlog::NotifyCheckpointerResponse *response,
    ::google::protobuf::Closure *done)
{
    brpc::ClosureGuard done_guard(done);
    Sharder::Instance().NotifyCheckPointer();
    LOG(INFO) << "Notified checkpointer.";
}

void RecoveryService::ReplayLog(uint32_t cc_ng_id,
                                int64_t cc_ng_term,
                                int log_group,
                                uint64_t replay_start_ts)
{
    std::unique_lock lk(queue_mux_);
    replay_log_queue_.emplace_back(
        cc_ng_id, cc_ng_term, log_group, replay_start_ts);
    queue_cv_.notify_one();
}

bool RecoveryService::RegisterTerm(uint32_t cc_ng_id,
                                   int64_t cc_ng_term,
                                   const std::function<bool()> &give_up,
                                   uint64_t &last_ckpt_ts,
                                   uint64_t &last_multi_stage_op_ts)
{
    constexpr uint64_t kRetryIntervalUs = 200000;
    uint64_t max_ckpt_ts = 0;
    uint64_t max_op_ts = 0;
    for (uint32_t lg_id = 0; lg_id < log_agent_->LogGroupCount(); ++lg_id)
    {
        uint64_t ckpt_ts = 0;
        uint64_t op_ts = 0;
        while (true)
        {
            if (give_up())
            {
                return false;
            }
            if (log_agent_->RegisterTerm(
                    cc_ng_id, cc_ng_term, ip_, port_, lg_id, ckpt_ts, op_ts))
            {
                break;
            }
            bthread_usleep(kRetryIntervalUs);
        }
        max_ckpt_ts = std::max(max_ckpt_ts, ckpt_ts);
        max_op_ts = std::max(max_op_ts, op_ts);
    }
    last_ckpt_ts = max_ckpt_ts;
    last_multi_stage_op_ts = max_op_ts;
    return true;
}

void RecoveryService::RecoverTx(uint64_t tx_number,
                                int64_t tx_term,
                                uint64_t write_lock_ts,
                                uint32_t cc_ng_id,
                                int64_t cc_ng_term)
{
    std::unique_lock lk(queue_mux_);
    recover_tx_queue_.emplace_back(
        tx_number, tx_term, write_lock_ts, cc_ng_id, cc_ng_term);
    queue_cv_.notify_one();
}

int RecoveryService::on_received_messages(brpc::StreamId stream_id,
                                          butil::IOBuf *const messages[],
                                          size_t size)
{
#ifdef WITH_FAULT_INJECT
    // Test only: drops one replay stream, as a broken connection would. Its
    // log group then goes silent, and the watchdog asks it again.
    if (stream_id == fault_dropped_stream_.load(std::memory_order_relaxed))
    {
        return 0;
    }
    CODE_FAULT_INJECTOR("replay_drop_stream_once", {
        FaultInject::Instance().InjectFault("replay_drop_stream_once",
                                            "remove");
        fault_dropped_stream_.store(stream_id, std::memory_order_relaxed);
        LOG(INFO) << "FaultInject replay_drop_stream_once: dropping replay "
                     "stream "
                  << stream_id;
        brpc::StreamClose(stream_id);
        return 0;
    });
#endif
    std::unordered_map<TableName, std::shared_ptr<std::atomic_uint32_t>>
        table_range_split_cnt;
    std::unordered_map<TableName, std::unordered_map<int32_t, uint64_t>>
        split_range_info;

    ConnectionInfo *info;
    // The barrier this stream registered with in Connect (nullptr if the
    // stream is not for log replay), not the node group's entry in
    // replay_barriers_: CleanupReplayBarrier may erase that entry while this
    // stream still has batches, e.g. a replaced stream draining after another
    // stream's finish message completed the recovery. See
    // ConnectionInfo::barrier_.
    std::shared_ptr<NodeGroupReplayBarrier> barrier;
    {
        std::lock_guard<bthread::Mutex> lk(inbound_mux_);
        auto it = inbound_connections_.find(stream_id);
        if (it == inbound_connections_.end())
        {
            return -1;
        }
        info = it->second.get();
        barrier = info->barrier_;
    }
    bthread::Mutex &mux = info->mux_;
    bool &recovery_error = info->recovery_error_;
    uint32_t core_rand = butil::fast_rand();
    uint16_t next_core = core_rand % local_shards_.Count();
    std::atomic<WaitingStatus> &status = info->status_;
    std::atomic<size_t> &on_fly_cnt = info->on_fly_cnt_;

    for (size_t idx = 0; idx < size; ++idx)
    {
        ::txlog::ReplayMessage msg;
        butil::IOBufAsZeroCopyInputStream wrapper(*messages[idx]);
        msg.ParseFromZeroCopyStream(&wrapper);
        const bool is_lock_recovery = msg.is_lock_recovery();
        if (idx == 0)
        {
            std::unordered_set<TableName> range_split_tables;
            // All of the shema and range split logs should be in the first msg.
            // Collect the tables with a split in flight that this node group
            // coordinates. Such a split holds the table's catalog read lock
            // here (the data sync running it reads the catalog locally), and
            // its recovery takes it again; so no schema op holds the table's
            // write lock here, and a participant restores only a write intent
            // (catalog_cc_map.h, Execute(ReplayLogCc&)). A split coordinated
            // by another node group locks nothing here and proves nothing.
            const uint32_t recovering_ng_id = msg.cc_node_group_id();
            for (const ::txlog::ReplaySplitRangeMsg &split_range_msg :
                 msg.split_range_op_msgs())
            {
                const uint32_t split_tx_ng_id =
                    TxNumberNodeGroup(split_range_msg.txn());
                if (split_tx_ng_id != recovering_ng_id ||
                    Sharder::Instance().CandidateLeaderTerm(split_tx_ng_id) < 0)
                {
                    // The condition range_cc_map.h's Execute(ReplayLogCc&)
                    // uses to recover the split here.
                    continue;
                }
                const std::string &split_range_op_blob =
                    split_range_msg.split_range_op_blob();
                size_t blob_offset = 0;
                uint8_t table_name_len = *reinterpret_cast<const uint8_t *>(
                    split_range_op_blob.data() + blob_offset);
                blob_offset += sizeof(uint8_t);

                // Table name string
                std::string_view table_name_view(
                    split_range_op_blob.data() + blob_offset, table_name_len);
                blob_offset += table_name_len;

                TableEngine table_engine =
                    ::txlog::ToLocalType::ConvertTableEngine(
                        ::txlog::TableEngine(*reinterpret_cast<const uint8_t *>(
                            split_range_op_blob.data() + blob_offset)));
                blob_offset += sizeof(uint8_t);

                // Add read lock on catalog
                TableName table_name{table_name_view,
                                     TableName::Type(table_name_view),
                                     table_engine};
                TableName base_table_name{table_name.GetBaseTableNameSV(),
                                          TableType::Primary,
                                          table_engine};
                range_split_tables.insert(base_table_name);
            }

            // Barrier #1: collect, from every log group, the base tables with
            // a split in flight that this node group coordinates before
            // starting schema replay.
            if (barrier != nullptr &&
                !barrier->WaitSplitTableCollected(
                    info, stream_id, std::move(range_split_tables)))
            {
                return 0;
            }
        }

        uint32_t cc_ng_id = msg.cc_node_group_id();
        int64_t cc_ng_term = msg.cc_node_group_term();

        // Before the finish message, which sets the counters once every log
        // group has sent its own.
        if (!is_lock_recovery)
        {
            const std::vector<TxNumber> resumed_txs =
                ResumedPinnedTxs(msg, LocalCcShards::ClockTs());
            if (!resumed_txs.empty())
            {
                Sharder::Instance().CountResumedTxs(
                    cc_ng_id, cc_ng_term, resumed_txs);
            }
        }

        // process cluster scale ops first
        if (msg.has_cluster_scale_op_msg())
        {
            const std::string &scale_op_blob =
                msg.cluster_scale_op_msg().cluster_scale_op_blob();

            // We need to recover both cluster topology and bucket owner
            // based on the cluster scale log.

            // Replay cluster topology first
            ReplayLogCc *cc_req = replay_cc_pool_.NextRequest();
            cc_req->Reset(
                cc_ng_id,
                cc_ng_term,
                cluster_config_ccm_name_sv,
                TableType::ClusterConfig,
                TableEngine::None,
                std::string_view(scale_op_blob.data(), scale_op_blob.length()),
                msg.cluster_scale_op_msg().commit_ts(),
                msg.cluster_scale_op_msg().txn(),
                mux,
                status,
                on_fly_cnt,
                recovery_error,
                is_lock_recovery);

            on_fly_cnt.fetch_add(1, std::memory_order_release);
            local_shards_.EnqueueCcRequest(0, cc_req);
            WaitAndClearRequests(
                stream_id, mux, on_fly_cnt, status, recovery_error);
            if (recovery_error)
            {
                return 0;
            }

            // Recover bucket owner to correct state
            cc_req = replay_cc_pool_.NextRequest();
            cc_req->Reset(
                cc_ng_id,
                cc_ng_term,
                range_bucket_ccm_name_sv,
                TableType::RangeBucket,
                TableEngine::None,
                std::string_view(scale_op_blob.data(), scale_op_blob.length()),
                msg.cluster_scale_op_msg().commit_ts(),
                msg.cluster_scale_op_msg().txn(),
                mux,
                status,
                on_fly_cnt,
                recovery_error,
                is_lock_recovery);

            on_fly_cnt.fetch_add(1, std::memory_order_release);
            local_shards_.EnqueueCcRequest(0, cc_req);
            WaitAndClearRequests(
                stream_id, mux, on_fly_cnt, status, recovery_error);
            if (recovery_error)
            {
                return 0;
            }
        }

        // The cluster gate slot (EloqDoc docs/cdc-change-stream.md §6.2),
        // after cluster scale's replay, which caches node group configs in the
        // same cc entry's payload, and before any schema op, so that the
        // recovered node group enforces the gate before it serves DDL.
        if (msg.has_cluster_gate_msg())
        {
            const std::string &gate_blob =
                msg.cluster_gate_msg().cluster_gate_blob();
            ReplayLogCc *cc_req = replay_cc_pool_.NextRequest();
            cc_req->Reset(
                cc_ng_id,
                cc_ng_term,
                cluster_config_ccm_name_sv,
                TableType::ClusterConfig,
                TableEngine::None,
                std::string_view(gate_blob.data(), gate_blob.length()),
                msg.cluster_gate_msg().commit_ts(),
                msg.cluster_gate_msg().txn(),
                mux,
                status,
                on_fly_cnt,
                recovery_error,
                is_lock_recovery);
            cc_req->SetClusterGate();

            on_fly_cnt.fetch_add(1, std::memory_order_release);
            local_shards_.EnqueueCcRequest(0, cc_req);
            WaitAndClearRequests(
                stream_id, mux, on_fly_cnt, status, recovery_error);
            if (recovery_error)
            {
                return 0;
            }
        }

        // process schema ops before processing data ops
        for (const ::txlog::ReplaySchemaMsg &schema_op_msg :
             msg.schema_op_msgs())
        {
            const std::string &schema_op_blob = schema_op_msg.schema_op_blob();

            ReplayLogCc *cc_req = replay_cc_pool_.NextRequest();
            std::unordered_set<TableName> *splitting_tables =
                (barrier != nullptr) ? &barrier->range_split_tables_ : nullptr;
            cc_req->Reset(cc_ng_id,
                          cc_ng_term,
                          catalog_ccm_name_sv,
                          TableType::Catalog,
                          TableEngine::None,
                          std::string_view(schema_op_blob.data(),
                                           schema_op_blob.length()),
                          schema_op_msg.commit_ts(),
                          schema_op_msg.txn(),
                          mux,
                          status,
                          on_fly_cnt,
                          recovery_error,
                          is_lock_recovery,
                          nullptr,
                          splitting_tables);

            on_fly_cnt.fetch_add(1, std::memory_order_release);
            local_shards_.EnqueueCcRequest(0, cc_req);

            // wait for this schema operation to be recovered at all shards
            // before processing next
            WaitAndClearRequests(
                stream_id, mux, on_fly_cnt, status, recovery_error);
            if (recovery_error)
            {
                return 0;
            }
        }

        // process range split ops
        for (const ::txlog::ReplaySplitRangeMsg &split_range_msg :
             msg.split_range_op_msgs())
        {
            const std::string &split_range_op_blob =
                split_range_msg.split_range_op_blob();
            size_t blob_offset = 0;
            uint8_t table_name_len = *reinterpret_cast<const uint8_t *>(
                split_range_op_blob.data() + blob_offset);
            blob_offset += sizeof(uint8_t);

            const uint64_t txn = split_range_msg.txn();
            const uint64_t ts = split_range_msg.commit_ts();

            // Table name string
            std::string_view table_name_view(
                split_range_op_blob.data() + blob_offset, table_name_len);
            blob_offset += table_name_len;

            TableEngine table_engine = ::txlog::ToLocalType::ConvertTableEngine(
                ::txlog::TableEngine(*reinterpret_cast<const uint8_t *>(
                    split_range_op_blob.data() + blob_offset)));
            blob_offset += sizeof(uint8_t);

            TableName table_name{table_name_view,
                                 TableName::Type(table_name_view),
                                 table_engine};
            TableName base_table_name{table_name.GetBaseTableNameSV(),
                                      TableType::Primary,
                                      table_engine};

            auto res_pair = table_range_split_cnt.try_emplace(
                base_table_name, std::make_shared<std::atomic_uint32_t>(0));

            // Record split range commit ts for data log replay.
            ::txlog::SplitRangeOpMessage ds_split_range_op_msg;
            if (!ds_split_range_op_msg.ParseFromArray(
                    split_range_op_blob.data() + blob_offset,
                    split_range_op_blob.length() - blob_offset))
            {
                recovery_error = true;
                return 0;
            }
            int32_t range_id = ds_split_range_op_msg.partition_id();
            // Record split range commit ts for data log replay.
            auto &range_map = split_range_info[base_table_name];
            auto [it, inserted] = range_map.try_emplace(range_id, ts);
            if (!inserted)
            {
                it->second = ts;
            }

            // Replay Split
            ReplayLogCc *cc_req = replay_cc_pool_.NextRequest();
            cc_req->Reset(
                cc_ng_id,
                cc_ng_term,
                table_name_view,
                TableType::RangePartition,
                table_engine,
                std::string_view(split_range_op_blob.data() + blob_offset,
                                 split_range_op_blob.length() - blob_offset),
                ts,
                txn,
                mux,
                status,
                on_fly_cnt,
                recovery_error,
                is_lock_recovery,
                res_pair.first->second);

            on_fly_cnt.fetch_add(1, std::memory_order_release);
            local_shards_.EnqueueCcRequest(0, cc_req);
            // wait for this range split operation to be recovered at all shards
            // before processing next
            WaitAndClearRequests(
                stream_id, mux, on_fly_cnt, status, recovery_error);
            if (recovery_error)
            {
                return 0;
            }
        }

        // Barrier #2: wait until all log groups complete global DDL
        // replay before allowing any data/finish replay.
        if (barrier != nullptr &&
            !barrier->WaitDdlReplayed(
                info, stream_id, std::move(split_range_info)))
        {
            return 0;
        }

        const auto *split_range_info_ptr =
            (barrier != nullptr) ? &barrier->split_range_info_ : nullptr;

        // parse and process log records
        if (!msg.has_finish())
        {
            ParseDataLogCc *cc_req = parse_datalog_cc_pool_.NextRequest();
            cc_req->Reset(std::move(msg),
                          cc_ng_id,
                          cc_ng_term,
                          mux,
                          status,
                          on_fly_cnt,
                          recovery_error,
                          is_lock_recovery,
                          split_range_info_ptr);
            on_fly_cnt.fetch_add(1, std::memory_order_release);
            local_shards_.EnqueueCcRequest(next_core, cc_req);
            next_core = (next_core + 1) % local_shards_.Count();
        }
        else  // has finish message
        {
            const std::string &log_records = msg.binary_log_records();
            ParseDataLogCc *cc_req = parse_datalog_cc_pool_.NextRequest();
            cc_req->Reset(log_records,
                          cc_ng_id,
                          cc_ng_term,
                          mux,
                          status,
                          on_fly_cnt,
                          recovery_error,
                          is_lock_recovery,
                          split_range_info_ptr);
            on_fly_cnt.fetch_add(1, std::memory_order_release);
            local_shards_.EnqueueCcRequest(next_core, cc_req);
            next_core = (next_core + 1) % local_shards_.Count();

            // finish log replay of this log group
            // wait for all preceding ReplayLogCc requests finish
            WaitAndClearRequests(
                stream_id, mux, on_fly_cnt, status, recovery_error);
            // update recovering status and then close this stream,
            // log_shipping_agent has to create a new stream to send recoverTx
            // log records. when accepting that new stream, set no
            // idle_timeout_ms as that is a long-running connection.
            {
                BAIDU_SCOPED_LOCK(info->mux_);
                // ignore the old stream which is not in inbound_connections_.
                // if error happens during replay, the current ng's leader term
                // should not be updated.
                if (info->recovery_error_)
                {
                    LOG(ERROR)
                        << "Failed to recovery on ccnode group:" << cc_ng_id
                        << " with term:" << cc_ng_term;
                }
                else
                {
                    // finish log replay of this log group
                    const ::txlog::ReplayFinishMsg &finish_msg = msg.finish();
                    uint32_t lg_id = finish_msg.log_group_id();
                    uint32_t latest_txn_no = finish_msg.latest_txn_no();
                    uint64_t last_ckpt_ts = finish_msg.last_ckpt_ts();
                    uint64_t latest_commit_ts = finish_msg.latest_commit_ts();
                    Sharder::Instance().FinishLogReplay(cc_ng_id,
                                                        cc_ng_term,
                                                        lg_id,
                                                        latest_txn_no,
                                                        latest_commit_ts,
                                                        last_ckpt_ts);

                    // Finish all in-flight requests; now this log group can be
                    // marked done for global barrier cleanup.
                    if (barrier != nullptr &&
                        barrier->Finished(stream_id, lg_id))
                    {
                        CleanupReplayBarrier(cc_ng_id);
                    }
                }

                LOG(INFO) << "replay connection: cc node group: "
                          << info->cc_ng_id_ << ", term: " << info->cc_ng_term_
                          << ", log group: " << info->log_group_id_
                          << ", set recovering status to finished";
            }
            brpc::StreamClose(stream_id);
            // assumption: finish message must be the last message so return
            return 0;
        }
    }

    bool wait_for_on_the_fly = false;
    bool recovery_failed = false;
    {
        BAIDU_SCOPED_LOCK(mux);
        // If there are too many on the fly reqs, block until
        // all of them are done. This will push log service back
        // from sending too many log msgs that we cannot handle.
        if (on_fly_cnt.load(std::memory_order_acquire) > 10000)
        {
            wait_for_on_the_fly = true;
        }
        // If the recover has already errored out, terminate all
        // replay connections of this node group.
        recovery_failed = recovery_error;
    }

    if (wait_for_on_the_fly || recovery_failed)
    {
        WaitAndClearRequests(stream_id,
                             mux,
                             on_fly_cnt,
                             status,
                             recovery_error,
                             WaitingStatus::WaitForMany);
    }
    return 0;
}

void RecoveryService::on_idle_timeout(brpc::StreamId id)
{
    // if the cc_node is still recovering, resend replay request to
    // corresponding log group. on_idle_timeout will be triggered every
    // timeout_ms_ until ReplayLogRequest succeeds and a new stream on this
    // <cc_ng_id, log_group_id> pair is established, this stream will be closed
    // then.
    ConnectionInfo *info;
    {
        std::unique_lock lk(inbound_mux_);
        auto it = inbound_connections_.find(id);
        if (it == inbound_connections_.end())
        {
            // this stream has been replaced by a newer one
            return;
        }
        info = it->second.get();
    }
    BAIDU_SCOPED_LOCK(info->mux_);
    if (info->recovering_)
    {
        // still recovering, resend replay request to log group
        uint32_t lg_id = info->log_group_id_;
        uint32_t cc_ng_id = info->cc_ng_id_;
        int64_t cc_ng_term = info->cc_ng_term_;
        LOG(INFO) << "replay service stream: " << id
                  << " timeouts, cc_node group: " << cc_ng_id
                  << ", log group: " << lg_id
                  << ", still recovering, resend ReplayLogRequest";
        ReplayLog(cc_ng_id, cc_ng_term, lg_id, info->replay_start_ts_);
        brpc::StreamClose(id);
    }
}

void RecoveryService::on_closed(brpc::StreamId id)
{
    // If remote log group crashes, the stream will be closed, should check cc
    // node's recovering status and resend ReplayLogRequest here?
    // Seems unnecessary as log group's new leader will try to reship records.
    // Besides, the stream might be closed by LogShippingAgent intentionally.
    // There is no way to tell the difference. So, just do nothing.

    // Wait for all reqs from this stream is done before erasing it from inbound
    // conns since those cc reqs have pointers to ConnectionInfo. If everything
    // goes right, all reqs should have been finished at this point since we
    // waited once on the last msg. But if the stream is closed on error, the
    // reqs might not be all finished. We need to make sure there's no more
    // reference to ConnectionInfo here.
    ConnectionInfo *info;
    {
        std::lock_guard<bthread::Mutex> lk(inbound_mux_);
        auto it = inbound_connections_.find(id);
        if (it == inbound_connections_.end())
        {
            return;
        }
        info = it->second.get();
    }

    WaitAndClearRequests(id,
                         info->mux_,
                         info->on_fly_cnt_,
                         info->status_,
                         info->recovery_error_);

    std::unique_lock<bthread::Mutex> lk(inbound_mux_);
    active_stream_cnt_--;
    inbound_connections_.erase(id);
    LOG(INFO) << "replay service stream: " << id
              << ", is closed, active stream cnt: " << active_stream_cnt_;
    if (active_stream_cnt_ == 0)
    {
        inbound_cv_.notify_one();
    }
}

void RecoveryService::WaitAndClearRequests(brpc::StreamId stream_id,
                                           bthread::Mutex &mux,
                                           std::atomic<size_t> &on_fly_cnt_,
                                           std::atomic<WaitingStatus> &status,
                                           bool &recovery_error,
                                           WaitingStatus waiting_status)
{
    size_t on_fly_cnt = on_fly_cnt_.load(std::memory_order_relaxed);
    if ((on_fly_cnt > 0 && waiting_status == WaitingStatus::WaitForAll) ||
        (on_fly_cnt > 10000 && waiting_status == WaitingStatus::WaitForMany))
    {
        status.store(waiting_status, std::memory_order_relaxed);
        on_fly_cnt = on_fly_cnt_.load(std::memory_order_relaxed);
        while (
            (on_fly_cnt > 0 && waiting_status == WaitingStatus::WaitForAll) ||
            (on_fly_cnt > 10000 &&
             waiting_status == WaitingStatus::WaitForMany))
        {
            bthread_usleep(100);
            on_fly_cnt = on_fly_cnt_.load(std::memory_order_relaxed);
        }
        status.store(WaitingStatus::Active, std::memory_order_relaxed);
    }
    std::unique_lock<bthread::Mutex> lk(mux);
    if (recovery_error)
    {
        lk.unlock();
        std::unique_lock lk(inbound_mux_);
        uint32_t error_node_group_id = 0;
        int64_t error_term = -1;

        // find the replay error node group and its term.
        auto it = inbound_connections_.find(stream_id);
        if (it == inbound_connections_.end())
        {
            return;
        }

        error_node_group_id = it->second->cc_ng_id_;
        error_term = it->second->cc_ng_term_;

        // The replay failed: close all the streams belonging to the current
        // node group and term. The log groups that have not finished the
        // term's replay then have no stream, and the watchdog asks them again.
        for (const auto &[stream_id, info] : inbound_connections_)
        {
            if (info->cc_ng_id_ == error_node_group_id &&
                info->cc_ng_term_ == error_term)
            {
                brpc::StreamClose(stream_id);
            }
        }
    }
}

void RecoveryService::ClearTx(uint64_t tx_number)
{
    ClearTxCc req(local_shards_.Count());
    req.Set(tx_number);

    for (uint32_t core_id = 0; core_id < local_shards_.Count(); ++core_id)
    {
        local_shards_.EnqueueCcRequest(core_id, &req);
    }

    req.Wait();
}

void RecoveryService::ProcessReplayLogTask(ReplayLogTask &task)
{
    const uint32_t ng_id = task.cc_ng_id_;
    const int64_t term = task.cc_ng_term_;
    if (Sharder::Instance().CandidateLeaderTerm(ng_id) != term)
    {
        LOG(INFO) << "node group " << ng_id << " is not recovering term "
                  << term << ", skip replay request.";
        return;
    }
    CandidateReplayWatch &watch = candidate_replay_watch_[ng_id];
    if (watch.term != term)
    {
        // The term's first request; every later one reuses its start
        // timestamp.
        watch = CandidateReplayWatch{};
        watch.term = term;
        watch.replay_start_ts = task.replay_start_ts_;
    }

    std::vector<uint32_t> log_groups;
    if (task.log_group_ >= 0)
    {
        log_groups.push_back(static_cast<uint32_t>(task.log_group_));
    }
    else
    {
        for (uint32_t lg_id = 0; lg_id < log_agent_->LogGroupCount(); ++lg_id)
        {
            log_groups.push_back(lg_id);
        }
    }
    for (uint32_t lg_id : log_groups)
    {
        // Checked before each send, which takes up to a few seconds.
        if (Sharder::Instance().CandidateLeaderTerm(ng_id) != term)
        {
            LOG(INFO) << "node group " << ng_id << " stopped recovering term "
                      << term << ", skip the rest of its replay request.";
            return;
        }
        if (Sharder::Instance().CheckLogGroupReplayFinished(ng_id, lg_id, term))
        {
            continue;
        }
        // One bounded attempt; whatever its outcome, the watchdog asks again
        // if no replay stream comes from the log group: soon if the request
        // was not accepted, after kReplayCheckIntervalUs if it was.
        bool accepted = log_agent_->ReplayLog(
            ng_id, term, ip_, port_, lg_id, watch.replay_start_ts);
        watch.last_send_ts.insert_or_assign(
            lg_id, ReplaySendStamp(accepted, LocalCcShards::ClockTs()));
    }
}

void RecoveryService::ProcessRecoverTxTask(RecoverTxTask &task)
{
    // process RecoverTx request

    // Recovering a tx's lock consists of two parts: (1)
    // inquires the tx status in the cc node in which the tx
    // resides, and (2) if the tx's status is committed or the
    // tx is not found, checks the tx status in the log group.

    // The tx node ID is represented by the higher 4 bytes, in
    // which the lower 10 bits represents the local core ID.
    uint32_t tx_ng = TxNumberNodeGroup(task.tx_number_);
    uint32_t tx_leader = Sharder::Instance().LeaderNodeId(tx_ng);
    remote::CheckTxStatusResponse_TxStatus tx_status;
    auto all_node_groups = Sharder::Instance().AllNodeGroups();
    if (all_node_groups->find(tx_ng) == all_node_groups->end())
    {
        // Node group is already removed from cluster. Need to ask log for
        // tx status.
        tx_status = remote::CheckTxStatusResponse_TxStatus_RESULT_UNKNOWN;
    }
    else if (tx_leader == Sharder::Instance().NodeId())
    {
        tx_status = remote::CoordinatedTxStatus(
            local_shards_, task.tx_number_, task.tx_term_);
    }
    else
    {
        auto channel = Sharder::Instance().GetCcNodeServiceChannel(tx_leader);
        if (channel == nullptr)
        {
            // Fails to establish the channel to the tx node.
            // Silently returns. The tx will be recovered again
            // by next conflicting tx.
            return;
        }

        remote::CcRpcService_Stub stub(channel.get());

        remote::CheckTxStatusRequest req;
        req.set_tx_number(task.tx_number_);
        req.set_tx_term(task.tx_term_);
        remote::CheckTxStatusResponse res;

        brpc::Controller cntl;
        stub.CheckTxStatus(&cntl, &req, &res, nullptr);

        if (cntl.Failed())
        {
            LOG(ERROR) << "Failed to check the tx status in ng#" << tx_ng
                       << ". Error code: " << cntl.ErrorCode()
                       << ". Msg: " << cntl.ErrorText();
            Sharder::Instance().UpdateCcNodeServiceChannel(tx_leader, channel);
            return;
        }

        tx_status = res.tx_status();
    }

    if (tx_status == remote::CheckTxStatusResponse_TxStatus_ONGOING)
    {
        LOG(INFO) << "The tx " << task.tx_number_
                  << " is ongoing. Does nothing for recovery.";
        return;
    }
    else if (tx_status == remote::CheckTxStatusResponse_TxStatus_ABORTED)
    {
        LOG(INFO) << "The tx" << task.tx_number_
                  << " has aborted. Clears the tx's lock.";
        ClearTx(task.tx_number_);
    }
    else
    {
        // The tx is either committed or result unknown or not
        // found in the tx's cc node, either because the tx node
        // fails or because the tx didn't finish post-processing
        // but decided to move on. In either case, asks the log
        // group: if the tx has committed, the log group ships
        // the tx's log record to the cc node to recover the
        // committed record. Or, the tx must have aborted.

        assert(log_agent_ != nullptr);
        RecoverTxStatus status = log_agent_->RecoverTx(task.tx_number_,
                                                       task.tx_term_,
                                                       task.write_lock_ts_,
                                                       task.cc_ng_id_,
                                                       task.cc_ng_term_,
                                                       ip_,
                                                       port_);

        if (status == RecoverTxStatus::NotCommitted ||
            status == RecoverTxStatus::Alive)
        {
            LOG(INFO) << "The tx " << task.tx_number_
                      << " is to be cleared, after asking "
                         "the log group. status: "
                      << int(status);

            // If the tx is not committed, sends a cc request to
            // local cc shards to clear write intentions left by
            // the tx. If the tx node is still alive according
            // to the log group, and yet no log record is found,
            // given that the prior inquiry of the tx status is
            // inconclusive, the tx must have aborted
            // proactively. Clears the tx's locks.
            ClearTx(task.tx_number_);
        }
        else if (status == RecoverTxStatus::RecoverError)
        {
            LOG(INFO) << "There is a tx recovery error when asking "
                         "the log group. Tx number "
                      << task.tx_number_;
        }
        else
        {
            LOG(INFO) << "The tx " << task.tx_number_
                      << " to be recovered has committed.";
            // For DML transactions, if the tx has committed,
            // the log group will ship the tx's committed
            // records to the cc node. If there is an error,
            // does nothing. The next conflicting tx will try a
            // new recovery.
            // For multi-stage transactions, the tx has written
            // log and is guaranteed to succeed and release the
            // lock, do nothing and the lock will be released by
            // the coordinator.
        }
    }
}

std::shared_ptr<RecoveryService::NodeGroupReplayBarrier>
RecoveryService::GetReplayBarrier(uint32_t cc_ng_id)
{
    // The caller holds inbound_mux_.
    std::shared_ptr<NodeGroupReplayBarrier> &barrier =
        replay_barriers_.try_emplace(cc_ng_id).first->second;
    if (barrier == nullptr)
    {
        barrier = std::make_shared<NodeGroupReplayBarrier>();
    }
    return barrier;
}

bool RecoveryService::DdlReplayed(uint32_t cc_ng_id, int64_t cc_ng_term)
{
    std::shared_ptr<NodeGroupReplayBarrier> barrier;
    {
        std::unique_lock<bthread::Mutex> inbound_lk(inbound_mux_);
        auto barrier_it = replay_barriers_.find(cc_ng_id);
        if (barrier_it == replay_barriers_.end())
        {
            return false;
        }
        barrier = barrier_it->second;
    }
    std::unique_lock<bthread::Mutex> barrier_lk(barrier->mux_);
    return barrier->current_term_ == cc_ng_term &&
           barrier->phase_ == ReplayPhase::ReplayDataLog;
}

void RecoveryService::CleanupReplayBarrier(uint32_t cc_ng_id)
{
    std::unique_lock<bthread::Mutex> inbound_lk(inbound_mux_);
    replay_barriers_.erase(cc_ng_id);
}

bool RecoveryService::NodeGroupReplayBarrier::WaitSplitTableCollected(
    const ConnectionInfo *info,
    brpc::StreamId stream_id,
    std::unordered_set<TableName> &&range_split_tables)
{
    // Non-recovering streams never participate in the barrier.
    if (!info->recovering_)
    {
        return true;
    }

    const uint32_t log_group_id = info->log_group_id_;
    std::unique_lock<bthread::Mutex> lk(mux_);

    auto is_current_stream = [&]()
    {
        auto it = current_stream_.find(log_group_id);
        return it != current_stream_.end() && it->second == stream_id;
    };

    // Reject stale or superseded streams before mutating shared state.
    if (!is_current_stream() || info->cc_ng_term_ != current_term_)
    {
        return false;
    }

    // If already beyond CollectSplitTable, do not accept new contributions.
    if (phase_ != ReplayPhase::CollectSplitTable)
    {
        return is_current_stream();
    }

    // Merge local base tables into the global union.
    for (auto &t : range_split_tables)
    {
        range_split_tables_.insert(std::move(t));
    }

    // Mark this log group done.
    done_log_groups_.insert(log_group_id);

    // If all log groups are collected, switch to DDL replay phase.
    if (phase_ == ReplayPhase::CollectSplitTable &&
        done_log_groups_.size() == expected_log_group_cnt_)
    {
        phase_ = ReplayPhase::ReplayDdlLog;
        done_log_groups_.clear();
        cv_.notify_all();
        return true;
    }

    // Otherwise, wait until phase switch or this stream is no longer current.
    while (phase_ == ReplayPhase::CollectSplitTable && is_current_stream())
    {
        cv_.wait(lk);
    }

    return is_current_stream();
}

bool RecoveryService::NodeGroupReplayBarrier::WaitDdlReplayed(
    const ConnectionInfo *info,
    brpc::StreamId stream_id,
    std::unordered_map<TableName, std::unordered_map<int32_t, uint64_t>>
        &&split_range_info)
{
    // Non-recovering streams never participate in the barrier.
    if (!info->recovering_)
    {
        return true;
    }

    const uint32_t log_group_id = info->log_group_id_;
    std::unique_lock<bthread::Mutex> lk(mux_);

    auto is_current_stream = [&]()
    {
        auto it = current_stream_.find(log_group_id);
        return it != current_stream_.end() && it->second == stream_id;
    };

    // Reject stale or superseded streams before mutating shared state.
    if (!is_current_stream() || info->cc_ng_term_ != current_term_)
    {
        return false;
    }

    // Only participate in Barrier #2 while DDL replay is still pending.
    if (phase_ != ReplayPhase::ReplayDdlLog)
    {
        return is_current_stream();
    }

    // Merge this log group's split ranges into the global view.
    for (auto &[table_name, range_map] : split_range_info)
    {
        auto &global_range_map = split_range_info_[table_name];
        for (auto &[range_id, commit_ts] : range_map)
        {
            auto [it, inserted] =
                global_range_map.try_emplace(range_id, commit_ts);
            if (!inserted)
            {
                it->second = commit_ts;
            }
        }
    }

    // Mark this log group DDL done.
    done_log_groups_.insert(log_group_id);
    if (done_log_groups_.size() == expected_log_group_cnt_)
    {
        // Switch to data replay phase and wake up all waiters.
        phase_ = ReplayPhase::ReplayDataLog;
        done_log_groups_.clear();
        cv_.notify_all();
        return is_current_stream();
    }

    while (phase_ == ReplayPhase::ReplayDdlLog && is_current_stream())
    {
        cv_.wait(lk);
    }

    return is_current_stream();
}

void RecoveryService::NodeGroupReplayBarrier::UpdateBarrier(
    brpc::StreamId stream_id,
    uint32_t lg_id,
    uint32_t lg_count,
    int64_t ng_term)
{
    std::unique_lock<bthread::Mutex> barrier_lk(mux_);

    if (current_term_ == -1 || current_term_ != ng_term)
    {
        current_term_ = ng_term;
        phase_ = ReplayPhase::CollectSplitTable;
        done_log_groups_.clear();
        range_split_tables_.clear();
        split_range_info_.clear();
    }

    expected_log_group_cnt_ = lg_count;
    current_stream_[lg_id] = stream_id;
    // Roll back any previous contribution from an outdated stream.
    done_log_groups_.erase(lg_id);
    cv_.notify_all();
}

bool RecoveryService::NodeGroupReplayBarrier::Finished(brpc::StreamId stream_id,
                                                       uint32_t lg_id)
{
    std::unique_lock<bthread::Mutex> barrier_lk(mux_);
    if (current_stream_.find(lg_id) == current_stream_.end() ||
        current_stream_[lg_id] != stream_id)
    {
        return false;
    }
    // done_log_groups_ is reused to count finish completion.
    done_log_groups_.insert(lg_id);
    if (done_log_groups_.size() == expected_log_group_cnt_)
    {
        cv_.notify_all();
        return true;
    }
    return false;
}

}  // namespace fault
}  // namespace txservice
