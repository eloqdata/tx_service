#include "log_instance.h"

#include <braft/raft.h>
#include <braft/route_table.h>
#include <butil/endpoint.h>
#include <butil/iobuf.h>
#include <pthread.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <type_traits>
#include <vector>

#include "closure.h"
#include "log_service.h"
#include "log_service_metrics.h"
#include "log_util.h"
#include "tx_number.h"

// on_apply's batch points into the WriteLogRequests of requests it keeps in a
// std::vector that may grow (kParsedLogRequestReserve). That is safe only if
// growing moves each LogRequest (a noexcept move) and the move swaps the
// sub-message pointer instead of copying the sub-message.
static_assert(std::is_nothrow_move_constructible_v<txlog::LogRequest>,
              "a growing vector would copy LogRequests and move their "
              "WriteLogRequests away from the batch's pointers");
#ifdef PROTOBUF_FORCE_COPY_IN_MOVE
#error "LogRequest moves copy sub-messages; on_apply's batch would dangle"
#endif

DEFINE_uint32(cdc_scan_max_parked,
              1024,
              "Most CdcScan long polls a log group holds at once; beyond it a "
              "scan with nothing to return is answered at once");
DEFINE_uint32(cdc_scan_max_park_ms,
              60000,
              "Longest a CdcScan long poll is held, whatever its wait_ms asks");

namespace txlog
{
// Should be consistent with txservice::SKIP_CHECK_TERM.
static constexpr int64_t SKIP_CHECK_TERM = -2;

void LogInstance::WriteLog(const LogRequest *request,
                           LogResponse *response,
                           google::protobuf::Closure *done)
{
    brpc::ClosureGuard done_guard(done);

    const int64_t term =
        term_if_is_lg_leader_.load(butil::memory_order_acquire);
    if (term < 0)
    {
        LOG(INFO) << "Follower receives WriteLog request, lg: " << group_;
        SetWriteLogErrorResponse(
            request, response, LogResponse_ResponseStatus_NotLeader);
        return;
    }

    // serialize data into log entry.
    butil::IOBuf log;
    butil::IOBufAsZeroCopyOutputStream log_wrapper(&log);
    if (!request->SerializeToZeroCopyStream(&log_wrapper))
    {
        LOG(ERROR) << "Failed to serialize the logging request at the log group"
                   << log_group_id_;
        SetWriteLogErrorResponse(
            request, response, LogResponse_ResponseStatus_Fail);
        return;
    }

    braft::Task task;
    task.data = &log;
    task.expected_term = term;

    ACTION_FAULT_INJECTOR("before_raft_log_apply");
    ProposeTaskAndWait(task, request, response);
}

void LogInstance::WriteLogBundle(brpc::Controller *controller,
                                 const LogRequest *request,
                                 LogResponse *response,
                                 google::protobuf::Closure *done)
{
    brpc::ClosureGuard done_guard(done);

    const int64_t term =
        term_if_is_lg_leader_.load(butil::memory_order_acquire);
    if (term < 0)
    {
        response->set_response_status(LogResponse_ResponseStatus_NotLeader);
        return;
    }

    // The sender built the attachment as the raft entry (marker, record count,
    // records), so it is proposed as is. Check it first: without the marker
    // it would be applied as whatever LogRequest it parses as, and a bad
    // length would otherwise be found by every replica after the entry is
    // committed.
    butil::IOBuf &entry = controller->request_attachment();
    uint32_t record_count = 0;
    if (!CheckWriteLogBundle(entry, &record_count))
    {
        LOG(ERROR) << "Malformed WriteLogBundle for log group " << log_group_id_
                   << ": " << entry.size() << " bytes, declaring "
                   << record_count << " records";
        response->set_response_status(LogResponse_ResponseStatus_Fail);
        return;
    }

    braft::Task task;
    // braft swaps the attachment's blocks into its log entry: no copy.
    task.data = &entry;
    task.expected_term = term;
    ProposeTaskAndWait(task, request, response);
}

void LogInstance::SetWriteLogErrorResponse(const LogRequest *request,
                                           LogResponse *response,
                                           LogResponse::ResponseStatus status)
{
    const WriteLogRequest &req = request->write_log_request();
    if (req.retry())
    {
        // should return unknown status when retry write log request is
        // forwarded to a follower node. Client should resend the request to
        // the new leader.
        response->set_response_status(
            LogResponse::ResponseStatus::LogResponse_ResponseStatus_Unknown);
    }
    else
    {
        DLOG(INFO)
            << "Log service: Write log request encounter an error, tx_number:"
            << req.txn_number() << ", error status: " << int(status);
        response->set_response_status(status);
    }
}

void LogInstance::ReplayLog(const LogRequest *request,
                            LogResponse *response,
                            google::protobuf::Closure *done)
{
    brpc::ClosureGuard done_guard(done);

    const int64_t term =
        term_if_is_lg_leader_.load(butil::memory_order_acquire);
    if (term < 0)
    {
        response->set_response_status(
            LogResponse::ResponseStatus::LogResponse_ResponseStatus_Fail);
        LOG(INFO) << "Set response status to LogResponse_ResponseStatus_Fail "
                     "due to term = "
                  << term;
        return;
    }

    // serialize data into log entry.
    butil::IOBuf log;
    butil::IOBufAsZeroCopyOutputStream log_wrapper(&log);
    if (!request->SerializeToZeroCopyStream(&log_wrapper))
    {
        LOG(ERROR)
            << "Failed to serialize the replay log request at the log group #"
            << log_group_id_;
        response->set_response_status(
            LogResponse::ResponseStatus::LogResponse_ResponseStatus_Fail);

        return;
    }

    braft::Task task;
    task.data = &log;
    task.expected_term = term;

    ProposeTaskAndWait(task, request, response);
}

void LogInstance::NotifyCheckpointTs(const LogRequest *request,
                                     LogResponse *response,
                                     google::protobuf::Closure *done)
{
    brpc::ClosureGuard done_guard(done);

    const int64_t term =
        term_if_is_lg_leader_.load(butil::memory_order_acquire);
    if (term < 0)
    {
        response->set_response_status(
            LogResponse::ResponseStatus::LogResponse_ResponseStatus_Fail);
        return;
    }

    // serialize data into log entry.
    butil::IOBuf log;
    butil::IOBufAsZeroCopyOutputStream log_wrapper(&log);
    if (!request->SerializeToZeroCopyStream(&log_wrapper))
    {
        LOG(ERROR) << "Failed to serialize request";
        response->set_response_status(
            LogResponse::ResponseStatus::LogResponse_ResponseStatus_Fail);

        return;
    }

    braft::Task task;
    task.data = &log;
    task.expected_term = term;

    ProposeTaskAndWait(task, request, response);
}

void LogInstance::RemoveCcNodeGroup(const LogRequest *request,
                                    LogResponse *response,
                                    google::protobuf::Closure *done)
{
    brpc::ClosureGuard done_guard(done);

    const int64_t term =
        term_if_is_lg_leader_.load(butil::memory_order_acquire);
    if (term < 0)
    {
        response->set_response_status(
            LogResponse::ResponseStatus::LogResponse_ResponseStatus_Fail);
        return;
    }

    // serialize data into log entry.
    butil::IOBuf log;
    butil::IOBufAsZeroCopyOutputStream log_wrapper(&log);
    if (!request->SerializeToZeroCopyStream(&log_wrapper))
    {
        LOG(ERROR) << "Failed to serialize request";
        response->set_response_status(
            LogResponse::ResponseStatus::LogResponse_ResponseStatus_Fail);

        return;
    }

    braft::Task task;
    task.data = &log;
    task.expected_term = term;

    ProposeTaskAndWait(task, request, response);
}

/**
 * @brief RecoverTx is responsible for recovering orphan locks.
 *
 * Transaction coordinator could crash after acquiring locks but before
 * releasing locks on remote node, which results in orphan locks. Orphan locks
 * should be cleared if the original tx which acquired the locks was aborted.
 * While orphan locks should be uploaded (just like what PostWrite does) with
 * the latest value and then be released if the original tx was committed. Here
 * the upload value can be obtained from log service.
 *
 * Whether the tx (identified by tx_number) is committed or not can be
 * determined by checking the redo logs.
 *
 */
void LogInstance::RecoverTx(const RecoverTxRequest *request,
                            RecoverTxResponse *response,
                            google::protobuf::Closure *done)
{
    brpc::ClosureGuard done_guard(done);

    // RecoverTx can only be served by the latest leader.
    if (!IsLatestLeader())
    {
        response->set_tx_status(::txlog::RecoverTxResponse_TxStatus::
                                    RecoverTxResponse_TxStatus_RecoverError);
        return;
    }

    // participant_cc_ng_id is the node group id where the lock resides.
    uint32_t participant_cc_ng_id = request->cc_node_group_id();

    // The cc node group in which the tx resides has failed. Searches the
    // log state machine to find if there is a log record committed by the
    // specified tx.

    int64_t dest_node_term = log_state_->GetNgLeaderTerm(participant_cc_ng_id);

    if (dest_node_term < 0)
    {
        LOG(ERROR) << "The log state machine at the log group #"
                   << log_group_id_
                   << " does not contain information of the leader of the "
                      "cc node group #"
                   << participant_cc_ng_id;

        response->set_tx_status(
            ::txlog::RecoverTxResponse_TxStatus_RecoverError);
        return;
    }

    if (dest_node_term != request->cc_ng_term())
    {
        // The cc node group of the participant(where lock resides) has failed
        // over to a new leader. There is no need to recover the orphan lock in
        // the old leader because the cc map will be cleared anyway. So, pretend
        // the tx has failed.
        response->set_tx_status(
            ::txlog::RecoverTxResponse_TxStatus_NotCommitted);
        return;
    }

    // Assumption: we always store one log record in log state even if we have
    // several physical log records for heavy load case.
    auto [success, record] =
        log_state_->SearchTxDataLog(request->lock_tx_number(),
                                    participant_cc_ng_id,
                                    request->write_lock_ts());

    if (!success)
    {
        response->set_tx_status(
            ::txlog::RecoverTxResponse_TxStatus_RecoverError);
        return;
    }

    bool has_multi_stage_log =
        log_state_->SearchTxSchemaLog(request->lock_tx_number()).first;

    if (!has_multi_stage_log)
    {
        has_multi_stage_log =
            log_state_->SearchTxSplitRangeOp(request->lock_tx_number()).first;
    }

    if (!has_multi_stage_log)
    {
        has_multi_stage_log =
            log_state_->SearchTxClusterScaleOp(request->lock_tx_number()).first;
    }

    if (!has_multi_stage_log)
    {
        has_multi_stage_log =
            log_state_->SearchTxDataMigrationOp(request->lock_tx_number());
    }

    if (!has_multi_stage_log)
    {
        // A gate tx that logged holds the cluster config write lock until
        // its coordinator's replay installs the gate and releases it.
        // Clearing the lock on a node group that has not installed the gate
        // yet would let that group admit DDL during a pause. The slot names
        // only the latest gate tx, which is enough: a later one could not
        // have logged while this tx's lock was still held anywhere.
        has_multi_stage_log =
            log_state_->SearchTxClusterGate(request->lock_tx_number());
    }

    if (record == nullptr && !has_multi_stage_log)
    {
        // No log record found for the specified tx. The tx is deemed aborted.
        response->set_tx_status(
            ::txlog::RecoverTxResponse_TxStatus_NotCommitted);
        return;
    }

    // Set txn status to committed. The ccnode will not clear the txn's lock.
    // For DML txn, the txn log record will be shipped to ccnode asynchronously
    // and the lock will be cleared when the log record is replayed.
    // For multi-stage txn like DDL and range split, since it has witten log,
    // the txn is guaranteed to succeed and release all the locks.
    response->set_tx_status(::txlog::RecoverTxResponse_TxStatus_Committed);
    if (record != nullptr)
    {
        LogShippingAgent *ship_agent = nullptr;

        std::lock_guard guard(log_replay_workers_mutex_);
        auto replay_it = log_replay_workers_.find(participant_cc_ng_id);
        if (replay_it == log_replay_workers_.end())
        {
            auto new_replay_it = log_replay_workers_.try_emplace(
                participant_cc_ng_id,
                std::make_unique<LogShippingAgent>(
                    log_group_id_,
                    participant_cc_ng_id,
                    dest_node_term,
                    request->source_ip(),
                    request->source_port(),
                    std::unique_ptr<ItemIterator>{},
                    0,
                    0,
                    0,
                    false));

            ship_agent = new_replay_it.first->second.get();
        }
        else
        {
            ship_agent = replay_it->second.get();
        }

        // The tx committed a record. The record will be shipped by the
        // shipping agent.
        // Before add record to ship_agent, recheck that the dest node term
        // matches ship_agent, otherwise stale record would be shipped to a
        // newer cc node. This could happen if cc node group failover happens
        // after above term check.
        if (ship_agent->NodeGroupTerm() != dest_node_term)
        {
            response->set_tx_status(
                ::txlog::RecoverTxResponse_TxStatus_NotCommitted);
            return;
        }
        ship_agent->AddLogRecord(record);
    }
}

void LogInstance::CheckMigrationIsFinished(
    const CheckMigrationIsFinishedRequest *request,
    CheckMigrationIsFinishedResponse *response,
    google::protobuf::Closure *done)
{
    brpc::ClosureGuard done_guard(done);
    bool all_finished =
        log_state_->CheckAllMigrationIsFinished(request->cluster_scale_txn());
    response->set_finished(all_finished);
}

void LogInstance::EnableMetrics(metrics::MetricsRegistry *registry,
                                const metrics::CommonLabels &node_labels)
{
    if (meter_ != nullptr)
    {
        return;
    }
    metrics::CommonLabels labels = node_labels;
    labels["lg_id"] = std::to_string(log_group_id_);
    auto meter = std::make_unique<metrics::Meter>(registry, labels);
    meter->Register(metrics::NAME_CDC_ARRIVAL_COMPLETE_TS,
                    metrics::Type::Gauge);
    meter->Register(metrics::NAME_CDC_SCAN_PARKED_REQUESTS,
                    metrics::Type::Gauge);
    metrics::Meter *published = meter.get();
    meter_ = std::move(meter);
    published_meter_.store(published, std::memory_order_release);
    // The group has been serving since before metrics existed: report where
    // arrival_complete_ts already is, rather than 0 until its next advance.
    ReportArrivalComplete();
    cdc_long_poll_.SetSizeObserver(
        [published](size_t parked)
        {
            published->Collect(metrics::NAME_CDC_SCAN_PARKED_REQUESTS,
                               static_cast<double>(parked));
        });
}

void LogInstance::ReportArrivalComplete()
{
    std::lock_guard<std::mutex> lk(arrival_metric_mutex_);
    if (metrics::Meter *meter =
            published_meter_.load(std::memory_order_acquire))
    {
        meter->Collect(metrics::NAME_CDC_ARRIVAL_COMPLETE_TS,
                       static_cast<double>(arrival_complete_ts_.load(
                           std::memory_order_acquire)));
    }
}

void LogInstance::CdcScan(brpc::Controller *cntl,
                          const CdcScanRequest *request,
                          CdcScanResponse *response,
                          google::protobuf::Closure *done)
{
    brpc::ClosureGuard done_guard(done);
    if (!ServeCdcScan(cntl, request, response) || request->wait_ms() == 0 ||
        cdc_long_poll_.Size() >= FLAGS_cdc_scan_max_parked)
    {
        return;
    }

    // Nothing is emittable, and the caller may wait: hold the scan until
    // something may have become emittable (cdc_long_poll.h). The completion
    // runs once, on a bthread, and ends the call.
    const uint64_t bound = response->arrival_complete_ts();
    std::shared_ptr<CdcLongPoll::Request> parked = cdc_long_poll_.Prepare(
        [this, cntl, request, response, done](CdcLongPoll::Wake why)
        {
            brpc::ClosureGuard done_guard(done);
            switch (why)
            {
            case CdcLongPoll::Wake::kAdvance:
            case CdcLongPoll::Wake::kDeadline:
                response->Clear();
                ServeCdcScan(cntl, request, response);
                break;
            case CdcLongPoll::Wake::kStop:
                response->Clear();
                response->set_status(CdcScanResponse::NotLeader);
                response->set_redirect(LeaderAddress());
                break;
            case CdcLongPoll::Wake::kCancel:
                // No one reads the answer; the empty page will do.
                break;
            }
        });
    done_guard.release();
    // Before the park: once parked, the scan may complete and end the call at
    // any moment, and the call must not be used after that.
    cntl->NotifyOnCancel(brpc::NewCallback(&CdcLongPoll::Cancel, parked));
    // Capped: the cancellation fires only when the connection breaks, not
    // when the client gives up on the call, so an abandoned scan would hold
    // its slot until the checkpoint next advances, however long it stalls.
    cdc_long_poll_.Park(
        parked, std::min(request->wait_ms(), FLAGS_cdc_scan_max_park_ms));

    // A checkpoint applied, or a step-down, since the page was built found
    // nothing parked to complete. Both update their state before they
    // complete the parked scans, and the park took the same mutex after
    // them, so these reads see their updates.
    if (term_if_is_lg_leader_.load(butil::memory_order_acquire) < 0)
    {
        cdc_long_poll_.Complete(parked, CdcLongPoll::Wake::kStop);
    }
    else if (log_state_->MinCkptTs() > bound)
    {
        cdc_long_poll_.Complete(parked, CdcLongPoll::Wake::kAdvance);
    }
}

bool LogInstance::ServeCdcScan(brpc::Controller *cntl,
                               const CdcScanRequest *request,
                               CdcScanResponse *response)
{
    // A read needs no raft round: a replica that still believes it leads
    // but has been deposed serves only what it applied, and its own
    // min_ckpt_ts_ bounds that view, so the page stays exact, merely older.
    if (term_if_is_lg_leader_.load(butil::memory_order_acquire) < 0)
    {
        response->set_status(CdcScanResponse::NotLeader);
        response->set_redirect(LeaderAddress());
        return false;
    }

    std::string error;
    switch (log_state_->CdcScan(*request, response, &error))
    {
    case CdcScanStatus::Ok:
        response->set_status(CdcScanResponse::Success);
        return response->data_size() == 0 && response->ddl_size() == 0 &&
               !response->has_more();
    case CdcScanStatus::NotReady:
        LOG(INFO) << "CdcScan on log group " << log_group_id_
                  << " is not ready: " << error;
        response->Clear();
        response->set_status(CdcScanResponse::NotLeader);
        response->set_redirect(ip_ + ":" + std::to_string(port_));
        break;
    case CdcScanStatus::NotLeader:
        // Leadership moved while the log state served the scan.
        response->Clear();
        response->set_status(CdcScanResponse::NotLeader);
        response->set_redirect(LeaderAddress());
        break;
    case CdcScanStatus::Unsupported:
        cntl->SetFailed(brpc::ENOMETHOD, "%s", error.c_str());
        break;
    case CdcScanStatus::InvalidArgument:
        cntl->SetFailed(brpc::EREQUEST, "%s", error.c_str());
        break;
    case CdcScanStatus::StorageError:
        LOG(ERROR) << "CdcScan on log group " << log_group_id_
                   << " failed reading the log state: " << error;
        cntl->SetFailed(brpc::EINTERNAL, "%s", error.c_str());
        break;
    }
    return false;
}

std::string LogInstance::LeaderAddress() const
{
    const braft::PeerId leader = node_->leader_id();
    if (leader.is_empty())
    {
        return {};
    }
    if (leader.type_ == braft::PeerId::Type::HostName)
    {
        return leader.hostname_addr.hostname + ":" +
               std::to_string(leader.hostname_addr.port);
    }
    return butil::endpoint2str(leader.addr).c_str();
}

void LogInstance::CheckClusterScaleStatus(const LogRequest *request,
                                          LogResponse *response,
                                          google::protobuf::Closure *done)
{
    brpc::ClosureGuard done_guard(done);

    const int64_t term =
        term_if_is_lg_leader_.load(butil::memory_order_acquire);
    if (term < 0)
    {
        response->set_response_status(
            LogResponse_ResponseStatus::LogResponse_ResponseStatus_Fail);
        return;
    }

    // serialize data into log entry.
    butil::IOBuf log;
    butil::IOBufAsZeroCopyOutputStream log_wrapper(&log);
    if (!request->SerializeToZeroCopyStream(&log_wrapper))
    {
        LOG(ERROR) << "Failed to serialize the LogRequest "
                      "request at the log group #"
                   << log_group_id_;

        response->set_response_status(
            LogResponse_ResponseStatus::LogResponse_ResponseStatus_Fail);
        return;
    }

    braft::Task task;
    task.data = &log;
    task.expected_term = term;

    ProposeTaskAndWait(task, request, response);
}

bool LogInstance::BatchAddLogItems(
    std::array<LogStateAddLogItemTask, kLogStateAddLogItemTaskBatchSize>
        &write_log_tasks,
    size_t num) const
{
    for (size_t i = 0; i < num; ++i)
    {
        LogStateAddLogItemTask task = write_log_tasks[i];
        const WriteLogRequest *req = task.write_log_request;
        uint64_t txn_number = req->txn_number();
        uint64_t timestamp = req->commit_timestamp();
        const auto &node_txn_logs =
            req->log_content().data_log().node_txn_logs();
        for (auto it = node_txn_logs.begin(); it != node_txn_logs.end(); ++it)
        {
            log_state_->AddLogItemBatch(
                it->first, txn_number, timestamp, it->second);
        }
    }
    log_state_->FlushLogItemBatch();
    // Acknowledge only after the flush. CdcScan relies on it: a transaction
    // keeps its write locks until its log write is acknowledged, so no
    // checkpoint can cover a record before the record is readable here, and
    // min_ckpt_ts_ never runs ahead of the stored data log.
    for (size_t i = 0; i < num; ++i)
    {
        LogStateAddLogItemTask task = write_log_tasks[i];
        if (task.done != nullptr)
        {
            task.done->Run();
        }
    }
    return true;
}

void LogInstance::ApplyWriteLogBundle(
    braft::Iterator &iter,
    std::array<LogStateAddLogItemTask, kLogStateAddLogItemTaskBatchSize>
        &write_log_batch,
    size_t &batch_idx,
    std::vector<LogRequest> &requests)
{
    // Only the leader that proposed the bundle has a closure (a RaftLogClosure,
    // from ProposeTaskAndWait); its proposer waits for the per-record
    // outcomes. Followers keep no outcomes.
    braft::Closure *done = iter.done();
    LogResponse *response =
        done != nullptr ? static_cast<RaftLogClosure *>(done)->response()
                        : nullptr;
    WriteLogBundleResponse *outcomes =
        response != nullptr ? response->mutable_write_log_bundle_response()
                            : nullptr;

    // Shares the entry's blocks. WriteLogBundle checked the framing before
    // proposing the entry.
    butil::IOBuf rest = iter.data();
    uint32_t record_count = 0;
    CutWriteLogBundleHead(&rest, &record_count);
    for (uint32_t i = 0; i < record_count; ++i)
    {
        if (batch_idx == write_log_batch.size())
        {
            BatchAddLogItems(write_log_batch, batch_idx);
            batch_idx = 0;
            requests.clear();
        }

        if (requests.capacity() == 0)
        {
            requests.reserve(kParsedLogRequestReserve);
        }
        // Parsed in place; removed again below unless it is batched.
        LogRequest &record = requests.emplace_back();
        LogResponse record_response;
        ExecuteResult result = ExecuteResult::Finished;
        butil::IOBuf record_bytes;
        bool parsed = false;
        // Each record is cut out by its length first, so a record that does
        // not parse cannot shift the records after it.
        if (CutDelimitedRecord(&rest, &record_bytes))
        {
            butil::IOBufAsZeroCopyInputStream stream(record_bytes);
            parsed = record.ParseFromZeroCopyStream(&stream) &&
                     record.has_write_log_request() &&
                     record.write_log_request().log_content().has_data_log();
        }
        if (parsed)
        {
            result = execute(&record,
                             response != nullptr ? &record_response : nullptr);
        }
        else
        {
            // Every replica reaches the same decision for the same bytes.
            LOG(ERROR) << "Skipping unreadable record " << i << " of "
                       << record_count << " in a WriteLogBundle of log group "
                       << log_group_id_;
            record_response.set_response_status(
                LogResponse_ResponseStatus_Fail);
        }

        if (result == ExecuteResult::NeedBatch)
        {
            write_log_batch[batch_idx++] = {&record.write_log_request(),
                                            nullptr};
        }
        else
        {
            requests.pop_back();
        }
        if (outcomes != nullptr)
        {
            outcomes->add_record_status(record_response.response_status());
        }
    }

    // Acknowledge only after the records are flushed, as BatchAddLogItems
    // does for single data logs. This also flushes the data logs of earlier
    // entries still in the batch, ahead of the bundle's: raft order.
    BatchAddLogItems(write_log_batch, batch_idx);
    batch_idx = 0;
    requests.clear();
    if (response != nullptr)
    {
        response->set_response_status(LogResponse_ResponseStatus_Success);
    }
    if (done != nullptr)
    {
        done->Run();
    }
}

void LogInstance::on_apply(braft::Iterator &iter_log)
{
    // Data logs waiting for BatchAddLogItems. braft runs on_apply in a
    // bthread with a normal stack (BTHREAD_ATTR_NORMAL, 1 MB by default); the
    // array takes 4 KB.
    std::array<LogStateAddLogItemTask, kLogStateAddLogItemTaskBatchSize>
        write_log_batch;
    size_t batch_idx = 0;
    // Hold the LogRequest parsed from iter_log.data().
    LogRequest request;
    // The batched requests this replica parsed (a follower's data logs, every
    // bundle record), which write_log_batch points into. Shared with
    // ApplyWriteLogBundle, so consecutive entries reuse its allocation;
    // reserved on first use (kParsedLogRequestReserve).
    std::vector<LogRequest> requests;

    for (; iter_log.valid(); iter_log.next())
    {
        char first_byte = 1;
        if (iter_log.data().copy_to(&first_byte, 1) == 1 &&
            first_byte == kWriteLogBundleEntryMarker)
        {
            ApplyWriteLogBundle(iter_log, write_log_batch, batch_idx, requests);
            continue;
        }

        // Synchronous closure guard is sufficient when closure `run`
        // functor is not heavy. braft::AsyncClosureGuard could be used
        // in future in case for complicated closure.
        brpc::ClosureGuard done_guard(iter_log.done());
        LogResponse *response = nullptr;
        const LogRequest *req_ptr = nullptr;
        // If iter_log.done() is EITHER null OR equal to task.done
        // - If iter_log.done() is not null, this task is applied by this
        //   node(this node is leaders). We can skip the deserialization and
        //   get the closure from iter_log.done();
        // - If iter_log.done() is null, this task is synced from the leader.
        //   We have to parse the log.
        if (iter_log.done())
        {
            // Every task is proposed by ProposeTaskAndWait, whose done is a
            // RaftLogClosure.
            RaftLogClosure *closure =
                static_cast<RaftLogClosure *>(iter_log.done());
            response = closure->response();
            req_ptr = closure->request();
        }
        else
        {
            butil::IOBufAsZeroCopyInputStream wrapper(iter_log.data());
            CHECK(request.ParseFromZeroCopyStream(&wrapper));
            req_ptr = &request;
        }

        if (BAIDU_UNLIKELY(req_ptr->request_case() ==
                               LogRequest::RequestCase::kReplayLogRequest ||
                           batch_idx == write_log_batch.size()))
        {
            BatchAddLogItems(write_log_batch, batch_idx);
            batch_idx = 0;
            requests.clear();
        }

        ExecuteResult res = execute(req_ptr, response);
        if (res == ExecuteResult::NeedBatch)
        {
            if (req_ptr == &request)
            {
                // Store the request object, since the WriteLogRequest is
                // batched and will be accessed later.
                if (requests.capacity() == 0)
                {
                    requests.reserve(kParsedLogRequestReserve);
                }
                requests.emplace_back(std::move(request));
                req_ptr = &requests.back();
            }
            write_log_batch[batch_idx++] = {&req_ptr->write_log_request(),
                                            iter_log.done()};
            // done->Run() will be called in BatchAddLogItems.
            done_guard.release();
        }
    }
    BatchAddLogItems(write_log_batch, batch_idx);
}

void LogInstance::TransferLeader(const TransferRequest *request,
                                 TransferResponse *response,
                                 google::protobuf::Closure *done)
{
    brpc::ClosureGuard done_guard(done);
    // Unless the transfer starts.
    response->set_error(true);

    Peer peer;
    if (request->has_cc_node_group_id())
    {
        const uint32_t cc_ng_id = request->cc_node_group_id();
        const std::optional<Peer> of_cc_ng = PeerOfCcNgLeader(cc_ng_id);
        if (!of_cc_ng.has_value())
        {
            return;
        }
        peer = *of_cc_ng;
        std::lock_guard guard(log_replay_workers_mutex_);
        const auto agent = log_replay_workers_.find(cc_ng_id);
        if (agent != log_replay_workers_.end() && agent->second->IsReplaying())
        {
            LOG(INFO) << "Log group " << log_group_id_ << " keeps its leader "
                      << "until the leader of cc node group " << cc_ng_id
                      << " has all log records to recover from";
            return;
        }
    }
    else
    {
        const uint32_t leader_idx = request->leader_idx();
        std::lock_guard<bthread::Mutex> lock(config_mutex_);
        if (leader_idx >= peer_vct_.size())
        {
            return;
        }

        // peer_vct_ store the addresses for each log group. leader_idx
        // specifies the target leader's index in the log group.
        peer = peer_vct_.at(leader_idx);
    }
    braft::PeerId first_peer;
    if (0 != butil::str2ip(peer.ip.c_str(), &first_peer.addr.ip))
    {
        // for case `peer.ip` is hostname format
        first_peer.type_ = braft::PeerId::Type::HostName;
        first_peer.hostname_addr.hostname = peer.ip;
        first_peer.hostname_addr.port = peer.port;
    }
    else
    {
        butil::str2endpoint(
            peer.ip.c_str(), static_cast<int>(peer.port), &first_peer.addr);
    }

    int err = node_->transfer_leadership_to(first_peer);
    response->set_error(err != 0);
}

#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
void LogInstance::OnInMemStateFull(
    size_t log_count,
    size_t log_size,
    std::function<void(bool, uint64_t)> done) const
{
    SaveSnapshotDone *snapshot_done =
        new SaveSnapshotDone(log_count, std::move(done));
    // The snapshot is done asynchronously in node_, so we need to call it in
    // another thread
    node_->snapshot(snapshot_done);
}
#endif

LogInstance::ExecuteResult LogInstance::execute(const LogRequest *request,
                                                LogResponse *response)
{
    bool need_batch = false;
    switch (request->request_case())
    {
    case LogRequest::RequestCase::kWriteLogRequest:
    {
        if (IsLatestLeader())
        {
            ACTION_FAULT_INJECTOR("before_raft_execute_write_log");
        }

        const WriteLogRequest &req = request->write_log_request();

        const ::google::protobuf::Map<::google::protobuf::uint32,
                                      ::google::protobuf::int64> &node_terms =
            req.node_terms();

        // Match tx_term with the latest term in log service, reject the
        // WriteLogRequest from stale ccng leader as the locks it holds
        // might have been recovered.
        uint32_t ng_id = txservice::TxNumberNodeGroup(req.txn_number());
        int64_t state_term = log_state_->GetNgLeaderTerm(ng_id);

        if (state_term != req.tx_term())
        {
            if (response != nullptr)
            {
                LOG(ERROR) << "Tx term not match, tx's ng id: " << ng_id
                           << ", tx_term: " << req.tx_term()
                           << ", ng latest term: " << state_term
                           << ", tx number: " << req.txn_number();
                response->set_response_status(
                    LogResponse::ResponseStatus::
                        LogResponse_ResponseStatus_Fail);
            }
            return ExecuteResult::Finished;
        }

        // Matches the terms of the locks obtained by the tx against the cc node
        // group terms in the log group. If there is a mismatch, it means that
        // the corresponding cc node group has failed over and the lock obtained
        // by the tx has been invalidated.
        // This is crucial for one-phase commit protocol. Considering the
        // following case: A transaction try to update a record A on node group
        // I. It will firstly acquire the write lock of A and record the term of
        // node group I. If node group I's leader changed (e.g. original leader
        // failover), then the write lock on A is lost in the new leader and the
        // record A can be updated by other transactions. Go back to the old
        // transaction, suppose it try to commit now, since the record A is
        // already updated by other transactions, we must reject this commit
        // command. Check whether node group term changed is the safe guard for
        // the above case.
        bool terms_match = true;
        for (auto iter = node_terms.begin(); iter != node_terms.end(); ++iter)
        {
            const ::google::protobuf::uint32 &cc_ng_id = iter->first;
            const ::google::protobuf::int64 &cc_ng_term = iter->second;
            state_term = log_state_->GetNgLeaderTerm(cc_ng_id);
            // In some case, before write log, there is no need to acquire lock
            // bacause no concurrent transactions to access the same key, so
            // there is no need to check the term(Identified by
            // SKIP_CHECK_TERM). For example, initialize the sequence record
            // during create table.
            if (state_term != cc_ng_term && cc_ng_term != SKIP_CHECK_TERM)
            {
                terms_match = false;
                LOG(ERROR) << "Txn lock term does not match, lock node group: "
                           << cc_ng_id << ", lock term=" << cc_ng_term
                           << ", state term=" << state_term;
                break;
            }
        }

        if (!terms_match)
        {
            // terms not match, write log failed
            if (response != nullptr)
            {
                // For retried write log request, we need to check whether the
                // previous write log succeeds or not, since we only do write
                // log retry when return status is unknown. Note that write log
                // is not idempotent. A successful write log request may become
                // failed in the next same request which is caused by ccnode
                // term changed. To handle this case, if a retried write log
                // request failed, log state needs to be searched to decide the
                // actual result of previous "result unknown"(from the txn
                // coordinator perspective) write log of this txn, which might
                // be success.
                bool is_retry_request = req.retry();
                if (is_retry_request)
                {
                    const ::google::protobuf::uint64 &tx_number =
                        req.txn_number();

                    bool committed = false;
                    const LogContentMessage &log_content = req.log_content();
                    switch (log_content.content_case())
                    {
                    case LogContentMessage::ContentCase::kDataLog:
                    {
                        // write log request at least contains one kv pair.
                        assert(node_terms.size() > 0);
                        const ::google::protobuf::uint32 &cc_ng_id =
                            node_terms.begin()->first;

                        // SearchTxDataLog return record not empty indicates
                        // last write log succeeds.
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
                        // With rocksdb cloud, only check leader if previous
                        // write is succeed.
                        const int64_t term = term_if_is_lg_leader_.load(
                            butil::memory_order_acquire);
                        if (term >= 0)
                        {
                            auto [success, record] =
                                log_state_->SearchTxDataLog(tx_number,
                                                            cc_ng_id);
                            if (success)
                            {
                                committed = record != nullptr;
                            }
                        }
#else
                        auto [success, record] =
                            log_state_->SearchTxDataLog(tx_number, cc_ng_id);
                        if (success)
                        {
                            committed = record != nullptr;
                        }
#endif
                        break;
                    }
                    case LogContentMessage::ContentCase::kSchemaLog:
                    {
                        // only prepare log will check term and reach here
                        std::pair<bool, SchemaOpMessage_Stage> result =
                            log_state_->SearchTxSchemaLog(tx_number);
                        bool found = result.first;
                        SchemaOpMessage_Stage flushed_stage = result.second;
                        SchemaOpMessage_Stage stage =
                            log_content.schema_log().stage();
                        committed = (found && flushed_stage >= stage);
                        break;
                    }
                    case LogContentMessage::ContentCase::kSplitRangeLog:
                    {
                        // only prepare log will check term and reach here
                        std::pair<bool, SplitRangeOpMessage_Stage> result =
                            log_state_->SearchTxSplitRangeOp(tx_number);
                        bool found = result.first;
                        SplitRangeOpMessage_Stage flushed_stage = result.second;
                        SplitRangeOpMessage_Stage stage =
                            log_content.split_range_log().stage();
                        committed = (found && flushed_stage >= stage);
                        break;
                    }
                    case LogContentMessage::ContentCase::kClusterGateLog:
                    {
                        // A gate entry is applied once: the slot holds its
                        // transaction's value until a newer entry replaces it.
                        committed = log_state_->SearchTxClusterGate(tx_number);
                        break;
                    }
                    default:
                        break;
                    }

                    if (committed)
                    {
                        // although this retried write log failed, the txn's
                        // previous write log have succeeded
                        response->set_response_status(
                            LogResponse::ResponseStatus::
                                LogResponse_ResponseStatus_Success);
                        return ExecuteResult::Finished;
                    }
                }

                response->set_response_status(
                    LogResponse::ResponseStatus::
                        LogResponse_ResponseStatus_Fail);
            }

            return ExecuteResult::Finished;
        }

        const ::google::protobuf::uint64 &timestamp = req.commit_timestamp();
        bool duplicate_migration_tx = false;
        bool duplicate_cluster_scale_tx = false;
        uint64_t newest_cluster_scale_txn = (uint64_t) UINT32_MAX << 32L;

        const LogContentMessage &log_content = req.log_content();
        {
            switch (log_content.content_case())
            {
            case LogContentMessage::ContentCase::kDataLog:
            {
                need_batch = true;

                const DataLogMessage &data_log = log_content.data_log();
                if (!data_log.schema_logs().empty())
                {
                    log_state_->UpsertSchemaOpWithinDML(
                        req.txn_number(), timestamp, data_log.schema_logs());
                }
                break;
            }
            case LogContentMessage::ContentCase::kSchemaLog:
            {
                const SchemaOpMessage &schema_log = log_content.schema_log();
                log_state_->UpsertSchemaOp(
                    req.txn_number(), timestamp, schema_log);
                break;
            }
            case LogContentMessage::ContentCase::kSplitRangeLog:
            {
                const SplitRangeOpMessage &split_range_op_message =
                    log_content.split_range_log();
                log_state_->UpdateSplitRangeOp(
                    req.txn_number(), timestamp, split_range_op_message);
                break;
            }
            case LogContentMessage::ContentCase::kClusterScaleLog:
            {
                const ClusterScaleOpMessage &cluster_scale_op_message =
                    log_content.cluster_scale_log();
                bool success = false;
                std::tie(success, newest_cluster_scale_txn) =
                    log_state_->UpdateClusterScaleOp(
                        req.txn_number(), timestamp, cluster_scale_op_message);
                duplicate_cluster_scale_tx = (success == false);
                break;
            }
            case LogContentMessage::ContentCase::kMigrationLog:
            {
                const DataMigrateTxLogMessage &migration_tx_log_message =
                    log_content.migration_log();
                duplicate_migration_tx =
                    !log_state_->UpdateNodeGroupBucketMigrateLog(
                        req.txn_number(), timestamp, migration_tx_log_message);
                break;
            }
            case LogContentMessage::ContentCase::kClusterGateLog:
            {
                // Updates the gate slot, like UpdateCkptTs updates state; the
                // entry itself is not retained.
                log_state_->UpdateClusterGate(req.txn_number(),
                                              timestamp,
                                              log_content.cluster_gate_log());
                break;
            }
            default:
                break;
            }
        }

        // update latest txn number committed from this cc node group.
        // the lower 32 bits of req.txn_number() is the txn's local
        // identifier in the core it was generated from
        log_state_->UpdateLatestCommittedTxnNumber(
            ng_id, req.txn_number() & 0xFFFFFFFF);
        log_state_->UpdateLatestCommitTs(ng_id, timestamp);

        if (response != nullptr)
        {
            if (newest_cluster_scale_txn != ((uint64_t) UINT32_MAX << 32L))
            {
                response->clear_write_log_response();
                response->mutable_write_log_response()
                    ->set_newest_cluster_scale_txn(newest_cluster_scale_txn);
            }

            if (duplicate_migration_tx)
            {
                response->set_response_status(
                    LogResponse::ResponseStatus::
                        LogResponse_ResponseStatus_DuplicateMigrationTx);
            }
            else if (duplicate_cluster_scale_tx)
            {
                response->set_response_status(
                    LogResponse::ResponseStatus::
                        LogResponse_ResponseStatus_DuplicateClusterScaleTx);
            }
            else
            {
                if (log_content.content_case() ==
                        LogContentMessage::ContentCase::kSchemaLog ||
                    log_content.content_case() ==
                        LogContentMessage::ContentCase::kSplitRangeLog ||
                    log_content.content_case() ==
                        LogContentMessage::ContentCase::kClusterScaleLog ||
                    log_content.content_case() ==
                        LogContentMessage::ContentCase::kMigrationLog ||
                    log_content.content_case() ==
                        LogContentMessage::ContentCase::kClusterGateLog)
                {
                    // Pass all node group latest leader info to the multi-stage
                    // txn coordinator. So that the coordinator can send
                    // requests to the latest leader if participant node group
                    // failover happens.
                    auto *write_log_resp =
                        response->mutable_write_log_response();
                    auto *leader_infos =
                        write_log_resp->mutable_node_group_leader_info();
                    const std::unordered_map<uint32_t, LogState::CcNgInfo>
                        &all_ng_leader_infos = log_state_->GetCcNgInfo();
                    for (const auto &[ng_id, leader_info] : all_ng_leader_infos)
                    {
                        // Fill LeaderInfo: set term, ip and port.
                        auto &out = (*leader_infos)[ng_id];
                        out.set_term(leader_info.term_);
                        out.set_ip(leader_info.leader_ip_);
                        out.set_port(leader_info.leader_port_);
                    }
                }

                response->set_response_status(
                    LogResponse::ResponseStatus::
                        LogResponse_ResponseStatus_Success);
            }
        }
        break;
    }
    case LogRequest::RequestCase::kReplayLogRequest:
    {
        LOG(INFO) << "Received ReplayLogRequest.";
        const ReplayLogRequest &req = request->replay_log_request();
        uint32_t cc_ng_id = req.cc_node_group_id();
        int64_t cc_ng_term = req.term();
        const std::string &cc_node_ip = req.source_ip();
        uint16_t cc_node_port = req.source_port();

        if (term_if_is_lg_leader_.load(butil::memory_order_acquire) >= 0)
        {
            // Only the leader of a log group shipps tx logs to the
            // recovering leader of the cc node.

            bool term_match = log_state_->UpdateNgTerm(
                cc_ng_id, cc_ng_term, cc_node_ip, cc_node_port);

            LOG(INFO) << "ReplayLogRequest cc_ng_id: " << cc_ng_id
                      << " term: " << cc_ng_term << " ip: " << cc_node_ip
                      << " port: " << cc_node_port << " term match? "
                      << (term_match ? "yes" : "no");
            if (term_match && response != nullptr)
            {
                ReplayLogResponse *answer =
                    response->mutable_replay_log_response();
                answer->set_term_registered(true);
                answer->set_last_ckpt_ts(
                    log_state_->LastCkptTimestamp(cc_ng_id));
                answer->set_last_multi_stage_op_ts(
                    log_state_->LastMultiStageOpTs());
            }
            if (term_match && !req.no_replay())
            {
                LOG(INFO) << "shipping log records to: " << cc_node_ip << " "
                          << cc_node_port;
                uint64_t last_ckpt_ts = log_state_->LastCkptTimestamp(cc_ng_id);
                uint64_t latest_commit_ts =
                    log_state_->LatestCommitTsOfAllNodeGroups();
                // get log list since last_ckpt_ts+1
                // 0 indicates no checkpoint happened
                uint64_t start_ts = last_ckpt_ts == 0 ? 0 : last_ckpt_ts + 1;
                if (req.start_ts() != 0)
                {
                    start_ts = std::min(start_ts, req.start_ts());
                }
                LOG(INFO) << "start replaying from ts " << start_ts
                          << ". on log group id: " << log_group_id_;

                auto res = log_state_->GetLogReplayList(cc_ng_id, start_ts);
                auto &[ok, iterator] = res;

                if (!ok)
                {
                    if (response)
                    {
                        response->set_response_status(
                            LogResponse::ResponseStatus::
                                LogResponse_ResponseStatus_Fail);
                    }
                    return ExecuteResult::Finished;
                }

                std::lock_guard guard(log_replay_workers_mutex_);

                uint32_t latest_txn_no =
                    log_state_->LatestCommittedTxnNumber(cc_ng_id);

                auto it = log_replay_workers_.find(cc_ng_id);
                if (it != log_replay_workers_.end())
                {
                    std::unique_ptr<LogShippingAgent> &curr_ship_agent =
                        it->second;
                    // The old agent stops at its next message and closes its
                    // stream, so the two overlap only briefly.
                    const auto terminate_start =
                        std::chrono::steady_clock::now();
                    curr_ship_agent->Terminate();
                    while (!curr_ship_agent->IsTerminated())
                    {
                        bthread_usleep(1000);
                    }
                    LOG(INFO)
                        << "Replaced the log shipping agent of cc node group "
                        << cc_ng_id << " term "
                        << curr_ship_agent->NodeGroupTerm() << " with one for "
                        << "term " << cc_ng_term
                        << "; the old agent stopped in "
                        << std::chrono::duration_cast<
                               std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() -
                               terminate_start)
                               .count()
                        << " ms";
                }

                // The new log shipping agent spawns a background
                // thread that ships log records to the recovering
                // leader of the cc node group. When there is
                // already a shipping agent for the specified node
                // group, either active or inactive, replaces the
                // old shipping agent with a new one. The old agent
                // may still be active, when the old leader has not
                // finished failover before transferring the
                // leadership to a new cc node. The replacement will
                // interrupt and de-allocate the old shipping agent.
                log_replay_workers_.insert_or_assign(
                    cc_ng_id,
                    std::make_unique<LogShippingAgent>(log_group_id_,
                                                       cc_ng_id,
                                                       cc_ng_term,
                                                       cc_node_ip,
                                                       cc_node_port,
                                                       std::move(iterator),
                                                       latest_txn_no,
                                                       latest_commit_ts,
                                                       last_ckpt_ts,
                                                       true));
            }
        }
        else
        {
            // In a non-leader node of the log group, updating the
            // cc node group's term is thread-safe, because
            // concurrent reads of the log state machine for
            // recovering tx's locks are never directed to the log
            // group's followers.
            LOG(INFO) << "The node is not leader, term_if_is_lg_leader_ < 0";
            log_state_->UpdateNgTerm(
                cc_ng_id, cc_ng_term, cc_node_ip, cc_node_port);
        }

        if (response)
        {
            response->set_response_status(
                LogResponse::ResponseStatus::
                    LogResponse_ResponseStatus_Success);
            LOG(INFO)
                << "Set response status to LogResponse_ResponseStatus_Success";
        }

        break;
    }
    case LogRequest::RequestCase::kUpdateCkptTsRequest:
    {
        const auto &req = request->update_ckpt_ts_request();
        const ::google::protobuf::uint32 &node_group = req.cc_node_group_id();
        const ::google::protobuf::int64 &term = req.cc_ng_term();
        const ::google::protobuf::uint64 &timestamp = req.ckpt_timestamp();
        // only update checkpoint ts if request term matches latest term
        const bool term_match = term == log_state_->GetNgLeaderTerm(node_group);
        if (term_match)
        {
            // TODO: keep txn logs for a period of time (weeks or months) for
            //  future point in time recovery, truncate log routinely instead
            //  of deleting them every time cc node do checkpoints

            // log_state_->DeleteLogItems(node_id, timestamp);

            const uint64_t arrival_complete_ts = log_state_->MinCkptTs();
            log_state_->UpdateCkptTs(node_group, timestamp);
            // Only this advance can make a record emittable, so it completes
            // the parked long polls, which then scan again.
            const uint64_t advanced_to = log_state_->MinCkptTs();
            if (advanced_to > arrival_complete_ts)
            {
                cdc_long_poll_.CompleteAll(CdcLongPoll::Wake::kAdvance);
                arrival_complete_ts_.store(advanced_to,
                                           std::memory_order_release);
                ReportArrivalComplete();
            }
        }
        if (response)
        {
            // The node group relies on a recorded timestamp: tell it when this
            // one was not.
            response->set_response_status(
                term_match ? LogResponse::ResponseStatus::
                                 LogResponse_ResponseStatus_Success
                           : LogResponse::ResponseStatus::
                                 LogResponse_ResponseStatus_Fail);
        }
        break;
    }
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
    case LogRequest::RequestCase::kPostSnapshotRequest:
    {
        const PostSnapshotRequest &req = request->post_snapshot_request();
        const ::google::protobuf::uint64 &last_applied_tx_number =
            req.last_applied_tx_num();
        // Only a cloud log state proposes these entries.
        if (cloud_log_state_ != nullptr)
        {
            cloud_log_state_->PurgeLogItemsFromMemState(last_applied_tx_number);
        }

        if (response)
        {
            response->set_response_status(
                LogResponse::ResponseStatus::
                    LogResponse_ResponseStatus_Success);
        }
        break;
    }
#endif
    case LogRequest::RequestCase::kCheckScaleStatusRequest:
    {
        const CheckClusterScaleStatusRequest &check_cluster_scale_status_req =
            request->check_scale_status_request();
        CheckClusterScaleStatusResponse::Status status =
            log_state_->CheckClusterScaleStatus(
                check_cluster_scale_status_req.id());

        if (response)
        {
            response->set_response_status(
                LogResponse::ResponseStatus::
                    LogResponse_ResponseStatus_Success);
            CheckClusterScaleStatusResponse *check_scale_status_response =
                response->mutable_check_scale_status_response();
            check_scale_status_response->set_status(status);
        }

        break;
    }
    case LogRequest::RequestCase::kRemoveCcNodeGroupRequest:
    {
        const auto &req = request->remove_cc_node_group_request();
        const ::google::protobuf::uint32 &node_group = req.cc_node_group_id();
        const ::google::protobuf::int64 &term = req.cc_ng_term();
        // only update checkpoint ts if request term matches latest term
        if (term == log_state_->GetNgLeaderTerm(node_group))
        {
            // remove cc node group from cc_ng_info_;
            log_state_->RemoveCcNodeGroup(node_group, term);
        }
        if (response)
        {
            response->set_response_status(
                LogResponse::ResponseStatus::
                    LogResponse_ResponseStatus_Success);
        }
        break;
    }
    default:
    {
        LOG(ERROR) << "ERR: request type unknown: " << request->request_case()
                   << " request: " << request->DebugString();
        throw std::runtime_error("Unknown request");
        break;
    }
    }
    return need_batch ? ExecuteResult::NeedBatch : ExecuteResult::Finished;
}

int LogInstance::SetDefaultOptions(braft::NodeOptions *node_options)
{
    if (node_options->initial_conf.parse_from(raft_conf_) != 0)
    {
        LOG(ERROR) << "Failed to parse configuration `" << raft_conf_;
        return -1;
    }

    node_options->fsm = this;
    node_options->log_uri = storage_path_ + "/log";
    node_options->raft_meta_uri = storage_path_ + "/raft_meta";
    node_options->snapshot_uri = storage_path_ + "/snapshot";

    return 0;
}

namespace
{
/**
 * @brief Deadline of one UpdateLogGroupLeader notice. The tx node only
 * updates an in-memory leader cache, so a live node answers in about one
 * network round trip.
 */
constexpr int32_t kLeaderNoticeTimeoutMs = 100;

/**
 * @brief One asynchronous UpdateLogGroupLeader notice: owns the call's
 * controller and response, logs the outcome and frees itself when the reply
 * or the timeout arrives.
 *
 * Holds copies of the ids it logs, not the LogInstance, which may be gone by
 * then.
 */
class LeaderNoticeCall : public google::protobuf::Closure
{
public:
    /**
     * @param log_group_id the log group whose new leader is announced
     * @param ng_id the cc node group the notice goes to
     */
    LeaderNoticeCall(uint32_t log_group_id, uint32_t ng_id)
        : log_group_id_(log_group_id), ng_id_(ng_id)
    {
    }

    /** @brief Logs a failed notice and deletes this call. */
    void Run() override
    {
        std::unique_ptr<LeaderNoticeCall> self_guard(this);
        if (cntl_.Failed())
        {
            LOG(ERROR) << "Failed the UpdateLogGroupLeader RPC of log group: "
                       << log_group_id_ << " to cc node group: " << ng_id_
                       << ". Error code: " << cntl_.ErrorCode()
                       << ". Msg: " << cntl_.ErrorText();
        }
        else if (response_.error())
        {
            LOG(ERROR) << "Failed to notify cc node group: " << ng_id_
                       << " of the new leader of log group: " << log_group_id_;
        }
    }

    brpc::Controller cntl_;             ///< the call's controller
    LogLeaderUpdateResponse response_;  ///< the tx node's reply

private:
    const uint32_t log_group_id_;  ///< the announced log group
    const uint32_t ng_id_;         ///< the notified cc node group
};
}  // namespace

void LogInstance::LogGroupLeaderUpdate()
{
    const std::unordered_map<uint32_t, LogState::CcNgInfo> &cc_ngs =
        log_state_->GetCcNgInfo();
    for (const auto &[ng_id, leader_info] : cc_ngs)
    {
        brpc::Channel channel;
        butil::ip_t ip_t;
        if (0 != butil::str2ip(leader_info.leader_ip_.c_str(), &ip_t))
        {
            // for case `leader_info.leader_ip_` is hostname format
            std::string naming_service_url;
            braft::HostNameAddr hostname_addr(leader_info.leader_ip_,
                                              leader_info.leader_port_);
            braft::HostNameAddr2NSUrl(hostname_addr, naming_service_url);
            if (channel.Init(naming_service_url.c_str(),
                             braft::LOAD_BALANCER_NAME,
                             nullptr) != 0)
            {
                // Fails to establish the channel to the follower.
                LOG(ERROR)
                    << "Failed to init the channel to a node of log group:"
                    << log_group_id_ << " node id:" << node_id_
                    << " for leader update.";
                continue;
            }
        }
        else
        {
            if (channel.Init(leader_info.leader_ip_.c_str(),
                             static_cast<int>(leader_info.leader_port_),
                             nullptr) != 0)
            {
                // Fails to establish the channel to the follower.
                LOG(ERROR)
                    << "Failed to init the channel to a node of log group:"
                    << log_group_id_ << " node id:" << node_id_
                    << " for leader update.";
                continue;
            }
        }

        LogReplayService_Stub stub(&channel);
        LogLeaderUpdateRequest req;
        req.set_lg_id(log_group_id_);
        req.set_node_id(node_id_);

        // Asynchronous, and not waited for: this runs in on_leader_start, on
        // braft's FSM execution queue, which applies nothing (so answers no
        // write to this log group) while it waits. A synchronous call with no
        // timeout, to a stopping tx node that never answered, blocked every
        // later FSM task and FSMCaller::join, so the server hung in shutdown
        // (2026-12-06, a peer's stop handed this node the leadership). The
        // notice is only a hint and is not retried: a tx node that misses it
        // refreshes the leader when the old one answers NotLeader, and its
        // LogAgent refreshes every log group's leader every 5 s regardless.
        // brpc lets the channel and the request go once the call is issued;
        // the call owns its controller and response.
        auto *call = new LeaderNoticeCall(log_group_id_, ng_id);
        call->cntl_.set_timeout_ms(kLeaderNoticeTimeoutMs);
        stub.UpdateLogGroupLeader(&call->cntl_, &req, &call->response_, call);
    }
}

void LogInstance::on_snapshot_save(braft::SnapshotWriter *writer,
                                   braft::Closure *done)
{
    // Capture metadata on the serialized FSM before allowing more on_apply
    // calls. Filesystem work, including RocksDB's synchronous checkpoint fsync,
    // must run on an OS thread rather than pinning a shared brpc worker.
    auto start = std::chrono::high_resolution_clock::now();
    SnapshotClosure *sc = new SnapshotClosure;
    sc->writer = writer;
    sc->done = done;
    sc->log_state_ref = log_state_.get();
    sc->log_instance_ref = this;
    log_state_->BeginSnapshot();
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
    if (cloud_log_state_ != nullptr &&
        term_if_is_lg_leader_.load(std::memory_order_acquire) >= 0)
    {
        sc->dbc_flush = cloud_log_state_->GetDBCloudContainer();
        sc->leader_term = term_if_is_lg_leader_.load(std::memory_order_acquire);
        sc->last_tx_num = cloud_log_state_->GetSnapshotLastAppliedTx();
    }
    else
    {
        sc->dbc_flush = nullptr;
        sc->leader_term = -1;
        sc->last_tx_num = 0;
    }
    LOG(INFO) << "save_snapshot: term_if_is_lg_leader_: "
              << term_if_is_lg_leader_.load(std::memory_order_acquire)
              << ", last_tx_num: " << sc->last_tx_num;
#endif
    auto stop = std::chrono::high_resolution_clock::now();
    uint64_t ms =
        std::chrono::duration_cast<std::chrono::milliseconds>(stop - start)
            .count();
    LOG(INFO) << "log server generate snapshot cost " << ms << " millseconds";
    pthread_attr_t attr;
    int rc = pthread_attr_init(&attr);
    if (rc == 0)
    {
        rc = pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
        if (rc == 0)
        {
            pthread_t tid;
            rc = pthread_create(&tid, &attr, save_snapshot, sc);
        }
        pthread_attr_destroy(&attr);
    }
    if (rc != 0)
    {
        // There is no worker to own sc on failure. Never fall back to doing
        // blocking I/O on the FSM. braft can retry a failed snapshot later.
        brpc::ClosureGuard done_guard(done);
        std::unique_ptr<SnapshotClosure> sc_guard(sc);
        done->status().set_error(rc, "Failed to start snapshot pthread");
    }
}

void *LogInstance::save_snapshot(void *arg)
{
    pthread_setname_np(pthread_self(), "log_snapshot");
    LOG(INFO) << "Save snapshot start on dedicated pthread";

    SnapshotClosure *sc = static_cast<SnapshotClosure *>(arg);
    brpc::ClosureGuard done_guard(sc->done);
    // braft Node::join waits for done. Destroy sc (and all borrowed state)
    // before invoking it, and never touch the LogInstance after completion.
    std::unique_ptr<SnapshotClosure> sc_guard(sc);
    const std::string &snapshot_path = sc->writer->get_path();

    // Error-code choice: braft treats EIO from on_snapshot_save as a storage
    // failure, calls report_error, and moves the node to STATE_ERROR for good.
    // A failed checkpoint or metadata write should instead fail only this
    // attempt and leave the node serving writes; braft discards the temp
    // directory and retries at the next snapshot interval. EPERM, like the
    // cloud flush path below, is reported but is not fatal to the node.
    auto snapshot_files = sc->log_state_ref->WriteSnapshot(snapshot_path);
    if (snapshot_files.empty())
    {
        sc->done->status().set_error(EPERM, "Failed to write snapshot files");
        return nullptr;
    }
    for (const auto &file_path : snapshot_files)
    {
        LOG(INFO) << "adding snapshot file: " << file_path;
        if (sc->writer->add_file(file_path) != 0)
        {
            sc->done->status().set_error(EPERM,
                                         "Failed to register snapshot file %s",
                                         file_path.c_str());
            return nullptr;
        }
    }

#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
    // Null for an in-memory log state, whose snapshot has leader term -1.
    LogStateRocksDBCloudImpl *log_state_rocksdb_cloud_ref =
        sc->log_instance_ref->cloud_log_state_;
    int64_t snapshot_leader_term = sc->leader_term;
    uint64_t snapshot_last_tx_num = sc->last_tx_num;

    if (snapshot_leader_term >= 0 &&
        snapshot_leader_term ==
            sc->log_instance_ref->term_if_is_lg_leader_.load(
                std::memory_order_acquire) &&
        snapshot_last_tx_num > 0)
    {
        LOG(INFO) << "Write PostSnapshotRequest to log from lg"
                  << sc->log_instance_ref->log_group_id_ << " leader";
        auto start = std::chrono::high_resolution_clock::now();
        if (!log_state_rocksdb_cloud_ref->CheckOrWaitForMemDBInSync(
                "FlushRocksDBCloud"))
        {
            // rocksdb cloud rolling up timeout
            sc->done->status().set_error(EPERM, "Flush RocksDB Cloud failed");
            return nullptr;
        }

        // the storage of rocksdb cloud is not local, so we don't need to do
        // local checkpoint instead, we just flush the memtable to sst files and
        // update the manifest file in the cloud storage. in case of fail over,
        // the new instance will attach to the cloud storage
        rocksdb::FlushOptions flush_opt;
        // don't block writes during flush, so log writes can continue without
        // waiting for the flush to finish in this save snapshot thread
        flush_opt.allow_write_stall = false;
        // wait for flush to finish in this save snapshot thread
        flush_opt.wait = true;
        rocksdb::Status status = sc->dbc_flush->GetDBPtr()->Flush(flush_opt);
        if (!status.ok())
        {
            LOG(ERROR) << "Flush RocksDB Cloud Failed! Error: "
                       << status.ToString();
            sc->done->status().set_error(EPERM, "Flush RocksDB Cloud failed");
            return nullptr;
        }
        // The last file number allocated, as recorded when the DB is opened:
        // the refill after a step-down reads the files numbered above it.
        // GetNextFileNumber() itself is the first number a later file gets,
        // so recording it made the refill skip the first SST written after
        // this snapshot.
        uint64_t max_sst_file_num =
            sc->dbc_flush->GetDBPtr()->GetNextFileNumber() - 1;

        auto stop = std::chrono::high_resolution_clock::now();
        uint64_t ms =
            std::chrono::duration_cast<std::chrono::milliseconds>(stop - start)
                .count();
        LOG(INFO) << "RocksDB Cloud flush when raft snapshot cost " << ms
                  << " millseconds";

        LogRequest req;
        PostSnapshotRequest *post_snapshot_req =
            req.mutable_post_snapshot_request();
        post_snapshot_req->set_last_applied_tx_num(snapshot_last_tx_num);
        LogResponse resp;
        // serialize data into log entry.
        butil::IOBuf post_snapshot_log;
        butil::IOBufAsZeroCopyOutputStream log_wrapper(&post_snapshot_log);
        if (!req.SerializeToZeroCopyStream(&log_wrapper))
        {
            LOG(ERROR) << "Failed to serialize the PostSnapshotRequest request";
            sc->done->status().set_error(
                EPERM, "Failed to serialize the PostSnapshotRequest request");
            return nullptr;
        }
        else
        {
            braft::Task task;
            task.data = &post_snapshot_log;
            // if post snapshot succeed with the snapshot leader term, it means
            // this lg node is still the same leader as the time of snapshot
            // happen
            task.expected_term = snapshot_leader_term;
            start = std::chrono::high_resolution_clock::now();
            sc->log_instance_ref->ProposeTaskAndWait(task, &req, &resp);
            stop = std::chrono::high_resolution_clock::now();
            ms = std::chrono::duration_cast<std::chrono::milliseconds>(stop -
                                                                       start)
                     .count();

            if (resp.response_status() ==
                LogResponse::ResponseStatus::LogResponse_ResponseStatus_Success)
            {
                LOG(INFO) << "Write PostSnapshotRequest to log"
                          << sc->log_instance_ref->log_group_id_
                          << " done, cost " << ms << " millseconds";
            }
            else
            {
                LOG(ERROR) << "Failed to apply PostSnapshotRequest request";
                sc->done->status().set_error(
                    EPERM, "Failed to apply PostSnapshotRequest request");
                return nullptr;
            }

            // When post snapshot succeed, so this lg node is still the same,
            // we can update the max sst file number, because data has been
            // flush to main branch of the backend rocksdb cloud
            log_state_rocksdb_cloud_ref->SetMaxFileNumberAfterLatestFlush(
                max_sst_file_num);
            LOG(INFO) << "Update max_sst_file_num to " << max_sst_file_num
                      << " after latest snapshot flush";
        }
    }
#endif

    LOG(INFO) << "Save snapshot done";
    return nullptr;
}

void LogInstance::on_leader_stop(const butil::Status &status)
{
    LOG(INFO) << "Log node " << ip_ << ":" << port_
              << " stops being the leader of the log group #" << log_group_id_
              << ", status: " << status;
    {
        std::unique_lock lk(stop_replay_log_size_checker_mutex_);
        stop_replay_log_size_checker_thd_.store(true,
                                                std::memory_order_release);
        stop_replay_log_size_checker_cond_.notify_one();
    }
    if (replay_log_size_checker_thd_.joinable())
    {
        replay_log_size_checker_thd_.join();
    }
    std::unique_lock lk(log_replay_workers_mutex_);

    term_if_is_lg_leader_.store(-1, butil::memory_order_release);
    // After the term is cleared: a scan parked later sees it and completes
    // itself.
    cdc_long_poll_.CompleteAll(CdcLongPoll::Wake::kStop);
    // clear log_replay_workers_, as new leader will reship on_leader_start
    log_replay_workers_.clear();

#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
    if (cloud_log_state_ == nullptr)
    {
        return;
    }
    // Take this term's DB out of service: from now on log items go to the
    // in-memory state, as on any non-leader.
    std::shared_ptr<DBCloudContainer> dbc =
        cloud_log_state_->GetDBCloudContainer();
    cloud_log_state_->StopRocksDB();
    // The refill does not touch the replay workers; don't block replay
    // requests on its flush.
    lk.unlock();
    // Every way out of leadership passes here (step down for any reason, the
    // start of a leadership transfer), so the in-memory state is whole again
    // before anything else runs on the FSM queue: following a new leader,
    // being elected again, or a failed transfer resuming in the same term.
    RefillInMemStateAfterStepDown(std::move(dbc));
#endif
}

#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
void LogInstance::RefillInMemStateAfterStepDown(
    std::shared_ptr<DBCloudContainer> dbc)
{
    LogStateRocksDBCloudImpl *log_state_rocksdb_cloud = cloud_log_state_;

    LOG(INFO) << "Log node " << ip_ << ":" << port_
              << " refill in_mem_state from rocksdb cloud";
    // wait for async start cloud db finish, so we make sure mem state
    // and db is in sync
    LOG(INFO) << "Wait for async start cloud db finish";
    log_state_rocksdb_cloud->WaitForAsyncStartCloudDBFinishIfAny();
    if (dbc != nullptr && dbc->IsOpened())
    {
        // Flush the memtable to sst files and refill in_mem_state by
        // comparing the file number after this flush with the max file
        // number after latest snapshot, find all the sst files between
        // these two file numbers, read all key/values from the sst files
        // and refill in_mem_state
        LOG(INFO) << "Refill in_mem_state from rocksdb cloud";
        // flush memtable to sst files
        rocksdb::FlushOptions flush_opt;
        // block writes during flush
        flush_opt.allow_write_stall = false;
        flush_opt.wait = true;
        rocksdb::Status flush_status = dbc->GetDBPtr()->Flush(flush_opt);
        if (!flush_status.ok())
        {
            // The memtable (no WAL) holds log items that only this node no
            // longer has in its in-memory state; continuing would lose them.
            // A restart rebuilds the state from the snapshot and raft log.
            LOG(ERROR) << "Failed to flush RocksDB Cloud of the previous "
                          "leader term: "
                       << flush_status.ToString()
                       << ", panic and try to recover from snapshot and raft "
                          "log";
            std::abort();
        }
        // get the max sst file number
        uint64_t max_file_num = dbc->GetDBPtr()->GetNextFileNumber() - 1;
        uint64_t prev_max_file_num =
            log_state_rocksdb_cloud->GetMaxFileNumberAfterLatestFlush();
        LOG(INFO) << "max_sst_file_num: " << max_file_num
                  << ", prev_max_sst_file_num: " << prev_max_file_num;
        bool res = log_state_rocksdb_cloud->RefillInMemStateFromCloudDB(
            dbc, prev_max_file_num, max_file_num);
        if (!res)
        {
            LOG(ERROR) << "Failed to refill in_mem_state from rocksdb "
                          "cloud, panic "
                          "and try to recover from snapshot and raft log";
            std::abort();
        }
    }
    else
    {
        // if the db cloud is not opened after waiting for aync start db, it
        // means some thing wrong, but it also means the in_mem_state is
        // still in the log state
        LOG(WARNING) << "Previous RocksDB Cloud is not open, fail to "
                        "refill in_mem_state from rocksdb cloud";
    }
}
#endif

void LogInstance::on_start_following(const ::braft::LeaderChangeContext &ctx)
{
    LOG(INFO) << "Log node " << ip_ << ":" << port_
              << " becomes the follower of the group #" << log_group_id_
              << ", term: " << ctx.term();

#ifdef WITH_CLOUD_AZ_INFO
    braft::PeerId leader_id = ctx.leader_id();
    braft::PeerId::Type leader_peer_type = leader_id.type_;
    std::string leader_endpoint;
    std::string local_endpoint(ip_ + ":" + std::to_string(port_));

    CODE_FAULT_INJECTOR("disable_prefer_leader_transfer", {
        LOG(INFO) << "FaultInject triggered, "
                     "disable_prefer_leader_transfer";
        return;
    });

    if (IsPreferLeaderWithZoneInfo())
    {
        if (leader_id.prefer_zone.length() > 0 &&
            leader_id.current_zone.length() > 0 &&
            leader_id.prefer_zone == leader_id.current_zone)
        {
            return;
        }
        if (!leader_transfer_thd_.joinable())
        {
            leader_transfer_thd_ = std::thread(
                [leader_id,
                 leader_peer_type,
                 local_endpoint,
                 log_group_id = log_group_id_,
                 node_id = node_id_,
                 log_group_name = group_,
                 node = node_]
                {
                    // wait seconds before request transfer, immediate
                    // request will block new leader from changing
                    // configuration
                    std::this_thread::sleep_for(std::chrono::seconds(5));

                    LOG(INFO)
                        << "Request transfer leader from "
                        << leader_id.to_string() << " to the prefer leader "
                        << local_endpoint << " of log group " << log_group_id;

                    brpc::Channel leader_channel;
                    brpc::ChannelOptions options;
                    options.timeout_ms = 10000;
                    options.max_retry = 3;

                    if (leader_peer_type == braft::PeerId::Type::EndPoint)
                    {
                        leader_channel.Init(
                            butil::endpoint2str(leader_id.addr).c_str(),
                            &options);
                    }
                    else
                    {
                        // for case `leader_ip` is hostname format.
                        std::string naming_service_url;
                        braft::HostNameAddr2NSUrl(leader_id.hostname_addr,
                                                  naming_service_url);
                        leader_channel.Init(naming_service_url.c_str(),
                                            braft::LOAD_BALANCER_NAME,
                                            &options);
                    }

                    LogService_Stub leader_stub(&leader_channel);
                    TransferRequest req;
                    TransferResponse res;
                    brpc::Controller cntl;
                    braft::NodeStatus status;
                    cntl.set_timeout_ms(-1);
                    using namespace std::chrono_literals;
                    req.set_lg_id(log_group_id);
                    bool skip_check_zone = false;
                    if (leader_id.current_zone.length() == 0 ||
                        leader_id.prefer_zone.length() == 0)
                    {
                        skip_check_zone = true;
                    }
                    req.set_leader_idx(node_id);
                    braft::PeerId current_leader;
                    do
                    {
                        leader_stub.TransferLeader(&cntl, &req, &res, nullptr);
                        if (cntl.Failed())
                        {
                            LOG(ERROR)
                                << "Failed the TransferLeader RPC of log group "
                                << log_group_id
                                << ". Error code: " << cntl.ErrorCode()
                                << ". Msg: " << cntl.ErrorText();
                        }
                        else if (res.error())
                        {
                            LOG(ERROR)
                                << "Failed to transfer the leader of log group "
                                << log_group_id;
                            if (!skip_check_zone)
                            {
                                // refresh leader
                                while (true)
                                {
                                    butil::Status st =
                                        braft::rtb::refresh_leader(
                                            log_group_name, 500);
                                    if (!st.ok())
                                    {
                                        std::this_thread::sleep_for(2s);
                                        continue;
                                    }
                                    if (braft::rtb::select_leader(
                                            log_group_name, &current_leader) !=
                                        0)
                                    {
                                        std::this_thread::sleep_for(1s);
                                        continue;
                                    }
                                    else
                                    {
                                        break;
                                    }
                                }
                            }
                        }
                        else
                        {
                            break;
                        }
                        std::this_thread::sleep_for(5s);
                        cntl.Reset();
                        node->get_status(&status);
                    } while (status.state < braft::STATE_SHUTTING &&
                             !node->is_leader() &&
                             (current_leader.current_zone !=
                                  current_leader.prefer_zone ||
                              skip_check_zone));
                });
        }
    }
    else
    {
        LOG(INFO) << "This node is not the prefer leader of log group "
                  << log_group_id_;
#ifndef NDEBUG
        /*
         *Adjusting the election_timeout_ms on the non-preferred leader node
         *to match the preferred leader node ensures that the non-preferred
         *leader can quickly catch up with the leader election process. This
         *prevents prolonged absence of the new leader from the log node
         *group, improving system reliability.
         */
        node_->reset_election_timeout_ms(1000, 1000);
#endif
    }
#else
    // Whether this node should lead instead is ClaimLeadership()'s matter.
#ifndef NDEBUG
    if (!IsPreferLeader())
    {
        // Adjusting the election_timeout_ms on the non-preferred leader node
        // to match the preferred leader node ensures that the non-preferred
        // leader can quickly catch up with the leader election process. This
        // prevents prolonged absence of the new leader from the log node
        // group, improving system reliability.
        node_->reset_election_timeout_ms(1000, 1000);
    }
#endif
#endif
}

std::optional<Peer> LogInstance::PeerOfCcNgLeader(uint32_t cc_ng_id)
{
    const std::unordered_map<uint32_t, LogState::CcNgInfo> cc_ngs =
        log_state_->CopyCcNgInfo();
    const auto cc_ng = cc_ngs.find(cc_ng_id);
    if (cc_ng == cc_ngs.end())
    {
        return std::nullopt;
    }
    const LogState::CcNgInfo &leader = cc_ng->second;
    const uint16_t log_port = LogUtil::LogPortOfReplayPort(
        static_cast<uint16_t>(leader.leader_port_));
    std::lock_guard<bthread::Mutex> lock(config_mutex_);
    const auto peer =
        std::find_if(peer_vct_.begin(),
                     peer_vct_.end(),
                     [&](const Peer &candidate) {
                         return candidate.ip == leader.leader_ip_ &&
                                candidate.port == log_port;
                     });
    return peer == peer_vct_.end() ? std::nullopt : std::optional<Peer>(*peer);
}

#ifndef WITH_CLOUD_AZ_INFO
std::optional<TransferRequest> LogInstance::LeadershipClaim()
{
    TransferRequest request;
    request.set_lg_id(log_group_id_);
    if (home_cc_ng_ != UINT32_MAX)
    {
        const std::optional<Peer> peer = PeerOfCcNgLeader(home_cc_ng_);
        if (peer.has_value())
        {
            if (peer->ip != ip_ || peer->port != port_)
            {
                return std::nullopt;
            }
            request.set_cc_node_group_id(home_cc_ng_);
            return request;
        }
    }
    if (!IsPreferLeader())
    {
        return std::nullopt;
    }
    request.set_leader_idx(0);
    return request;
}

void LogInstance::ClaimLeadership()
{
    int checks = 0;
    std::unique_lock lk(leader_claim_mutex_);
    while (!leader_claim_cond_.wait_for(
        lk, kLeaderClaimInterval, [this] { return stop_leader_claim_; }))
    {
        lk.unlock();
        const braft::PeerId leader = node_->leader_id();
        const std::optional<TransferRequest> request =
            leader.is_empty() || node_->is_leader() ? std::nullopt
                                                    : LeadershipClaim();
        checks = request.has_value() ? checks + 1 : 0;
        if (checks == kLeaderClaimChecks)
        {
            RequestLeadership(leader, *request);
            checks = 0;
        }
        lk.lock();
    }
}

void LogInstance::RequestLeadership(const braft::PeerId &leader,
                                    const TransferRequest &request)
{
    CODE_FAULT_INJECTOR("disable_prefer_leader_transfer", {
        LOG(INFO) << "FaultInject triggered, "
                     "disable_prefer_leader_transfer";
        return;
    });

    LOG(INFO) << "Log node " << ip_ << ":" << port_ << " asks "
              << leader.to_string() << " for the leadership of log group "
              << log_group_id_ << ", as the "
              << (request.has_cc_node_group_id()
                      ? "log node of the leader of cc node group " +
                            std::to_string(request.cc_node_group_id())
                      : "preferred leader");
    brpc::ChannelOptions options;
    options.timeout_ms = 1000;
    options.max_retry = 0;
    brpc::Channel channel;
    int err = 0;
    if (leader.type_ == braft::PeerId::Type::EndPoint)
    {
        err = channel.Init(leader.addr, &options);
    }
    else
    {
        // for case `leader` is hostname format.
        std::string naming_service_url;
        braft::HostNameAddr2NSUrl(leader.hostname_addr, naming_service_url);
        err = channel.Init(
            naming_service_url.c_str(), braft::LOAD_BALANCER_NAME, &options);
    }
    if (err != 0)
    {
        LOG(ERROR) << "Cannot connect to the leader of log group "
                   << log_group_id_;
        return;
    }
    LogService_Stub stub(&channel);
    brpc::Controller cntl;
    TransferResponse response;
    stub.TransferLeader(&cntl, &request, &response, nullptr);
    if (cntl.Failed())
    {
        LOG(ERROR) << "Failed the TransferLeader RPC of log group "
                   << log_group_id_ << ". Error code: " << cntl.ErrorCode()
                   << ". Msg: " << cntl.ErrorText();
    }
    else if (response.error())
    {
        LOG(WARNING) << "The leader of log group " << log_group_id_
                     << " does not hand over the leadership now";
    }
}
#endif

void LogInstance::ProposeTaskAndWait(braft::Task &task,
                                     const LogRequest *request,
                                     LogResponse *response)
{
    bool finish = false;
    bthread::Mutex mu;
    bthread::ConditionVariable cv;
    RaftLogClosure closure(request, response, &finish, &mu, &cv);

    task.done = &closure;
    node_->apply(task);

    std::unique_lock lk(mu);
    while (!finish)
    {
        cv.wait(lk);
    }
}

void LogInstance::CheckReplayLogSizeAndNotifyCkptIfNeeded()
{
    while (!stop_replay_log_size_checker_thd_.load(std::memory_order_acquire))
    {
        if (log_state_->GetApproximateReplayLogSize() >=
            notify_checkpointer_threshold_size_)
        {
            int err;
            brpc::ChannelOptions options;
            options.protocol = brpc::PROTOCOL_BAIDU_STD;
            options.max_retry = 3;
            for (const auto &pair : log_state_->CopyCcNgInfo())
            {
                auto leader_ip = pair.second.leader_ip_;
                auto target_port = std::to_string(pair.second.leader_port_);
                auto target_ip_and_port = leader_ip + ":" + target_port;
                err = channel_.Init(target_ip_and_port.c_str(), &options);
                if (err != 0)
                {
                    LOG(ERROR)
                        << "Failed to initialize channel to "
                        << target_ip_and_port << " with error code " << err;
                    continue;  // Skip to next iteration
                }

                LogReplayService_Stub stub(&channel_);
                brpc::Controller cntl;
                NotifyCheckpointerRequest req;
                NotifyCheckpointerResponse resp;
                stub.NotifyCheckpointer(&cntl, &req, &resp, nullptr);
                if (cntl.Failed())
                {
                    LOG(ERROR) << "Failed to notify checkpointer: "
                               << cntl.ErrorText();
                }
                else
                {
                    LOG(INFO) << "Sent a checkpoint request.";
                }
            }
        }
        std::unique_lock lk(stop_replay_log_size_checker_mutex_);
        stop_replay_log_size_checker_cond_.wait_for(
            lk,
            std::chrono::seconds(check_replay_log_size_interval_sec_),
            [this] {
                return stop_replay_log_size_checker_thd_.load(
                    std::memory_order_relaxed);
            });
    }
}

// Define a closure class
class ChangePeersClosure : public braft::Closure
{
public:
    ChangePeersClosure(const braft::Configuration &new_peers,
                       ChangePeersResponse *response,
                       google::protobuf::Closure *done)
        : new_peers_(new_peers), response_(response), done_(done)
    {
    }

    void Run() override
    {
        if (status().ok())
        {
            LOG(INFO) << "Change peers succeeded.";
        }
        else
        {
            LOG(ERROR) << "Change peers failed: " << status().error_str();
        }
        response_->set_success(status().ok());
        done_->Run();
        delete this;
    }

private:
    braft::Configuration new_peers_;
    ChangePeersResponse *response_;
    google::protobuf::Closure *done_;
};

void LogInstance::ChangePeersToAdd(const std::vector<Peer> &new_peers,
                                   uint32_t log_group_id,
                                   ChangePeersResponse *response,
                                   google::protobuf::Closure *done)
{
    braft::NodeStatus node_status;
    node_->get_status(&node_status);
    if (node_status.state != braft::State::STATE_LEADER)
    {
        brpc::ClosureGuard done_guard(done);
        if (node_status.state > braft::State::STATE_FOLLOWER)
        {
            // Node is in invalid state, return error
            LOG(ERROR) << "Node is in invalid state: "
                       << braft::state2str(node_status.state);
            response->set_success(false);
            return;
        }
        // node is not leader, redirect to leader
        braft::PeerId leader_peer = node_->leader_id();
        std::string leader_ip_port;
        if (leader_peer.type_ == braft::PeerId::Type::HostName)
        {
            leader_ip_port.append(leader_peer.hostname_addr.hostname);
            leader_ip_port.append(":");
            leader_ip_port.append(
                std::to_string(leader_peer.hostname_addr.port));
        }
        else
        {
            leader_ip_port.append(
                butil::endpoint2str(leader_peer.addr).c_str());
        }
        brpc::Channel leader_channel;
        brpc::ChannelOptions options;
        options.protocol = brpc::PROTOCOL_BAIDU_STD;
        options.max_retry = 3;
        leader_channel.Init(leader_ip_port.c_str(), &options);
        LogService_Stub leader_stub(&leader_channel);
        AddPeerRequest req;
        req.set_log_group_id(log_group_id);
        for (const auto &peer : new_peers)
        {
            req.add_ip(peer.ip);
            req.add_port(peer.port);
        }
        brpc::Controller cntl;
        leader_stub.AddPeer(&cntl, &req, response, nullptr);
        if (cntl.Failed())
        {
            LOG(ERROR) << "Failed to add peer: " << cntl.ErrorText();
        }
        else
        {
            LOG(INFO) << "Added peer successfully.";
        }
        return;
    }
    std::vector<braft::PeerId> peers;
    butil::Status status = node_->list_peers(&peers);
    if (!status.ok())
    {
        LOG(ERROR) << "Failed to list peers: " << status.error_cstr();
        response->set_success(false);
        done->Run();
        return;
    }

    for (const auto &peer : new_peers)
    {
        std::string peer_str = peer.ip + ":" + std::to_string(peer.port) + ":0";
        braft::PeerId peer_id(peer_str);
#ifdef WITH_CLOUD_AZ_INFO
        peer_id.prefer_zone = prefer_zone_;
        peer_id.current_zone = current_zone_;
#endif
        if (std::find(peers.begin(), peers.end(), peer_id) == peers.end())
        {
            peers.push_back(peer_id);
        }
    }

    braft::Configuration conf;
    for (const auto &peer : peers)
    {
        conf.add_peer(peer);
    }
    auto *closure = new ChangePeersClosure(conf, response, done);
    node_->change_peers(conf, closure);
}

void LogInstance::ChangePeersToRemove(const std::vector<Peer> &remove_peers,
                                      uint32_t log_group_id,
                                      ChangePeersResponse *response,
                                      google::protobuf::Closure *done)
{
    braft::NodeStatus node_status;
    node_->get_status(&node_status);
    if (node_status.state != braft::State::STATE_LEADER)
    {
        brpc::ClosureGuard done_guard(done);
        if (node_status.state > braft::State::STATE_FOLLOWER)
        {
            // Node is in invalid state, return error
            LOG(ERROR) << "Node is in invalid state: "
                       << braft::state2str(node_status.state);
            response->set_success(false);
            return;
        }
        // node is not leader, redirect to leader
        braft::PeerId leader_peer = node_->leader_id();
        std::string leader_ip_port;
        if (leader_peer.type_ == braft::PeerId::Type::HostName)
        {
            leader_ip_port.append(leader_peer.hostname_addr.hostname);
            leader_ip_port.append(":");
            leader_ip_port.append(
                std::to_string(leader_peer.hostname_addr.port));
        }
        else
        {
            leader_ip_port.append(
                butil::endpoint2str(leader_peer.addr).c_str());
        }
        brpc::Channel leader_channel;
        brpc::ChannelOptions options;
        options.protocol = brpc::PROTOCOL_BAIDU_STD;
        options.max_retry = 3;
        leader_channel.Init(leader_ip_port.c_str(), &options);
        LogService_Stub leader_stub(&leader_channel);
        RemovePeerRequest req;
        req.set_log_group_id(log_group_id);
        for (const auto &peer : remove_peers)
        {
            req.add_ip(peer.ip);
            req.add_port(peer.port);
        }
        brpc::Controller cntl;
        leader_stub.RemovePeer(&cntl, &req, response, nullptr);
        if (cntl.Failed())
        {
            LOG(ERROR) << "Failed to remove peer: " << cntl.ErrorText();
        }
        else
        {
            LOG(INFO) << "Removed peer successfully.";
        }

        return;
    }
    std::vector<braft::PeerId> peers;
    butil::Status status = node_->list_peers(&peers);
    if (!status.ok())
    {
        LOG(ERROR) << "Failed to list peers: " << status.error_cstr();
        response->set_success(false);
        done->Run();
        return;
    }

    for (const auto &peer : remove_peers)
    {
        std::string peer_str = peer.ip + ":" + std::to_string(peer.port) + ":0";
        braft::PeerId peer_id(peer_str);
#ifdef WITH_CLOUD_AZ_INFO
        peer_id.prefer_zone = prefer_zone_;
        peer_id.current_zone = current_zone_;
#endif
        if (std::find(peers.begin(), peers.end(), peer_id) != peers.end())
        {
            peers.erase(std::remove(peers.begin(), peers.end(), peer_id),
                        peers.end());
        }
    }
    braft::Configuration conf;
    for (const auto &peer : peers)
    {
        conf.add_peer(peer);
    }

    // TODO(liunyl): invoke snapshot before change peer?

    auto *closure = new ChangePeersClosure(conf, response, done);
    node_->change_peers(conf, closure);
}

void LogInstance::UpdateInMemoryConfig(const braft::Configuration &new_peers)
{
    std::lock_guard<bthread::Mutex> lock(config_mutex_);  // Lock the mutex

    // braft::Configuration keeps its peers in a set ordered by address, not
    // in the configured order, and that order carries meaning here: the first
    // peer is the group's preferred leader. IsPreferLeader() checks the head
    // of raft_conf_, and TransferLeader resolves the requester's leader_idx
    // (0 for the preferred leader) in peer_vct_. Rebuilding both in braft's
    // order on the first configuration commit made the lowest-addressed node
    // the preferred leader of every group, so all leaders gathered on one
    // node. Keep the peers that stay in their current order and append the
    // new ones.
    std::vector<std::pair<Peer, std::string>> incoming;
    for (const auto &peer : new_peers)
    {
        Peer new_peer;
        if (peer.type_ == braft::PeerId::Type::EndPoint)
        {
            new_peer.ip = butil::ip2str(peer.addr.ip).c_str();
            new_peer.port = peer.addr.port;
        }
        else
        {
            new_peer.ip = peer.hostname_addr.hostname;
            new_peer.port = peer.hostname_addr.port;
        }
        incoming.emplace_back(std::move(new_peer), peer.to_string());
    }
    std::vector<std::pair<Peer, std::string>> ordered;
    ordered.reserve(incoming.size());
    for (const Peer &old_peer : peer_vct_)
    {
        auto it =
            std::find_if(incoming.begin(),
                         incoming.end(),
                         [&old_peer](const std::pair<Peer, std::string> &p) {
                             return p.first.ip == old_peer.ip &&
                                    p.first.port == old_peer.port;
                         });
        if (it != incoming.end())
        {
            ordered.push_back(std::move(*it));
            incoming.erase(it);
        }
    }
    for (auto &p : incoming)
    {
        ordered.push_back(std::move(p));
    }

    peer_vct_.clear();
    std::string new_raft_conf;
    for (auto &[peer, peer_str] : ordered)
    {
        peer_vct_.push_back(peer);
        new_raft_conf += peer_str + ",";
    }
    if (!new_raft_conf.empty())
    {
        new_raft_conf.pop_back();  // Remove the trailing comma
    }
    raft_conf_ = new_raft_conf;
}

}  // namespace txlog
