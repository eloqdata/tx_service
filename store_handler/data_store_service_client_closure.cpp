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

#include "data_store_service_client_closure.h"

#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "cc_req_misc.h"
#include "eloq_data_store_service/sliced_work.h"
#include "error_messages.h"
#include "store_util.h"  // host_to_big_endian
#include "tx_service/include/cc/cc_request.h"
#include "tx_service/include/cc/local_cc_shards.h"

namespace EloqDS
{
static const std::string_view kv_table_catalogs_name("table_catalogs");
static const std::string_view kv_range_table_name("table_ranges");
static const std::string_view kv_range_slices_table_name("table_range_slices");
static const std::string_view kv_table_statistics_name("table_statistics");
static const std::string_view kv_table_statistics_version_name(
    "table_statistics_version");
static const std::string_view kv_database_catalogs_name("db_catalogs");
static const std::string_view kv_mvcc_archive_name("mvcc_archives");
static const std::string_view KEY_SEPARATOR("\\");

void SyncCallback(void *data,
                  ::google::protobuf::Closure *closure,
                  DataStoreServiceClient &client,
                  const remote::CommonResult &result)
{
    auto *callback_data = static_cast<SyncCallbackData *>(data);
    callback_data->Result().set_error_code(result.error_code());
    callback_data->Result().set_error_msg(result.error_msg());

    callback_data->Notify();
}

void UpsertDatabaseCallback(void *data,
                            ::google::protobuf::Closure *closure,
                            DataStoreServiceClient &client,
                            const remote::CommonResult &result)
{
    auto *callback_data = static_cast<UpsertDatabaseCallbackData *>(data);
    callback_data->Result().set_error_code(result.error_code());
    callback_data->Result().set_error_msg(result.error_msg());
    callback_data->Notify();
}

void DropDatabaseCallback(void *data,
                          ::google::protobuf::Closure *closure,
                          DataStoreServiceClient &client,
                          const remote::CommonResult &result)
{
    auto *callback_data = static_cast<DropDatabaseCallbackData *>(data);
    callback_data->Result().set_error_code(result.error_code());
    callback_data->Result().set_error_msg(result.error_msg());
    callback_data->Notify();
}

void SyncBatchReadForArchiveCallback(void *data,
                                     ::google::protobuf::Closure *closure,
                                     DataStoreServiceClient &client,
                                     const remote::CommonResult &result)
{
    ReadBaseForArchiveCallbackData *callback_data =
        static_cast<ReadBaseForArchiveCallbackData *>(data);
    ReadClosure *read_closure = static_cast<ReadClosure *>(closure);

    auto err_code = result.error_code();
    if (err_code == remote::DataStoreError::KEY_NOT_FOUND)
    {
        DLOG(INFO) << "BatchReadForArchiveCallback, key not found: "
                   << read_closure->Key() << " , set as deleted";
        std::string_view key_str = read_closure->Key();
        uint64_t ts = 1U;
        uint64_t ttl = 0U;
        std::string value_str = client.SerializeTxRecord(true, nullptr);
        callback_data->AddResult(read_closure->PartitionId(),
                                 key_str,
                                 std::move(value_str),
                                 ts,
                                 ttl);
        callback_data->DecreaseFlyingReadCount();
        return;
    }
    else if (err_code != remote::DataStoreError::NO_ERROR)
    {
        LOG(ERROR) << "BatchReadForArchiveCallback, error_code: " << err_code
                   << ", error_msg: " << result.error_msg();
        callback_data->SetErrorCode(
            static_cast<int>(txservice::CcErrorCode::DATA_STORE_ERR));
        callback_data->DecreaseFlyingReadCount();
        return;
    }
    else
    {
        std::string_view key_str = read_closure->Key();
        std::string &value_str = read_closure->ValueStringRef();
        uint64_t ts = read_closure->Ts();
        uint64_t ttl = read_closure->Ttl();

        callback_data->AddResult(read_closure->PartitionId(),
                                 key_str,
                                 std::move(value_str),
                                 ts,
                                 ttl);
        callback_data->DecreaseFlyingReadCount();
    }
}

void FetchRecordCallback(void *data,
                         ::google::protobuf::Closure *closure,
                         DataStoreServiceClient &client,
                         const remote::CommonResult &result)
{
    auto *read_closure = static_cast<ReadClosure *>(closure);
    txservice::FetchRecordCc *fetch_cc =
        static_cast<txservice::FetchRecordCc *>(data);
    auto err_code = result.error_code();

    {
        using txservice::FaultEntry;
        using txservice::FaultInject;
        CODE_FAULT_INJECTOR("FetchRecordFail", {
            LOG(INFO) << "FaultInject FetchRecordFail";

            txservice::FaultInject::Instance().InjectFault("FetchRecordFail",
                                                           "remove");
            err_code = remote::DataStoreError::NETWORK_ERROR;
        });
    }

    if (metrics::enable_kv_metrics)
    {
        metrics::kv_meter->CollectDuration(metrics::NAME_KV_READ_DURATION,
                                           fetch_cc->start_);
        metrics::kv_meter->Collect(metrics::NAME_KV_READ_TOTAL, 1);
    }

    if (err_code == remote::DataStoreError::KEY_NOT_FOUND)
    {
        fetch_cc->rec_status_ = txservice::RecordStatus::Deleted;
        fetch_cc->rec_ts_ = 1U;

        fetch_cc->SetFinish(0);
    }
    else if (err_code == remote::DataStoreError::NO_ERROR)
    {
        if (fetch_cc->table_name_.Engine() == txservice::TableEngine::EloqKv)
        {
            // Hash partition. An object is never empty: an empty value is a
            // key deleted by a flush during recovery (RecoveryDeleteExpireTs).
            // The timestamp tells a log replay which older writes to skip. An
            // object that has expired is returned like any other: it carries
            // its TTL, which every access checks.
            fetch_cc->rec_status_ = read_closure->Value().empty()
                                        ? txservice::RecordStatus::Deleted
                                        : txservice::RecordStatus::Normal;
            fetch_cc->rec_ts_ = read_closure->Ts();
            fetch_cc->rec_str_ = read_closure->TakeValue();
            fetch_cc->SetFinish(0);
        }
        else
        {
            const std::string_view val = read_closure->Value();
            // Range partition
            bool is_deleted = false;
            size_t offset = 0;
            if (!DataStoreServiceClient::DeserializeTxRecordStr(
                    val, is_deleted, offset))
            {
                LOG(ERROR) << "====fetch record===decode error==" << " key: "
                           << read_closure->Key()
                           << " status: " << (int) fetch_cc->rec_status_;
                std::abort();
            }

            if (is_deleted)
            {
                fetch_cc->rec_status_ = txservice::RecordStatus::Deleted;
                fetch_cc->rec_ts_ = read_closure->Ts();
            }
            else
            {
                fetch_cc->rec_status_ = txservice::RecordStatus::Normal;
                fetch_cc->rec_ts_ = read_closure->Ts();
                fetch_cc->rec_str_.assign(val.data() + offset,
                                          val.size() - offset);
            }

            if (fetch_cc->snapshot_read_ts_ > 0 &&
                fetch_cc->snapshot_read_ts_ < fetch_cc->rec_ts_)
            {
                auto op_st = client.FetchArchives(fetch_cc);

                if (op_st != txservice::store::DataStoreHandler::
                                 DataStoreOpStatus::Success)
                {
                    LOG(ERROR) << "FetchArchives failed, key: "
                               << fetch_cc->tx_key_.ToString();
                    // Through fetch archive failed, we can also backfill the
                    // base version.
                    fetch_cc->SetFinish(0);
                }
            }
            else
            {
                fetch_cc->SetFinish(0);
            }
        }
    }
    else
    {
        fetch_cc->SetFinish(
            static_cast<int>(txservice::CcErrorCode::DATA_STORE_ERR));
    }
}

void FetchBucketDataCallback(void *data,
                             ::google::protobuf::Closure *closure,
                             DataStoreServiceClient &client,
                             const remote::CommonResult &result)
{
    assert(data != nullptr);
    txservice::FetchBucketDataCc *fetch_bucket_data_cc =
        static_cast<txservice::FetchBucketDataCc *>(data);
    ScanNextClosure *scan_next_closure =
        static_cast<ScanNextClosure *>(closure);
    assert(!scan_next_closure->GenerateSessionId());

    if (result.error_code() != EloqDS::remote::DataStoreError::NO_ERROR)
    {
        LOG(ERROR) << "DataStoreHandler: Failed to do FetchBucketData. "
                   << result.error_msg();
        fetch_bucket_data_cc->SetFinish(
            static_cast<int32_t>(txservice::CcErrorCode::DATA_STORE_ERR));
        return;
    }

    assert(fetch_bucket_data_cc->table_name_.IsHashPartitioned());

    uint32_t items_size = scan_next_closure->ItemsSize();
    std::string key_str;
    std::string value_str;
    std::string last_scanned_key;
    uint64_t ts = UINT64_MAX;
    uint64_t ttl = UINT64_MAX;
    uint64_t now = txservice::LocalCcShards::ClockTsInMillseconds();
    for (uint32_t item_idx = 0; item_idx < items_size; ++item_idx)
    {
        scan_next_closure->GetItem(item_idx, key_str, value_str, ts, ttl);
        last_scanned_key = key_str;
        // An empty value is a key deleted by a flush during recovery
        // (RecoveryDeleteExpireTs).
        if ((ttl > 0 && ttl < now) || value_str.empty())
        {
            // fetch_bucket_data_cc->AddDataItem(std::move(tx_key), "", 1,
            // true);
            continue;
        }
        else
        {
            fetch_bucket_data_cc->AddDataItem(
                std::move(key_str), std::move(value_str), ts, false);
        }
    }

    if (items_size < fetch_bucket_data_cc->batch_size_)
    {
        fetch_bucket_data_cc->is_drained_ = true;
    }
    else
    {
        fetch_bucket_data_cc->is_drained_ = false;
        if (fetch_bucket_data_cc->bucket_data_items_.empty())
        {
            // Advance the next scan from the last scanned key even if all
            // records in this batch were filtered out by upper-layer TTL
            // checks. Otherwise we can repeatedly rescan the same batch.
            if (!last_scanned_key.empty())
            {
                fetch_bucket_data_cc->kv_start_key_ =
                    std::move(last_scanned_key);
                fetch_bucket_data_cc->start_key_inclusive_ = false;
            }
            int32_t partition_id =
                txservice::Sharder::MapBucketIdToHashPartitionId(
                    fetch_bucket_data_cc->bucket_id_);
            int32_t kv_partition_id =
                client.KvPartitionIdOf(partition_id, false);
            uint32_t data_shard_id =
                client.GetShardIdByPartitionId(kv_partition_id, false);
            client.ScanNext(fetch_bucket_data_cc->kv_table_name_,
                            kv_partition_id,
                            data_shard_id,
                            fetch_bucket_data_cc->kv_start_key_,
                            fetch_bucket_data_cc->kv_end_key_,
                            scan_next_closure->SessionId(),
                            false,
                            fetch_bucket_data_cc->start_key_inclusive_,
                            fetch_bucket_data_cc->end_key_inclusive_,
                            true,
                            fetch_bucket_data_cc->batch_size_,
                            fetch_bucket_data_cc->pushdown_cond_,
                            fetch_bucket_data_cc,
                            &FetchBucketDataCallback);
            return;
        }
    }
    fetch_bucket_data_cc->SetFinish(
        static_cast<int32_t>(txservice::CcErrorCode::NO_ERROR));
}

void FetchSnapshotCallback(void *data,
                           ::google::protobuf::Closure *closure,
                           DataStoreServiceClient &client,
                           const remote::CommonResult &result)
{
    auto *read_closure = static_cast<ReadClosure *>(closure);

    auto *fetch_cc = static_cast<txservice::FetchSnapshotCc *>(data);
    auto err_code = result.error_code();

    if (metrics::enable_kv_metrics)
    {
        metrics::kv_meter->CollectDuration(metrics::NAME_KV_READ_DURATION,
                                           fetch_cc->start_);
        metrics::kv_meter->Collect(metrics::NAME_KV_READ_TOTAL, 1);
    }

    if (err_code == remote::DataStoreError::KEY_NOT_FOUND)
    {
        fetch_cc->rec_status_ = txservice::RecordStatus::Deleted;
        fetch_cc->rec_ts_ = 1U;

        fetch_cc->SetFinish(0);
    }
    else if (err_code == remote::DataStoreError::NO_ERROR)
    {
        std::string_view val = read_closure->Value();

        if (fetch_cc->table_name_.IsHashPartitioned())
        {
            LOG(WARNING) << "FetchSnapshot on hash partition not supported";
            assert(false);
            fetch_cc->SetFinish(
                static_cast<int>(txservice::CcErrorCode::DATA_STORE_ERR));
        }
        else
        {
            // Range partition
            if (fetch_cc->snapshot_read_ts_ >= read_closure->Ts())
            {
                bool is_deleted = false;
                size_t offset = 0;
                if (!DataStoreServiceClient::DeserializeTxRecordStr(
                        val, is_deleted, offset))
                {
                    LOG(ERROR) << "====fetch snapshot===decode error=="
                               << " key: " << read_closure->Key()
                               << " status: " << (int) fetch_cc->rec_status_;
                    std::abort();
                }

                if (is_deleted)
                {
                    fetch_cc->rec_status_ = txservice::RecordStatus::Deleted;
                    fetch_cc->rec_ts_ = read_closure->Ts();
                }
                else
                {
                    fetch_cc->rec_status_ = txservice::RecordStatus::Normal;
                    fetch_cc->rec_ts_ = read_closure->Ts();
                    fetch_cc->rec_str_.assign(val.data() + offset,
                                              val.size() - offset);
                }
                fetch_cc->SetFinish(0);
            }
            else
            {
                auto op_st = client.FetchVisibleArchive(fetch_cc);
                assert(op_st == txservice::store::DataStoreHandler::
                                    DataStoreOpStatus::Success);
                if (op_st != txservice::store::DataStoreHandler::
                                 DataStoreOpStatus::Success)
                {
                    LOG(ERROR) << "FetchSnapshot failed on FetchArchive, key: "
                               << fetch_cc->tx_key_.ToString();
                    fetch_cc->SetFinish(static_cast<int>(
                        txservice::CcErrorCode::DATA_STORE_ERR));
                }
            }
        }
    }
    else
    {
        fetch_cc->SetFinish(
            static_cast<int>(txservice::CcErrorCode::DATA_STORE_ERR));
    }
}

void AsyncDropTableCallback(void *data,
                            ::google::protobuf::Closure *closure,
                            DataStoreServiceClient &client,
                            const remote::CommonResult &result)
{
    auto *drop_table_data = static_cast<AsyncDropTableCallbackData *>(data);

    if (result.error_code() != remote::DataStoreError::NO_ERROR)
    {
        LOG(ERROR) << "Drop table failed: " << result.error_msg();
        // TODO(lzx): register (drop) failed table and retry by an timer thread.
    }

    delete drop_table_data;
}

void FetchTableCatalogCallback(void *data,
                               ::google::protobuf::Closure *closure,
                               DataStoreServiceClient &client,
                               const remote::CommonResult &result)
{
    auto *read_closure = static_cast<ReadClosure *>(closure);

    auto *fetch_cc = static_cast<txservice::FetchCatalogCc *>(data);
    auto err_code = result.error_code();

    if (err_code == remote::DataStoreError::KEY_NOT_FOUND)
    {
        fetch_cc->CatalogImage().clear();
        fetch_cc->SetCommitTs(1);
        fetch_cc->SetFinish(txservice::RecordStatus::Deleted, 0);
    }
    else if (err_code == remote::DataStoreError::NO_ERROR)
    {
        fetch_cc->SetCommitTs(read_closure->Ts());
        std::string &catalog_image = fetch_cc->CatalogImage();

        // TODO(lzx): Unify table schema (de)serialization method for EloqSql
        // and EloqKV. And all data_store_handler share one KvCatalogInfo.
        catalog_image.append(read_closure->ValueString());

        fetch_cc->SetFinish(txservice::RecordStatus::Normal, 0);
    }
    else
    {
        fetch_cc->SetFinish(
            txservice::RecordStatus::Unknown,
            static_cast<int>(txservice::CcErrorCode::DATA_STORE_ERR));
    }
}

void FetchTableCallback(void *data,
                        ::google::protobuf::Closure *closure,
                        DataStoreServiceClient &client,
                        const remote::CommonResult &result)
{
    auto *fetch_table_data = reinterpret_cast<FetchTableCallbackData *>(data);
    ReadClosure *read_closure = static_cast<ReadClosure *>(closure);
    auto err_code = result.error_code();

    if (err_code == remote::DataStoreError::KEY_NOT_FOUND)
    {
        *(fetch_table_data->found_) = false;
        (*fetch_table_data->version_ts_) = 1;
        fetch_table_data->schema_image_->clear();
    }
    else if (result.error_code() == remote::DataStoreError::NO_ERROR)
    {
        *(fetch_table_data->found_) = true;
        (*fetch_table_data->version_ts_) = read_closure->Ts();

        // TODO(lzx): Unify table schema (de)serialization method for EloqSql
        // and EloqKV. And all data_store_handler share one KvCatalogInfo.
        fetch_table_data->schema_image_->append(read_closure->ValueString());
    }
    else
    {
        *(fetch_table_data->found_) = false;
        (*fetch_table_data->version_ts_) = 1;
        fetch_table_data->schema_image_->clear();
    }

    fetch_table_data->Result().set_error_code(result.error_code());
    fetch_table_data->Result().set_error_msg(result.error_msg());

    fetch_table_data->Notify();
}

void SyncConcurrentRequestCallback(void *data,
                                   ::google::protobuf::Closure *closure,
                                   DataStoreServiceClient &client,
                                   const remote::CommonResult &result)
{
    auto *callback_data = reinterpret_cast<SyncConcurrentRequest *>(data);
    callback_data->Finish(result);
}

void SyncPutAllData::Wait()
{
    std::unique_lock<bthread::Mutex> lk(mux_);
    while (completed_batches_ < total_batches_)
    {
        cv_.wait(lk);
    }
}

void SyncPutAllData::Wait(const std::function<void()> *yield_fn,
                          const std::function<void()> *resume_fn)
{
    if (yield_fn == nullptr || resume_fn == nullptr)
    {
        Wait();
        return;
    }
    std::unique_lock<bthread::Mutex> lk(mux_);
    while (completed_batches_ < total_batches_)
    {
        waiting_.store(true, std::memory_order_release);
        lk.unlock();
        (*yield_fn)();
        lk.lock();
        waiting_.store(false, std::memory_order_release);
    }
}

void SyncConcurrentRequest::WaitForCapacityAndIncrement()
{
    std::unique_lock<bthread::Mutex> lk(mux_);
    while (unfinished_request_cnt_ >= max_flying_write_count)
    {
        if (yield_fn_ != nullptr && resume_fn_ != nullptr)
        {
            waiting_.store(true, std::memory_order_release);
            lk.unlock();
            (*yield_fn_)();
            lk.lock();
            waiting_.store(false, std::memory_order_release);
        }
        else
        {
            cv_.wait(lk);
        }
    }
    unfinished_request_cnt_++;
}

void SyncConcurrentRequest::WaitForAll()
{
    std::unique_lock<bthread::Mutex> lk(mux_);
    all_request_started_ = true;
    while (unfinished_request_cnt_ != 0)
    {
        if (yield_fn_ != nullptr && resume_fn_ != nullptr)
        {
            waiting_.store(true, std::memory_order_release);
            lk.unlock();
            (*yield_fn_)();
            lk.lock();
            waiting_.store(false, std::memory_order_release);
        }
        else
        {
            cv_.wait(lk);
        }
    }
}

/**
 * @brief Ends a batch that has been written: frees its records, marks their cc
 * entries as saved and then reports the batch complete, so that the flush
 * memory quota it returns is memory that is already free. Records in a core's
 * checkpoint heap are freed by the core, together with marking the entries.
 *
 * On a worker thread this goes on after the call has returned.
 *
 * @param batch The batch's records; null if the flush frees them at its end.
 * @param global_coordinator Where the batch is reported. PutAll may reuse the
 * batch's partition as soon as all batches have been.
 */
static void FinishBatch(BatchRecords *batch, SyncPutAllData *global_coordinator)
{
    if (batch == nullptr)
    {
        global_coordinator->OnBatchesCompleted(1, 0);
        return;
    }

    auto finish = [batch, global_coordinator]
    {
        if (!batch->ckpt_ts_update_.has_value())
        {
            global_coordinator->OnBatchesCompleted(1, batch->ReleaseMemory());
            return;
        }
        batch->ReleaseOwnRecords();

        // Publish the ckpt ts of the batch's cc entries, so that they become
        // evictable now instead of when the whole flush is written. The request
        // was constructed and its completion hook armed when the partition was
        // set up; this only hands it to the shards, chained rather than waited
        // on because this may run on a storage completion thread, which must
        // not block on cc shards. The hook reports the batch complete once
        // every shard has applied.
        auto *local_shards = txservice::Sharder::Instance().GetLocalCcShards();

        auto *update = &batch->ckpt_ts_update_.value();
        auto it = batch->ckpt_ts_entries_.begin();
        const auto end = batch->ckpt_ts_entries_.end();
        while (it != end)
        {
            const uint16_t core_id = static_cast<uint16_t>(it->first);
            // Advance before publishing: the final shard may complete the
            // request immediately and wake PutAll, which can recycle the
            // partition while EnqueueToCcShard returns.
            const bool is_last = ++it == end;
            local_shards->EnqueueToCcShard(core_id, update);
            if (is_last)
            {
                break;
            }
        }
    };
    RunInSlices(batch->records_.size(), std::move(finish));
}

/**
 * @brief Ends a partition after a batch has failed: frees the records of that
 * batch and of those that will not be sent any more, and reports them all
 * complete. Their cc entries stay unsaved.
 *
 * On a worker thread this goes on after the call has returned.
 *
 * @param partition_state The partition. No batch of it is in flight, and no
 * further one is sent.
 * @param global_coordinator Where the batches are reported.
 */
static void AbandonPartition(PartitionFlushState *partition_state,
                             SyncPutAllData *global_coordinator)
{
    const size_t batch_cnt = 1 + partition_state->PendingBatchCount();
    size_t record_cnt = 0;
    for (size_t i = partition_state->written_batches_;
         i < partition_state->batch_records_.size();
         ++i)
    {
        record_cnt += partition_state->batch_records_[i].RecordCount();
    }
    RunInSlices(record_cnt,
                [partition_state, global_coordinator, batch_cnt]
                {
                    uint64_t freed_bytes = 0;
                    for (size_t i = partition_state->written_batches_;
                         i < partition_state->batch_records_.size();
                         ++i)
                    {
                        freed_bytes +=
                            partition_state->batch_records_[i].ReleaseMemory();
                    }
                    global_coordinator->OnBatchesCompleted(batch_cnt,
                                                           freed_bytes);
                });
}

void PartitionBatchCallback(void *data,
                            ::google::protobuf::Closure *closure,
                            DataStoreServiceClient &client,
                            const remote::CommonResult &result)
{
    auto *callback_data = reinterpret_cast<PartitionCallbackData *>(data);
    auto *partition_state = callback_data->partition_state;
    auto *global_coordinator = callback_data->global_coordinator;
    BatchWriteLine *line = callback_data->write_line_;

    // Check if the batch failed
    if (result.error_code() != remote::DataStoreError::NO_ERROR)
    {
        partition_state->MarkFailed(result);
        if (line != nullptr)
        {
            line->Finish(callback_data, /*has_more=*/false);
        }
        // The partition sends nothing more, no matter how many batches never
        // went out.
        AbandonPartition(partition_state, global_coordinator);
        return;
    }

    BatchRecords *written = nullptr;
    if (!partition_state->batch_records_.empty())
    {
        written =
            &partition_state->batch_records_[partition_state->written_batches_];
    }
    ++partition_state->written_batches_;

    // The next write starts first, so that the store has work while this batch
    // is being freed. PutAll cannot end meanwhile, since this batch has not
    // been reported yet.
    const bool has_more = partition_state->PendingBatchCount() > 0;
    if (line != nullptr)
    {
        line->Finish(callback_data, has_more);
    }
    else if (has_more)
    {
        client.SendNextBatch(callback_data);
    }

    FinishBatch(written, global_coordinator);
}

void FetchDatabaseCallback(void *data,
                           ::google::protobuf::Closure *closure,
                           DataStoreServiceClient &client,
                           const remote::CommonResult &result)
{
    FetchDatabaseCallbackData *fetch_data =
        static_cast<FetchDatabaseCallbackData *>(data);
    ReadClosure *read_closure = static_cast<ReadClosure *>(closure);
    auto err_code = result.error_code();

    if (err_code == remote::DataStoreError::KEY_NOT_FOUND)
    {
        *(fetch_data->found_) = false;
    }
    else if (result.error_code() == remote::DataStoreError::NO_ERROR)
    {
        *(fetch_data->found_) = true;
        fetch_data->db_definition_->append(read_closure->ValueString());
    }
    else
    {
        *(fetch_data->found_) = false;
    }

    fetch_data->Result().set_error_code(result.error_code());
    fetch_data->Result().set_error_msg(result.error_msg());

    fetch_data->Notify();
}

void FetchAllDatabaseCallback(void *data,
                              ::google::protobuf::Closure *closure,
                              DataStoreServiceClient &client,
                              const remote::CommonResult &result)
{
    FetchAllDatabaseCallbackData *fetch_data =
        static_cast<FetchAllDatabaseCallbackData *>(data);

    ScanNextClosure *scan_next_closure =
        static_cast<ScanNextClosure *>(closure);
    auto err_code = result.error_code();
    if (err_code != remote::DataStoreError::NO_ERROR)
    {
        DLOG(INFO) << "FetchAllDatabaseCallback, error_code:" << err_code
                   << ", error_msg: " << result.error_msg();
        fetch_data->Result().set_error_code(result.error_code());
        fetch_data->Result().set_error_msg(result.error_msg());

        fetch_data->Notify();
        return;
    }
    else
    {
        uint32_t items_size = scan_next_closure->ItemsSize();
        std::string key;
        std::string value;
        uint64_t ts;
        uint64_t ttl;
        for (uint32_t i = 0; i < items_size; i++)
        {
            scan_next_closure->GetItem(i, key, value, ts, ttl);
            LOG_IF(FATAL, key.size() <= fetch_data->engine_prefix_len_)
                << "key size is less than engine prefix len, key : " << key
                << ", engine prefix len: " << fetch_data->engine_prefix_len_;
            fetch_data->dbnames_->emplace_back(
                key.substr(fetch_data->engine_prefix_len_));
            if (i == items_size - 1)
            {
                fetch_data->start_key_ = std::move(key);
            }
        }

        if (items_size < scan_next_closure->BatchSize())
        {
            // has no more data, notify.
            fetch_data->Result().set_error_code(result.error_code());
            fetch_data->Result().set_error_msg(result.error_msg());

            fetch_data->Notify();
            return;
        }
        else
        {
            // has more data, continue to scan.
            fetch_data->session_id_ = scan_next_closure->SessionId();
            client.ScanNext(kv_database_catalogs_name,
                            0,
                            scan_next_closure->ShardId(),
                            fetch_data->start_key_,
                            fetch_data->end_key_,
                            fetch_data->session_id_,
                            true,
                            false,
                            false,
                            true,
                            scan_next_closure->BatchSize(),
                            nullptr,
                            fetch_data,
                            &FetchAllDatabaseCallback);
        }
    }
}

void DiscoverAllTableNamesCallback(void *data,
                                   ::google::protobuf::Closure *closure,
                                   DataStoreServiceClient &client,
                                   const remote::CommonResult &result)
{
    DiscoverAllTableNamesCallbackData *fetch_data =
        static_cast<DiscoverAllTableNamesCallbackData *>(data);

    ScanNextClosure *scan_next_closure =
        static_cast<ScanNextClosure *>(closure);
    auto err_code = result.error_code();
    if (err_code != remote::DataStoreError::NO_ERROR)
    {
        DLOG(INFO) << "DiscoverAllTableNamesCallback, error_code:" << err_code
                   << ", error_msg: " << result.error_msg();
        fetch_data->Result().set_error_code(result.error_code());
        fetch_data->Result().set_error_msg(result.error_msg());

        fetch_data->Notify();
        return;
    }
    else
    {
        uint32_t items_size = scan_next_closure->ItemsSize();
        std::string key;
        std::string value;
        uint64_t ts;
        uint64_t ttl;
        for (uint32_t i = 0; i < items_size; i++)
        {
            scan_next_closure->GetItem(i, key, value, ts, ttl);
            if (i == items_size - 1)
            {
                fetch_data->start_key_ = key;
            }
            if (key == txservice::Sequences::table_name_sv_)
            {
                continue;
            }
            fetch_data->table_names_->emplace_back(
                key.substr(fetch_data->engine_prefix_len_));
        }

        if (items_size < scan_next_closure->BatchSize())
        {
            // has no more data, notify.
            fetch_data->Result().set_error_code(result.error_code());
            fetch_data->Result().set_error_msg(result.error_msg());

            fetch_data->Notify();
            return;
        }
        else
        {
            // has more data, continue to scan.
            fetch_data->session_id_ = scan_next_closure->SessionId();
            client.ScanNext(kv_table_catalogs_name,
                            0,
                            scan_next_closure->ShardId(),
                            fetch_data->start_key_,
                            fetch_data->end_key_,
                            fetch_data->session_id_,
                            true,
                            false,
                            false,
                            true,
                            scan_next_closure->BatchSize(),
                            nullptr,
                            fetch_data,
                            &DiscoverAllTableNamesCallback);
        }
    }
}

void FetchTableRangesCallback(void *data,
                              ::google::protobuf::Closure *closure,
                              DataStoreServiceClient &client,
                              const remote::CommonResult &result)
{
    txservice::FetchTableRangesCc *fetch_range_cc =
        static_cast<txservice::FetchTableRangesCc *>(data);

    ScanNextClosure *scan_next_closure =
        static_cast<ScanNextClosure *>(closure);
    auto err_code = result.error_code();
    if (err_code != remote::DataStoreError::NO_ERROR)
    {
        DLOG(INFO) << "FetchTableRangesCallback, error_code:" << err_code
                   << ", error_msg: " << result.error_msg();

        int32_t remaining = 0;
        int error_code = 0;
        {
            // Record the first error code and update remaining_partitions_
            // in a threadsafe manner.
            std::unique_lock<bthread::Mutex> lk(fetch_range_cc->finish_mux_);
            if (fetch_range_cc->error_code_ == 0)
            {
                fetch_range_cc->error_code_ =
                    static_cast<int>(txservice::CcErrorCode::DATA_STORE_ERR);
            }

            remaining = --fetch_range_cc->remaining_partitions_;
            error_code = fetch_range_cc->error_code_;
        }
        if (remaining == 0)
        {
            // release lock before SetFinish
            fetch_range_cc->SetFinish(error_code);
        }
    }
    else
    {
        txservice::LocalCcShards *shards =
            txservice::Sharder::Instance().GetLocalCcShards();
        std::unique_lock<std::mutex> heap_lk(shards->table_ranges_heap_mux_);
        bool is_override_thd = mi_is_override_thread();
        mi_threadid_t prev_thd =
            mi_override_thread(shards->GetTableRangesHeapThreadId());
        mi_heap_t *prev_heap =
            mi_heap_set_default(shards->GetTableRangesHeap());

#if defined(WITH_JEMALLOC)
        uint32_t prev_arena;
        txservice::JemallocArenaSwitcher::ReadCurrentArena(prev_arena);
        // override arena id
        auto table_range_arena_id = shards->GetTableRangesArenaId();
        txservice::JemallocArenaSwitcher::SwitchToArena(table_range_arena_id);
#endif

        auto catalog_factory =
            client.GetCatalogFactory(fetch_range_cc->table_name_.Engine());
        assert(catalog_factory != nullptr);

        uint32_t items_size = scan_next_closure->ItemsSize();
        std::string key;
        std::string value;
        uint64_t ts;
        uint64_t ttl;

        std::string_view table_name_sv =
            fetch_range_cc->table_name_.StringView();

        std::vector<txservice::InitRangeEntry> range_vec;

        for (uint32_t i = 0; i < items_size; i++)
        {
            scan_next_closure->GetItem(i, key, value, ts, ttl);
            assert(value.size() ==
                   (sizeof(int32_t) + sizeof(uint64_t) + sizeof(uint64_t) +
                    sizeof(uint32_t) + sizeof(int32_t)));
            const char *buf = value.data();
            int32_t partition_id = *(reinterpret_cast<const int32_t *>(buf));
            buf += sizeof(partition_id);
            uint64_t range_version = *(reinterpret_cast<const uint64_t *>(buf));
            buf += sizeof(range_version);
            uint64_t slice_version = *(reinterpret_cast<const uint64_t *>(buf));
            buf += sizeof(slice_version);
            // Skip the slice segment count.
            buf += sizeof(uint32_t);
            int32_t range_size = *(reinterpret_cast<const int32_t *>(buf));

            std::string_view start_key_sv(
                key.data() + (table_name_sv.size() + KEY_SEPARATOR.size()),
                key.size() - table_name_sv.size() - KEY_SEPARATOR.size());

            // If the key is 0x00, it means that the key is NegativeInfinity.
            // (see EloqKey::PackedNegativeInfinity)
            if (start_key_sv.size() > 1 || start_key_sv[0] != 0x00)
            {
                txservice::TxKey start_key = catalog_factory->CreateTxKey(
                    start_key_sv.data(), start_key_sv.size());
                range_vec.emplace_back(std::move(start_key),
                                       partition_id,
                                       range_version,
                                       range_size);
            }
            else
            {
                range_vec.emplace_back(catalog_factory->NegativeInfKey(),
                                       partition_id,
                                       range_version,
                                       range_size);
            }
        }

        mi_heap_set_default(prev_heap);
        if (is_override_thd)
        {
            mi_override_thread(prev_thd);
        }
        else
        {
            mi_restore_default_thread_id();
        }

#if defined(WITH_JEMALLOC)
        txservice::JemallocArenaSwitcher::SwitchToArena(prev_arena);
#endif
        heap_lk.unlock();

        const int32_t kv_part_id = scan_next_closure->PartitionId();
        fetch_range_cc->AppendTableRanges(kv_part_id, std::move(range_vec));

        if (items_size < scan_next_closure->BatchSize())
        {
            // This KV partition has no more data.
            int32_t remaining = 0;
            int error_code = 0;
            {
                std::unique_lock<bthread::Mutex> lk(
                    fetch_range_cc->finish_mux_);
                remaining = --fetch_range_cc->remaining_partitions_;
                error_code = fetch_range_cc->error_code_;
                if (remaining > 0)
                {
                    // not the last partition, nothing more to do
                    return;
                }
            }

            // All partitions completed (remaining == 0).
            if (fetch_range_cc->EmptyRanges())
            {
                // When ddl_skip_kv_ is enabled and the range entry is not
                // physically ready, initializes the original range from
                // negative infinity to positive infinity.
                std::vector<txservice::InitRangeEntry> default_ranges;
                default_ranges.emplace_back(
                    catalog_factory->NegativeInfKey(),
                    txservice::Sequences::InitialRangePartitionIdOf(
                        fetch_range_cc->table_name_),
                    1);
                // Use kv_part_id 0 for the synthetic default range bucket.
                fetch_range_cc->AppendTableRanges(0, std::move(default_ranges));
            }

            fetch_range_cc->Merge();

            fetch_range_cc->SetFinish(error_code);
        }
        else
        {
            // This KV partition still has more data, continue scanning it.
            auto &scan_state =
                fetch_range_cc->partition_scan_states_.at(kv_part_id);

            scan_state.kv_session_id_ = scan_next_closure->SessionId();
            scan_state.kv_start_key_.clear();
            scan_state.kv_start_key_.append(key);

            client.ScanNext(kv_range_table_name,
                            kv_part_id,
                            scan_next_closure->ShardId(),
                            scan_state.kv_start_key_,
                            scan_state.kv_end_key_,
                            scan_state.kv_session_id_,
                            true,
                            false,
                            false,
                            true,
                            100,
                            nullptr,
                            fetch_range_cc,
                            &FetchTableRangesCallback);
        }
    }
}

void FetchRangeSizeCallback(void *data,
                            ::google::protobuf::Closure *closure,
                            DataStoreServiceClient &client,
                            const remote::CommonResult &result)
{
    txservice::FetchTableRangeSizeCc *fetch_range_size_cc =
        static_cast<txservice::FetchTableRangeSizeCc *>(data);

    if (result.error_code() == remote::DataStoreError::KEY_NOT_FOUND)
    {
        fetch_range_size_cc->store_range_size_ = 0;
        fetch_range_size_cc->SetFinish(
            static_cast<uint32_t>(txservice::CcErrorCode::NO_ERROR));
    }
    else if (result.error_code() != remote::DataStoreError::NO_ERROR)
    {
        LOG(ERROR) << "Fetch range size failed with error code: "
                   << result.error_code();
        fetch_range_size_cc->SetFinish(
            static_cast<uint32_t>(txservice::CcErrorCode::DATA_STORE_ERR));
    }
    else
    {
        ReadClosure *read_closure = static_cast<ReadClosure *>(closure);
        std::string_view read_val = read_closure->Value();
        assert(read_closure->TableName() == kv_range_table_name);
        assert(read_val.size() ==
               (sizeof(int32_t) + sizeof(uint64_t) + sizeof(uint64_t) +
                sizeof(uint32_t) + sizeof(int32_t)));
        const char *buf = read_val.data();
        buf += read_val.size() - sizeof(int32_t);
        fetch_range_size_cc->store_range_size_ =
            *reinterpret_cast<const int32_t *>(buf);

        fetch_range_size_cc->SetFinish(
            static_cast<uint32_t>(txservice::CcErrorCode::NO_ERROR));
    }
}

void FetchRangeSlicesCallback(void *data,
                              ::google::protobuf::Closure *closure,
                              DataStoreServiceClient &client,
                              const remote::CommonResult &result)
{
    txservice::FetchRangeSlicesReq *fetch_req =
        static_cast<txservice::FetchRangeSlicesReq *>(data);

    ReadClosure *read_closure = static_cast<ReadClosure *>(closure);

    std::string_view read_val = read_closure->Value();
    txservice::NodeGroupId ng_id = fetch_req->cc_ng_id_;

    if (fetch_req->SegmentCnt() == 0U)
    {
        // step-1: fetched range info.
        if (result.error_code() == remote::DataStoreError::KEY_NOT_FOUND)
        {
            // Failed to read range info.
            assert(false);
            // This should only happen if ddl_skip_kv_ is true.
            fetch_req->slice_info_.emplace_back(
                txservice::TxKey(), 0, txservice::SliceStatus::PartiallyCached);
            fetch_req->SetFinish(txservice::CcErrorCode::NO_ERROR);
            txservice::Sharder::Instance().UnpinNodeGroupData(ng_id);
            return;
        }
        else if (result.error_code() != remote::DataStoreError::NO_ERROR)
        {
            // The read failed, e.g. the shard's node is restarting and brpc
            // holds it down until its health check reconnects. The waiting
            // requests fail with DATA_STORE_ERR and their callers retry.
            LOG(ERROR) << "Fetch range slices failed, error: "
                       << static_cast<int>(result.error_code()) << " "
                       << result.error_msg() << "; the requests retry";
            fetch_req->SetFinish(txservice::CcErrorCode::DATA_STORE_ERR);
            txservice::Sharder::Instance().UnpinNodeGroupData(ng_id);
            return;
        }
        else
        {
            assert(read_closure->TableName() == kv_range_table_name);
            assert(read_val.size() ==
                   (sizeof(int32_t) + sizeof(uint64_t) + sizeof(uint64_t) +
                    sizeof(uint32_t) + sizeof(int32_t)));
            const char *buf = read_val.data();
            int32_t range_partition_id =
                *(reinterpret_cast<const int32_t *>(buf));
            buf += sizeof(range_partition_id);
            uint64_t range_version = *(reinterpret_cast<const uint64_t *>(buf));
            buf += sizeof(range_version);
            uint64_t slice_version = *(reinterpret_cast<const uint64_t *>(buf));
            buf += sizeof(slice_version);
            uint32_t segment_cnt = *(reinterpret_cast<const uint32_t *>(buf));

            assert(range_version == fetch_req->range_entry_->Version());
            assert(range_partition_id ==
                   fetch_req->range_entry_->GetRangeInfo()->PartitionId());

            if (segment_cnt == 0)
            {
                assert(fetch_req->slice_info_.empty());
                // New Table, only has range info , no slice info.
                fetch_req->slice_info_.emplace_back(
                    txservice::TxKey(),
                    0,
                    txservice::SliceStatus::PartiallyCached);
                fetch_req->SetFinish(txservice::CcErrorCode::NO_ERROR);
                txservice::Sharder::Instance().UnpinNodeGroupData(ng_id);
                return;
            }
            else
            {
                assert(slice_version > 0);
                fetch_req->SetSliceVersion(slice_version);
                fetch_req->SetSegmentCnt(segment_cnt);
                fetch_req->SetCurrentSegmentId(0);

                fetch_req->kv_start_key_ =
                    client.EncodeRangeSliceKey(fetch_req->table_name_,
                                               range_partition_id,
                                               fetch_req->CurrentSegmentId());

                client.Read(kv_range_slices_table_name,
                            fetch_req->kv_partition_id_,
                            read_closure->ShardId(),
                            fetch_req->kv_start_key_,
                            fetch_req,
                            &FetchRangeSlicesCallback);
            }
        }
    }
    else
    {
        if (result.error_code() == remote::DataStoreError::KEY_NOT_FOUND)
        {
            assert(false);
            // Only read partial range slices info. Caller should retry.
            LOG(ERROR) << "Fetch range slices failed: Partial result, keep "
                          "retring";
            fetch_req->SetFinish(txservice::CcErrorCode::DATA_STORE_ERR);
            txservice::Sharder::Instance().UnpinNodeGroupData(ng_id);
            return;
        }
        else if (result.error_code() != remote::DataStoreError::NO_ERROR)
        {
            // Only read partial range slices info. Caller should retry.
            LOG(ERROR) << "Fetch range slices failed: Partial result, keep "
                          "retring";
            fetch_req->SetFinish(txservice::CcErrorCode::DATA_STORE_ERR);
            txservice::Sharder::Instance().UnpinNodeGroupData(ng_id);
            return;
        }
        else
        {
            uint32_t segment_id = fetch_req->CurrentSegmentId();
            const char *buf = read_val.data();
            size_t offset = 0;
            uint64_t slice_version = *(reinterpret_cast<const uint64_t *>(buf));
            buf += sizeof(slice_version);
            offset += sizeof(slice_version);

            txservice::LocalCcShards *shards =
                txservice::Sharder::Instance().GetLocalCcShards();
            std::unique_lock<std::mutex> heap_lk(
                shards->table_ranges_heap_mux_);
            bool is_override_thd = mi_is_override_thread();
            mi_threadid_t prev_thd =
                mi_override_thread(shards->GetTableRangesHeapThreadId());
            mi_heap_t *prev_heap =
                mi_heap_set_default(shards->GetTableRangesHeap());

#if defined(WITH_JEMALLOC)
            uint32_t prev_arena;
            txservice::JemallocArenaSwitcher::ReadCurrentArena(prev_arena);
            // override arena id
            auto table_range_arena_id = shards->GetTableRangesArenaId();
            txservice::JemallocArenaSwitcher::SwitchToArena(
                table_range_arena_id);
#endif

            auto catalog_factory =
                client.GetCatalogFactory(fetch_req->table_name_.Engine());
            assert(catalog_factory != nullptr);

            while (offset < read_val.size())
            {
                uint32_t key_len = *(reinterpret_cast<const uint32_t *>(buf));
                buf += sizeof(uint32_t);

                txservice::TxKey tx_key =
                    catalog_factory->CreateTxKey(buf, key_len);
                buf += key_len;

                uint32_t slice_size =
                    *(reinterpret_cast<const uint32_t *>(buf));
                buf += sizeof(uint32_t);

                fetch_req->slice_info_.emplace_back(
                    std::move(tx_key),
                    slice_size,
                    txservice::SliceStatus::PartiallyCached);

                offset += (sizeof(uint32_t) + key_len + sizeof(uint32_t));
            }

            mi_heap_set_default(prev_heap);
            if (is_override_thd)
            {
                mi_override_thread(prev_thd);
            }
            else
            {
                mi_restore_default_thread_id();
            }
#if defined(WITH_JEMALLOC)
            txservice::JemallocArenaSwitcher::SwitchToArena(prev_arena);
#endif
            heap_lk.unlock();

            segment_id++;
            if (segment_id == fetch_req->SegmentCnt())
            {
                // All segments are fetched.
                fetch_req->SetFinish(txservice::CcErrorCode::NO_ERROR);
                txservice::Sharder::Instance().UnpinNodeGroupData(ng_id);
                return;
            }

            fetch_req->SetCurrentSegmentId(segment_id);
            client.UpdateEncodedRangeSliceKey(fetch_req->kv_start_key_,
                                              fetch_req->CurrentSegmentId());

            client.Read(kv_range_slices_table_name,
                        fetch_req->kv_partition_id_,
                        read_closure->ShardId(),
                        fetch_req->kv_start_key_,
                        fetch_req,

                        &FetchRangeSlicesCallback);
        }
    }
}

void FetchCurrentTableStatsCallback(void *data,
                                    ::google::protobuf::Closure *closure,
                                    DataStoreServiceClient &client,
                                    const remote::CommonResult &result)
{
    auto *read_closure = static_cast<ReadClosure *>(closure);
    auto *fetch_cc = static_cast<txservice::FetchTableStatisticsCc *>(data);
    auto err_code = result.error_code();
    if (err_code == remote::DataStoreError::KEY_NOT_FOUND)
    {
        // empty statistics
        fetch_cc->SetFinish(0);
    }
    else if (err_code != remote::DataStoreError::NO_ERROR)
    {
        fetch_cc->SetFinish(
            static_cast<int>(txservice::CcErrorCode::DATA_STORE_ERR));
    }
    else
    {
        const std::string &val = read_closure->ValueString();
        uint64_t ckpt_version = std::stoull(val);
        fetch_cc->SetCurrentVersion(ckpt_version);
        fetch_cc->StoreHandler()->FetchTableStatistics(fetch_cc->CatalogName(),
                                                       fetch_cc);
    }
}

void FetchTableStatsCallback(void *data,
                             ::google::protobuf::Closure *closure,
                             DataStoreServiceClient &client,
                             const remote::CommonResult &result)
{
    txservice::FetchTableStatisticsCc *fetch_cc =
        static_cast<txservice::FetchTableStatisticsCc *>(data);
    ScanNextClosure *scan_next_closure =
        static_cast<ScanNextClosure *>(closure);
    auto err_code = result.error_code();

    if (err_code != remote::DataStoreError::NO_ERROR)
    {
        DLOG(INFO) << "FetchTableStatsCallback, error_code:" << err_code
                   << ", error_msg: " << result.error_msg();

        fetch_cc->SetFinish(
            static_cast<int>(txservice::CcErrorCode::DATA_STORE_ERR));
        return;
    }
    else
    {
        std::string key;
        std::string value;
        uint64_t ts;
        uint64_t ttl;
        uint32_t items_size = scan_next_closure->ItemsSize();
        fetch_cc->kv_session_id_ = scan_next_closure->SessionId();
        assert(items_size <= 1);
        if (items_size == 1)
        {
            scan_next_closure->GetItem(0, key, value, ts, ttl);

            auto &base_table_name = fetch_cc->CatalogName();
            std::string_view base_table_sv = base_table_name.StringView();
            size_t offset =
                base_table_sv.size() + sizeof(uint64_t) + sizeof(uint32_t);

            std::string indexname_str = key.substr(offset);

            const char *value_buf = value.data();
            size_t value_size = value.size();
            offset = 0;
            uint8_t indextype_val =
                *(reinterpret_cast<const uint8_t *>(value_buf));
            offset += sizeof(uint8_t);
            auto indextype = static_cast<txservice::TableType>(indextype_val);
            txservice::TableName indexname(std::move(indexname_str),
                                           indextype,
                                           fetch_cc->CatalogName().Engine());

            uint64_t records_cnt =
                *(reinterpret_cast<const uint64_t *>(value_buf + offset));
            offset += sizeof(uint64_t);
            if (records_cnt > 0)
            {
                fetch_cc->SetRecords(indexname, records_cnt);
            }
            std::vector<txservice::TxKey> samplekeys;

            auto catalog_factory =
                client.GetCatalogFactory(fetch_cc->CatalogName().Engine());
            assert(catalog_factory != nullptr);

            while (offset < value_size)
            {
                uint32_t samplekey_len =
                    *(reinterpret_cast<const uint32_t *>(value_buf + offset));
                offset += sizeof(uint32_t);

                txservice::TxKey samplekey = catalog_factory->CreateTxKey(
                    value_buf + offset, samplekey_len);
                offset += samplekey_len;
                samplekeys.emplace_back(std::move(samplekey));
            }
            fetch_cc->SamplePoolMergeFrom(indexname, std::move(samplekeys));

            // continue to scan
            fetch_cc->kv_start_key_ = std::move(key);
            client.ScanNext(kv_table_statistics_name,
                            fetch_cc->kv_partition_id_,
                            scan_next_closure->ShardId(),
                            fetch_cc->kv_start_key_,
                            fetch_cc->kv_end_key_,
                            fetch_cc->kv_session_id_,
                            true,
                            false,
                            false,
                            true,
                            1,
                            nullptr,
                            fetch_cc,
                            &FetchTableStatsCallback);
        }
        else
        {
            // has no more data, notify.

            fetch_cc->SetFinish(0);
            return;
        }
    }
}

void LoadRangeSliceCallback(void *data,
                            ::google::protobuf::Closure *closure,
                            DataStoreServiceClient &client,
                            const remote::CommonResult &result)
{
    assert(data != nullptr);
    auto *fill_store_slice_req =
        static_cast<txservice::FillStoreSliceCc *>(data);
    ScanNextClosure *scan_next_closure =
        static_cast<ScanNextClosure *>(closure);

    if (result.error_code() != EloqDS::remote::DataStoreError::NO_ERROR)
    {
        LOG(ERROR) << "DataStoreHandler: Failed to do LoadRangeSlice. "
                   << result.error_msg();
        fill_store_slice_req->SetKvFinish(false);
        txservice::Sharder::Instance().UnpinNodeGroupData(
            fill_store_slice_req->NodeGroup());
        return;
    }

    // Process records from this batch
    const txservice::TableName &table_name = fill_store_slice_req->TblName();
    uint32_t items_size = scan_next_closure->ItemsSize();

    auto catalog_factory = client.GetCatalogFactory(table_name.Engine());
    assert(catalog_factory != nullptr);

    std::string key_str, value_str;
    uint64_t ts, ttl;
    uint64_t snapshot_ts = fill_store_slice_req->SnapshotTs();
    for (uint32_t i = 0; i < items_size; i++)
    {
        scan_next_closure->GetItem(i, key_str, value_str, ts, ttl);
        bool is_deleted = false;
        std::unique_ptr<txservice::TxRecord> record = nullptr;
        if (table_name.Engine() == txservice::TableEngine::EloqKv)
        {
            // Hash partition
            record = catalog_factory->CreateTxRecord();
            txservice::TxObject *tx_object =
                reinterpret_cast<txservice::TxObject *>(record.get());
            size_t offset = 0;
            record = tx_object->DeserializeObject(value_str.data(), offset);
        }
        else
        {
            // Range partition
            size_t offset = 0;
            is_deleted = false;

            if (!DataStoreServiceClient::DeserializeTxRecordStr(
                    value_str, is_deleted, offset))
            {
                LOG(ERROR) << "DataStoreServiceClient::LoadRangeSliceCallback: "
                              "Failed to decode is_deleted. txkey: "
                           << key_str;
                assert(false);
                std::abort();
            }

            if ((snapshot_ts == 0 && is_deleted) ||
                (snapshot_ts > 0 && snapshot_ts > ts && is_deleted))
            {
                // if it is not a snapshot read, there is no need to return
                // deleted keys.
                // If it is a snapshot read and the latest version is newer than
                // snapshot read ts, we need to backfill deleted key since there
                // might be visible archive version of this key for snapshot ts.
                // The caller will decide if reading archive table is necessary
                // based on the deleted key version.
                if (i == items_size - 1 &&
                    scan_next_closure->ItemsSize() == 1000)
                {
                    // Record the last key of the current batch as the start key
                    // of the next batch. kv_start_key_ is a string view, so we
                    // need to create a new TxKey object as its owner.
                    txservice::TxKey key = catalog_factory->CreateTxKey(
                        key_str.data(), key_str.size());
                    fill_store_slice_req->kv_start_key_ =
                        std::string_view(key.Data(), key.Size());
                    fill_store_slice_req->kv_start_key_owner_ = std::move(key);
                }
                continue;
            }

            record = catalog_factory->CreateTxRecord();
            if (!is_deleted)
            {
                record->Deserialize(value_str.data(), offset);
            }
        }

        txservice::TxKey key =
            catalog_factory->CreateTxKey(key_str.data(), key_str.size());
        if (i == items_size - 1 && scan_next_closure->ItemsSize() == 1000)
        {
            // Record the last key of the current batch as the start key of the
            // next batch.
            fill_store_slice_req->kv_start_key_ =
                std::string_view(key.Data(), key.Size());
        }
        fill_store_slice_req->AddDataItem(
            std::move(key), std::move(record), ts, is_deleted);
    }

    fill_store_slice_req->kv_session_id_ = scan_next_closure->GetSessionId();
    if (scan_next_closure->ItemsSize() == 1000)
    {
        // has more data, continue to scan.
        client.ScanNext(*fill_store_slice_req->kv_table_name_,
                        fill_store_slice_req->kv_partition_id_,
                        scan_next_closure->ShardId(),
                        fill_store_slice_req->kv_start_key_,
                        fill_store_slice_req->kv_end_key_,
                        fill_store_slice_req->kv_session_id_,
                        true,
                        false,  // include start_key
                        false,  // include end_key
                        true,   // scan forward
                        1000,
                        nullptr,
                        fill_store_slice_req,
                        &LoadRangeSliceCallback);
    }
    else
    {
        fill_store_slice_req->SetKvFinish(true);
        txservice::Sharder::Instance().UnpinNodeGroupData(
            fill_store_slice_req->NodeGroup());
    }
}

void FetchArchivesCallback(void *data,
                           ::google::protobuf::Closure *closure,
                           DataStoreServiceClient &client,
                           const remote::CommonResult &result)
{
    FetchArchivesCallbackData *fetch_data =
        static_cast<FetchArchivesCallbackData *>(data);
    ScanNextClosure *scan_next_closure =
        static_cast<ScanNextClosure *>(closure);
    auto err_code = result.error_code();

    if (err_code != remote::DataStoreError::NO_ERROR)
    {
        DLOG(INFO) << "FetchArchivesCallback, error_code:" << err_code
                   << ", error_msg: " << result.error_msg();
        fetch_data->Result().set_error_code(result.error_code());
        fetch_data->Result().set_error_msg(result.error_msg());
        fetch_data->Notify();
        return;
    }

    uint32_t items_size = scan_next_closure->ItemsSize();
    std::string archive_key;
    std::string archive_value;
    uint64_t commit_ts;
    uint64_t ttl;

    for (uint32_t i = 0; i < items_size; i++)
    {
        scan_next_closure->GetItem(
            i, archive_key, archive_value, commit_ts, ttl);
        fetch_data->archive_values_.emplace_back(std::move(archive_value));
        fetch_data->archive_commit_ts_.emplace_back(commit_ts);
    }
    // set the start key of next scan batch
    fetch_data->start_key_ = std::move(archive_key);

    if (items_size < scan_next_closure->BatchSize() ||
        items_size >= fetch_data->limit_)
    {
        // has no more data, notify
        fetch_data->Result().set_error_code(remote::DataStoreError::NO_ERROR);
        fetch_data->Notify();
    }
    else
    {
        client.ScanNext(fetch_data->kv_table_name_,
                        fetch_data->partition_id_,
                        scan_next_closure->ShardId(),
                        fetch_data->start_key_,
                        fetch_data->end_key_,
                        scan_next_closure->SessionId(),
                        true,
                        false,
                        false,
                        fetch_data->scan_forward_,
                        fetch_data->batch_size_,
                        nullptr,
                        fetch_data,
                        &FetchArchivesCallback);
    }
}

void FetchRecordArchivesCallback(void *data,
                                 ::google::protobuf::Closure *closure,
                                 DataStoreServiceClient &client,
                                 const remote::CommonResult &result)
{
    txservice::FetchRecordCc *fetch_cc =
        static_cast<txservice::FetchRecordCc *>(data);

    ScanNextClosure *scan_next_closure =
        static_cast<ScanNextClosure *>(closure);
    auto err_code = result.error_code();

    if (err_code != remote::DataStoreError::NO_ERROR)
    {
        assert(err_code != remote::DataStoreError::KEY_NOT_FOUND);
        DLOG(INFO) << "FetchRecordArchivesCallback, error_code:" << err_code
                   << ", error_msg: " << result.error_msg();
        fetch_cc->SetFinish(
            static_cast<int>(txservice::CcErrorCode::DATA_STORE_ERR));
        return;
    }

    uint32_t items_size = scan_next_closure->ItemsSize();
    DLOG(INFO) << "FetchRecordArchivesCallback, items_size:" << items_size;
    std::string archive_key;
    std::string archive_value;
    uint64_t commit_ts;
    uint64_t ttl;

    if (fetch_cc->archive_records_ == nullptr)
    {
        fetch_cc->archive_records_ = std::make_unique<std::vector<
            std::tuple<uint64_t, txservice::RecordStatus, std::string>>>();
    }
    auto &archive_records = *fetch_cc->archive_records_;

    archive_records.reserve(archive_records.size() + items_size);
    for (uint32_t i = 0; i < items_size; i++)
    {
        scan_next_closure->GetItem(
            i, archive_key, archive_value, commit_ts, ttl);
        // parse archive_value
        bool is_deleted = false;
        size_t value_offset = 0;
        client.DecodeArchiveValue(archive_value, is_deleted, value_offset);
        if (is_deleted)
        {
            archive_records.emplace_back(
                commit_ts, txservice::RecordStatus::Deleted, "");
        }
        else
        {
            std::string record_str(archive_value.data() + value_offset,
                                   archive_value.size() - value_offset);
            assert(record_str.size() > 0);
            archive_records.emplace_back(commit_ts,
                                         txservice::RecordStatus::Normal,
                                         std::move(record_str));
        }
    }

    if (scan_next_closure->BatchSize() == 1 &&
        !scan_next_closure->ScanForward())
    {
        if (items_size == 0)
        {
            // Not found the visible archive version in the archives table.
            assert(archive_records.size() == 0);
            archive_records.emplace_back(
                1U, txservice::RecordStatus::Deleted, "");

            fetch_cc->kv_start_key_ = client.EncodeArchiveKey(
                fetch_cc->kv_table_name_,
                std::string_view(fetch_cc->tx_key_.Data(),
                                 fetch_cc->tx_key_.Size()),
                EloqShare::host_to_big_endian(1U));
        }
        else
        {
            fetch_cc->kv_start_key_ = std::move(archive_key);
        }

        // Fetched the visible version, next scan is fetching all the
        // archives whose commit_ts is bigger than the visible version.
        fetch_cc->kv_end_key_ =
            client.EncodeArchiveKey(fetch_cc->kv_table_name_,
                                    std::string_view(fetch_cc->tx_key_.Data(),
                                                     fetch_cc->tx_key_.Size()),
                                    EloqShare::host_to_big_endian(UINT64_MAX));

        fetch_cc->kv_session_id_.clear();

        client.ScanNext(kv_mvcc_archive_name,
                        fetch_cc->partition_id_,
                        scan_next_closure->ShardId(),
                        fetch_cc->kv_start_key_,
                        fetch_cc->kv_end_key_,
                        fetch_cc->kv_session_id_,
                        true,
                        false,
                        false,
                        true,
                        100,
                        nullptr,
                        fetch_cc,
                        &FetchRecordArchivesCallback);
    }
    else if (items_size < scan_next_closure->BatchSize())
    {
        assert(archive_records.size() > 0);
        fetch_cc->SetFinish(0);
    }
    else
    {
        // set the start key of next scan batch
        fetch_cc->kv_start_key_ = std::move(archive_key);
        fetch_cc->kv_session_id_ = scan_next_closure->SessionId();

        client.ScanNext(kv_mvcc_archive_name,
                        fetch_cc->partition_id_,
                        scan_next_closure->ShardId(),
                        fetch_cc->kv_start_key_,
                        fetch_cc->kv_end_key_,
                        fetch_cc->kv_session_id_,
                        true,
                        false,
                        false,
                        true,
                        100,
                        nullptr,
                        fetch_cc,
                        &FetchRecordArchivesCallback);
    }
}

void FetchSnapshotArchiveCallback(void *data,
                                  ::google::protobuf::Closure *closure,
                                  DataStoreServiceClient &client,
                                  const remote::CommonResult &result)
{
    txservice::FetchSnapshotCc *fetch_cc =
        static_cast<txservice::FetchSnapshotCc *>(data);
    ScanNextClosure *scan_next_closure =
        static_cast<ScanNextClosure *>(closure);
    auto err_code = result.error_code();

    if (err_code != remote::DataStoreError::NO_ERROR)
    {
        assert(err_code != remote::DataStoreError::KEY_NOT_FOUND);
        DLOG(INFO) << "FetchSnapshotArchiveCallback, error_code:" << err_code
                   << ", error_msg: " << result.error_msg();
        fetch_cc->SetFinish(
            static_cast<int>(txservice::CcErrorCode::DATA_STORE_ERR));
        return;
    }

    uint32_t items_size = scan_next_closure->ItemsSize();
    DLOG(INFO) << "FetchSnapshotArchiveCallback, items_size:" << items_size;

    if (items_size == 1)
    {
        std::string archive_key;
        std::string archive_value;
        uint64_t commit_ts;
        uint64_t ttl;
        assert(items_size <= 1);

        scan_next_closure->GetItem(
            0, archive_key, archive_value, commit_ts, ttl);

        // parse archive_value
        bool is_deleted = false;
        size_t value_offset = 0;
        client.DecodeArchiveValue(archive_value, is_deleted, value_offset);
        if (is_deleted)
        {
            fetch_cc->rec_ts_ = commit_ts;
            fetch_cc->rec_status_ = txservice::RecordStatus::Deleted;
        }
        else
        {
            fetch_cc->rec_str_.assign(archive_value.data() + value_offset,
                                      archive_value.size() - value_offset);
            fetch_cc->rec_ts_ = commit_ts;
            fetch_cc->rec_status_ = txservice::RecordStatus::Normal;
        }
    }
    else
    {
        // Not found the visible archive version in the archives table.
        fetch_cc->rec_ts_ = 1U;
        fetch_cc->rec_status_ = txservice::RecordStatus::Deleted;
    }

    fetch_cc->SetFinish(0);
}

void CreateSnapshotForBackupCallback(void *data,
                                     ::google::protobuf::Closure *closure,
                                     DataStoreServiceClient &client,
                                     const remote::CommonResult &result)
{
    auto *backup_callback_data =
        static_cast<CreateSnapshotForBackupCallbackData *>(data);
    auto *backup_closure =
        static_cast<CreateSnapshotForBackupClosure *>(closure);

    backup_callback_data->Result().set_error_code(result.error_code());
    backup_callback_data->Result().set_error_msg(result.error_msg());

    bool is_local_request = backup_closure->IsLocalRequest();

    if (result.error_code() != remote::DataStoreError::NO_ERROR)
    {
        LOG(ERROR) << "DataStoreHandler: Failed to do CreateSnapshotForBackup. "
                   << result.error_msg();
    }
    else
    {
        if (!is_local_request)
        {
            backup_callback_data->backup_files_->swap(
                *backup_closure->BackupFiles());
        }
    }

    backup_callback_data->Notify();
}

bool PartitionFlushState::GetNextBatch(PartitionBatchRequest &batch)
{
    std::unique_lock<bthread::Mutex> lk(mux);
    if (pending_batches.empty())
    {
        return false;
    }
    batch = std::move(pending_batches.front());
    pending_batches.pop();
    return true;
}

void PartitionFlushState::AddCkptTsEntry(const txservice::DataSyncTask *task,
                                         size_t core_idx,
                                         txservice::LruEntry *cce,
                                         uint64_t commit_ts,
                                         size_t post_flush_size,
                                         txservice::FlushRecord *record)
{
    assert(task != nullptr);
    if (ckpt_ts_task_ == nullptr)
    {
        ckpt_ts_task_ = task;
    }
    else
    {
        // PutAllImpl removes lower-term records before batch preparation, so a
        // partition must never mix publication metadata from different terms.
        assert(ckpt_ts_task_->node_group_id_ == task->node_group_id_);
        assert(ckpt_ts_task_->node_group_term_ == task->node_group_term_);
        assert(ckpt_ts_task_->table_name_ == task->table_name_);
    }
    BatchRecords &batch = batch_records_.back();
    if (record != nullptr)
    {
        batch.charged_mem_bytes_ += record->FlushSize();
    }
    batch.ckpt_ts_entries_[core_idx].emplace_back(
        cce, commit_ts, post_flush_size, record);
}

void PartitionFlushState::ArmCkptTsUpdates(SyncPutAllData *sync_putall)
{
    assert(sync_putall != nullptr);
    for (BatchRecords &batch : batch_records_)
    {
        if (batch.ckpt_ts_entries_.empty())
        {
            continue;
        }
        assert(ckpt_ts_task_ != nullptr);
        batch.ckpt_ts_update_.emplace(ckpt_ts_task_->node_group_id_,
                                      ckpt_ts_task_->node_group_term_,
                                      ckpt_ts_task_->table_name_,
                                      batch.ckpt_ts_entries_);
        // The armed hook runs after the batch's buffers were freed, by
        // FinishBatch before it enqueues this request and by the request
        // itself, so reporting the batch's full charge is accurate.
        const uint64_t freed_bytes = batch.charged_mem_bytes_;
        batch.ckpt_ts_update_->SetOnFinished(
            [sync_putall, freed_bytes]
            { sync_putall->OnBatchesCompleted(1, freed_bytes); });
    }
}

uint64_t PartitionFlushState::ChargedBytes() const
{
    uint64_t bytes = 0;
    for (const BatchRecords &batch : batch_records_)
    {
        bytes += batch.charged_mem_bytes_;
    }
    return bytes;
}

void BatchRecords::ReleaseOwnRecords()
{
    size_t released = 0;
    for (txservice::FlushRecord *rec : records_)
    {
        rec->ReleaseMemory();
        EndFreeSlice(++released);
    }
    records_.clear();
}

size_t BatchRecords::RecordCount() const
{
    size_t count = records_.size();
    for (const auto &[core_idx, entries] : ckpt_ts_entries_)
    {
        count += entries.size();
    }
    return count;
}

uint64_t BatchRecords::ReleaseMemory()
{
    ReleaseOwnRecords();
    size_t released = 0;
    for (auto &[core_idx, entries] : ckpt_ts_entries_)
    {
        for (txservice::UpdateCceCkptTsCc::CkptTsEntry &entry : entries)
        {
            if (entry.record_ != nullptr)
            {
                entry.record_->ReleaseMemory();
                entry.record_ = nullptr;
                EndFreeSlice(++released);
            }
        }
    }
    const uint64_t freed = charged_mem_bytes_;
    charged_mem_bytes_ = 0;
    return freed;
}
}  // namespace EloqDS
