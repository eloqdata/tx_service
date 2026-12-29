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
#include "eloq_store_data_store.h"

#include <bthread/condition_variable.h>
#include <bthread/mutex.h>

#include <algorithm>
#include <atomic>
#include <cassert>
#include <chrono>
#include <filesystem>
#include <memory>

#include "butil/third_party/murmurhash3/murmurhash3.h"
#include "common.h"
#include "eloq_store_data_store_factory.h"
#include "internal_request.h"
#include "sliced_work.h"

#ifdef ELOQSTORE_WITH_TXSERVICE
#include "metrics.h"
#include "metrics_registry_impl.h"
#include "tx_service_metrics.h"
#endif

namespace EloqDS
{
thread_local ObjectPool<EloqStoreOperationData<::eloqstore::ReadRequest>>
    eloq_store_read_op_pool_;
thread_local ObjectPool<EloqStoreOperationData<::eloqstore::BatchWriteRequest>>
    eloq_store_batch_write_op_pool_;
thread_local ObjectPool<EloqStoreOperationData<::eloqstore::ScanRequest>>
    eloq_store_scan_req_op_pool_;
thread_local ObjectPool<EloqStoreOperationData<::eloqstore::TruncateRequest>>
    eloq_store_truncate_op_pool_;
thread_local ObjectPool<EloqStoreOperationData<::eloqstore::FloorRequest>>
    eloq_store_floor_op_pool_;
thread_local ObjectPool<EloqStoreOperationData<::eloqstore::DropTableRequest>>
    eloq_store_drop_table_op_pool_;
thread_local ObjectPool<ScanDeleteOperationData> eloq_store_scan_del_op_pool_;

inline void BuildKey(const WriteRecordsRequest &write_req,
                     const std::size_t key_first_idx,
                     uint16_t key_parts,
                     std::string &key_out)
{
    size_t total_size = 0;
    for (uint16_t i = 0; i < key_parts; ++i)
    {
        total_size += write_req.GetKeyPart(key_first_idx + i).size();
    }
    key_out.reserve(key_out.size() + total_size);
    size_t part_idx = key_first_idx;
    for (uint16_t i = 0; i < key_parts; ++i, ++part_idx)
    {
        const std::string_view part = write_req.GetKeyPart(part_idx);
        key_out.append(part.data(), part.size());
    }
}

inline void BuildValue(const WriteRecordsRequest &write_req,
                       const std::size_t rec_first_idx,
                       uint16_t rec_parts,
                       std::string &rec_out)
{
    size_t total_size = 0;
    for (uint16_t i = 0; i < rec_parts; ++i)
    {
        total_size += write_req.GetRecordPart(rec_first_idx + i).size();
    }
    rec_out.reserve(rec_out.size() + total_size);
    size_t part_idx = rec_first_idx;
    for (uint16_t i = 0; i < rec_parts; ++i, ++part_idx)
    {
        const std::string_view part = write_req.GetRecordPart(part_idx);
        rec_out.append(part.data(), part.size());
    }
}

bool EloqStoreDataStoreFactory::LargestTerm(uint32_t shard_id, int64_t &term)
{
    term = 0;
    uint64_t largest_term = 0;
    ::eloqstore::KvError err = ::eloqstore::KvError::NoError;
    if (IsCloudMode())
    {
        if (!EnsureStoreStarted())
        {
            return false;
        }
        err = store_->FindLargestTerm(shard_id, largest_term);
    }
    else
    {
        err = ::eloqstore::EloqStore::FindLargestLocalTerm(
            eloq_store_configs_.eloqstore_configs_.store_path, largest_term);
    }
    if (err != ::eloqstore::KvError::NoError)
    {
        LOG(ERROR) << "Failed to read the largest term of the data of shard "
                   << shard_id
                   << ", error code: " << static_cast<uint32_t>(err);
        return false;
    }
    term = static_cast<int64_t>(largest_term);
    return true;
}

bool EloqStoreDataStoreFactory::EnsureStoreStarted()
{
    std::lock_guard<std::mutex> lk(store_mux_);
    if (store_ != nullptr)
    {
        return !store_->IsStopped();
    }
    ::eloqstore::KvOptions opts = eloq_store_configs_.eloqstore_configs_;
    // A sweep runs for one data shard; its data store knows the buckets.
    opts.partition_filter = [this](::eloqstore::DsShardId ds_shard_id,
                                   const ::eloqstore::TableIdent &table_ident)
    { return OwnsPartition(ds_shard_id, table_ident); };
    if (!IsCloudMode() && !opts.enable_local_standby)
    {
        uint64_t local_term = 0;
        ::eloqstore::KvError err = ::eloqstore::EloqStore::FindLargestLocalTerm(
            opts.store_path, local_term);
        if (err != ::eloqstore::KvError::NoError)
        {
            LOG(ERROR) << "EloqStore start failed: cannot list the local files";
            return false;
        }
        if (local_term > 0)
        {
            LOG(INFO) << "The local files were written in terms up to "
                      << local_term << ", so EloqStore starts with terms";
            opts.enable_local_standby = true;
        }
    }
    DLOG(INFO) << "Create EloqStore storage with workers: " << opts.num_threads
               << ", store path: " << opts.store_path.front()
               << ", open files limit: " << opts.fd_limit
               << ", cloud store path: " << opts.cloud_store_path
               << ", buffer pool size per shard: " << opts.buffer_pool_size;
    auto store = std::make_unique<::eloqstore::EloqStore>(opts);
#ifdef ELOQSTORE_WITH_TXSERVICE
    if (metrics::enable_eloqstore_metrics)
    {
        eloq_metrics_app::MetricsRegistryImpl::MetricsRegistryResult
            metrics_registry_result =
                eloq_metrics_app::MetricsRegistryImpl::GetRegistry();
        if (metrics_registry_result.not_ok_ != nullptr)
        {
            LOG(WARNING) << "Failed to get metrics registry, skipping "
                            "eloqstore metrics initialization: "
                         << metrics_registry_result.not_ok_;
        }
        else if (metrics_registry_result.metrics_registry_ != nullptr)
        {
            // The meters are per worker shard of the one store; node labels
            // are not known yet, so the labels stay empty.
            metrics::CommonLabels common_labels{};
            store->InitializeMetrics(
                metrics_registry_result.metrics_registry_.get(), common_labels);
        }
    }
#endif
    ::eloqstore::KvError res =
        store->StartInstance(eloq_store_configs_.branch_name_);
    if (res != ::eloqstore::KvError::NoError)
    {
        LOG(ERROR) << "EloqStore start failed with error code: "
                   << static_cast<uint32_t>(res);
        return false;
    }
    store_ = std::move(store);
    return true;
}

bool EloqStoreDataStoreFactory::OwnsPartition(
    ::eloqstore::DsShardId ds_shard_id,
    const ::eloqstore::TableIdent &table_ident) const
{
    if (ds_shard_id >= shard_stores_.size())
    {
        return false;
    }
    const EloqStoreDataStore *data_store =
        shard_stores_[ds_shard_id].load(std::memory_order_acquire);
    return data_store != nullptr && data_store->OwnsPartition(table_ident);
}

void EloqStoreDataStoreFactory::RegisterShardStore(
    uint32_t shard_id, EloqStoreDataStore *data_store)
{
    if (shard_id < shard_stores_.size())
    {
        shard_stores_[shard_id].store(data_store, std::memory_order_release);
    }
}

void EloqStoreDataStoreFactory::SetAttachedBuckets(
    uint32_t shard_id, const std::unordered_set<uint16_t> *bucket_ids)
{
    if (!hash_partitioned_)
    {
        return;
    }
    std::lock_guard<std::mutex> lk(partitions_mux_);
    if (bucket_ids == nullptr)
    {
        partitions_.erase(shard_id);
    }
    else
    {
        std::vector<uint32_t> partitions;
        for (uint32_t bucket_id = 0; bucket_id < ELOQ_BUCKET_COUNT; ++bucket_id)
        {
            if (bucket_ids->empty() || bucket_ids->count(bucket_id) > 0)
            {
                // A bucket is one partition of each hash-partitioned table.
                partitions.push_back(bucket_id);
            }
        }
        partitions_.insert_or_assign(shard_id, std::move(partitions));
    }
    std::vector<uint32_t> all;
    for (const auto &[_, partitions] : partitions_)
    {
        all.insert(all.end(), partitions.begin(), partitions.end());
    }
    if (store_->SetPartitions(all))
    {
        LOG(INFO) << "The EloqStore workers share the disk limits by their "
                     "partitions, "
                  << all.size() << " in all";
    }
}

::eloqstore::EloqStore *EloqStoreDataStoreFactory::StartedStore()
{
    std::lock_guard<std::mutex> lk(store_mux_);
    return store_.get();
}

void EloqStoreDataStoreFactory::BeginCheckpoint(uint64_t id,
                                                uint64_t unsaved_keys,
                                                uint64_t saved_keys,
                                                std::chrono::microseconds time)
{
    ::eloqstore::EloqStore *store = StartedStore();
    if (store == nullptr || !eloq_store_configs_.pace_checkpoints_)
    {
        return;
    }
    store->BeginCheckpoint(id, unsaved_keys, saved_keys, time.count());
    uint64_t written = 0;
    for (uint16_t worker = 0;
         worker < eloq_store_configs_.eloqstore_configs_.num_threads;
         ++worker)
    {
        written += store->GetIoQosStats(worker).bg_rate_.admitted_bytes_;
    }
    LOG(INFO) << "Checkpoint " << id << ": " << unsaved_keys
              << " unsaved keys, to be written within " << time.count() / 1000
              << " ms. Written by EloqStore since the "
              << "last one began: "
              << ((written - std::min(written, written_before_checkpoint_)) >>
                  20)
              << " MB for " << saved_keys << " keys";
    written_before_checkpoint_ = written;
}

void EloqStoreDataStoreFactory::SetCheckpointTime(
    uint64_t id, std::chrono::microseconds time)
{
    ::eloqstore::EloqStore *store = StartedStore();
    if (store == nullptr || !eloq_store_configs_.pace_checkpoints_)
    {
        return;
    }
    store->SetCheckpointTime(id, time.count());
    LOG(INFO) << "Checkpoint " << id << " is now to be written within "
              << time.count() / 1000 << " ms";
}

void EloqStoreDataStoreFactory::EndCheckpoint(uint64_t id)
{
    ::eloqstore::EloqStore *store = StartedStore();
    if (store != nullptr)
    {
        store->EndCheckpoint(id);
    }
}

uint32_t EloqStoreDataStoreFactory::DiskOfPartition(int32_t partition_id)
{
    const ::eloqstore::EloqStore *store = StartedStore();
    return store == nullptr
               ? 0
               : static_cast<uint32_t>(store->DiskOf(partition_id));
}

void EloqStoreDataStoreFactory::HurryCheckpoint()
{
    ::eloqstore::EloqStore *store = StartedStore();
    if (store != nullptr)
    {
        store->HurryCheckpoint();
    }
}

EloqStoreDataStore::EloqStoreDataStore(uint32_t shard_id,
                                       DataStoreService *data_store_service)
    : DataStore(shard_id, data_store_service)
{
    EloqStoreDataStoreFactory *factory =
        dynamic_cast<EloqStoreDataStoreFactory *>(
            const_cast<DataStoreFactory *>(
                data_store_service->GetDataStoreFactory()));
    assert(factory != nullptr);
    store_ = factory->Store();
    CHECK(store_ != nullptr) << "EloqStoreDataStore made before the store";
    factory->RegisterShardStore(shard_id, this);
}

EloqStoreDataStore::~EloqStoreDataStore()
{
    EloqStoreDataStoreFactory *factory =
        dynamic_cast<EloqStoreDataStoreFactory *>(
            const_cast<DataStoreFactory *>(
                data_store_service_->GetDataStoreFactory()));
    if (factory != nullptr)
    {
        factory->RegisterShardStore(shard_id_, nullptr);
    }
}

void EloqStoreDataStore::ShareDiskLimit(bool attached)
{
    EloqStoreDataStoreFactory *factory =
        dynamic_cast<EloqStoreDataStoreFactory *>(
            const_cast<DataStoreFactory *>(
                data_store_service_->GetDataStoreFactory()));
    assert(factory != nullptr);
    factory->SetAttachedBuckets(shard_id_,
                                attached ? &partition_buckets_ : nullptr);
}

void EloqStoreDataStore::SetPartitionBuckets(
    const std::unordered_set<uint16_t> &bucket_ids)
{
    partition_buckets_ = bucket_ids;
}

bool EloqStoreDataStore::OwnsPartition(
    const ::eloqstore::TableIdent &table_ident) const
{
    if (partition_buckets_.empty())
    {
        return true;
    }
    const std::string &table_name = table_ident.tbl_name_;
    uint16_t bucket_id;
    if (table_name.compare(0, 8, "eloqdoc_") == 0 ||
        table_name.compare(0, 8, "eloqsql_") == 0 ||
        table_name.compare(0, 7, "irange_") == 0)
    {
        // This table engine uses RangePartition: the partition is a range.
        uint32_t hash_val;
        butil::MurmurHash3_x86_32(&table_ident.partition_id_,
                                  sizeof(table_ident.partition_id_),
                                  9001,
                                  &hash_val);
        bucket_id = hash_val % ELOQ_BUCKET_COUNT;
    }
    else
    {
        // HashPartition: the hash partition id equals the bucket id.
        bucket_id = static_cast<uint16_t>(table_ident.partition_id_);
    }
    return partition_buckets_.find(bucket_id) != partition_buckets_.end();
}

bool EloqStoreDataStore::Initialize()
{
    // The store, its metrics included, is set up once by the factory.

    return true;
}

void EloqStoreDataStore::Read(ReadRequest *read_req)
{
    ::eloqstore::TableIdent eloq_store_table_id;
    eloq_store_table_id.tbl_name_ = read_req->GetTableName();
    eloq_store_table_id.partition_id_ = read_req->GetPartitionId();

    std::string_view key = read_req->GetKey();

    // Read from eloqstore async
    EloqStoreOperationData<::eloqstore::ReadRequest> *read_op =
        eloq_store_read_op_pool_.NextObject();
    read_op->Reset(read_req);

    PoolableGuard op_guard(read_op);

    ::eloqstore::ReadRequest &kv_read_req = read_op->EloqStoreRequest();
    kv_read_req.SetArgs(eloq_store_table_id, key);
    kv_read_req.SetDsShard(shard_id_);
    kv_read_req.SetReopen(read_req->GetReopen());

    uint64_t user_data = reinterpret_cast<uint64_t>(read_op);
    if (!store_->ExecAsyn(&kv_read_req, user_data, OnRead))
    {
        LOG(ERROR) << "Send read request to EloqStore failed for table: "
                   << kv_read_req.TableId();
        read_req->SetFinish(::EloqDS::remote::DataStoreError::DB_NOT_OPEN);
        return;
    }

    op_guard.Release();
}

void EloqStoreDataStore::OnRead(::eloqstore::KvRequest *req)
{
    EloqStoreOperationData<::eloqstore::ReadRequest> *read_op =
        static_cast<EloqStoreOperationData<::eloqstore::ReadRequest> *>(
            reinterpret_cast<void *>(req->UserData()));

    assert(req == &read_op->EloqStoreRequest());
    ::eloqstore::ReadRequest *read_req =
        static_cast<::eloqstore::ReadRequest *>(req);

    PoolableGuard op_guard(read_op);

    ReadRequest *ds_read_req =
        static_cast<ReadRequest *>(read_op->DataStoreRequest());

    if (read_req->Error() != ::eloqstore::KvError::NoError)
    {
        LOG_IF(ERROR, read_req->Error() != ::eloqstore::KvError::NotFound)
            << "Read from EloqStore failed with error code: "
            << static_cast<uint32_t>(read_req->Error())
            << ", error message: " << read_req->ErrMessage()
            << ". Table: " << req->TableId();

        remote::DataStoreError error_code =
            read_req->Error() == ::eloqstore::KvError::NotFound
                ? remote::DataStoreError::KEY_NOT_FOUND
                : remote::DataStoreError::READ_FAILED;
        ds_read_req->SetFinish(error_code);
        return;
    }

    ds_read_req->SetRecord(std::move(read_req->value_));
    ds_read_req->SetRecordTs(read_req->ts_);
    ds_read_req->SetFinish(::EloqDS::remote::DataStoreError::NO_ERROR);
}

/** @brief Bytes of a batch that a worker copies in one slice. */
static constexpr size_t kBytesPerBuildSlice = 16 * 1024;

/** @brief What a record counts for in a slice, in addition to its bytes. */
static constexpr size_t kRecordBuildCost = 512;

/**
 * @brief Copies the records of a write into EloqStore's form, sorted by key.
 * In a bthread this is done in slices.
 *
 * @param write_req The write.
 * @return The records in ascending order of their keys.
 */
static std::vector<::eloqstore::WriteDataEntry> BuildBatch(
    const WriteRecordsRequest &write_req)
{
    const size_t rec_cnt = write_req.RecordsCount();
    const uint16_t parts_per_key = write_req.PartsCountPerKey();
    const uint16_t parts_per_record = write_req.PartsCountPerRecord();

    std::vector<::eloqstore::WriteDataEntry> entries;
    entries.reserve(rec_cnt);
    size_t key_offset = 0;
    size_t val_offset = 0;
    size_t slice_bytes = 0;
    bool sorted = true;

    for (size_t i = 0; i < rec_cnt; ++i)
    {
        ::eloqstore::WriteDataEntry &entry = entries.emplace_back();
        BuildKey(write_req, key_offset, parts_per_key, entry.key_);
        BuildValue(write_req, val_offset, parts_per_record, entry.val_);
        key_offset += parts_per_key;
        val_offset += parts_per_record;

        entry.timestamp_ = write_req.GetRecordTs(i);
        entry.op_ = (write_req.KeyOpType(i) == WriteOpType::PUT
                         ? ::eloqstore::WriteOp::Upsert
                         : ::eloqstore::WriteOp::Delete);
        const uint64_t ttl = write_req.GetRecordTtl(i);
        entry.expire_ts_ = (ttl == UINT64_MAX) ? 0u : ttl;
        sorted = sorted && (i == 0 || entries[i - 1].key_ <= entry.key_);

        slice_bytes += kRecordBuildCost + entry.key_.size() + entry.val_.size();
        if (slice_bytes >= kBytesPerBuildSlice)
        {
            slice_bytes = 0;
            EndSlice();
        }
    }

    if (!sorted)
    {
        DLOG(INFO) << "Sort this batch records in non-descending order before "
                      "send to EloqStore for table: "
                   << write_req.GetTableName() << " " << rec_cnt;
        std::ranges::sort(
            entries, std::ranges::less{}, &::eloqstore::WriteDataEntry::key_);
    }
    return entries;
}

void EloqStoreDataStore::BatchWriteRecords(WriteRecordsRequest *write_req)
{
    // A partition's next batch is sent from the callback of the one before, on
    // a worker. The request stays valid until SetFinish(), and the shard is not
    // closed before that.
    RunInSlices(write_req->RecordsCount(),
                [this, write_req]
                { SubmitBatch(write_req, BuildBatch(*write_req)); });
}

void EloqStoreDataStore::SubmitBatch(
    WriteRecordsRequest *write_req,
    std::vector<::eloqstore::WriteDataEntry> &&entries)
{
    ::eloqstore::TableIdent eloq_store_table_id;
    eloq_store_table_id.tbl_name_ = write_req->GetTableName();
    eloq_store_table_id.partition_id_ = write_req->GetPartitionId();

    // Write to eloqstore async
    EloqStoreOperationData<::eloqstore::BatchWriteRequest> *write_op =
        eloq_store_batch_write_op_pool_.NextObject();
    write_op->Reset(write_req, this);

    PoolableGuard op_guard(write_op);

    ::eloqstore::BatchWriteRequest &kv_write_req = write_op->EloqStoreRequest();

    kv_write_req.SetArgs(eloq_store_table_id, std::move(entries));
    kv_write_req.expiry_clock_ = write_req->ExpiryClock();
    kv_write_req.SetDsShard(shard_id_);

    uint64_t user_data = reinterpret_cast<uint64_t>(write_op);

    if (!store_->ExecAsyn(&kv_write_req, user_data, OnBatchWrite))
    {
        LOG(ERROR) << "Send write request to EloqStore failed for table: "
                   << kv_write_req.TableId();
        remote::CommonResult result;
        result.set_error_code(::EloqDS::remote::DataStoreError::DB_NOT_OPEN);
        result.set_error_msg("EloqStore not open.");
        write_req->SetFinish(result);
        return;
    }

    op_guard.Release();
}

/**
 * @brief Frees the records of a finished write. EloqStore calls back on the
 * thread that serves its reads, so a large batch must not be freed at once.
 *
 * @param write_req The finished write, empty afterwards.
 */
static void ReleaseBatch(::eloqstore::BatchWriteRequest &write_req)
{
    std::vector<::eloqstore::WriteDataEntry> batch =
        std::move(write_req.batch_);
    write_req.Clear();
    const size_t record_cnt = batch.size();
    RunInSlices(record_cnt,
                [batch = std::move(batch)]() mutable
                {
                    for (size_t freed = 1; !batch.empty(); ++freed)
                    {
                        batch.pop_back();
                        EndFreeSlice(freed);
                    }
                });
}

void EloqStoreDataStore::OnBatchWrite(::eloqstore::KvRequest *req)
{
    EloqStoreOperationData<::eloqstore::BatchWriteRequest> *write_op =
        static_cast<EloqStoreOperationData<::eloqstore::BatchWriteRequest> *>(
            reinterpret_cast<void *>(req->UserData()));

    assert(req == &write_op->EloqStoreRequest());
    ::eloqstore::BatchWriteRequest *write_req =
        static_cast<::eloqstore::BatchWriteRequest *>(req);

    PoolableGuard op_guard(write_op);

    WriteRecordsRequest *ds_write_req =
        static_cast<WriteRecordsRequest *>(write_op->DataStoreRequest());
    // Before the caller learns that its write has ended.
    write_op->Store()->changes_.Add(req->TableId());

    remote::CommonResult result;
    if (write_req->Error() != ::eloqstore::KvError::NoError)
    {
        LOG(ERROR) << "Write to EloqStore failed with error code: "
                   << static_cast<uint32_t>(write_req->Error())
                   << ", error message: " << write_req->ErrMessage()
                   << ". Table: " << req->TableId();

        result.set_error_code(::EloqDS::remote::DataStoreError::WRITE_FAILED);
        result.set_error_msg(write_req->ErrMessage());
        ReleaseBatch(*write_req);
        ds_write_req->SetFinish(result);
        return;
    }

    result.set_error_code(::EloqDS::remote::DataStoreError::NO_ERROR);
    ReleaseBatch(*write_req);
    if (ds_write_req->SkipWal())
    {
        // Part of a checkpoint, which ends after the backups have it.
        ds_write_req->SetFinish(result);
        return;
    }
    op_guard.Release();
    write_op->Store()->FinishOnBackups(write_op, ds_write_req);
}

template <typename Request>
void EloqStoreDataStore::FinishOnBackups(Poolable *pooled, Request *request)
{
    data_store_service_->FinishOnBackups(
        shard_id_,
        [pooled, request](bool on_backups)
        {
            PoolableGuard guard(pooled);
            remote::CommonResult result;
            if (on_backups)
            {
                result.set_error_code(remote::DataStoreError::NO_ERROR);
            }
            else
            {
                result.set_error_code(remote::DataStoreError::DB_NOT_OPEN);
                result.set_error_msg(
                    "This node does not lead any more, so a backup node may "
                    "lack the change");
            }
            request->SetFinish(result);
        });
}

void EloqStoreDataStore::FlushData(FlushDataRequest *flush_data_req)
{
    // Every write is on this node's disk when it ends.
    FinishOnBackups(flush_data_req, flush_data_req);
}

void EloqStoreDataStore::DeleteRange(DeleteRangeRequest *delete_range_req)
{
    const std::string_view end_key = delete_range_req->GetEndKey();
    if (end_key.size() > 0)
    {
        // Delete batch keys
        ScanDelete(delete_range_req);
        return;
    }

    // Truncate from start key.

    ::eloqstore::TableIdent eloq_store_table_id;
    eloq_store_table_id.tbl_name_ = delete_range_req->GetTableName(),
    eloq_store_table_id.partition_id_ = delete_range_req->GetPartitionId();

    const std::string_view start_key = delete_range_req->GetStartKey();

    // Delete records from eloqstore async
    EloqStoreOperationData<::eloqstore::TruncateRequest> *truncate_op =
        eloq_store_truncate_op_pool_.NextObject();
    truncate_op->Reset(delete_range_req, this);

    PoolableGuard op_guard(delete_range_req);

    ::eloqstore::TruncateRequest &kv_truncate_req =
        truncate_op->EloqStoreRequest();
    kv_truncate_req.SetArgs(eloq_store_table_id, start_key);
    kv_truncate_req.SetDsShard(shard_id_);

    uint64_t user_data = reinterpret_cast<uint64_t>(truncate_op);
    if (!store_->ExecAsyn(&kv_truncate_req, user_data, OnDeleteRange))
    {
        LOG(ERROR) << "Send truncate request to EloqStore failed for table: "
                   << kv_truncate_req.TableId();

        remote::CommonResult result;
        result.set_error_code(::EloqDS::remote::DataStoreError::DB_NOT_OPEN);
        result.set_error_msg("EloqStore not open");
        delete_range_req->SetFinish(result);
        return;
    }

    op_guard.Release();
}

void EloqStoreDataStore::OnDeleteRange(::eloqstore::KvRequest *req)
{
    EloqStoreOperationData<::eloqstore::TruncateRequest> *truncate_op =
        static_cast<EloqStoreOperationData<::eloqstore::TruncateRequest> *>(
            reinterpret_cast<void *>(req->UserData()));

    assert(req == &truncate_op->EloqStoreRequest());

    PoolableGuard op_guard(truncate_op);

    DeleteRangeRequest *ds_delete_range_req =
        static_cast<DeleteRangeRequest *>(truncate_op->DataStoreRequest());
    truncate_op->Store()->changes_.Add(req->TableId());

    remote::CommonResult result;
    if (req->Error() != ::eloqstore::KvError::NoError &&
        req->Error() != ::eloqstore::KvError::NotFound)
    {
        LOG(ERROR) << "Delete keys from EloqStore failed with error code: "
                   << static_cast<uint32_t>(req->Error())
                   << ", error message: " << req->ErrMessage()
                   << ". Table: " << req->TableId();

        result.set_error_code(remote::DataStoreError::WRITE_FAILED);
        result.set_error_msg(req->ErrMessage());
        ds_delete_range_req->SetFinish(result);
        return;
    }

    result.set_error_code(::EloqDS::remote::DataStoreError::NO_ERROR);
    ds_delete_range_req->SetFinish(result);
}

void EloqStoreDataStore::CreateTable(CreateTableRequest *create_table_req)
{
    PoolableGuard req_guard(create_table_req);

    remote::CommonResult result;
    result.set_error_code(::EloqDS::remote::DataStoreError::NO_ERROR);
    create_table_req->SetFinish(result);
}

void EloqStoreDataStore::DropTable(DropTableRequest *drop_table_req)
{
    EloqStoreOperationData<::eloqstore::DropTableRequest> *drop_table_op =
        eloq_store_drop_table_op_pool_.NextObject();
    drop_table_op->Reset(drop_table_req, this);

    PoolableGuard op_guard(drop_table_op);

    ::eloqstore::DropTableRequest &kv_drop_table_req =
        drop_table_op->EloqStoreRequest();

    kv_drop_table_req.SetArgs(std::string(drop_table_req->GetTableName()));
    kv_drop_table_req.SetDsShard(shard_id_);

    uint64_t user_data = reinterpret_cast<uint64_t>(drop_table_op);
    if (!store_->ExecAsyn(&kv_drop_table_req, user_data, OnDropTable))
    {
        LOG(ERROR) << "Send drop table request to EloqStore failed for table: "
                   << drop_table_req->GetTableName();
        remote::CommonResult result;
        result.set_error_code(::EloqDS::remote::DataStoreError::DB_NOT_OPEN);
        result.set_error_msg("EloqStore not open.");
        drop_table_req->SetFinish(result);
        return;
    }

    op_guard.Release();
}

void EloqStoreDataStore::OnDropTable(eloqstore::KvRequest *req)
{
    EloqStoreOperationData<::eloqstore::DropTableRequest> *drop_table_op =
        static_cast<EloqStoreOperationData<::eloqstore::DropTableRequest> *>(
            reinterpret_cast<void *>(req->UserData()));

    assert(req == &drop_table_op->EloqStoreRequest());
    ::eloqstore::DropTableRequest *drop_table_request =
        static_cast<::eloqstore::DropTableRequest *>(req);

    PoolableGuard op_guard(drop_table_op);

    DropTableRequest *ds_drop_table_req =
        static_cast<DropTableRequest *>(drop_table_op->DataStoreRequest());
    for (const std::unique_ptr<::eloqstore::DropRequest> &drop :
         drop_table_request->Drops())
    {
        drop_table_op->Store()->changes_.Add(drop->TableId());
    }

    remote::CommonResult result;
    if (drop_table_request->Error() != ::eloqstore::KvError::NoError)
    {
        LOG(ERROR) << "Drop table from EloqStore failed with error code: "
                   << static_cast<uint32_t>(drop_table_request->Error())
                   << ", error message: " << drop_table_request->ErrMessage()
                   << ". Table: " << req->TableId();

        result.set_error_code(::EloqDS::remote::DataStoreError::WRITE_FAILED);
        result.set_error_msg(drop_table_request->ErrMessage());
        ds_drop_table_req->SetFinish(result);
        return;
    }

    op_guard.Release();
    drop_table_op->Store()->FinishOnBackups(drop_table_op, ds_drop_table_req);
}

void EloqStoreDataStore::ScanNext(ScanRequest *scan_req)
{
    const size_t batch_size = scan_req->BatchSize();
    if (!scan_req->ScanForward() && batch_size == 1)
    {
        Floor(scan_req);
        return;
    }

    ::eloqstore::TableIdent eloq_store_table_id;
    eloq_store_table_id.tbl_name_ = scan_req->GetTableName();
    eloq_store_table_id.partition_id_ = scan_req->GetPartitionId();

    const std::string_view start_key = scan_req->GetStartKey();
    const bool inclusive_start = scan_req->InclusiveStart();
    std::string_view end_key = scan_req->GetEndKey();
    // const bool inclusive_end = scan_req->InclusiveEnd();

    // Scan from eloqstore async
    EloqStoreOperationData<::eloqstore::ScanRequest> *scan_op =
        eloq_store_scan_req_op_pool_.NextObject();
    scan_op->Reset(scan_req);

    PoolableGuard op_guard(scan_op);

    ::eloqstore::ScanRequest &kv_scan_req = scan_op->EloqStoreRequest();
    kv_scan_req.SetArgs(
        eloq_store_table_id, start_key, end_key, inclusive_start);
    kv_scan_req.SetPagination(batch_size, 0);
    kv_scan_req.SetDsShard(shard_id_);

    uint64_t user_data = reinterpret_cast<uint64_t>(scan_op);
    if (!store_->ExecAsyn(&kv_scan_req, user_data, OnScanNext))
    {
        LOG(ERROR) << "Send scan request to EloqStore failed for table: "
                   << kv_scan_req.TableId();
        scan_req->SetFinish(::EloqDS::remote::DataStoreError::DB_NOT_OPEN);
        return;
    }

    op_guard.Release();
}

void EloqStoreDataStore::OnScanNext(::eloqstore::KvRequest *req)
{
    EloqStoreOperationData<::eloqstore::ScanRequest> *scan_op =
        static_cast<EloqStoreOperationData<::eloqstore::ScanRequest> *>(
            reinterpret_cast<void *>(req->UserData()));

    assert(req == &scan_op->EloqStoreRequest());
    ::eloqstore::ScanRequest *scan_req =
        static_cast<::eloqstore::ScanRequest *>(req);

    PoolableGuard op_guard(scan_op);

    ScanRequest *ds_scan_req =
        static_cast<ScanRequest *>(scan_op->DataStoreRequest());

    if (scan_req->Error() != ::eloqstore::KvError::NoError)
    {
        LOG_IF(ERROR, scan_req->Error() != ::eloqstore::KvError::NotFound)
            << "Scan from EloqStore failed with error code: "
            << static_cast<uint32_t>(scan_req->Error())
            << ", error message: " << scan_req->ErrMessage()
            << ". Table: " << req->TableId();

        remote::DataStoreError error_code =
            scan_req->Error() == ::eloqstore::KvError::NotFound
                ? remote::DataStoreError::NO_ERROR
                : remote::DataStoreError::READ_FAILED;
        ds_scan_req->SetFinish(error_code);
        return;
    }

    int search_cond_size = ds_scan_req->GetSearchConditionsSize();
    const remote::SearchCondition *cond = nullptr;

    for (auto &entry : scan_req->Entries())
    {
        bool matched = true;
        for (int cond_idx = 0; cond_idx < search_cond_size; ++cond_idx)
        {
            cond = ds_scan_req->GetSearchConditions(cond_idx);
            assert(cond);
            if (cond->field_name() == "type" &&
                cond->value().compare(0, 1, entry.value_, 0, 1))
            {
                // type mismatch
                matched = false;
                break;
            }
        }
        if (!matched)
        {
            continue;
        }

        ds_scan_req->AddItem(std::move(entry.key_),
                             std::move(entry.value_),
                             entry.timestamp_,
                             entry.expire_ts_);
    }

    ds_scan_req->SetFinish(::EloqDS::remote::DataStoreError::NO_ERROR);
}

void EloqStoreDataStore::ScanClose(ScanRequest *scan_req)
{
    PoolableGuard self_guard(scan_req);
    scan_req->SetFinish(::EloqDS::remote::DataStoreError::NO_ERROR);
}

/**
 * @brief Switch the data store to read only mode.
 */
void EloqStoreDataStore::SwitchToReadOnly()
{
    return;
}

/**
 * @brief Switch the data store to read write mode.
 */
void EloqStoreDataStore::SwitchToReadWrite()
{
    return;
}

void EloqStoreDataStore::CreateSnapshotForBackup(
    CreateSnapshotForBackupRequest *req)
{
    PoolableGuard req_guard(req);

    std::string_view backup_name = req->GetBackupName();
    assert(req->GetBackupTs() != 0);

    if (backup_name.empty() || backup_name == store_->Branch())
    {
        // If backup_name is empty or matches the current branch, create
        // snapshot for current branch.
        ::eloqstore::GlobalArchiveRequest global_archive_req;
        global_archive_req.SetTag(std::to_string(req->GetBackupTs()));
        global_archive_req.SetDsShard(shard_id_);
        store_->ExecSync(&global_archive_req);

        ::EloqDS::remote::DataStoreError ds_error;
        std::string error_msg;
        switch (global_archive_req.Error())
        {
        case ::eloqstore::KvError::NoError:
            ds_error = ::EloqDS::remote::DataStoreError::NO_ERROR;
            req->AddBackupFile(global_archive_req.Tag());
            break;
        case ::eloqstore::KvError::NotRunning:
            ds_error = ::EloqDS::remote::DataStoreError::DB_NOT_OPEN;
            error_msg = "EloqStore not running";
            break;
        default:
            ds_error = ::EloqDS::remote::DataStoreError::CREATE_SNAPSHOT_ERROR;
            error_msg =
                "Snapshot failed with error code: " +
                std::to_string(static_cast<int>(global_archive_req.Error()));
            break;
        }

        req->SetFinish(ds_error, error_msg);
    }
    else
    {
        // backup_name differs from the current branch — create a new branch
        // forked from the current branch.  Use backup_ts as the salt so the
        // internal filename is deterministic and correlated with the backup
        // timestamp.
        ::eloqstore::GlobalCreateBranchRequest create_branch_req;
        create_branch_req.SetArgs(std::string(backup_name));
        create_branch_req.SetSaltTimestamp(req->GetBackupTs());
        create_branch_req.SetDsShard(shard_id_);
        store_->ExecSync(&create_branch_req);

        ::EloqDS::remote::DataStoreError ds_error;
        std::string error_msg;
        switch (create_branch_req.Error())
        {
        case ::eloqstore::KvError::NoError:
            ds_error = ::EloqDS::remote::DataStoreError::NO_ERROR;
            req->AddBackupFile(create_branch_req.ResultBranch());
            break;
        case ::eloqstore::KvError::NotRunning:
            ds_error = ::EloqDS::remote::DataStoreError::DB_NOT_OPEN;
            error_msg = "EloqStore not running";
            break;
        case ::eloqstore::KvError::InvalidArgs:
            ds_error = ::EloqDS::remote::DataStoreError::CREATE_SNAPSHOT_ERROR;
            error_msg = "Invalid branch name: " + std::string(backup_name);
            break;
        default:
            ds_error = ::EloqDS::remote::DataStoreError::CREATE_SNAPSHOT_ERROR;
            error_msg =
                "Create branch failed with error code: " +
                std::to_string(static_cast<int>(create_branch_req.Error()));
            break;
        }

        req->SetFinish(ds_error, error_msg);
    }
}

void EloqStoreDataStore::DeleteStandbySnapshot(uint64_t term,
                                               std::string_view tag)
{
    ::eloqstore::GlobalArchiveRequest global_archive_req;
    global_archive_req.SetAction(
        ::eloqstore::GlobalArchiveRequest::Action::Delete);
    global_archive_req.SetTerm(term);
    global_archive_req.SetTag(std::string(tag));
    global_archive_req.SetDsShard(shard_id_);
    store_->ExecSync(&global_archive_req);
    if (global_archive_req.Error() != ::eloqstore::KvError::NoError)
    {
        LOG(WARNING) << "DeleteStandbySnapshot failed for tag=" << tag
                     << ", error="
                     << static_cast<uint32_t>(global_archive_req.Error());
    }
}

bool EloqStoreDataStore::ListArchiveTags(std::string_view prefix,
                                         std::vector<ArchiveEntry> *entries)
{
    if (entries == nullptr)
    {
        return false;
    }
    ::eloqstore::GlobalListArchiveTagsRequest req;
    req.SetPrefix(std::string(prefix));
    req.SetDsShard(shard_id_);
    store_->ExecSync(&req);
    if (req.Error() != ::eloqstore::KvError::NoError)
    {
        return false;
    }
    entries->clear();
    entries->reserve(req.Entries().size());
    for (const auto &entry : req.Entries())
    {
        entries->push_back(ArchiveEntry{.term = entry.term, .tag = entry.tag});
    }
    return true;
}

void EloqStoreDataStore::ScanDelete(DeleteRangeRequest *delete_range_req)
{
    ::eloqstore::TableIdent eloq_store_table_id;
    eloq_store_table_id.tbl_name_ = delete_range_req->GetTableName();
    eloq_store_table_id.partition_id_ = delete_range_req->GetPartitionId();

    const std::string_view start_key = delete_range_req->GetStartKey();
    const std::string_view end_key = delete_range_req->GetEndKey();

    // Delete records from eloqstore async
    ScanDeleteOperationData *scan_del_op =
        eloq_store_scan_del_op_pool_.NextObject();
    scan_del_op->Reset(delete_range_req, this, store_);

    PoolableGuard op_guard(scan_del_op);

    ::eloqstore::ScanRequest &kv_scan_req = scan_del_op->EloqStoreScanRequest();
    kv_scan_req.SetArgs(eloq_store_table_id, start_key, end_key, true);
    kv_scan_req.SetPagination(1024, 0);
    // Both halves of the scan-and-delete loop work for this data shard; the
    // pooled operation may have served another one before.
    kv_scan_req.SetDsShard(shard_id_);
    scan_del_op->EloqStoreWriteRequest().SetDsShard(shard_id_);

    uint64_t user_data = reinterpret_cast<uint64_t>(scan_del_op);
    if (!store_->ExecAsyn(&kv_scan_req, user_data, OnScanDelete))
    {
        LOG(ERROR) << "Send scan request to EloqStore failed for table: "
                   << kv_scan_req.TableId();
        remote::CommonResult result;
        result.set_error_code(remote::DataStoreError::DB_NOT_OPEN);
        result.set_error_msg("EloqStore not open");
        delete_range_req->SetFinish(result);
        return;
    }

    op_guard.Release();
}

void EloqStoreDataStore::OnScanDelete(::eloqstore::KvRequest *req)
{
    ScanDeleteOperationData *scan_del_op =
        static_cast<ScanDeleteOperationData *>(
            reinterpret_cast<void *>(req->UserData()));

    assert(req == &scan_del_op->EloqStoreScanRequest() ||
           req == &scan_del_op->EloqStoreWriteRequest());
    PoolableGuard op_guard(scan_del_op);

    DeleteRangeRequest *ds_req =
        static_cast<DeleteRangeRequest *>(scan_del_op->DataStoreRequest());
    remote::CommonResult result;

    if (scan_del_op->OperationStage() == ScanDeleteOperationData::Stage::SCAN)
    {
        // scan stage
        ::eloqstore::ScanRequest *scan_req =
            static_cast<::eloqstore::ScanRequest *>(req);

        if (scan_req->Error() != ::eloqstore::KvError::NoError)
        {
            LOG_IF(ERROR, scan_req->Error() != ::eloqstore::KvError::NotFound)
                << "Scan from EloqStore failed with error code: "
                << static_cast<uint32_t>(scan_req->Error())
                << ", error message: " << scan_req->ErrMessage()
                << ". Table: " << req->TableId();

            if (scan_req->Error() == ::eloqstore::KvError::NotFound)
            {
                assert(!scan_req->HasRemaining() &&
                       scan_del_op->entries_.size() == 0);
                result.set_error_code(remote::DataStoreError::NO_ERROR);
            }
            else
            {
                result.set_error_code(remote::DataStoreError::WRITE_FAILED);
                result.set_error_msg(req->ErrMessage());
            }
            ds_req->SetFinish(result);
            return;
        }

        const size_t scan_key_cnt = scan_req->Entries().size();
        if (scan_key_cnt > 0)
        {
            const std::string &last_key = scan_req->Entries().back().key_;
            scan_del_op->UpdateLastScanEndKey(last_key,
                                              !scan_req->HasRemaining());

            // delete this batch keys
            scan_del_op->UpdateOperationStage(
                ScanDeleteOperationData::Stage::DELETE);
            ::eloqstore::BatchWriteRequest &kv_write_req =
                scan_del_op->EloqStoreWriteRequest();

            uint64_t delete_ts = scan_del_op->OpTs();

            std::vector<::eloqstore::WriteDataEntry> delete_entries;
            delete_entries.reserve(scan_key_cnt);
            for (auto &entry : scan_req->Entries())
            {
                delete_entries.emplace_back(std::move(entry.key_),
                                            std::move(entry.value_),
                                            delete_ts,
                                            ::eloqstore::WriteOp::Delete);
            }

            kv_write_req.SetArgs(scan_req->TableId(),
                                 std::move(delete_entries));
            // The caller gives no expiry clock (WriteRecordsRequest): expire
            // nothing along the way.
            kv_write_req.expiry_clock_ = 0;

            uint64_t user_data = reinterpret_cast<uint64_t>(scan_del_op);
            if (!scan_del_op->EloqStoreService()->ExecAsyn(
                    &kv_write_req, user_data, OnScanDelete))
            {
                LOG(ERROR)
                    << "Send write request to EloqStore failed for table: "
                    << kv_write_req.TableId();
                result.set_error_code(
                    ::EloqDS::remote::DataStoreError::DB_NOT_OPEN);
                result.set_error_msg("EloqStore not open.");
                ds_req->SetFinish(result);
                return;
            }
        }
        else
        {
            // no more keys need to be deleted.
            DLOG(INFO) << "No more keys need to be deleted for table: "
                       << req->TableId();
            result.set_error_code(remote::DataStoreError::NO_ERROR);
            ds_req->SetFinish(result);
            return;
        }
    }
    else
    {
        // delete stage
        assert(scan_del_op->OperationStage() ==
               ScanDeleteOperationData::Stage::DELETE);

        ::eloqstore::BatchWriteRequest *write_req =
            static_cast<::eloqstore::BatchWriteRequest *>(req);
        scan_del_op->Store()->changes_.Add(req->TableId());

        if (write_req->Error() != ::eloqstore::KvError::NoError)
        {
            LOG(ERROR)
                << "Delete batch keys from EloqStore failed with error code: "
                << static_cast<uint32_t>(write_req->Error())
                << ", error message: " << write_req->ErrMessage()
                << ". Table: " << req->TableId();

            result.set_error_code(
                ::EloqDS::remote::DataStoreError::WRITE_FAILED);
            result.set_error_msg(write_req->ErrMessage());
            ds_req->SetFinish(result);
            return;
        }

        const std::string &last_scan_end_key = scan_del_op->LastScanEndKey();
        if (last_scan_end_key.size() > 0)
        {
            // to scan next batch keys
            scan_del_op->UpdateOperationStage(
                ScanDeleteOperationData::Stage::SCAN);

            ::eloqstore::ScanRequest &kv_scan_req =
                scan_del_op->EloqStoreScanRequest();
            kv_scan_req.SetArgs(write_req->TableId(),
                                last_scan_end_key,
                                ds_req->GetEndKey(),
                                false);

            uint64_t user_data = reinterpret_cast<uint64_t>(scan_del_op);
            if (!scan_del_op->EloqStoreService()->ExecAsyn(
                    &kv_scan_req, user_data, OnScanDelete))
            {
                LOG(ERROR)
                    << "Send scan request to EloqStore failed for table: "
                    << kv_scan_req.TableId();
                result.set_error_code(remote::DataStoreError::DB_NOT_OPEN);
                result.set_error_msg("EloqStore not open");
                ds_req->SetFinish(result);
                return;
            }
        }
        else
        {
            // no more keys to be deleted.
            DLOG(INFO) << "Finished delete batch keys for table: "
                       << req->TableId();
            result.set_error_code(remote::DataStoreError::NO_ERROR);
            ds_req->SetFinish(result);
            return;
        }
    }  //  end of delete stage

    op_guard.Release();
}

void EloqStoreDataStore::Floor(ScanRequest *scan_req)
{
    assert(scan_req->BatchSize() == 1);

    ::eloqstore::TableIdent eloq_store_table_id;
    eloq_store_table_id.tbl_name_ = scan_req->GetTableName();
    eloq_store_table_id.partition_id_ = scan_req->GetPartitionId();

    const std::string_view start_key = scan_req->GetStartKey();

    // Floor from eloqstore async
    EloqStoreOperationData<::eloqstore::FloorRequest> *floor_op =
        eloq_store_floor_op_pool_.NextObject();
    floor_op->Reset(scan_req);

    PoolableGuard op_guard(floor_op);

    ::eloqstore::FloorRequest &kv_floor_req = floor_op->EloqStoreRequest();
    kv_floor_req.SetArgs(eloq_store_table_id, start_key);
    kv_floor_req.SetDsShard(shard_id_);

    uint64_t user_data = reinterpret_cast<uint64_t>(floor_op);
    if (!store_->ExecAsyn(&kv_floor_req, user_data, OnFloor))
    {
        LOG(ERROR) << "Floor request to EloqStore failed for table: "
                   << kv_floor_req.TableId();
        scan_req->SetFinish(::EloqDS::remote::DataStoreError::DB_NOT_OPEN);
        return;
    }

    op_guard.Release();
}

void EloqStoreDataStore::OnFloor(::eloqstore::KvRequest *req)
{
    EloqStoreOperationData<::eloqstore::FloorRequest> *floor_op =
        static_cast<EloqStoreOperationData<::eloqstore::FloorRequest> *>(
            reinterpret_cast<void *>(req->UserData()));

    assert(req == &floor_op->EloqStoreRequest());
    ::eloqstore::FloorRequest *floor_req =
        static_cast<::eloqstore::FloorRequest *>(req);

    PoolableGuard op_guard(floor_op);

    ScanRequest *ds_scan_req =
        static_cast<ScanRequest *>(floor_op->DataStoreRequest());

    if (floor_req->Error() != ::eloqstore::KvError::NoError)
    {
        LOG(ERROR) << "Floor from EloqStore failed with error code: "
                   << static_cast<uint32_t>(floor_req->Error())
                   << ", error message: " << floor_req->ErrMessage()
                   << ". Table: " << req->TableId();

        ds_scan_req->SetFinish(remote::DataStoreError::READ_FAILED);
        return;
    }

    assert(ds_scan_req->GetSearchConditionsSize() == 0);
    ds_scan_req->AddItem(std::move(floor_req->floor_key_),
                         std::move(floor_req->value_),
                         floor_req->ts_,
                         0);

    ds_scan_req->SetFinish(::EloqDS::remote::DataStoreError::NO_ERROR);
}

bool EloqStoreDataStore::ReloadData(int64_t term)
{
    LOG(INFO) << "EloqStoreDataStore::ReloadData, term: " << term;
    if (store_->ShardTerm(shard_id_) != static_cast<uint64_t>(term))
    {
        LOG(ERROR) << "EloqStoreDataStore::ReloadData, term mismatch, "
                      "expected: "
                   << term << ", actual: " << store_->ShardTerm(shard_id_)
                   << ")";
        return false;
    }
    ::eloqstore::GlobalReopenRequest global_reopen_req;
    global_reopen_req.SetDsShard(shard_id_);
    store_->ExecSync(&global_reopen_req);

    if (global_reopen_req.Error() != ::eloqstore::KvError::NoError)
    {
        LOG(ERROR) << "ReloadData reopen failed, term=" << term << ", error="
                   << static_cast<uint32_t>(global_reopen_req.Error())
                   << ", msg=" << global_reopen_req.ErrMessage();
        return false;
    }
    DLOG(INFO) << "ReloadData reopen succeeded, term=" << term;
    return true;
}

bool EloqStoreDataStore::PushToBackup(
    uint32_t backup_id,
    const ::eloqstore::BackupLocation &location,
    const std::string &copy_name,
    const std::function<bool()> &keep_going,
    remote::PushedPartitions &pushed)
{
    pushed.Clear();
    const bool everything = !copy_name.empty();
    std::shared_ptr<Backup> backup;
    {
        std::lock_guard<std::mutex> lk(backups_mux_);
        if (everything)
        {
            backup = std::make_shared<Backup>();
            backup->pusher_ = std::make_unique<::eloqstore::CheckpointPusher>(
                store_, shard_id_, location);
            backups_.insert_or_assign(backup_id, backup);
        }
        else if (auto it = backups_.find(backup_id); it != backups_.end())
        {
            backup = it->second;
        }
    }
    if (backup == nullptr)
    {
        LOG(ERROR) << "Data shard " << shard_id_ << " has pushed nothing to "
                   << "backup node " << backup_id << " yet, so it cannot send "
                   << "only the changes";
        return false;
    }

    std::vector<::eloqstore::TableIdent> partitions;
    const uint64_t changes =
        changes_.Since(backup->installed_changes_, partitions);
    if (!everything && partitions.empty())
    {
        backup->pushed_changes_ = changes;
        return true;
    }

    // Unique, also among the pushes to several backups at the same time.
    static std::atomic<uint64_t> last_tag{0};
    const uint64_t now =
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count();
    uint64_t last = last_tag.load(std::memory_order_relaxed);
    uint64_t tag = 0;
    do
    {
        tag = std::max(now, last + 1);
    } while (!last_tag.compare_exchange_weak(last, tag));

    ::eloqstore::PushedCheckpoint sent;
    const auto start = std::chrono::steady_clock::now();
    const ::eloqstore::KvError err = backup->pusher_->Push(
        DataStoreService::kStandbySnapshotTagPrefix + std::to_string(tag),
        std::move(partitions),
        copy_name,
        keep_going,
        sent);
    if (err != ::eloqstore::KvError::NoError)
    {
        LOG(WARNING) << "Pushing data shard " << shard_id_ << " to backup node "
                     << backup_id << " at " << location.addr_
                     << " failed: " << ::eloqstore::ErrorString(err);
        return false;
    }
    backup->pushed_changes_ = changes;

    pushed.set_tag(sent.tag_);
    pushed.set_term(sent.term_);
    pushed.set_copy_name(sent.copy_name_);
    for (const ::eloqstore::TableIdent &partition : sent.partitions_)
    {
        remote::PushedPartitions::Partition *added = pushed.add_partitions();
        added->set_table_name(partition.tbl_name_);
        added->set_partition_id(partition.partition_id_);
    }
    for (const ::eloqstore::TableIdent &partition : sent.removed_)
    {
        remote::PushedPartitions::Partition *added = pushed.add_removed();
        added->set_table_name(partition.tbl_name_);
        added->set_partition_id(partition.partition_id_);
    }
    LOG(INFO) << "Pushed data shard " << shard_id_ << " to backup node "
              << backup_id << ": " << sent.partitions_.size()
              << (everything ? " partitions (all), " : " changed partitions, ")
              << sent.removed_.size() << " removed, " << sent.files_
              << " files, in "
              << std::chrono::duration_cast<std::chrono::milliseconds>(
                     std::chrono::steady_clock::now() - start)
                     .count()
              << " ms, tag " << sent.tag_;
    return true;
}

void EloqStoreDataStore::OnBackupInstalled(uint32_t backup_id)
{
    std::shared_ptr<Backup> backup;
    {
        std::lock_guard<std::mutex> lk(backups_mux_);
        if (auto it = backups_.find(backup_id); it != backups_.end())
        {
            backup = it->second;
        }
    }
    if (backup != nullptr)
    {
        backup->installed_changes_ = backup->pushed_changes_;
        backup->pusher_->OnInstalled();
    }
}

void EloqStoreDataStore::AddInstalled(const remote::PushedPartitions &pushed)
{
    std::lock_guard<std::mutex> lk(installed_mux_);
    for (const remote::PushedPartitions::Partition &partition :
         pushed.partitions())
    {
        installed_.emplace(partition.table_name(), partition.partition_id());
    }
    for (const remote::PushedPartitions::Partition &partition :
         pushed.removed())
    {
        installed_.emplace(partition.table_name(), partition.partition_id());
    }
}

bool EloqStoreDataStore::ReopenInstalled()
{
    std::unordered_set<::eloqstore::TableIdent> installed;
    {
        std::lock_guard<std::mutex> lk(installed_mux_);
        installed.swap(installed_);
    }
    if (installed.empty())
    {
        // An empty list would reopen all partitions.
        return true;
    }
    ::eloqstore::GlobalReopenRequest reopen;
    reopen.SetDsShard(shard_id_);
    reopen.SetPartitions({installed.begin(), installed.end()});
    store_->ExecSync(&reopen);
    if (reopen.Error() == ::eloqstore::KvError::NoError)
    {
        return true;
    }
    LOG(ERROR) << "Data shard " << shard_id_ << " failed to reopen "
               << installed.size() << " partitions that the primary pushed: "
               << reopen.ErrMessage();
    std::lock_guard<std::mutex> lk(installed_mux_);
    installed_.merge(installed);
    return false;
}

}  // namespace EloqDS
