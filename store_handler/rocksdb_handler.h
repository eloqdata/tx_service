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

#include <brpc/stream.h>
#include <bthread/condition_variable.h>
#include <unistd.h>

#include <condition_variable>
#include <cstdint>
#include <deque>
#include <fstream>
#include <memory>
#include <queue>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cc_map.h"
#include "cc_req_base.h"
#include "cc_req_misc.h"
#include "cc_shard.h"
#include "error_messages.h"
#include "kv_store.h"
#include "rocksdb/compaction_filter.h"
#include "sharder.h"
#include "tx_key.h"
#if (defined(ROCKSDB_CLOUD_FS_TYPE) &&                                         \
     (ROCKSDB_CLOUD_FS_TYPE == ROCKSDB_CLOUD_FS_TYPE_S3 ||                     \
      ROCKSDB_CLOUD_FS_TYPE == ROCKSDB_CLOUD_FS_TYPE_GCS))
#define ROCKSDB_CLOUD_FS 1
#endif
#if ROCKSDB_CLOUD_FS
#include "rocksdb/cloud/db_cloud.h"
#else
#include "rocksdb/db.h"
#endif
#include "../../../include/redis_object.h"
#include "rocksdb_config.h"
#include "store_util.h"
#include "tx_service/include/store/data_store_handler.h"
#include "tx_service/include/tx_worker_pool.h"

namespace EloqKV
{

/** Drops the expired records a compaction comes across. */
class TTLCompactionFilter : public rocksdb::CompactionFilter
{
public:
    /**
     * @param expiry_clock The time by which records have expired, which the
     * owner moves (txservice::Sharder::LocalExpiryClock()). Outlives the
     * filter.
     */
    explicit TTLCompactionFilter(const std::atomic<uint64_t> &expiry_clock)
        : expiry_clock_(expiry_clock)
    {
    }

    bool Filter(int level,
                const rocksdb::Slice &key,
                const rocksdb::Slice &existing_value,
                std::string *new_value,
                bool *value_changed) const override
    {
        return Expired(existing_value,
                       expiry_clock_.load(std::memory_order_relaxed));
    }

    /**
     * @brief Whether a compaction drops a stored value: an object whose TTL
     * has run out, or a stored delete (RocksDBHandler::SerializeDelete())
     * whose time is over.
     * @param existing_value The stored value.
     * @param expiry_clock The latest expiration time, in milliseconds, of the
     * records to drop; 0 to drop none.
     */
    static bool Expired(const rocksdb::Slice &existing_value,
                        uint64_t expiry_clock)
    {
        if (expiry_clock == 0)
        {
            return false;
        }

        // Ensure the value contains enough bytes to decode object type and the
        // ttl
        assert(existing_value.size() >=
               (1 /*delete*/ + sizeof(int64_t) /*commit_ts*/));

        bool is_deleted = existing_value[0];

        if (is_deleted)
        {
            constexpr size_t expire_ts_offset =
                sizeof(int8_t) + sizeof(int64_t);
            uint64_t expire_ts = UINT64_MAX;
            if (existing_value.size() >= expire_ts_offset + sizeof(expire_ts))
            {
                std::memcpy(&expire_ts,
                            existing_value.data() + expire_ts_offset,
                            sizeof(expire_ts));
            }
            return expire_ts <= expiry_clock;
        }

        // Check if the 10th byte of the value matches
        // RedisObjectType::TTL*
        if (!existing_value.empty())
        {
            assert(existing_value.size() > 10);
            EloqKV::RedisObjectType obj_type =
                static_cast<EloqKV::RedisObjectType>(existing_value[9]);
            if (obj_type == EloqKV::RedisObjectType::TTLString ||
                obj_type == EloqKV::RedisObjectType::TTLList ||
                obj_type == EloqKV::RedisObjectType::TTLHash ||
                obj_type == EloqKV::RedisObjectType::TTLZset ||
                obj_type == EloqKV::RedisObjectType::TTLSet)
            {
                assert(existing_value.size() >=
                       (10 + sizeof(uint64_t) /*ttl*/));
                uint64_t ttl;
                std::memcpy(&ttl, existing_value.data() + 10, sizeof(uint64_t));

                if (ttl <= expiry_clock)
                {
                    return true;  // Mark the key for deletion
                }
            }
        }

        return false;  // Keep the key
    }

    const char *Name() const override
    {
        return "TTLCompactionFilter";
    }

private:
    const std::atomic<uint64_t> &expiry_clock_;
};

// RocksDBEventListener is used to listen the flush event of RocksDB for
// recording unexpected write slow and stall when flushing
class RocksDBEventListener : public rocksdb::EventListener
{
public:
    void OnCompactionBegin(rocksdb::DB *db,
                           const rocksdb::CompactionJobInfo &ci) override
    {
        DLOG(INFO) << "Compaction begin, job_id: " << ci.job_id
                   << " ,thread: " << ci.thread_id
                   << " ,output_level: " << ci.output_level
                   << " ,input_files_size: " << ci.input_files.size()
                   << " ,compaction_reason: "
                   << static_cast<int>(ci.compaction_reason);
    }

    void OnCompactionCompleted(rocksdb::DB *db,
                               const rocksdb::CompactionJobInfo &ci) override
    {
        DLOG(INFO) << "Compaction end, job_id: " << ci.job_id
                   << " ,thread: " << ci.thread_id
                   << " ,output_level: " << ci.output_level
                   << " ,input_files_size: " << ci.input_files.size()
                   << " ,compaction_reason: "
                   << static_cast<int>(ci.compaction_reason);
    }

    void OnFlushBegin(rocksdb::DB *db,
                      const rocksdb::FlushJobInfo &flush_job_info) override
    {
        if (flush_job_info.triggered_writes_slowdown ||
            flush_job_info.triggered_writes_stop)
        {
            LOG(INFO) << "Flush begin, file: " << flush_job_info.file_path
                      << " ,job_id: " << flush_job_info.job_id
                      << " ,thread: " << flush_job_info.thread_id
                      << " ,file_number: " << flush_job_info.file_number
                      << " ,triggered_writes_slowdown: "
                      << flush_job_info.triggered_writes_slowdown
                      << " ,triggered_writes_stop: "
                      << flush_job_info.triggered_writes_stop
                      << " ,smallest_seqno: " << flush_job_info.smallest_seqno
                      << " ,largest_seqno: " << flush_job_info.largest_seqno
                      << " ,flush_reason: "
                      << GetFlushReason(flush_job_info.flush_reason);
        }
    }

    void OnFlushCompleted(rocksdb::DB *db,
                          const rocksdb::FlushJobInfo &flush_job_info) override
    {
        if (flush_job_info.triggered_writes_slowdown ||
            flush_job_info.triggered_writes_stop)
        {
            LOG(INFO) << "Flush end, file: " << flush_job_info.file_path
                      << " ,job_id: " << flush_job_info.job_id
                      << " ,thread: " << flush_job_info.thread_id
                      << " ,file_number: " << flush_job_info.file_number
                      << " ,triggered_writes_slowdown: "
                      << flush_job_info.triggered_writes_slowdown
                      << " ,triggered_writes_stop: "
                      << flush_job_info.triggered_writes_stop
                      << " ,smallest_seqno: " << flush_job_info.smallest_seqno
                      << " ,largest_seqno: " << flush_job_info.largest_seqno
                      << " ,flush_reason: "
                      << GetFlushReason(flush_job_info.flush_reason);
        }
    }

    std::string GetFlushReason(rocksdb::FlushReason flush_reason)
    {
        switch (flush_reason)
        {
        case rocksdb::FlushReason::kOthers:
            return "kOthers";
        case rocksdb::FlushReason::kGetLiveFiles:
            return "kGetLiveFiles";
        case rocksdb::FlushReason::kShutDown:
            return "kShutDown";
        case rocksdb::FlushReason::kExternalFileIngestion:
            return "kExternalFileIngestion";
        case rocksdb::FlushReason::kManualCompaction:
            return "kManualCompaction";
        case rocksdb::FlushReason::kWriteBufferManager:
            return "kWriteBufferManager";
        case rocksdb::FlushReason::kWriteBufferFull:
            return "kWriteBufferFull";
        case rocksdb::FlushReason::kTest:
            return "kTest";
        case rocksdb::FlushReason::kDeleteFiles:
            return "kDeleteFiles";
        case rocksdb::FlushReason::kAutoCompaction:
            return "kAutoCompaction";
        case rocksdb::FlushReason::kManualFlush:
            return "kManualFlush";
        case rocksdb::FlushReason::kErrorRecovery:
            return "kErrorRecovery";
        case rocksdb::FlushReason::kErrorRecoveryRetryFlush:
            return "kErrorRecoveryRetryFlush";
        case rocksdb::FlushReason::kWalFull:
            return "kWalFull";
        default:
            return "unknown";
        }
    }
};

struct RocksDBCatalogInfo : public txservice::KVCatalogInfo
{
public:
    using uptr = std::unique_ptr<RocksDBCatalogInfo>;
    RocksDBCatalogInfo()
    {
    }
    RocksDBCatalogInfo(const std::string &kv_table_name,
                       const std::string &kv_index_names) {};
    ~RocksDBCatalogInfo()
    {
    }
    std::string Serialize() const override
    {
        return "";
    }
    void Deserialize(const char *buf, size_t &offset) override
    {
    }
};

class RocksDBHandler : public txservice::store::DataStoreHandler
{
public:
    explicit RocksDBHandler(const EloqShare::RocksDBConfig &config,
                            bool create_if_missing,
                            bool tx_enable_cache_replacement);

    ~RocksDBHandler();

    // Override all the virtual functions in DataStoreHandler
    bool Connect() override;

    void ScheduleTimerTasks() override;

    /**
     * @brief flush entries in \@param batch to base table or skindex table
     * in data store, stop and return false if node_group is not longer
     * leader.
     * @param batch
     * @param table_name base table name or sk index name
     * @param table_schema
     * @param schema_ts
     * @param node_group
     * @return whether all entries are written to data store successfully
     */
    bool PutAll(
        std::unordered_map<
            std::string_view,
            std::vector<std::unique_ptr<txservice::FlushTaskEntry>>> &batch,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr,
        const std::function<void()> *sync_yield_fptr = nullptr,
        const std::function<void(uint64_t, uint64_t)> *partition_progress_fptr =
            nullptr) override;

    /**
     * @brief indicate end of flush entries in a single ckpt for \@param
     * batch to base table or skindex table in data store, stop and return
     * false if node_group is not longer leader.
     * @param table_name base table name or sk index name
     * @param node_group
     * @return whether all entries are written to data store successfully
     */
    bool PersistKV(const std::vector<std::string> &kv_table_names,
                   const std::function<void()> *yield_fptr = nullptr,
                   const std::function<void()> *resume_fptr = nullptr) override;

    bool NeedPersistKV() override
    {
        return true;
    }

    /**
     * @brief Such a delete is stored with its commit timestamp
     * (SerializeDelete()); see DataStoreHandler::KeepsRecoveryDeletes().
     */
    bool KeepsRecoveryDeletes() const override
    {
        return true;
    }

    // Decouples UpsertTable from TableSchema, which is ephemeral during DDL
    // replay from the commit log on non-shared storage.
    void UpsertTableInternal(
        txservice::TableEngine table_engine,
        const std::string &old_schema_kv_table_name,
        uint64_t old_schema_version,
        const std::string &new_schema_kv_table_name,
        std::string_view new_schema_table_name,
        txservice::OperationType op_type,
        uint64_t write_time,
        txservice::NodeGroupId ng_id,
        int64_t tx_term,
        txservice::CcHandlerResult<txservice::Void> *hd_res,
        const txservice::AlterTableInfo *alter_table_info,
        txservice::CcRequestBase *cc_req,
        txservice::CcShard *ccs,
        txservice::CcErrorCode *err_code);

    void UpsertTable(
        const txservice::TableSchema *old_table_schema,
        const txservice::TableSchema *new_table_schema,
        txservice::OperationType op_type,
        uint64_t write_time,
        txservice::NodeGroupId ng_id,
        int64_t tx_term,
        txservice::CcHandlerResult<txservice::Void> *hd_res,
        const txservice::AlterTableInfo *alter_table_info = nullptr,
        txservice::CcRequestBase *cc_req = nullptr,
        txservice::CcShard *ccs = nullptr,
        txservice::CcErrorCode *err_code = nullptr) override;

    void FetchTableCatalog(const txservice::TableName &ccm_table_name,
                           txservice::FetchCatalogCc *fetch_cc) override;

    void FetchCurrentTableStatistics(
        const txservice::TableName &ccm_table_name,
        txservice::FetchTableStatisticsCc *fetch_cc) override;

    void FetchTableStatistics(
        const txservice::TableName &ccm_table_name,
        txservice::FetchTableStatisticsCc *fetch_cc) override;

    bool UpsertTableStatistics(
        const txservice::TableName &ccm_table_name,
        const std::unordered_map<
            txservice::TableName,
            std::pair<uint64_t, std::vector<txservice::TxKey>>>
            &sample_pool_map,
        uint64_t version) override;

    void FetchTableRanges(txservice::FetchTableRangesCc *fetch_cc) override;

    void FetchRangeSlices(txservice::FetchRangeSlicesReq *fetch_cc) override;

    void FetchTableRangeSize(
        txservice::FetchTableRangeSizeCc *fetch_cc) override;

    bool DeleteOutOfRangeDataInternal(std::string delete_from_partition_sql,
                                      int32_t partition_id,
                                      const txservice::TxKey *start_k);

    bool DeleteOutOfRangeData(
        const txservice::TableName &table_name,
        int32_t partition_id,
        const txservice::TxKey *start_key,
        const txservice::TableSchema *table_schema) override;

    bool Read(const txservice::TableName &table_name,
              const txservice::TxKey &key,
              txservice::TxRecord &rec,
              bool &found,
              uint64_t &version_ts,
              const txservice::TableSchema *table_schema) override;

    /**
     * @brief Encodes an object for the data store: a deleted flag, which is
     * not set, the commit timestamp, and the object.
     * @param flush_rec The object's flush record.
     * @param[out] buf The stored value.
     */
    static void SerializeFlushRecord(const txservice::FlushRecord &flush_rec,
                                     std::vector<char> &buf);

    /**
     * @brief Encodes a deleted key that stays in the data store for a while:
     * the deleted flag, the delete's commit timestamp, and the time from which
     * TTLCompactionFilter drops it.
     * @param commit_ts The delete's commit timestamp.
     * @param expire_ts The expiration time in milliseconds.
     * @param[out] buf The stored value.
     */
    static void SerializeDelete(uint64_t commit_ts,
                                uint64_t expire_ts,
                                std::vector<char> &buf);
    static void DeserializeRecord(const char *payload,
                                  const size_t payload_size,
                                  std::string &rec_str,
                                  bool &is_deleted,
                                  int64_t &version_ts);
    static void DeserializeToTxRecord(const char *payload,
                                      const size_t payload_size,
                                      txservice::TxRecord::Uptr &typed_rec,
                                      bool &is_deleted,
                                      int64_t &version_ts);

    txservice::store::DataStoreHandler::DataStoreOpStatus FetchRecord(
        txservice::FetchRecordCc *fetch_cc,
        txservice::FetchSnapshotCc *fetch_snapshot_cc = nullptr) override;

    rocksdb::ColumnFamilyHandle *GetColumnFamilyHandler(const std::string &cf);

    std::vector<txservice::DataStoreSearchCond> CreateDataSerachCondition(
        int32_t obj_type, const std::string_view &pattern) override;

    std::function<void(size_t)> GenerateFetchBucketWork(
        txservice::FetchBucketDataCc *fetch_bucket_data_cc);

    txservice::store::DataStoreHandler::DataStoreOpStatus FetchBucketData(
        std::vector<txservice::FetchBucketDataCc *> fetch_bucket_data_ccs)
        override;

    txservice::store::DataStoreHandler::DataStoreOpStatus FetchBucketData(
        txservice::FetchBucketDataCc *fetch_bucket_data_cc) override;

    txservice::store::DataStoreHandler::DataStoreOpStatus LoadRangeSlice(
        const txservice::TableName &table_name,
        const txservice::KVCatalogInfo *kv_info,
        uint32_t range_partition_id,
        txservice::FillStoreSliceCc *load_slice_req) override;

    bool UpdateRangeSlices(const txservice::TableName &table_name,
                           uint64_t version,
                           txservice::TxKey range_start_key,
                           std::vector<const txservice::StoreSlice *> slices,
                           int32_t partition_id,
                           uint64_t range_version) override;

    bool UpdateRangeSlices(
        const std::vector<txservice::UpdateRangeSlicesReq>
            &update_range_slice_reqs,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr,
        const std::function<void()> *sync_yield_fptr = nullptr) override;

    bool UpsertRanges(const txservice::TableName &table_name,
                      const std::vector<txservice::SplitRangeInfo> &range_info,
                      uint64_t version) override;

    bool FetchTable(
        const txservice::TableName &table_name,
        std::string &schema_image,
        bool &found,
        uint64_t &version_ts,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr) override;

    bool DiscoverAllTableNames(
        txservice::TableEngine table_engine,
        std::vector<std::string> &norm_name_vec,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr) override;

    //-- database
    bool UpsertDatabase(
        txservice::TableEngine table_engine,
        std::string_view db,
        std::string_view definition,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr) override;
    bool DropDatabase(
        txservice::TableEngine table_engine,
        std::string_view db,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr) override;
    bool FetchDatabase(
        txservice::TableEngine table_engine,
        std::string_view db,
        std::string &definition,
        bool &found,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr) override;
    bool FetchAllDatabase(
        txservice::TableEngine table_engine,
        std::vector<std::string> &dbnames,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr) override;

    bool DropKvTable(const std::string &kv_table_name) override;

    void DropKvTableAsync(const std::string &kv_table_name) override;

    void SetTxService(txservice::TxService *tx_service);

    std::string CreateKVCatalogInfo(
        const txservice::TableSchema *table_schema) const override;
    txservice::KVCatalogInfo::uptr DeserializeKVCatalogInfo(
        const std::string &kv_info_str, size_t &offset) const override;

    std::string CreateNewKVCatalogInfo(
        const txservice::TableName &table_name,
        const txservice::TableSchema *current_table_schema,
        txservice::AlterTableInfo &alter_table_info) override;

    /**
     * @brief Write batch historical versions into DataStore.
     *
     */
    bool PutArchivesAll(
        std::unordered_map<
            std::string_view,
            std::vector<std::unique_ptr<txservice::FlushTaskEntry>>> &batch,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr) override;
    /**
     * @brief Copy record from base/sk table to mvcc_archives.
     */
    bool CopyBaseToArchive(
        std::unordered_map<
            std::string_view,
            std::vector<std::unique_ptr<txservice::FlushTaskEntry>>> &batch,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr) override;

    /**
     * @brief  Get the latest visible(commit_ts <= upper_bound_ts)
     * historical version.
     */
    bool FetchVisibleArchive(const txservice::TableName &table_name,
                             const txservice::KVCatalogInfo *kv_info,
                             const txservice::TxKey &key,
                             const uint64_t upper_bound_ts,
                             txservice::TxRecord &rec,
                             txservice::RecordStatus &rec_status,
                             uint64_t &commit_ts) override;

    /**
     * @brief  Fetch all archives whose commit_ts >= from_ts.
     */
    bool FetchArchives(const txservice::TableName &table_name,
                       const txservice::KVCatalogInfo *kv_info,
                       const txservice::TxKey &key,
                       std::vector<txservice::VersionTxRecord> &archives,
                       uint64_t from_ts) override;

    bool NeedCopyRange() const override;

    // call this function before Connect().
    bool AppendPreBuiltTable(const txservice::TableName &table_name,
                             const std::string &kv_table_name) override
    {
        pre_built_tables_.emplace(
            txservice::TableName(
                table_name.String(), table_name.Type(), table_name.Engine()),
            kv_table_name);
        return true;
    }

    void RestoreTxCache(txservice::NodeGroupId cc_ng_id,
                        int64_t cc_ng_term) override;

    void ParallelIterateTable(
        txservice::NodeGroupId cc_ng_id,
        uint64_t cc_ng_term,
        std::shared_ptr<
            std::queue<std::pair<txservice::TableName, std::string>>>
            table_names,
        uint16_t core_cnt,
        std::shared_ptr<bthread::Mutex> task_mutex,
        const size_t batch_size,
        const size_t concurrent_cc_count,
        std::shared_ptr<std::atomic<txservice::CcErrorCode>>
            cancel_data_loading_on_error,
        std::shared_ptr<std::atomic<uint16_t>> on_flying_count);

    static void EncodeToKvKey(uint16_t bucket_id, std::string &key_out);
    static void EncodeToKvKey(uint16_t bucket_id,
                              const std::string_view &tx_key,
                              std::string &key_out);
    static void EncodeToKvKey(const txservice::TxKey &tx_key,
                              std::string &key_out);
    static std::string DecodeTxKeyFromKvKey(const char *data, size_t size);
    static uint16_t DecodeBucketIdFromKvKey(const char *data, size_t size);

    bool OnLeaderStart(uint32_t ng_id,
                       int64_t term,
                       uint32_t *next_leader_node) override;

    void OnStartFollowing(uint32_t ng_id,
                          uint32_t leader_node_id,
                          int64_t term,
                          int64_t standby_term,
                          bool resubscribe) override;

    void OnShutdown() override;

    virtual void Shutdown() = 0;

protected:
    /**
     * @brief Adds what a flush does to one key to a write batch: a put of the
     * object, or a delete if the key was deleted.
     *
     * An object that has expired is put like any other: compactions drop it
     * once the log has no more updates of it to replay (expiry_clock_). A flush
     * during recovery stores a delete instead of removing the key, for the
     * replay may still bring older records of it
     * (txservice::RecoveryDeleteExpireTs()).
     *
     * @param cfh The table's column family.
     * @param flush_rec The key's flush record.
     * @param during_recovery Whether the flush runs during recovery.
     * @param[in,out] write_batch The write batch.
     * @return The size of the added key and value.
     */
    static size_t AddFlushRecord(rocksdb::ColumnFamilyHandle *cfh,
                                 const txservice::FlushRecord &flush_rec,
                                 bool during_recovery,
                                 rocksdb::WriteBatch &write_batch);

    virtual bool StartDB(bool is_ng_leader,
                         uint32_t *next_leader = nullptr) = 0;

#if ROCKSDB_CLOUD_FS
    virtual rocksdb::DBCloud *GetDBPtr() = 0;
#else
    virtual rocksdb::DB *GetDBPtr() const = 0;
#endif

    rocksdb::InfoLogLevel StringToInfoLogLevel(
        const std::string &log_level_str);

    rocksdb::InfoLogLevel info_log_level_;
    const bool enable_stats_;
    const uint32_t stats_dump_period_sec_;
    const std::string storage_path_;
    const size_t max_write_buffer_number_;
    const size_t max_background_jobs_;
    const size_t max_background_flushes_;
    const size_t max_background_compactions_;
    const size_t target_file_size_base_;
    const size_t target_file_size_multiplier_;
    const size_t write_buff_size_;
    const bool use_direct_io_for_flush_and_compaction_;
    const bool use_direct_io_for_read_;
    const size_t level0_stop_writes_trigger_;
    const size_t level0_slowdown_writes_trigger_;
    const size_t level0_file_num_compaction_trigger_;
    const size_t max_bytes_for_level_base_;
    const size_t max_bytes_for_level_multiplier_;
    const std::string compaction_style_;
    const size_t soft_pending_compaction_bytes_limit_;
    const size_t hard_pending_compaction_bytes_limit_;
    const size_t max_subcompactions_;
    const size_t write_rate_limit_;
    const size_t batch_write_size_;
    size_t periodic_compaction_seconds_;
    uint64_t delete_obsolete_files_period_micros_;
    std::string dialy_offpeak_time_utc_;
    const std::string db_path_;
    const std::string ckpt_path_;
    const std::string backup_path_;
    const std::string received_snapshot_path_;
    bool create_db_if_missing_{false};
    bool tx_enable_cache_replacement_{true};

    std::unordered_map<txservice::TableName, std::string> pre_built_tables_;

    std::mutex column_families_mux_;
    std::unordered_map<std::string,
                       std::unique_ptr<rocksdb::ColumnFamilyHandle>>
        column_families_;
    std::unique_ptr<txservice::TxWorkerPool> query_worker_pool_;
    std::shared_mutex db_mux_;
    std::mutex ddl_mux_;
    /**
     * The time by which compactions decide what has expired
     * (txservice::Sharder::LocalExpiryClock()), as of the latest flush. 0 from
     * the start of the database to the first flush: nothing has.
     */
    std::atomic<uint64_t> expiry_clock_{0};
    // Worker that replace snapshot, load snapshot, delete expired snapshot.
    // These operations must be done in sequence.
    std::unique_ptr<txservice::TxWorkerPool> db_manage_worker_;

    struct UpsertTableReq
    {
        UpsertTableReq(txservice::TableEngine table_engine,
                       const std::string &old_schema_kv_table_name,
                       uint64_t old_schema_version,
                       const std::string &new_schema_kv_table_name,
                       const std::string &new_schema_table_name,
                       txservice::OperationType op_type,
                       uint64_t write_time,
                       txservice::NodeGroupId ng_id,
                       int64_t tx_term,
                       const txservice::AlterTableInfo *alter_table_info,
                       txservice::CcRequestBase *cc_req,
                       txservice::CcShard *ccs,
                       txservice::CcErrorCode *err_code)
            : table_engine_(table_engine),
              old_schema_kv_table_name_(old_schema_kv_table_name),
              old_schema_version_(old_schema_version),
              new_schema_kv_table_name_(new_schema_kv_table_name),
              new_schema_table_name_(new_schema_table_name),
              op_type_(op_type),
              write_time_(write_time),
              ng_id_(ng_id),
              tx_term_(tx_term),
              alter_table_info_(alter_table_info),
              cc_req_(cc_req),
              ccs_(ccs),
              err_code_(err_code)
        {
        }

        txservice::TableEngine table_engine_;
        const std::string old_schema_kv_table_name_;
        uint64_t old_schema_version_;
        const std::string new_schema_kv_table_name_;
        const std::string new_schema_table_name_;
        txservice::OperationType op_type_;
        uint64_t write_time_;
        txservice::NodeGroupId ng_id_;
        int64_t tx_term_;
        const txservice::AlterTableInfo *alter_table_info_;
        txservice::CcRequestBase *cc_req_;
        txservice::CcShard *ccs_;
        txservice::CcErrorCode *err_code_;
    };
    std::mutex pending_ddl_mux_;
    std::queue<UpsertTableReq> pending_ddl_req_;
};

#if ROCKSDB_CLOUD_FS
class RocksDBCloudHandlerImpl : public RocksDBHandler
{
public:
    explicit RocksDBCloudHandlerImpl(
        const EloqShare::RocksDBCloudConfig &cloud_config,
        const EloqShare::RocksDBConfig &config,
        bool create_if_missing,
        bool tx_enable_cache_replacement);

    ~RocksDBCloudHandlerImpl() override;

    bool IsSharedStorage() const override
    {
        return false;
    }

    bool CreateSnapshot(const std::string &snapshot_path,
                        std::vector<std::string> &snapshot_files);
    bool CreateSnapshotForStandby(uint32_t ng_id,
                                  std::vector<std::string> &snapshot_files,
                                  uint64_t snapshot_ts) override;
    bool CreateSnapshotForBackup(
        const std::string &backup_name,
        std::vector<std::string> &snapshot_files) override;
    bool RemoveBackupSnapshot(const std::string &backup_name) override;

    bool SendSnapshotToRemote(uint32_t ng_id,
                              int64_t ng_term,
                              std::vector<std::string> &snapshot_files,
                              const std::string &remote_dest) override;

    bool OnSnapshotReceived(
        const txservice::remote::OnSnapshotSyncedRequest *req) override;

    std::string SnapshotSyncDestPath() const override;

    void Shutdown() override;

protected:
    rocksdb::DBCloud *GetDBPtr() override;
    bool StartDB(bool is_ng_leader, uint32_t *next_leader = nullptr) override;

private:
    bool SendFileToRemoteNode(const std::string &snapshot_path,
                              const std::string &remote_path);
    bool OpenCloudDB(const rocksdb::CloudFileSystemOptions &cfs_options,
                     bool is_ng_leader,
                     uint32_t *next_leader_node = nullptr);
    bool OverrideDB(const std::string &new_snapshot_path);
    const EloqShare::RocksDBCloudConfig cloud_config_;

    std::shared_ptr<rocksdb::FileSystem> cloud_fs_;
    std::unique_ptr<rocksdb::Env> cloud_env_;
    rocksdb::DBCloud *db_;
    std::unique_ptr<TTLCompactionFilter> ttl_compaction_filter_{nullptr};
};

#else

class RocksDBHandlerImpl : public RocksDBHandler
{
public:
    explicit RocksDBHandlerImpl(const EloqShare::RocksDBConfig &config,
                                bool create_if_missing = false,
                                bool tx_enable_cache_replacement = true);

    ~RocksDBHandlerImpl();

    bool IsSharedStorage() const override
    {
        return false;
    }

    bool CreateSnapshot(const std::string &snapshot_path,
                        std::vector<std::string> &snapshot_files);
    bool CreateSnapshotForStandby(uint32_t ng_id,
                                  std::vector<std::string> &snapshot_files,
                                  uint64_t snapshot_ts) override;
    bool CreateSnapshotForBackup(const std::string &backup_name,
                                 std::vector<std::string> &snapshot_files,
                                 uint64_t backup_ts) override;
    bool RemoveBackupSnapshot(const std::string &backup_name) override;

    bool SendSnapshotToRemote(uint32_t ng_id,
                              int64_t ng_term,
                              std::vector<std::string> &snapshot_files,
                              const std::string &remote_dest) override;

    bool OnSnapshotReceived(
        const txservice::remote::OnSnapshotSyncedRequest *req) override;

    std::string SnapshotSyncDestPath() const override;

    void Shutdown() override;

protected:
    rocksdb::DB *GetDBPtr() const override;
    bool StartDB(bool is_ng_leader, uint32_t *next_leader = nullptr) override;

private:
    bool SendFileToRemoteNode(const std::string &snapshot_path,
                              const std::string &remote_path);

    bool OverrideDB(const std::string &new_snapshot_path);
    rocksdb::DB *db_{nullptr};
    std::unique_ptr<EloqKV::TTLCompactionFilter> ttl_compaction_filter_{
        nullptr};
    std::unique_ptr<txservice::TxWorkerPool> rsync_task_pool_{nullptr};

    friend class RocksdbSnapshotCopier;
};

#endif  // ROCKSDB_CLOUD_FS

}  // namespace EloqKV
