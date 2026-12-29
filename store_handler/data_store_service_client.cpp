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
#include "data_store_service_client.h"

#include <bthread/condition_variable.h>
#include <bthread/mutex.h>
#include <glog/logging.h>

#include <algorithm>
#include <boost/lexical_cast.hpp>
#include <boost/uuid/uuid.hpp>
#include <boost/uuid/uuid_generators.hpp>
#include <boost/uuid/uuid_io.hpp>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <filesystem>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "cc_req_misc.h"
#include "data_store_service_client_closure.h"
#include "eloq_data_store_service/data_store_service_config.h"
#include "eloq_data_store_service/data_store_service_util.h"
#include "eloq_data_store_service/object_pool.h"  // ObjectPool
#include "eloq_data_store_service/thread_worker_pool.h"
#include "metrics.h"
#include "sharder.h"
#include "store_util.h"  // host_to_big_endian
#include "tx_key.h"
#include "tx_service/include/cc/local_cc_shards.h"
#include "tx_service/include/error_messages.h"
#include "tx_service/include/sequences/sequences.h"

#ifdef DATA_STORE_TYPE_ELOQDSS_ELOQSTORE
#include "eloq_data_store_service/eloqstore/include/utils.h"
#include "gflags/gflags.h"
DECLARE_string(eloq_store_data_path_list);
#endif

namespace EloqDS
{
DECLARE_uint32(ckpt_batch_writes_per_core);

thread_local ObjectPool<BatchWriteRecordsClosure> batch_write_closure_pool_;
thread_local ObjectPool<FlushDataClosure> flush_data_closure_pool_;
thread_local ObjectPool<DeleteRangeClosure> delete_range_closure_pool_;
thread_local ObjectPool<ReadClosure> read_closure_pool_;
thread_local ObjectPool<DropTableClosure> drop_table_closure_pool_;
thread_local ObjectPool<ScanNextClosure> scan_next_closure_pool_;
thread_local ObjectPool<CreateSnapshotForBackupClosure>
    create_snapshot_for_backup_closure_pool_;
thread_local ObjectPool<CreateSnapshotForBackupCallbackData>
    create_snapshot_for_backup_callback_data_pool_;

thread_local ObjectPool<SyncCallbackData> sync_callback_data_pool_;
thread_local ObjectPool<FetchTableCallbackData> fetch_table_callback_data_pool_;
thread_local ObjectPool<FetchDatabaseCallbackData> fetch_db_callback_data_pool_;
thread_local ObjectPool<FetchAllDatabaseCallbackData>
    fetch_all_dbs_callback_data_pool_;
thread_local ObjectPool<UpsertDatabaseCallbackData>
    upsert_db_callback_data_pool_;
thread_local ObjectPool<DropDatabaseCallbackData> drop_db_callback_data_pool_;
thread_local ObjectPool<DiscoverAllTableNamesCallbackData>
    discover_all_tables_callback_data_pool_;
thread_local ObjectPool<SyncPutAllData> sync_putall_data_pool_;
thread_local ObjectPool<SyncConcurrentRequest> sync_concurrent_request_pool_;
thread_local ObjectPool<PartitionFlushState> partition_flush_state_pool_;
thread_local ObjectPool<PartitionCallbackData> partition_callback_data_pool_;

static const uint64_t MAX_WRITE_BATCH_SIZE = 64 * 1024 * 1024;  // 64MB
/**
 * The size of a batch in PutAll if the store makes each batch durable by
 * itself. Smaller, because the records of a batch turn evictable, and their
 * copies are freed, only when all of it is written.
 */
static const uint64_t MAX_DURABLE_BATCH_SIZE = 16 * 1024 * 1024;

static const std::string_view kv_table_catalogs_name("table_catalogs");
static const std::string_view kv_database_catalogs_name("db_catalogs");
static const std::string_view kv_range_table_name("table_ranges");
static const std::string_view kv_range_slices_table_name("table_range_slices");
static const std::string_view kv_last_range_id_name(
    "table_last_range_partition_id");
static const std::string_view kv_table_statistics_name("table_statistics");
static const std::string_view kv_table_statistics_version_name(
    "table_statistics_version");
static const std::string_view kv_mvcc_archive_name("mvcc_archives");
static const std::string_view KEY_SEPARATOR("\\");

// Notice:
// In order to distinguish the data tables of different engines at the
// KV layer, we added the prefix "{EngineType}_" when generating the
// KvTableName, such as eloqkv_, eloqsql_, eloqdoc_, ihash_, irange_, etc. So,
// the KvTableName of the system table should not conflict with the names of
// these data tables.
// Also, we add the prefix "{EngineType}_" to BaseTableName
// as the key of schemas records stored in "table_catalogs" table, such as
// "eloqkv_data_table_0", "eloqsql_t1", "eloqdoc_c1", "ihash_sequence...", etc.
// And, add the prefix "{EngineType}_" to the key of db catalog records stored
// in "db_catalogs".

DataStoreServiceClient::~DataStoreServiceClient()
{
    upsert_table_worker_.Shutdown();
}

/**
 * @brief Configures the data store service client with cluster manager
 * information.
 *
 * Initializes the client with cluster configuration including node hostnames
 * and ports. Logs all node information for debugging purposes and stores the
 * cluster manager reference for future use.
 *
 * @param cluster_manager Reference to the cluster manager containing shard and
 * node information.
 */
void DataStoreServiceClient::SetupConfig(
    const DataStoreServiceClusterManager &cluster_manager)
{
    auto current_version =
        dss_topology_version_.load(std::memory_order_acquire);
    auto new_version = cluster_manager.GetTopologyVersion();
    if (current_version <= cluster_manager.GetTopologyVersion() &&
        dss_topology_version_.compare_exchange_strong(current_version,
                                                      new_version))
    {
        for (const auto &[_, group] : cluster_manager.GetAllShards())
        {
            for (const auto &node : group.nodes_)
            {
                LOG(INFO) << "Node Hostname: " << node.host_name_
                          << ", Port: " << node.port_;
            }
            // The first node is the owner of shard.
            assert(group.nodes_.size() > 0);
            while (!UpgradeShardVersion(group.shard_id_,
                                        group.version_,
                                        group.nodes_[0].host_name_,
                                        group.nodes_[0].port_))
            {
                LOG(INFO) << "UpgradeShardVersion failed, retry";
                bthread_usleep(1000000);
            }
            LOG(INFO) << "DataStoreServiceCliet UpgradeShardVersion success, "
                         "shard_id:"
                      << group.shard_id_ << ", version:" << group.version_
                      << ", owner_node:" << group.nodes_[0].host_name_ << ":"
                      << group.nodes_[0].port_;
        }
    }
    else
    {
        LOG(INFO)
            << "DataStoreServiceCliet SetupConfig skipped, current_version:"
            << current_version << ", new_version:" << new_version;
    }
}

void DataStoreServiceClient::TxConfigsToDssClusterConfig(
    uint32_t node_id,
    const std::unordered_map<uint32_t, std::vector<txservice::NodeConfig>>
        &ng_configs,
    const std::unordered_map<uint32_t, uint32_t> &ng_leaders,
    DataStoreServiceClusterManager &cluster_manager)
{
    std::unordered_map<uint32_t, DSSNode> nodes_map;
    for (auto &[ng_id, ng_members] : ng_configs)
    {
        for (auto &node_config : ng_members)
        {
            nodes_map.try_emplace(node_config.node_id_,
                                  node_config.host_name_,
                                  TxPort2DssPort(node_config.port_));
        }
    }

    for (auto &[ng_id, ng_members] : ng_configs)
    {
        // add nodes
        bool contain_this_node = false;
        for (auto &node_config : ng_members)
        {
            if (node_config.IsCandidate())
            {
                if (node_config.node_id_ == node_id)
                {
                    contain_this_node = true;
                }
                cluster_manager.AddShardMember(
                    ng_id, nodes_map.at(node_config.node_id_));
            }
        }
        // set primary node
        if (ng_leaders.find(ng_id) != ng_leaders.end())
        {
            uint32_t leader_id = ng_leaders.at(ng_id);
            assert(nodes_map.find(leader_id) != nodes_map.end());
            if (nodes_map.find(leader_id) != nodes_map.end())
            {
                cluster_manager.UpdatePrimaryNode(ng_id,
                                                  nodes_map.at(leader_id));
            }
            if (leader_id == node_id)
            {
                contain_this_node = true;
                cluster_manager.SwitchShardToReadWrite(ng_id,
                                                       DSShardStatus::Closed);
            }
        }

        // set this node
        if (contain_this_node && nodes_map.find(node_id) != nodes_map.end())
        {
            auto &this_node_config = nodes_map.at(node_id);
            cluster_manager.SetThisNode(this_node_config.host_name_,
                                        this_node_config.port_);
        }
    }
}

/**
 * @brief Establishes connection to the data store service.
 *
 * Attempts to connect to the data store service with retry logic. Initializes
 * pre-built tables and retries up to 5 times with 1-second delays between
 * attempts. Returns true if connection succeeds, false otherwise.
 *
 * @return true if connection is successful, false if all retry attempts fail.
 */
bool DataStoreServiceClient::Connect()
{
    if (!need_bootstrap_)
    {
        return true;
    }
    creating_prebuilt_tables_.store(true, std::memory_order_release);
    bool succeed = false;
    for (int retry = 1; retry <= 5 && !succeed; retry++)
    {
        if (!InitPreBuiltTables())
        {
            succeed = false;
            bthread_usleep(1000000);
        }
        else
        {
            succeed = true;
        }
    }
    creating_prebuilt_tables_.store(false, std::memory_order_release);
    return succeed;
}

/**
 * @brief Schedules timer-based tasks for the data store service.
 *
 * Currently not implemented. This method is a placeholder for future
 * timer-based functionality such as periodic cleanup, health checks, or
 * maintenance tasks. Will assert and log an error if called.
 */
void DataStoreServiceClient::ScheduleTimerTasks()
{
    LOG(WARNING) << "ScheduleTimerTasks not implemented (noop)";
}

/**
 * @brief Batch-writes a set of flush tasks into KV tables using concurrent
 * partition processing.
 *
 * Processes the provided flush tasks grouped by table and partition, serializes
 * each record (object tables use raw encoded blobs; non-object tables encode
 * tx-records with unpack info), and issues batched PUT/DELETE operations via
 * BatchWriteRecords. The method uses a concurrent approach where different
 * partitions can flush simultaneously, but each partition maintains
 * serialization (only one request in-flight per partition at a time).
 *
 * Key features:
 * - Concurrent processing across different partitions
 * - Per-partition serialization to respect KV store constraints
 * - Automatic batching based on MAX_WRITE_BATCH_SIZE (64MB)
 * - Chained callbacks within each partition for sequential processing
 * - Global coordination to wait for all partitions to complete
 *
 * If the store makes each batch durable by itself (partition_progress_fptr is
 * set and NeedPersistKV() is false), batches are smaller
 * (MAX_DURABLE_BATCH_SIZE), and each frees its records and marks their cc
 * entries as saved once it is written. Only a few batches per core and disk of
 * the store are in flight then (ckpt_batch_writes_per_core), so that they end
 * one after another and memory becomes free steadily.
 *
 * The function distinguishes hash- and range-partitioned tables, computes
 * per-partition batches, and updates per-record timestamps/TTLs and operation
 * types. On any partition-level error, the function logs the failure and
 * returns false.
 *
 * @param flush_task Mapping from KV table name to a vector of flush task
 *                   entries containing the records to write. Each entry's
 *                   data_sync_vec_ provides the sequence of records for that
 *                   flush task.
 * @return true if all partitions completed successfully; false if any partition
 *         reported an error.
 */
bool DataStoreServiceClient::PutAll(
    std::unordered_map<std::string_view,
                       std::vector<std::unique_ptr<txservice::FlushTaskEntry>>>
        &flush_task,
    const std::function<void()> *yield_fptr,
    const std::function<void()> *resume_fptr,
    const std::function<void()> *sync_yield_fptr,
    const std::function<void(uint64_t, uint64_t)> *partition_progress_fptr)
{
    return PutAllImpl(flush_task,
                      yield_fptr,
                      resume_fptr,
                      sync_yield_fptr,
                      partition_progress_fptr);
}

bool DataStoreServiceClient::PutAllImpl(
    std::unordered_map<std::string_view,
                       std::vector<std::unique_ptr<txservice::FlushTaskEntry>>>
        &flush_task,
    const std::function<void()> *yield_fptr,
    const std::function<void()> *resume_fptr,
    const std::function<void()> *sync_yield_fptr,
    const std::function<void(uint64_t, uint64_t)> *partition_progress_fptr)
{
    DLOG(INFO) << "DataStoreServiceClient::PutAll called with "
               << flush_task.size() << " tables to flush.";
    uint64_t now = txservice::LocalCcShards::ClockTsInMillseconds();
    // Create global coordinator
    SyncPutAllData *sync_putall = sync_putall_data_pool_.NextObject();
    PoolableGuard sync_putall_guard(sync_putall);
    sync_putall->Reset();
    size_t records_count = 0;

    std::vector<PartitionCallbackData *> callback_data_list;
    const txservice::NewestTermByNodeGroup newest_terms =
        txservice::FindNewestTerms(flush_task);

    // Whether a batch may publish its cc entries' ckpt ts the moment it is
    // written. Only sound when the store guarantees durability on
    // BatchWriteRecords return (EloqStore). Stores that defer durability to
    // PersistKV (RocksDB-backed) must not mark entries clean that early: a
    // later PersistKV failure would leave un-persisted records already marked
    // clean and therefore never re-flushed. For those, no entries are
    // collected and no request is armed here; FlushDataImpl publishes the
    // ckpt ts after PersistKV succeeds.
    // The caller only installs a progress callback when the rest of this
    // flush becomes durable together with each base batch. MVCC archives
    // are written after PutAll, so even EloqStore must defer publication in
    // that mode until PutArchivesAll succeeds.
    const bool ckpt_ts_on_batch_complete =
        !NeedPersistKV() && partition_progress_fptr != nullptr;
    // Only batches that free memory are worth waiting for.
    const bool in_line =
        ckpt_ts_on_batch_complete && FLAGS_ckpt_batch_writes_per_core > 0;

    // Process each table
    for (auto &[kv_table_name, entries] : flush_task)
    {
        // FlushDataTask normally creates a table bucket together with its
        // first entry, but PutAll is a public handler API and callers may pass
        // an empty bucket. It carries no work and, importantly, has no task
        // from which a TableName could be derived.
        if (entries.empty())
        {
            continue;
        }
        auto &table_name = entries.front()->data_sync_task_->table_name_;

        // Group records by partition
        std::unordered_map<uint32_t, std::vector<std::pair<size_t, size_t>>>
            hash_partitions_map;
        std::unordered_map<uint32_t, std::vector<size_t>> range_partitions_map;

        // A merged flush buffer can straddle a leader-term transition. Discard
        // older tasks before grouping any records, even when their records
        // occupy a kv partition with no newer-term record in this buffer: the
        // new term's checkpoint owns the current in-memory contents. Terms
        // from different node groups are unrelated.
        size_t flush_task_entry_idx = 0;
        for (auto &entry : entries)
        {
            const size_t entry_idx = flush_task_entry_idx++;
            if (!txservice::IsNewestTerm(*entry, newest_terms))
            {
                continue;
            }
            auto &batch = *entry->data_sync_vec_;
            if (batch.empty())
            {
                continue;
            }
            records_count += batch.size();
            if (table_name.IsHashPartitioned())
            {
                for (size_t i = 0; i < batch.size(); ++i)
                {
                    int32_t kv_partition_id =
                        KvPartitionIdOf(batch[i].partition_id_, false);
                    auto [it, inserted] =
                        hash_partitions_map.try_emplace(kv_partition_id);
                    if (inserted)
                    {
                        it->second.reserve(batch.size() /
                                           txservice::total_hash_partitions *
                                           2 * entries.size());
                    }
                    it->second.emplace_back(entry_idx, i);
                }
            }
            else
            {
                // All records in the batch are in the same partition for range
                // table
                int32_t partition_id =
                    KvPartitionIdOf(batch[0].partition_id_, true);
                auto [it, _] = range_partitions_map.try_emplace(partition_id);
                it->second.emplace_back(entry_idx);
            }
        }

        uint16_t parts_cnt_per_key = 1;
        uint16_t parts_cnt_per_record = 5;
        if (table_name.IsHashPartitioned() && table_name.IsObjectTable())
        {
            parts_cnt_per_record = 1;
        }

        // Create partition states and prepare batches
        // Process hash partitions
        for (auto &[partition_id, flush_recs] : hash_partitions_map)
        {
            auto partition_state = partition_flush_state_pool_.NextObject();
            partition_state->Reset(partition_id, false);
            auto callback_data = partition_callback_data_pool_.NextObject();
            callback_data->Reset(partition_state, sync_putall, kv_table_name);

            // Prepare batches for this partition
            PreparePartitionBatches(*partition_state,
                                    sync_putall,
                                    ckpt_ts_on_batch_complete,
                                    flush_recs,
                                    entries,
                                    table_name,
                                    parts_cnt_per_key,
                                    parts_cnt_per_record,
                                    now);

            sync_putall->partition_states_.push_back(partition_state);
            callback_data_list.push_back(callback_data);
        }

        hash_partitions_map.clear();

        // Process range partitions
        for (auto &[partition_id, flush_recs] : range_partitions_map)
        {
            auto partition_state = partition_flush_state_pool_.NextObject();
            partition_state->Reset(partition_id, true);
            auto callback_data = partition_callback_data_pool_.NextObject();
            callback_data->Reset(partition_state, sync_putall, kv_table_name);

            // Prepare batches for this partition
            PrepareRangePartitionBatches(*partition_state,
                                         sync_putall,
                                         ckpt_ts_on_batch_complete,
                                         flush_recs,
                                         entries,
                                         table_name,
                                         parts_cnt_per_key,
                                         parts_cnt_per_record,
                                         now);

            sync_putall->partition_states_.push_back(partition_state);
            callback_data_list.push_back(callback_data);
        }

        range_partitions_map.clear();
    }

    // Set up global coordinator
    for (const auto *ps : sync_putall->partition_states_)
    {
        sync_putall->total_batches_ += ps->PendingBatchCount();
        sync_putall->total_bytes_ += ps->ChargedBytes();
    }

    // Install coroutine callbacks before starting async writes: a local
    // backend may complete synchronously and otherwise miss the wake-up
    // handshake entirely.
    if (yield_fptr != nullptr && resume_fptr != nullptr)
    {
        sync_putall->SetCoroCallbacks(yield_fptr, resume_fptr);
    }
    sync_putall->SetProgressCallback(partition_progress_fptr);

    // Start concurrent processing for each partition
    constexpr size_t MAX_BATCH_WRITES_WITHOUT_YIELD = 10;
    size_t batch_writes_since_yield = 0;

    for (PartitionCallbackData *callback_data : callback_data_list)
    {
        const PartitionFlushState *partition_state =
            callback_data->partition_state;
        // A partition is only created for records, so it has a batch.
        assert(partition_state->PendingBatchCount() > 0);
        callback_data->data_shard_id_ =
            GetShardIdByPartitionId(partition_state->partition_id,
                                    partition_state->is_range_partitioned);
        if (in_line)
        {
            callback_data->write_line_ = &WriteLineOf(
                callback_data->data_shard_id_, partition_state->partition_id);
            callback_data->write_line_->Submit(callback_data);
        }
        else
        {
            SendNextBatch(callback_data);
        }

        batch_writes_since_yield++;
        if (sync_yield_fptr != nullptr &&
            batch_writes_since_yield >= MAX_BATCH_WRITES_WITHOUT_YIELD)
        {
            (*sync_yield_fptr)();
            batch_writes_since_yield = 0;
        }
    }
    // Wait for all batches to complete
    if (yield_fptr != nullptr && resume_fptr != nullptr)
    {
        sync_putall->Wait(yield_fptr, resume_fptr);
    }
    else
    {
        sync_putall->Wait();
    }

    // Check for errors
    for (auto &partition_state : sync_putall->partition_states_)
    {
        if (partition_state->IsFailed())
        {
            LOG(ERROR) << "PutAll failed for partition "
                       << partition_state->partition_id << " with error: "
                       << partition_state->result.error_msg();
            for (auto &callback_data : callback_data_list)
            {
                callback_data->Clear();
                callback_data->Free();
            }

            return false;
        }
    }

    for (auto &callback_data : callback_data_list)
    {
        callback_data->Clear();
        callback_data->Free();
    }

    if (metrics::enable_kv_metrics)
    {
        metrics::kv_meter->Collect(
            metrics::NAME_KV_FLUSH_ROWS_TOTAL, records_count, "base");
    }

    return true;
}

/**
 * @brief Persists data from specified KV tables to storage.
 *
 * Flushes data from the provided KV table names to persistent storage using
 * asynchronous flush operations. Waits for completion and returns
 * success/failure status. Logs warnings on failure and debug info on success.
 *
 * @param kv_table_names Vector of KV table names to persist.
 * @return true if all tables are persisted successfully, false if any operation
 * fails.
 */
bool DataStoreServiceClient::PersistKV(
    const std::vector<std::string> &kv_table_names,
    const std::function<void()> *yield_fptr,
    const std::function<void()> *resume_fptr)
{
    SyncCallbackData *callback_data = sync_callback_data_pool_.NextObject();
    PoolableGuard guard(callback_data);
    callback_data->Reset();

    if (yield_fptr != nullptr && resume_fptr != nullptr)
    {
        callback_data->SetCoroCallbacks(yield_fptr, resume_fptr);
    }
    FlushData(kv_table_names, callback_data, &SyncCallback);
    if (yield_fptr != nullptr && resume_fptr != nullptr)
    {
        callback_data->Wait(yield_fptr, resume_fptr);
    }
    else
    {
        callback_data->Wait();
    }
    if (callback_data->Result().error_code() !=
        EloqDS::remote::DataStoreError::NO_ERROR)
    {
        LOG(WARNING) << "DataStoreHandler: Failed to do PersistKV. Error: "
                     << callback_data->Result().error_msg();
        return false;
    }
    LOG(INFO) << "DataStoreHandler::PersistKV success.";

    return true;
}

uint64_t DataStoreServiceClient::ApproxStoreKeyCount()
{
    uint64_t total_key_count = 0;
    std::vector<uint32_t> shard_ids = GetAllDataShards();

    for (uint32_t shard_id : shard_ids)
    {
        if (IsLocalShard(shard_id))
        {
            total_key_count +=
                data_store_service_->GetApproxStoreKeyCount(shard_id);
            continue;
        }

        uint32_t node_index = GetOwnerNodeIndexOfShard(shard_id);
        auto *channel = dss_nodes_[node_index].Channel();
        if (channel == nullptr)
        {
            continue;
        }

        remote::DataStoreRpcService_Stub stub(channel);
        brpc::Controller cntl;
        cntl.set_timeout_ms(60000);

        remote::ApproxStoreKeyCountRequest req;
        remote::ApproxStoreKeyCountResponse resp;
        req.set_shard_id(shard_id);
        stub.GetApproxStoreKeyCount(&cntl, &req, &resp, nullptr);

        if (cntl.Failed() ||
            resp.result().error_code() != remote::DataStoreError::NO_ERROR)
        {
            continue;
        }

        total_key_count += resp.key_count();
    }

    return total_key_count;
}

bool DataStoreServiceClient::CompactStore()
{
    bool success = true;
    std::vector<uint32_t> shard_ids = GetAllDataShards();

    for (uint32_t shard_id : shard_ids)
    {
        if (IsLocalShard(shard_id))
        {
            success = data_store_service_->CompactStore(shard_id) && success;
            continue;
        }

        uint32_t node_index = GetOwnerNodeIndexOfShard(shard_id);
        auto *channel = dss_nodes_[node_index].Channel();
        if (channel == nullptr)
        {
            success = false;
            continue;
        }

        remote::DataStoreRpcService_Stub stub(channel);
        brpc::Controller cntl;
        cntl.set_timeout_ms(60000);

        remote::CompactStoreRequest req;
        remote::CompactStoreResponse resp;
        req.set_shard_id(shard_id);
        stub.CompactStore(&cntl, &req, &resp, nullptr);

        if (cntl.Failed() ||
            resp.result().error_code() != remote::DataStoreError::NO_ERROR)
        {
            success = false;
        }
    }

    return success;
}

/**
 * @brief Upserts table schema information to the data store.
 *
 * Handles table creation, modification, and deletion operations by updating
 * table schema information in the data store. Validates leadership, processes
 * the operation asynchronously, and sets appropriate error codes on failure.
 * Supports various operation types including CREATE, DROP, and ALTER
 * operations.
 *
 * @param old_table_schema Pointer to the existing table schema (nullptr for
 * CREATE).
 * @param new_table_schema Pointer to the new table schema.
 * @param op_type Type of operation (CREATE, DROP, ALTER, etc.).
 * @param commit_ts Commit timestamp for the operation.
 * @param ng_id Node group ID for the operation.
 * @param tx_term Transaction term for consistency.
 * @param hd_res Handler result object to store operation outcome.
 * @param alter_table_info Information about table alterations (nullptr if not
 * applicable).
 * @param cc_req CC request base object.
 * @param ccs CC shard reference.
 * @param err_code Error code output parameter.
 */
void DataStoreServiceClient::UpsertTable(
    const txservice::TableSchema *old_table_schema,
    const txservice::TableSchema *new_table_schema,
    txservice::OperationType op_type,
    uint64_t commit_ts,
    txservice::NodeGroupId ng_id,
    int64_t tx_term,
    txservice::CcHandlerResult<txservice::Void> *hd_res,
    const txservice::AlterTableInfo *alter_table_info,
    txservice::CcRequestBase *cc_req,
    txservice::CcShard *ccs,
    txservice::CcErrorCode *err_code)
{
    int64_t leader_term =
        txservice::Sharder::Instance().TryPinNodeGroupData(ng_id);
    if (leader_term < 0)
    {
        hd_res->SetError(txservice::CcErrorCode::TX_NODE_NOT_LEADER);
        return;
    }

    std::shared_ptr<void> defer_unpin(
        nullptr,
        [ng_id](void *)
        { txservice::Sharder::Instance().UnpinNodeGroupData(ng_id); });

    if (leader_term != tx_term)
    {
        hd_res->SetError(txservice::CcErrorCode::NG_TERM_CHANGED);
        return;
    }

    // Use old schema for drop table as the new schema would be null.
    UpsertTableData *table_data = new UpsertTableData(old_table_schema,
                                                      new_table_schema,
                                                      op_type,
                                                      commit_ts,
                                                      defer_unpin,
                                                      ng_id,
                                                      tx_term,
                                                      hd_res,
                                                      alter_table_info,
                                                      cc_req,
                                                      ccs,
                                                      err_code);

    upsert_table_worker_.SubmitWork([this, table_data]()
                                    { this->UpsertTable(table_data); });
}

/**
 * @brief Fetches table catalog information from the data store.
 *
 * Retrieves catalog information for the specified table by reading from the
 * KV table catalogs storage. Uses partition ID 0 and the catalog name as the
 * key. The operation is performed asynchronously with a callback for completion
 * handling.
 *
 * @param ccm_table_name The table name to fetch catalog information for.
 * @param fetch_cc Fetch catalog CC object to store the result and handle
 * completion.
 */
void DataStoreServiceClient::FetchTableCatalog(
    const txservice::TableName &ccm_table_name,
    txservice::FetchCatalogCc *fetch_cc)
{
    int32_t kv_partition_id = 0;
    uint32_t shard_id = GetShardIdByPartitionId(kv_partition_id, false);
    fetch_cc->kv_key_ = txservice::KvTablePrefixOf(ccm_table_name.Engine());
    fetch_cc->kv_key_.append(ccm_table_name.StringView());

    Read(kv_table_catalogs_name,
         kv_partition_id,
         shard_id,
         fetch_cc->kv_key_,
         fetch_cc,
         &FetchTableCatalogCallback);
}

/**
 * @brief Fetches current table statistics from the data store.
 *
 * Retrieves the current version of table statistics for the specified table.
 * Determines the appropriate KV partition ID and reads from the table
 * statistics version storage. The operation is performed asynchronously with
 * callback handling.
 *
 * @param ccm_table_name The table name to fetch statistics for.
 * @param fetch_cc Fetch table statistics CC object to store the result and
 * handle completion.
 */
void DataStoreServiceClient::FetchCurrentTableStatistics(
    const txservice::TableName &ccm_table_name,
    txservice::FetchTableStatisticsCc *fetch_cc)
{
    std::string_view sv = ccm_table_name.StringView();
    fetch_cc->kv_partition_id_ = KvPartitionIdOf(ccm_table_name);
    uint32_t shard_id =
        GetShardIdByPartitionId(fetch_cc->kv_partition_id_, false);

    fetch_cc->SetStoreHandler(this);
    Read(kv_table_statistics_version_name,
         fetch_cc->kv_partition_id_,
         shard_id,
         sv,
         fetch_cc,
         &FetchCurrentTableStatsCallback);
}

/**
 * @brief Fetches table statistics for a specific version from the data store.
 *
 * Retrieves table statistics for a specific version by constructing key ranges
 * based on the table name and version number. Clears previous key ranges and
 * session information, then constructs start and end keys for the
 * version-specific statistics. The operation is performed asynchronously with
 * callback handling.
 *
 * @param ccm_table_name The table name to fetch statistics for.
 * @param fetch_cc Fetch table statistics CC object containing version
 * information and result storage.
 */
void DataStoreServiceClient::FetchTableStatistics(
    const txservice::TableName &ccm_table_name,
    txservice::FetchTableStatisticsCc *fetch_cc)
{
    fetch_cc->kv_start_key_.clear();
    fetch_cc->kv_end_key_.clear();
    fetch_cc->kv_session_id_.clear();

    uint64_t version = fetch_cc->CurrentVersion();
    uint64_t be_version = EloqShare::host_to_big_endian(version);
    fetch_cc->kv_start_key_.append(ccm_table_name.StringView());
    fetch_cc->kv_start_key_.append(reinterpret_cast<const char *>(&be_version),
                                   sizeof(uint64_t));
    fetch_cc->kv_end_key_ = fetch_cc->kv_start_key_;
    fetch_cc->kv_end_key_.back()++;

    fetch_cc->kv_partition_id_ = KvPartitionIdOf(ccm_table_name);
    uint32_t data_shard_id =
        GetShardIdByPartitionId(fetch_cc->kv_partition_id_, false);

    // NOTICE: here batch_size is 1, because the size of item in
    // {kv_table_statistics_name} may be more than MAX_WRITE_BATCH_SIZE.
    ScanNext(kv_table_statistics_name,
             fetch_cc->kv_partition_id_,
             data_shard_id,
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

// Each node group contains a sample pool, when write them to storage,
// we merge them together. The merged sample pool may be too large to store
// in one row. Therefore, we have to store table statistics segmentally.
//
// (1) We store sample keys of table statistics in
// {kv_table_statistics_name} table using the following format:
//
// segment_key: [table_name + version + segment_id + index_name];
// segment_record: [index_type + records_count + (key_size +
// key) + (key_size + key) + ... ];
//
// (2) We store the ckpt version of each table  statistics version in
// {kv_table_statistics_version_name} table using the following format:
//
// key: [table_name]; record: [ckpt_version];

std::string EncodeTableStatsKey(const txservice::TableName &base_table_name,
                                const txservice::TableName &index_name,
                                uint64_t version,
                                uint32_t segment_id)
{
    std::string key;
    std::string_view table_sv = base_table_name.StringView();
    std::string_view index_sv = index_name.StringView();
    uint64_t be_version = EloqShare::host_to_big_endian(version);
    uint32_t be_segment_id = EloqShare::host_to_big_endian(segment_id);

    key.reserve(table_sv.size() + sizeof(be_version) + sizeof(be_segment_id) +
                index_sv.size());

    key.append(table_sv);
    key.append(reinterpret_cast<const char *>(&be_version), sizeof(uint64_t));
    key.append(reinterpret_cast<const char *>(&be_segment_id),
               sizeof(uint32_t));
    key.append(index_sv);
    return key;
}

/**
 * @brief Upserts table statistics to the data store.
 *
 * Stores table statistics by splitting sample keys into segments and writing
 * them to the KV storage. Each segment contains index type, record count, and
 * sample keys. Also updates the checkpoint version for the table statistics.
 * Uses batch write operations for efficiency and handles both local and remote
 * storage paths.
 *
 * @param ccm_table_name The table name to store statistics for.
 * @param sample_pool_map Map of index names to sample pools containing record
 * counts and sample keys.
 * @param version The version number for the statistics.
 * @return true if all statistics are stored successfully, false if any
 * operation fails.
 */
bool DataStoreServiceClient::UpsertTableStatistics(
    const txservice::TableName &ccm_table_name,
    const std::unordered_map<txservice::TableName,
                             std::pair<uint64_t, std::vector<txservice::TxKey>>>
        &sample_pool_map,
    uint64_t version)
{
    // 1- split the sample keys into segments

    std::vector<std::string> segment_keys;
    std::vector<std::string> segment_records;

    for (const auto &[indexname, sample_pool] : sample_pool_map)
    {
        uint64_t records_count = sample_pool.first;
        auto &sample_keys = sample_pool.second;

        uint32_t segment_id = 0;
        std::string segment_key =
            EncodeTableStatsKey(ccm_table_name, indexname, version, segment_id);
        size_t batch_size = segment_key.size();

        std::string segment_record;
        segment_record.reserve(MAX_WRITE_BATCH_SIZE - batch_size);
        // index-type
        uint8_t index_type_int = static_cast<uint8_t>(indexname.Type());
        segment_record.append(reinterpret_cast<const char *>(&index_type_int),
                              sizeof(uint8_t));
        // records-count
        segment_record.append(reinterpret_cast<const char *>(&records_count),
                              sizeof(uint64_t));

        for (size_t i = 0; i < sample_keys.size(); ++i)
        {
            uint32_t key_size = sample_keys[i].Size();
            segment_record.append(reinterpret_cast<const char *>(&key_size),
                                  sizeof(uint32_t));
            batch_size += sizeof(uint32_t);
            segment_record.append(sample_keys[i].Data(), sample_keys[i].Size());
            batch_size += key_size;

            if (batch_size >= MAX_WRITE_BATCH_SIZE)
            {
                segment_keys.emplace_back(std::move(segment_key));
                segment_records.emplace_back(std::move(segment_record));
                // segment_size = 0;
                ++segment_id;

                segment_key = EncodeTableStatsKey(
                    ccm_table_name, indexname, version, segment_id);

                batch_size = segment_key.size();

                segment_record.clear();
                segment_record.reserve(MAX_WRITE_BATCH_SIZE - batch_size);
                // index-type
                uint8_t index_type_int = static_cast<uint8_t>(indexname.Type());
                segment_record.append(
                    reinterpret_cast<const char *>(&index_type_int),
                    sizeof(uint8_t));
                // records-count
                segment_record.append(
                    reinterpret_cast<const char *>(&records_count),
                    sizeof(uint64_t));
            }
        }

        if (segment_record.size() > 0)
        {
            segment_keys.emplace_back(std::move(segment_key));
            segment_records.emplace_back(std::move(segment_record));
        }
    }

    // 2- write the segments to storage
    int32_t kv_partition_id = KvPartitionIdOf(ccm_table_name);
    uint32_t data_shard_id = GetShardIdByPartitionId(kv_partition_id, false);
    std::vector<std::string_view> keys;
    std::vector<std::string_view> records;
    std::vector<uint64_t> records_ts;
    std::vector<uint64_t> records_ttl;
    std::vector<WriteOpType> op_types;
    SyncCallbackData *callback_data = sync_callback_data_pool_.NextObject();
    PoolableGuard guard(callback_data);
    callback_data->Reset();

    for (size_t i = 0; i < segment_keys.size(); ++i)
    {
        keys.emplace_back(segment_keys[i]);
        records.emplace_back(segment_records[i]);
        records_ts.emplace_back(version);
        records_ttl.emplace_back(0);  // no ttl
        op_types.emplace_back(WriteOpType::PUT);

        // For segments are splitted based on MAX_WRITE_BATCH_SIZE, execute
        // one write request for each segment record.

        callback_data->Reset();
        BatchWriteRecords(kv_table_statistics_name,
                          kv_partition_id,
                          data_shard_id,
                          std::move(keys),
                          std::move(records),
                          std::move(records_ts),
                          std::move(records_ttl),
                          std::move(op_types),
                          true,
                          callback_data,
                          &SyncCallback);
        callback_data->Wait();

        if (callback_data->Result().error_code() !=
            EloqDS::remote::DataStoreError::NO_ERROR)
        {
            LOG(WARNING) << "UpdatetableStatistics: Failed to write segments.";

            return false;
        }
    }

    // 3- Update the ckpt version of the table statistics
    callback_data->Reset();
    keys.emplace_back(ccm_table_name.StringView());
    std::string version_str = std::to_string(version);
    records.emplace_back(version_str);
    records_ts.emplace_back(version);
    records_ttl.emplace_back(0);  // no ttl
    op_types.emplace_back(WriteOpType::PUT);
    BatchWriteRecords(kv_table_statistics_version_name,
                      kv_partition_id,
                      data_shard_id,
                      std::move(keys),
                      std::move(records),
                      std::move(records_ts),
                      std::move(records_ttl),
                      std::move(op_types),
                      true,
                      callback_data,
                      &SyncCallback);
    callback_data->Wait();

    if (callback_data->Result().error_code() !=
        EloqDS::remote::DataStoreError::NO_ERROR)
    {
        LOG(WARNING) << "UpdatetableStatistics: Failed to write segments.";

        return false;
    }

    // 4- Delete old version data of the table statistics
    uint64_t version0 = 0;
    std::string start_key = ccm_table_name.String();
    // The big endian and small endian encoding of 0 is same.
    start_key.append(reinterpret_cast<const char *>(&version0),
                     sizeof(uint64_t));

    std::string end_key = ccm_table_name.String();
    uint64_t be_version = EloqShare::host_to_big_endian(version);
    end_key.append(reinterpret_cast<const char *>(&be_version),
                   sizeof(uint64_t));

    callback_data->Reset();
    DeleteRange(kv_table_statistics_name,
                kv_partition_id,
                data_shard_id,
                start_key,
                end_key,
                true,
                callback_data,
                &SyncCallback);
    callback_data->Wait();
    if (callback_data->Result().error_code() !=
        EloqDS::remote::DataStoreError::NO_ERROR)
    {
        LOG(WARNING) << "UpdatetableStatistics: Failed to write ckpt version.";
        return false;
    }

    return true;
}

/**
 * @brief Fetches table ranges from the data store.
 *
 * Retrieves range information for the specified table by scanning the range
 * table storage. Constructs start and end keys based on the table name and
 * performs a scan operation with pagination support. The operation is performed
 * asynchronously with callback handling for completion.
 *
 * @param fetch_cc Fetch table ranges CC object containing table name and result
 * storage.
 */
void DataStoreServiceClient::FetchTableRanges(
    txservice::FetchTableRangesCc *fetch_cc)
{
    const std::string_view table_name_sv = fetch_cc->table_name_.StringView();
    const size_t total_partitions = TotalRangeSlicesKvPartitions();

    fetch_cc->partition_ranges_vec_.clear();
    fetch_cc->partition_ranges_vec_.resize(total_partitions);

    fetch_cc->partition_scan_states_.clear();
    fetch_cc->partition_scan_states_.resize(total_partitions);

    {
        std::unique_lock<bthread::Mutex> lk(fetch_cc->finish_mux_);
        fetch_cc->error_code_ = 0;
        fetch_cc->remaining_partitions_ =
            static_cast<int32_t>(total_partitions);
    }

    for (int32_t kv_part_id = 0;
         kv_part_id < static_cast<int32_t>(total_partitions);
         ++kv_part_id)
    {
        auto &scan_state = fetch_cc->partition_scan_states_[kv_part_id];

        scan_state.kv_start_key_.reserve(table_name_sv.size() +
                                         KEY_SEPARATOR.size());
        scan_state.kv_start_key_.assign(table_name_sv.data(),
                                        table_name_sv.size());
        scan_state.kv_start_key_.append(KEY_SEPARATOR);

        scan_state.kv_end_key_ = scan_state.kv_start_key_;
        scan_state.kv_end_key_.back()++;
        scan_state.kv_session_id_.clear();

        uint32_t data_shard_id = GetShardIdByPartitionId(kv_part_id, false);

        ScanNext(kv_range_table_name,
                 kv_part_id,
                 data_shard_id,
                 scan_state.kv_start_key_,
                 scan_state.kv_end_key_,
                 scan_state.kv_session_id_,
                 true,
                 true,
                 false,
                 true,
                 100,
                 nullptr,
                 fetch_cc,
                 &FetchTableRangesCallback);
    }
}

/**
 * @brief Fetches range slices from the data store.
 *
 * Retrieves range slice information for the specified table and range entry.
 * Validates node group term consistency and constructs the appropriate key
 * for reading range information. The operation is performed asynchronously
 * with callback handling for completion.
 *
 * @param fetch_cc Fetch range slices request object containing table name,
 * range entry, and result storage.
 */
void DataStoreServiceClient::FetchRangeSlices(
    txservice::FetchRangeSlicesReq *fetch_cc)
{
    // 1- fetch range info from {kv_range_table_name}
    // 2- fetch range slices from {kv_range_slices_table_name}

    if (txservice::Sharder::Instance().TryPinNodeGroupData(
            fetch_cc->cc_ng_id_) != fetch_cc->cc_ng_term_)
    {
        fetch_cc->SetFinish(txservice::CcErrorCode::NG_TERM_CHANGED);
        return;
    }

    fetch_cc->kv_partition_id_ = KvPartitionIdOfRangeSlices(
        fetch_cc->table_name_,
        fetch_cc->range_entry_->GetRangeInfo()->PartitionId());
    uint32_t shard_id =
        GetShardIdByPartitionId(fetch_cc->kv_partition_id_, false);
    // Also use segment_cnt to identify the step is fetch range or fetch slices.
    fetch_cc->SetSegmentCnt(0);

    txservice::TxKey start_key =
        fetch_cc->range_entry_->GetRangeInfo()->StartTxKey();

    auto catalog_factory = GetCatalogFactory(fetch_cc->table_name_.Engine());
    assert(catalog_factory != nullptr);
    fetch_cc->kv_start_key_ =
        EncodeRangeKey(catalog_factory, fetch_cc->table_name_, start_key);

    Read(kv_range_table_name,
         fetch_cc->kv_partition_id_,
         shard_id,
         fetch_cc->kv_start_key_,
         fetch_cc,
         &FetchRangeSlicesCallback);
}

void DataStoreServiceClient::FetchTableRangeSize(
    txservice::FetchTableRangeSizeCc *fetch_cc)
{
    txservice::TableName range_table_name(fetch_cc->table_name_->StringView(),
                                          txservice::TableType::RangePartition,
                                          fetch_cc->table_name_->Engine());

    int32_t kv_partition_id =
        KvPartitionIdOfRangeSlices(range_table_name, fetch_cc->partition_id_);
    uint32_t shard_id = GetShardIdByPartitionId(kv_partition_id, false);

    auto catalog_factory = GetCatalogFactory(range_table_name.Engine());
    assert(catalog_factory != nullptr);
    fetch_cc->kv_start_key_ =
        EncodeRangeKey(catalog_factory, range_table_name, fetch_cc->start_key_);

    Read(kv_range_table_name,
         kv_partition_id,
         shard_id,
         fetch_cc->kv_start_key_,
         fetch_cc,
         &FetchRangeSizeCallback);
}

/**
 * @brief Deletes data that is out of the specified range.
 *
 * Removes data from the KV table that falls outside the specified range.
 * Constructs the appropriate start key based on the provided parameters and
 * performs a delete range operation. Handles special cases for negative
 * infinity keys and constructs proper key boundaries for the deletion.
 *
 * @param table_name The table name to delete data from.
 * @param partition_id The partition ID for the operation.
 * @param start_key The start key for the range (nullptr for negative infinity).
 * @param table_schema The table schema containing KV catalog information.
 * @return true if the deletion operation succeeds, false otherwise.
 */
bool DataStoreServiceClient::DeleteOutOfRangeData(
    const txservice::TableName &table_name,
    int32_t partition_id,
    const txservice::TxKey *start_key,
    const txservice::TableSchema *table_schema)
{
    const std::string &kv_table_name =
        table_schema->GetKVCatalogInfo()->GetKvTableName(table_name);
    std::string start_key_str;

    auto catalog_factory = GetCatalogFactory(table_name.Engine());
    assert(catalog_factory != nullptr);

    if (start_key->Type() == txservice::KeyType::NegativeInf)
    {
        const txservice::TxKey *neg_key =
            catalog_factory->PackedNegativeInfinity();
        start_key_str = std::string(neg_key->Data(), neg_key->Size());
    }
    else
    {
        start_key_str = std::string(start_key->Data(), start_key->Size());
    }

    std::string end_key_str = "";

    SyncCallbackData *callback_data = sync_callback_data_pool_.NextObject();
    PoolableGuard guard(callback_data);
    callback_data->Reset();
    int32_t kv_part_id = KvPartitionIdOf(partition_id, true);
    uint32_t shard_id = GetShardIdByPartitionId(kv_part_id, true);
    DeleteRange(kv_table_name,
                kv_part_id,
                shard_id,
                start_key_str,
                end_key_str,
                false,
                callback_data,
                &SyncCallback);
    callback_data->Wait();

    if (callback_data->Result().error_code() !=
        EloqDS::remote::DataStoreError::NO_ERROR)
    {
        LOG(ERROR) << "DataStoreHandler: Failed to do DeleteOutOfRangeData. "
                   << callback_data->Result().error_msg();
        return false;
    }

    return true;
}

/**
 * @brief Reads a record from the data store synchronously.
 *
 * Currently not implemented. This method is a placeholder for synchronous
 * record reading functionality. Will log an error and return true.
 *
 * @param table_name The table name to read from.
 * @param key The key to read.
 * @param rec The record object to store the result.
 * @param found Output parameter indicating if the record was found.
 * @param version_ts Output parameter for the version timestamp.
 * @param table_schema The table schema information.
 * @return true (placeholder implementation).
 */
bool DataStoreServiceClient::Read(const txservice::TableName &table_name,
                                  const txservice::TxKey &key,
                                  txservice::TxRecord &rec,
                                  bool &found,
                                  uint64_t &version_ts,
                                  const txservice::TableSchema *table_schema)
{
    LOG(ERROR) << "Read not implemented";
    return true;
}

txservice::store::DataStoreHandler::DataStoreOpStatus
DataStoreServiceClient::LoadRangeSlice(
    const txservice::TableName &table_name,
    const txservice::KVCatalogInfo *kv_info,
    uint32_t range_partition_id,
    txservice::FillStoreSliceCc *load_slice_req)
{
    int64_t leader_term = txservice::Sharder::Instance().TryPinNodeGroupData(
        load_slice_req->NodeGroup());
    if (leader_term < 0)
    {
        return txservice::store::DataStoreHandler::DataStoreOpStatus::Error;
    }
    // NOTICE: must unpin node group on calling load_slice_req->SetKvFinish().

    auto catalog_factory = GetCatalogFactory(table_name.Engine());
    assert(catalog_factory != nullptr);

    const txservice::TxKey &start_key = load_slice_req->StartKey();
    if (start_key.Type() == txservice::KeyType::NegativeInf)
    {
        const txservice::TxKey *neg_key =
            catalog_factory->PackedNegativeInfinity();
        load_slice_req->kv_start_key_ =
            std::string_view(neg_key->Data(), neg_key->Size());
    }
    else
    {
        load_slice_req->kv_start_key_ =
            std::string_view(start_key.Data(), start_key.Size());
    }

    const txservice::TxKey &end_key = load_slice_req->EndKey();
    if (end_key.Type() == txservice::KeyType::PositiveInf)
    {
        // end_key of empty string indicates the positive infinity in the
        // ScanNext
        load_slice_req->kv_end_key_ = "";
    }
    else
    {
        load_slice_req->kv_end_key_ =
            std::string_view(end_key.Data(), end_key.Size());
    }

    load_slice_req->kv_table_name_ = &(kv_info->GetKvTableName(table_name));
    load_slice_req->kv_partition_id_ =
        KvPartitionIdOf(range_partition_id, true);
    uint32_t data_shard_id =
        GetShardIdByPartitionId(load_slice_req->kv_partition_id_, true);
    load_slice_req->kv_session_id_.clear();

    ScanNext(*load_slice_req->kv_table_name_,
             load_slice_req->kv_partition_id_,
             data_shard_id,
             load_slice_req->kv_start_key_,
             load_slice_req->kv_end_key_,
             "",  // session_id
             true,
             true,     // include start_key
             false,    // include end_key
             true,     // scan forward
             1000,     // batch size
             nullptr,  // search condition
             load_slice_req,
             &LoadRangeSliceCallback);

    return txservice::store::DataStoreHandler::DataStoreOpStatus::Success;
}

// Range contains two parts info : range and slices.
// Then we store the range info and slices info in two tables.
//
// (1) We store range info in {kv_range_table_name} table using the
// following format:
//
// range_key: [table_name + range_start_key];
// range_record: [range_id + range_version + version +
//                  segment_cnt_of_slices]
//
// (2) We store slices info in {kv_range_slices_table_name} table.
// For each range contains much(about 16384) slices, to avoid a item too
// large, we store the range slices info segmentally.
//
// segment_key: [table_name + range_id + segment_id];
// segment_record: [version + (slice_key+slice_size) +
//                          (slice_key+slice_size) +...];
// Notice: segment_id starts from 0.

std::string DataStoreServiceClient::EncodeRangeKey(
    const txservice::CatalogFactory *catalog_factory,
    const txservice::TableName &table_name,
    const txservice::TxKey &range_start_key)
{
    std::string key;
    auto table_sv = table_name.StringView();
    key.reserve(table_sv.size() + range_start_key.Size() +
                KEY_SEPARATOR.size());
    key.append(table_sv);
    key.append(KEY_SEPARATOR);
    if (range_start_key.Type() == txservice::KeyType::NegativeInf)
    {
        const txservice::TxKey *packed_neginf =
            catalog_factory->PackedNegativeInfinity();
        key.append(packed_neginf->Data(), packed_neginf->Size());
    }
    else
    {
        key.append(range_start_key.Data(), range_start_key.Size());
    }

    return key;
}

/**
 * @brief Encodes range information into a binary value format.
 *
 * Serializes range metadata including range ID, range version, general version,
 * and segment count into a binary string format for storage in the KV system.
 * Uses little-endian encoding for all numeric values.
 *
 * @param range_id The range identifier.
 * @param range_version The version of the range.
 * @param version The general version number.
 * @param segment_cnt The number of segments in the range.
 * @param range_size The size of the range.
 * @return Binary string containing the encoded range value.
 */
std::string DataStoreServiceClient::EncodeRangeValue(int32_t range_id,
                                                     uint64_t range_version,
                                                     uint64_t version,
                                                     uint32_t segment_cnt,
                                                     int32_t range_size)
{
    std::string kv_range_record;
    kv_range_record.reserve(sizeof(int32_t) + sizeof(uint64_t) +
                            sizeof(uint64_t) + sizeof(uint32_t) +
                            sizeof(int32_t));
    kv_range_record.append(reinterpret_cast<const char *>(&range_id),
                           sizeof(int32_t));
    kv_range_record.append(reinterpret_cast<const char *>(&range_version),
                           sizeof(uint64_t));
    kv_range_record.append(reinterpret_cast<const char *>(&version),
                           sizeof(uint64_t));
    // segment_cnt of slices
    kv_range_record.append(reinterpret_cast<const char *>(&segment_cnt),
                           sizeof(uint32_t));
    kv_range_record.append(reinterpret_cast<const char *>(&range_size),
                           sizeof(int32_t));
    return kv_range_record;
}

/**
 * @brief Encodes a range slice key for storage in the KV system.
 *
 * Creates a composite key by combining table name, range ID, and segment ID.
 * Uses little-endian encoding for numeric values since range slice operations
 * are point reads rather than scans, optimizing for direct key lookup
 * performance.
 *
 * @param table_name The table name for the range slice.
 * @param range_id The range identifier.
 * @param segment_id The segment identifier within the range.
 * @return Binary string containing the encoded range slice key.
 */
std::string DataStoreServiceClient::EncodeRangeSliceKey(
    const txservice::TableName &table_name,
    int32_t range_id,
    uint32_t segment_id)
{
    std::string key;
    auto table_sv = table_name.StringView();
    key.reserve(table_sv.size() + sizeof(range_id) + sizeof(segment_id) +
                (2 * KEY_SEPARATOR.size()));
    key.append(table_sv);
    key.append(KEY_SEPARATOR);
    // Due to all read operations of range slices are point reads not scan,
    // we just small endian encoding value of range_id and segment_id instead of
    // big endian encoding.
    key.append(reinterpret_cast<const char *>(&range_id), sizeof(range_id));
    key.append(KEY_SEPARATOR);
    key.append(reinterpret_cast<const char *>(&segment_id), sizeof(segment_id));
    return key;
}

/**
 * @brief Updates the segment ID in an encoded range slice key.
 *
 * Modifies an existing range slice key by replacing the segment ID portion
 * with a new segment ID value. This is used for updating range slice keys
 * without recreating the entire key structure.
 *
 * @param range_slice_key The range slice key to update (modified in place).
 * @param new_segment_id The new segment ID to use.
 */
void DataStoreServiceClient::UpdateEncodedRangeSliceKey(
    std::string &range_slice_key, uint32_t new_segment_id)
{
    range_slice_key.replace(range_slice_key.size() - sizeof(new_segment_id),
                            sizeof(new_segment_id),
                            reinterpret_cast<const char *>(&new_segment_id),
                            sizeof(new_segment_id));
}

RangeSliceBatchPlan DataStoreServiceClient::PrepareRangeSliceBatches(
    const txservice::TableName &table_name,
    uint64_t version,
    const std::vector<const txservice::StoreSlice *> &slices,
    int32_t partition_id)
{
    auto catalog_factory = GetCatalogFactory(table_name.Engine());
    assert(catalog_factory != nullptr);

    RangeSliceBatchPlan plan;
    plan.segment_cnt = 0;
    plan.version = version;
    plan.range_size = 0;

    // Estimate capacity based on slices size
    plan.segment_keys.reserve(slices.size() / 10 + 1);  // Rough estimate
    plan.segment_records.reserve(slices.size() / 10 + 1);

    std::string segment_key =
        EncodeRangeSliceKey(table_name, partition_id, plan.segment_cnt);
    std::string segment_record;
    size_t batch_size = segment_key.size() + sizeof(uint64_t);
    size_t max_segment_size = 1024 * 1024;  // 1 MB
    segment_record.reserve(max_segment_size - segment_key.size());
    segment_record.append(reinterpret_cast<const char *>(&version),
                          sizeof(uint64_t));
    batch_size += sizeof(uint64_t);

    for (size_t i = 0; i < slices.size(); ++i)
    {
        txservice::TxKey slice_start_key = slices[i]->StartTxKey();
        if (slice_start_key.Type() == txservice::KeyType::NegativeInf)
        {
            slice_start_key =
                catalog_factory->PackedNegativeInfinity()->GetShallowCopy();
        }
        uint32_t key_size = static_cast<uint32_t>(slice_start_key.Size());
        batch_size += sizeof(uint32_t);
        batch_size += key_size;

        if (batch_size >= max_segment_size)
        {
            plan.segment_keys.emplace_back(std::move(segment_key));
            plan.segment_records.emplace_back(std::move(segment_record));

            plan.segment_cnt++;
            segment_key =
                EncodeRangeSliceKey(table_name, partition_id, plan.segment_cnt);
            batch_size = segment_key.size();

            segment_record.clear();
            segment_record.reserve(max_segment_size - segment_key.size());
            segment_record.append(reinterpret_cast<const char *>(&version),
                                  sizeof(uint64_t));
            batch_size += sizeof(uint64_t);
        }

        segment_record.append(reinterpret_cast<const char *>(&key_size),
                              sizeof(uint32_t));
        segment_record.append(slice_start_key.Data(), key_size);
        uint32_t slice_size = static_cast<uint32_t>(slices[i]->Size());
        plan.range_size += static_cast<int32_t>(slice_size);
        segment_record.append(reinterpret_cast<const char *>(&slice_size),
                              sizeof(uint32_t));
    }

    if (segment_record.size() > 0)
    {
        plan.segment_keys.emplace_back(std::move(segment_key));
        plan.segment_records.emplace_back(std::move(segment_record));
        plan.segment_cnt++;
    }

    assert(plan.segment_keys.size() == plan.segment_cnt);
    return plan;
}

/**
 * @brief Dispatches range slice batches from multiple plans, batching segments
 *        together up to MAX_WRITE_BATCH_SIZE.
 *
 * All plans must share the same kv_table_name, kv_partition_id, and version.
 * Segments from all plans are merged into batches and dispatched via
 * BatchWriteRecords calls, reducing the number of RPC calls.
 *
 * @param kv_table_name The KV table name (must be same for all plans)
 * @param kv_partition_id The partition ID (must be same for all plans)
 * @param version The version
 * @param plans Vector of RangeSliceBatchPlan to dispatch
 * @param sync_concurrent SyncConcurrentRequest for concurrency control
 */
void DataStoreServiceClient::DispatchRangeSliceBatches(
    std::string_view kv_table_name,
    int32_t kv_partition_id,
    const std::vector<RangeSliceBatchPlan> &plans,
    SyncConcurrentRequest *sync_concurrent)
{
    uint32_t data_shard_id = GetShardIdByPartitionId(kv_partition_id, false);

    // Initialize batch vectors
    std::vector<std::string_view> keys;
    std::vector<std::string_view> records;
    std::vector<uint64_t> records_ts;
    std::vector<uint64_t> records_ttl;
    std::vector<WriteOpType> op_types;

    // Estimate total segments across all plans
    size_t total_segments = 0;
    for (const auto &plan : plans)
    {
        total_segments += plan.segment_cnt;
    }

    keys.reserve(total_segments);
    records.reserve(total_segments);
    records_ts.reserve(total_segments);
    records_ttl.reserve(total_segments);
    op_types.reserve(total_segments);

    size_t write_batch_size = 0;
    constexpr size_t overhead_per_segment =
        20;  // records_ts (8) + records_ttl (8) + op_types (4)

    // Iterate through all plans and collect segments
    for (const auto &plan : plans)
    {
        for (uint32_t i = 0; i < plan.segment_cnt; ++i)
        {
            size_t key_size = plan.segment_keys[i].size();
            size_t record_size = plan.segment_records[i].size();
            size_t segment_total_size =
                key_size + record_size + overhead_per_segment;

            // If adding this segment would exceed MAX_WRITE_BATCH_SIZE and
            // batch is non-empty, dispatch current batch
            if (write_batch_size + segment_total_size >= MAX_WRITE_BATCH_SIZE &&
                keys.size() > 0)
            {
                // Concurrency control: wait if limit reached, then increment
                sync_concurrent->WaitForCapacityAndIncrement();

                // Dispatch current batch
                BatchWriteRecords(kv_table_name,
                                  kv_partition_id,
                                  data_shard_id,
                                  std::move(keys),
                                  std::move(records),
                                  std::move(records_ts),
                                  std::move(records_ttl),
                                  std::move(op_types),
                                  true,
                                  sync_concurrent,
                                  SyncConcurrentRequestCallback,
                                  1,   // parts_cnt_per_key
                                  1);  // parts_cnt_per_record

                // Clear and re-reserve for next batch
                keys.clear();
                records.clear();
                records_ts.clear();
                records_ttl.clear();
                op_types.clear();
                keys.reserve(total_segments);
                records.reserve(total_segments);
                records_ts.reserve(total_segments);
                records_ttl.reserve(total_segments);
                op_types.reserve(total_segments);
                write_batch_size = 0;
            }

            // Append to batch vectors
            keys.emplace_back(plan.segment_keys[i]);
            records.emplace_back(plan.segment_records[i]);
            records_ts.emplace_back(plan.version);
            records_ttl.emplace_back(0);  // no TTL for range slices
            op_types.emplace_back(WriteOpType::PUT);
            write_batch_size += segment_total_size;
        }
    }

    // Dispatch final batch if vectors are non-empty
    if (keys.size() > 0)
    {
        // Concurrency control: wait if limit reached, then increment counter
        sync_concurrent->WaitForCapacityAndIncrement();

        BatchWriteRecords(kv_table_name,
                          kv_partition_id,
                          data_shard_id,
                          std::move(keys),
                          std::move(records),
                          std::move(records_ts),
                          std::move(records_ttl),
                          std::move(op_types),
                          true,
                          sync_concurrent,
                          SyncConcurrentRequestCallback,
                          1,   // parts_cnt_per_key
                          1);  // parts_cnt_per_record
    }
}

void DataStoreServiceClient::EnqueueRangeMetadataRecord(
    const txservice::CatalogFactory *catalog_factory,
    const txservice::TableName &table_name,
    const txservice::TxKey &range_start_key,
    int32_t partition_id,
    uint64_t range_version,
    uint64_t version,
    uint32_t segment_cnt,
    int32_t range_size,
    RangeMetadataAccumulator &accumulator)
{
    // Compute kv_table_name and kv_partition_id
    std::string kv_table_name = std::string(table_name.StringView());
    int32_t kv_partition_id =
        KvPartitionIdOfRangeSlices(table_name, partition_id);

    // Encode key and value
    std::string key_str =
        EncodeRangeKey(catalog_factory, table_name, range_start_key);
    std::string rec_str = EncodeRangeValue(
        partition_id, range_version, version, segment_cnt, range_size);

    // Get or create entry in accumulator
    auto key = std::make_pair(kv_table_name, kv_partition_id);
    auto &records_vec = accumulator.records_by_table_partition[key];

    // Create and append record
    RangeMetadataRecord record;
    record.encoded_key = std::move(key_str);
    record.encoded_value = std::move(rec_str);
    record.version = version;
    records_vec.emplace_back(std::move(record));
}

void DataStoreServiceClient::DispatchRangeMetadataBatches(
    std::string_view kv_table_name,
    const RangeMetadataAccumulator &accumulator,
    SyncConcurrentRequest *sync_concurrent,
    size_t max_batch_size)
{
    for (const auto &[table_partition, records_vec] :
         accumulator.records_by_table_partition)
    {
        const std::string &kv_table_name_str = table_partition.first;
        int32_t kv_partition_id = table_partition.second;
        uint32_t data_shard_id =
            GetShardIdByPartitionId(kv_partition_id, false);

        // Use kv_table_name parameter if provided, otherwise use
        // kv_table_name_str For consistency, prefer the parameter
        std::string_view target_table_name =
            kv_table_name.empty() ? kv_table_name_str : kv_table_name;

        // Initialize batch vectors
        std::vector<std::string_view> keys;
        std::vector<std::string_view> records;
        std::vector<uint64_t> records_ts;
        std::vector<uint64_t> records_ttl;
        std::vector<WriteOpType> op_types;

        keys.reserve(records_vec.size());
        records.reserve(records_vec.size());
        records_ts.reserve(records_vec.size());
        records_ttl.reserve(records_vec.size());
        op_types.reserve(records_vec.size());

        size_t write_batch_size = 0;

        for (const auto &record : records_vec)
        {
            size_t key_size = record.encoded_key.size();
            size_t value_size = record.encoded_value.size();
            // Overhead: records_ts (8 bytes) + records_ttl (8 bytes) + op_types
            // (4 bytes) ≈ 20 bytes
            constexpr size_t overhead_per_record = 20;
            size_t record_total_size =
                key_size + value_size + overhead_per_record;

            // If adding this record would exceed max_batch_size and batch is
            // non-empty, dispatch current batch
            if (write_batch_size + record_total_size >= max_batch_size &&
                keys.size() > 0)
            {
                // Concurrency control: wait if limit reached, then increment
                sync_concurrent->WaitForCapacityAndIncrement();

                // Dispatch current batch
                BatchWriteRecords(target_table_name,
                                  kv_partition_id,
                                  data_shard_id,
                                  std::move(keys),
                                  std::move(records),
                                  std::move(records_ts),
                                  std::move(records_ttl),
                                  std::move(op_types),
                                  true,
                                  sync_concurrent,
                                  SyncConcurrentRequestCallback,
                                  1,   // parts_cnt_per_key
                                  1);  // parts_cnt_per_record

                // Clear and re-reserve for next batch
                keys.clear();
                records.clear();
                records_ts.clear();
                records_ttl.clear();
                op_types.clear();
                keys.reserve(records_vec.size());
                records.reserve(records_vec.size());
                records_ts.reserve(records_vec.size());
                records_ttl.reserve(records_vec.size());
                op_types.reserve(records_vec.size());
                write_batch_size = 0;
            }

            // Append to batch vectors
            keys.emplace_back(record.encoded_key);
            records.emplace_back(record.encoded_value);
            records_ts.emplace_back(record.version);
            records_ttl.emplace_back(0);  // no TTL for range metadata
            op_types.emplace_back(WriteOpType::PUT);
            write_batch_size += record_total_size;
        }

        // Dispatch final batch for this table/partition if vectors are
        // non-empty
        if (keys.size() > 0)
        {
            // Concurrency control: wait if limit reached, then increment
            sync_concurrent->WaitForCapacityAndIncrement();

            BatchWriteRecords(target_table_name,
                              kv_partition_id,
                              data_shard_id,
                              std::move(keys),
                              std::move(records),
                              std::move(records_ts),
                              std::move(records_ttl),
                              std::move(op_types),
                              true,
                              sync_concurrent,
                              SyncConcurrentRequestCallback,
                              1,   // parts_cnt_per_key
                              1);  // parts_cnt_per_record
        }
    }
}

bool DataStoreServiceClient::UpdateRangeSlices(
    const std::vector<txservice::UpdateRangeSlicesReq> &update_range_slice_reqs,
    const std::function<void()> *yield_fptr,
    const std::function<void()> *resume_fptr,
    const std::function<void()> *sync_yield_fptr)
{
    if (update_range_slice_reqs.empty())
    {
        return true;
    }

    std::unordered_map<int32_t, std::vector<RangeSliceBatchPlan>> slice_plans;
    slice_plans.reserve(update_range_slice_reqs.size());
    RangeMetadataAccumulator meta_acc;

    constexpr size_t MAX_ITERATIONS_WITHOUT_YIELD = 10;
    size_t iterations_since_yield = 0;

    // 1- First pass: Prepare slice batches and accumulate metadata for all
    // ranges
    for (auto &req : update_range_slice_reqs)
    {
        // Prepare slice batches for this range
        auto slice_plan = PrepareRangeSliceBatches(*req.table_name_,
                                                   req.ckpt_ts_,
                                                   req.range_slices_,
                                                   req.partition_id_);
        uint32_t segment_cnt = slice_plan.segment_cnt;
        int32_t range_size = slice_plan.range_size;
        int32_t kv_partition_id =
            KvPartitionIdOfRangeSlices(*req.table_name_, req.partition_id_);
        auto iter = slice_plans.find(kv_partition_id);
        if (iter == slice_plans.end())
        {
            auto em_it = slice_plans.try_emplace(kv_partition_id);
            em_it.first->second.push_back(std::move(slice_plan));
        }
        else
        {
            iter->second.push_back(std::move(slice_plan));
        }

        auto catalog_factory = GetCatalogFactory(req.table_name_->Engine());
        assert(catalog_factory != nullptr);

        // Enqueue metadata record for this range
        EnqueueRangeMetadataRecord(catalog_factory,
                                   *req.table_name_,
                                   req.start_key_,
                                   req.partition_id_,
                                   req.range_version_,
                                   req.ckpt_ts_,
                                   segment_cnt,
                                   range_size,
                                   meta_acc);

        if (sync_yield_fptr != nullptr)
        {
            ++iterations_since_yield;
            if (iterations_since_yield >= MAX_ITERATIONS_WITHOUT_YIELD)
            {
                (*sync_yield_fptr)();
                iterations_since_yield = 0;
            }
        }
    }

    // 2- Dispatch slice batches for all ranges concurrently (shared
    // SyncConcurrentRequest)
    SyncConcurrentRequest *slice_sync_concurrent =
        sync_concurrent_request_pool_.NextObject();
    PoolableGuard slice_guard(slice_sync_concurrent);
    slice_sync_concurrent->Reset();
    if (yield_fptr != nullptr && resume_fptr != nullptr)
    {
        slice_sync_concurrent->SetCoroCallbacks(yield_fptr, resume_fptr);
    }
    iterations_since_yield = 0;
    for (const auto &[kv_partition_id, plans] : slice_plans)
    {
        // Call DispatchRangeSliceBatches once with all plans
        DispatchRangeSliceBatches(kv_range_slices_table_name,
                                  kv_partition_id,
                                  plans,
                                  slice_sync_concurrent);

        if (sync_yield_fptr != nullptr)
        {
            ++iterations_since_yield;
            if (iterations_since_yield >= MAX_ITERATIONS_WITHOUT_YIELD)
            {
                (*sync_yield_fptr)();
                iterations_since_yield = 0;
            }
        }
    }

    // 3- Wait for slice requests to complete
    slice_sync_concurrent->WaitForAll();

    if (slice_sync_concurrent->result_.error_code() !=
        remote::DataStoreError::NO_ERROR)
    {
        LOG(WARNING) << "UpsertRanges: Failed to write range slices. Error: "
                     << slice_sync_concurrent->result_.error_msg();
        return false;
    }

    if (DataStoreType() != DataStoreFactoryType::ELOQSTORE_FACTORY)
    {
        // persist range slices table
        SyncCallbackData *flush_slices_callback_data =
            sync_callback_data_pool_.NextObject();
        PoolableGuard guard(flush_slices_callback_data);
        flush_slices_callback_data->Reset();
        if (yield_fptr != nullptr && resume_fptr != nullptr)
        {
            flush_slices_callback_data->SetCoroCallbacks(yield_fptr,
                                                         resume_fptr);
        }
        std::vector<std::string> kv_slices_table_names;
        kv_slices_table_names.emplace_back(kv_range_slices_table_name);
        FlushData(
            kv_slices_table_names, flush_slices_callback_data, &SyncCallback);
        if (yield_fptr != nullptr && resume_fptr != nullptr)
        {
            flush_slices_callback_data->Wait(yield_fptr, resume_fptr);
        }
        else
        {
            flush_slices_callback_data->Wait();
        }
        if (flush_slices_callback_data->Result().error_code() !=
            EloqDS::remote::DataStoreError::NO_ERROR)
        {
            LOG(WARNING) << "UpdateRangeSlices: Failed to flush slices. Error: "
                         << flush_slices_callback_data->Result().error_msg();
            return false;
        }
    }

    // 4- Dispatch metadata batches concurrently (batched by table/partition)
    SyncConcurrentRequest *meta_sync_concurrent =
        sync_concurrent_request_pool_.NextObject();
    PoolableGuard meta_guard(meta_sync_concurrent);
    meta_sync_concurrent->Reset();
    if (yield_fptr != nullptr && resume_fptr != nullptr)
    {
        meta_sync_concurrent->SetCoroCallbacks(yield_fptr, resume_fptr);
    }
    DispatchRangeMetadataBatches(
        kv_range_table_name, meta_acc, meta_sync_concurrent);

    // 5- Wait for metadata requests to complete
    meta_sync_concurrent->WaitForAll();

    // 6- Check for errors
    if (meta_sync_concurrent->result_.error_code() !=
        remote::DataStoreError::NO_ERROR)
    {
        LOG(WARNING)
            << "UpdateRangeSlices: Failed to write range metadata. Error: "
            << meta_sync_concurrent->result_.error_msg();
        return false;
    }
    if (DataStoreType() != DataStoreFactoryType::ELOQSTORE_FACTORY)
    {
        // 7- Flush data
        SyncCallbackData *callback_data = sync_callback_data_pool_.NextObject();
        PoolableGuard guard(callback_data);
        callback_data->Reset();
        if (yield_fptr != nullptr && resume_fptr != nullptr)
        {
            callback_data->SetCoroCallbacks(yield_fptr, resume_fptr);
        }
        std::vector<std::string> kv_range_table_names;
        kv_range_table_names.emplace_back(kv_range_table_name);
        FlushData(kv_range_table_names, callback_data, &SyncCallback);
        if (yield_fptr != nullptr && resume_fptr != nullptr)
        {
            callback_data->Wait(yield_fptr, resume_fptr);
        }
        else
        {
            callback_data->Wait();
        }
        if (callback_data->Result().error_code() !=
            EloqDS::remote::DataStoreError::NO_ERROR)
        {
            LOG(WARNING) << "UpsertRanges: Failed to flush ranges. Error: "
                         << callback_data->Result().error_msg();
            return false;
        }
    }

    return true;
}

/**
 * @brief Updates range slices for a table partition.
 *
 * Stores range slice information by segmenting the slices into manageable
 * chunks and writing them to the KV storage system. Handles slice serialization
 * with proper key encoding and batch size management. Also updates the range
 * information with the new version and segment count. Uses both local and
 * remote storage paths based on configuration.
 *
 * @param table_name The table name for the range slices.
 * @param version The version number for the slices.
 * @param range_start_key The starting key for the range.
 * @param slices Vector of store slices to update.
 * @param partition_id The partition ID for the range.
 * @param range_version The version of the range.
 * @return true if all slices are updated successfully, false if any operation
 * fails.
 */
bool DataStoreServiceClient::UpdateRangeSlices(
    const txservice::TableName &table_name,
    uint64_t version,
    txservice::TxKey range_start_key,
    std::vector<const txservice::StoreSlice *> slices,
    int32_t partition_id,
    uint64_t range_version)
{
    auto catalog_factory = GetCatalogFactory(table_name.Engine());
    assert(catalog_factory != nullptr);

    // 1- Prepare slice batches
    auto slice_plan =
        PrepareRangeSliceBatches(table_name, version, slices, partition_id);

    // 2- Dispatch slice batches concurrently
    SyncConcurrentRequest *slice_sync_concurrent =
        sync_concurrent_request_pool_.NextObject();
    PoolableGuard slice_guard(slice_sync_concurrent);
    slice_sync_concurrent->Reset();
    std::vector<RangeSliceBatchPlan> slice_plans;
    slice_plans.emplace_back(std::move(slice_plan));
    const uint32_t segment_cnt = slice_plans[0].segment_cnt;
    DispatchRangeSliceBatches(
        kv_range_slices_table_name,
        KvPartitionIdOfRangeSlices(table_name, partition_id),
        slice_plans,
        slice_sync_concurrent);
    // 3- Wait for slice requests to complete. Make sure meta data is updated
    // after all slice info is written.
    slice_sync_concurrent->WaitForAll();

    if (slice_sync_concurrent->result_.error_code() !=
        remote::DataStoreError::NO_ERROR)
    {
        LOG(WARNING) << "UpdateRangeSlices: Failed to write segments. Error: "
                     << slice_sync_concurrent->result_.error_msg();
        return false;
    }

    if (DataStoreType() != DataStoreFactoryType::ELOQSTORE_FACTORY)
    {
        // persist range slices table
        SyncCallbackData *flush_slices_callback_data =
            sync_callback_data_pool_.NextObject();
        PoolableGuard guard(flush_slices_callback_data);
        flush_slices_callback_data->Reset();
        std::vector<std::string> kv_slices_table_names;
        kv_slices_table_names.emplace_back(kv_range_slices_table_name);
        FlushData(
            kv_slices_table_names, flush_slices_callback_data, &SyncCallback);
        flush_slices_callback_data->Wait();
        if (flush_slices_callback_data->Result().error_code() !=
            EloqDS::remote::DataStoreError::NO_ERROR)
        {
            LOG(WARNING) << "UpdateRangeSlices: Failed to flush slices. Error: "
                         << flush_slices_callback_data->Result().error_msg();
            return false;
        }
    }

    // 4- Enqueue and dispatch metadata record concurrently
    RangeMetadataAccumulator meta_acc;
    EnqueueRangeMetadataRecord(catalog_factory,
                               table_name,
                               range_start_key,
                               partition_id,
                               range_version,
                               version,
                               segment_cnt,
                               slice_plans[0].range_size,
                               meta_acc);

    SyncConcurrentRequest *meta_sync_concurrent =
        sync_concurrent_request_pool_.NextObject();
    PoolableGuard meta_guard(meta_sync_concurrent);
    meta_sync_concurrent->Reset();
    DispatchRangeMetadataBatches(
        kv_range_table_name, meta_acc, meta_sync_concurrent);

    // 5- Wait for metadata requests to complete
    meta_sync_concurrent->WaitForAll();

    // 6- Check for errors
    if (meta_sync_concurrent->result_.error_code() !=
        remote::DataStoreError::NO_ERROR)
    {
        LOG(WARNING) << "UpdateRangeSlices: Failed to write range info. Error: "
                     << meta_sync_concurrent->result_.error_msg();
        return false;
    }

    if (DataStoreType() != DataStoreFactoryType::ELOQSTORE_FACTORY)
    {
        // 7- persist range table
        SyncCallbackData *callback_data = sync_callback_data_pool_.NextObject();
        PoolableGuard guard(callback_data);
        callback_data->Reset();
        std::vector<std::string> kv_range_table_names;
        kv_range_table_names.emplace_back(kv_range_table_name);
        FlushData(kv_range_table_names, callback_data, &SyncCallback);
        callback_data->Wait();
        if (callback_data->Result().error_code() !=
            EloqDS::remote::DataStoreError::NO_ERROR)
        {
            LOG(WARNING) << "UpsertRanges: Failed to flush ranges. Error: "
                         << callback_data->Result().error_msg();
            return false;
        }
    }

    return true;
}

/**
 * @brief Upserts range information for a table.
 *
 * Updates range slices for multiple ranges by batching metadata across all
 * ranges and parallelizing slice writes. After updating all ranges, flushes
 * the range table data to ensure persistence. Validates that the table name
 * is not empty and handles errors from individual range updates.
 *
 * @param table_name The table name for the ranges.
 * @param range_info Vector of split range information to upsert.
 * @param version The version number for the ranges.
 * @return true if all ranges are updated and flushed successfully, false if any
 * operation fails.
 */
bool DataStoreServiceClient::UpsertRanges(
    const txservice::TableName &table_name,
    const std::vector<txservice::SplitRangeInfo> &range_info,
    uint64_t version)
{
    assert(table_name.StringView() != txservice::empty_sv);

    if (range_info.empty())
    {
        return true;
    }

    auto catalog_factory = GetCatalogFactory(table_name.Engine());
    assert(catalog_factory != nullptr);

    // 1- First pass: Prepare slice batches and accumulate metadata for all
    // ranges
    std::unordered_map<int32_t, std::vector<RangeSliceBatchPlan>> slice_plans;
    slice_plans.reserve(TotalRangeSlicesKvPartitions());
    RangeMetadataAccumulator meta_acc;

    for (const auto &range : range_info)
    {
        // Prepare slice batches for this range
        auto slice_plan = PrepareRangeSliceBatches(
            table_name, version, range.slices_, range.partition_id_);
        uint32_t segment_cnt = slice_plan.segment_cnt;
        int32_t range_size = slice_plan.range_size;

        int32_t kv_partition_id =
            KvPartitionIdOfRangeSlices(table_name, range.partition_id_);
        auto iter = slice_plans.find(kv_partition_id);
        if (iter == slice_plans.end())
        {
            auto em_it = slice_plans.try_emplace(kv_partition_id);
            em_it.first->second.push_back(std::move(slice_plan));
        }
        else
        {
            iter->second.push_back(std::move(slice_plan));
        }

        // Enqueue metadata record for this range
        EnqueueRangeMetadataRecord(
            catalog_factory,
            table_name,
            range.start_key_,
            range.partition_id_,
            version,  // range_version (using version for now)
            version,
            segment_cnt,
            range_size,
            meta_acc);
    }

    // 2- Dispatch slice batches for all ranges concurrently (shared
    // SyncConcurrentRequest)
    SyncConcurrentRequest *slice_sync_concurrent =
        sync_concurrent_request_pool_.NextObject();
    PoolableGuard slice_guard(slice_sync_concurrent);
    slice_sync_concurrent->Reset();

    for (auto &[kv_partition_id, slice_plan] : slice_plans)
    {
        // Call DispatchRangeSliceBatches once with all plans
        DispatchRangeSliceBatches(kv_range_slices_table_name,
                                  kv_partition_id,
                                  slice_plan,
                                  slice_sync_concurrent);
    }

    // 3- Wait for slice requests to complete
    slice_sync_concurrent->WaitForAll();
    if (slice_sync_concurrent->result_.error_code() !=
        remote::DataStoreError::NO_ERROR)
    {
        LOG(WARNING) << "UpsertRanges: Failed to write range slices. Error: "
                     << slice_sync_concurrent->result_.error_msg();
        return false;
    }

    if (DataStoreType() != DataStoreFactoryType::ELOQSTORE_FACTORY)
    {
        // persist range slices table
        SyncCallbackData *flush_slices_callback_data =
            sync_callback_data_pool_.NextObject();
        PoolableGuard guard(flush_slices_callback_data);
        flush_slices_callback_data->Reset();
        std::vector<std::string> kv_slices_table_names;
        kv_slices_table_names.emplace_back(kv_range_slices_table_name);
        FlushData(
            kv_slices_table_names, flush_slices_callback_data, &SyncCallback);
        flush_slices_callback_data->Wait();
        if (flush_slices_callback_data->Result().error_code() !=
            EloqDS::remote::DataStoreError::NO_ERROR)
        {
            LOG(WARNING) << "UpdateRangeSlices: Failed to flush slices. Error: "
                         << flush_slices_callback_data->Result().error_msg();
            return false;
        }
    }

    // 4- Dispatch metadata batches concurrently (batched by table/partition)
    SyncConcurrentRequest *meta_sync_concurrent =
        sync_concurrent_request_pool_.NextObject();
    PoolableGuard meta_guard(meta_sync_concurrent);
    meta_sync_concurrent->Reset();
    DispatchRangeMetadataBatches(
        kv_range_table_name, meta_acc, meta_sync_concurrent);

    // 5- Wait for metadata requests to complete
    meta_sync_concurrent->WaitForAll();

    // 6- Check for errors
    if (meta_sync_concurrent->result_.error_code() !=
        remote::DataStoreError::NO_ERROR)
    {
        LOG(WARNING) << "UpsertRanges: Failed to write range metadata. Error: "
                     << meta_sync_concurrent->result_.error_msg();
        return false;
    }

    if (DataStoreType() != DataStoreFactoryType::ELOQSTORE_FACTORY)
    {
        // 7- Flush data
        SyncCallbackData *callback_data = sync_callback_data_pool_.NextObject();
        PoolableGuard guard(callback_data);
        callback_data->Reset();
        std::vector<std::string> kv_range_table_names;
        kv_range_table_names.emplace_back(kv_range_table_name);
        FlushData(kv_range_table_names, callback_data, &SyncCallback);
        callback_data->Wait();
        if (callback_data->Result().error_code() !=
            EloqDS::remote::DataStoreError::NO_ERROR)
        {
            LOG(WARNING) << "UpsertRanges: Failed to flush ranges. Error: "
                         << callback_data->Result().error_msg();
            return false;
        }
    }

    return true;
}

/**
 * @brief Fetches table schema information synchronously.
 *
 * Retrieves table schema information from the data store using asynchronous
 * operations with synchronous waiting. Uses FetchTableCatalog internally and
 * waits for completion before returning the result. Provides schema image,
 * found status, and version timestamp.
 *
 * @param table_name The table name to fetch schema for.
 * @param schema_image Output parameter for the schema image data.
 * @param found Output parameter indicating if the table was found.
 * @param version_ts Output parameter for the version timestamp.
 * @return true if the fetch operation completes successfully, false otherwise.
 */
bool DataStoreServiceClient::FetchTable(
    const txservice::TableName &table_name,
    std::string &schema_image,
    bool &found,
    uint64_t &version_ts,
    const std::function<void()> *yield_fptr,
    const std::function<void()> *resume_fptr)
{
    FetchTableCallbackData *callback_data =
        fetch_table_callback_data_pool_.NextObject();
    PoolableGuard guard(callback_data);
    callback_data->Reset(
        schema_image, found, version_ts, yield_fptr, resume_fptr);
    callback_data->key_str_ = txservice::KvTablePrefixOf(table_name.Engine());
    callback_data->key_str_.append(table_name.StringView());
    uint32_t shard_id = GetShardIdByPartitionId(0, false);
    Read(kv_table_catalogs_name,
         0,
         shard_id,
         callback_data->key_str_,
         callback_data,
         &FetchTableCallback);
    callback_data->Wait();

    if (callback_data->HasError())
    {
        LOG(WARNING) << "FetchTable error: "
                     << callback_data->Result().error_msg();
    }

    return !callback_data->HasError();
}

/**
 * @brief Discovers all table names in the data store.
 *
 * Scans the table catalogs to discover all available table names. Uses
 * pagination with session management and supports cooperative scheduling
 * through yield/resume function pointers. Performs the scan asynchronously and
 * waits for completion.
 *
 * @param norm_name_vec Output vector to store the discovered table names.
 * @param yield_fptr Optional function pointer for yielding control during
 * pagination.
 * @param resume_fptr Optional function pointer for resuming after yielding.
 * @return true if the discovery operation completes successfully, false if any
 * error occurs.
 */
bool DataStoreServiceClient::DiscoverAllTableNames(
    txservice::TableEngine table_engine,
    std::vector<std::string> &norm_name_vec,
    const std::function<void()> *yield_fptr,
    const std::function<void()> *resume_fptr)
{
    DiscoverAllTableNamesCallbackData *callback_data =
        discover_all_tables_callback_data_pool_.NextObject();
    PoolableGuard guard(callback_data);
    std::string engine_prefix = txservice::KvTablePrefixOf(table_engine);
    callback_data->Reset(
        engine_prefix.size(), norm_name_vec, yield_fptr, resume_fptr);
    callback_data->start_key_ = std::move(engine_prefix);
    callback_data->end_key_ = callback_data->start_key_;
    callback_data->end_key_.back()++;

    ScanNext(kv_table_catalogs_name,
             0,  // kv_partition_id
             GetShardIdByPartitionId(0, false),
             callback_data->start_key_,
             callback_data->end_key_,
             callback_data->session_id_,
             true,
             false,
             false,
             true,
             10,
             nullptr,
             callback_data,
             &DiscoverAllTableNamesCallback);
    callback_data->Wait();

    return !callback_data->HasError();
}

/**
 * @brief Upserts database definition to the data store.
 *
 * Stores database definition information in the KV storage system. The storage
 * format uses the database name as the key and the database definition as the
 * value. Uses current timestamp for versioning and performs the operation
 * asynchronously with synchronous waiting for completion.
 *
 * @param db The database name to upsert.
 * @param definition The database definition to store.
 * @return true if the database is upserted successfully, false if any operation
 * fails.
 */
bool DataStoreServiceClient::UpsertDatabase(
    txservice::TableEngine table_engine,
    std::string_view db,
    std::string_view definition,
    const std::function<void()> *yield_fptr,
    const std::function<void()> *resume_fptr)
{
    std::vector<std::string_view> keys;
    std::vector<std::string_view> records;
    std::vector<uint64_t> records_ts;
    std::vector<uint64_t> records_ttl;
    std::vector<WriteOpType> op_types;
    UpsertDatabaseCallbackData *callback_data =
        upsert_db_callback_data_pool_.NextObject();
    PoolableGuard guard(callback_data);
    callback_data->Reset(yield_fptr, resume_fptr);
    callback_data->key_str_ = txservice::KvTablePrefixOf(table_engine);
    callback_data->key_str_.append(db);
    uint64_t now =
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::high_resolution_clock::now().time_since_epoch())
            .count();

    keys.emplace_back(callback_data->key_str_);
    records.emplace_back(definition);
    records_ts.emplace_back(now);
    records_ttl.emplace_back(0);  // no ttl
    op_types.emplace_back(WriteOpType::PUT);

    BatchWriteRecords(kv_database_catalogs_name,
                      0,
                      GetShardIdByPartitionId(0, false),
                      std::move(keys),
                      std::move(records),
                      std::move(records_ts),
                      std::move(records_ttl),
                      std::move(op_types),
                      false,
                      callback_data,
                      &UpsertDatabaseCallback);
    callback_data->Wait();

    if (callback_data->Result().error_code() !=
        remote::DataStoreError::NO_ERROR)
    {
        LOG(ERROR) << "UpsertDatabase failed, error:"
                   << callback_data->Result().error_msg();
        return false;
    }

    return true;
}

/**
 * @brief Drops a database from the data store.
 *
 * Removes a database definition from the KV storage system by performing a
 * DELETE operation on the database catalog. Uses current timestamp for
 * versioning and performs the operation asynchronously with synchronous waiting
 * for completion.
 *
 * @param db The database name to drop.
 * @return true if the database is dropped successfully, false if any operation
 * fails.
 */
bool DataStoreServiceClient::DropDatabase(
    txservice::TableEngine table_engine,
    std::string_view db,
    const std::function<void()> *yield_fptr,
    const std::function<void()> *resume_fptr)
{
    std::vector<std::string_view> keys;
    std::vector<std::string_view> records;
    std::vector<uint64_t> records_ts;
    std::vector<uint64_t> records_ttl;
    std::vector<WriteOpType> op_types;
    DropDatabaseCallbackData *callback_data =
        drop_db_callback_data_pool_.NextObject();
    PoolableGuard guard(callback_data);
    callback_data->Reset(yield_fptr, resume_fptr);
    callback_data->key_str_ = txservice::KvTablePrefixOf(table_engine);
    callback_data->key_str_.append(db);
    uint64_t now =
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::high_resolution_clock::now().time_since_epoch())
            .count();

    keys.emplace_back(callback_data->key_str_);
    records.emplace_back(std::string_view());
    records_ts.emplace_back(now);
    records_ttl.emplace_back(0);  // no ttl
    op_types.emplace_back(WriteOpType::DELETE);

    BatchWriteRecords(kv_database_catalogs_name,
                      0,
                      GetShardIdByPartitionId(0, false),
                      std::move(keys),
                      std::move(records),
                      std::move(records_ts),
                      std::move(records_ttl),
                      std::move(op_types),
                      false,
                      callback_data,
                      &DropDatabaseCallback);
    callback_data->Wait();

    if (callback_data->Result().error_code() !=
        remote::DataStoreError::NO_ERROR)
    {
        LOG(ERROR) << "DropDatabase failed, error:"
                   << callback_data->Result().error_msg();
        return false;
    }

    return true;
}

/**
 * @brief Fetches database definition from the data store.
 *
 * Retrieves database definition information from the KV storage system.
 * Supports cooperative scheduling through yield/resume function pointers
 * and performs the operation asynchronously with synchronous waiting.
 *
 * @param db The database name to fetch.
 * @param definition Output parameter for the database definition.
 * @param found Output parameter indicating if the database was found.
 * @param yield_fptr Optional function pointer for yielding control.
 * @param resume_fptr Optional function pointer for resuming after yielding.
 * @return true if the fetch operation completes successfully, false if any
 * error occurs.
 */
bool DataStoreServiceClient::FetchDatabase(
    txservice::TableEngine table_engine,
    std::string_view db,
    std::string &definition,
    bool &found,
    const std::function<void()> *yield_fptr,
    const std::function<void()> *resume_fptr)
{
    FetchDatabaseCallbackData *callback_data =
        fetch_db_callback_data_pool_.NextObject();
    PoolableGuard guard(callback_data);
    callback_data->Reset(definition, found, yield_fptr, resume_fptr);
    callback_data->key_str_ = txservice::KvTablePrefixOf(table_engine);
    callback_data->key_str_.append(db);
    uint32_t shard_id = GetShardIdByPartitionId(0, false);

    Read(kv_database_catalogs_name,
         0,
         shard_id,
         callback_data->key_str_,
         callback_data,
         &FetchDatabaseCallback);
    callback_data->Wait();

    return !callback_data->HasError();
}

bool DataStoreServiceClient::FetchAllDatabase(
    txservice::TableEngine table_engine,
    std::vector<std::string> &dbnames,
    const std::function<void()> *yield_fptr,
    const std::function<void()> *resume_fptr)
{
    FetchAllDatabaseCallbackData *callback_data =
        fetch_all_dbs_callback_data_pool_.NextObject();
    PoolableGuard guard(callback_data);
    std::string engine_prefix = txservice::KvTablePrefixOf(table_engine);
    callback_data->Reset(
        engine_prefix.size(), dbnames, yield_fptr, resume_fptr);
    callback_data->start_key_ = std::move(engine_prefix);
    callback_data->end_key_ = callback_data->start_key_;
    callback_data->end_key_.back()++;

    ScanNext(kv_database_catalogs_name,
             0,
             GetShardIdByPartitionId(0, false),
             callback_data->start_key_,
             callback_data->end_key_,
             callback_data->session_id_,
             true,
             false,
             false,
             true,
             100,
             nullptr,
             callback_data,
             &FetchAllDatabaseCallback);
    callback_data->Wait();

    return !callback_data->HasError();
}

bool DataStoreServiceClient::CreateKvTable(
    const txservice::TableName &table_name, uint64_t version)
{
    // The data store service keeps no per-table state (its CreateTable is a
    // no-op on every backend), so only a range-partitioned table has anything
    // to write: its initial range record.
    if (table_name.IsHashPartitioned())
    {
        return true;
    }
    return InitTableRanges(table_name, version);
}

bool DataStoreServiceClient::DropKvTable(const std::string &kv_table_name)
{
    SyncCallbackData *callback_data = sync_callback_data_pool_.NextObject();
    PoolableGuard guard(callback_data);
    callback_data->Reset();
    DropTable(std::string_view(kv_table_name.data(), kv_table_name.size()),
              callback_data,
              &SyncCallback);
    callback_data->Wait();
    if (callback_data->Result().error_code() !=
        EloqDS::remote::DataStoreError::NO_ERROR)
    {
        LOG(WARNING) << "DataStoreHandler: Failed to do DropKvTable.";
        return false;
    }

    return true;
}

// NOTICE: this function is not atomic
void DataStoreServiceClient::DropKvTableAsync(const std::string &kv_table_name)
{
    // FIXME(lzx): this function may not be used now, delete it.
    LOG(WARNING) << "DropKvTableAsync should not be used (noop)";

    AsyncDropTableCallbackData *callback_data =
        new AsyncDropTableCallbackData();
    callback_data->kv_table_name_ = kv_table_name;
    DropTable(std::string_view(callback_data->kv_table_name_.data(),
                               callback_data->kv_table_name_.size()),
              callback_data,
              &AsyncDropTableCallback);
}

std::string DataStoreServiceClient::CreateKVCatalogInfo(
    const txservice::TableSchema *table_schema) const
{
    boost::uuids::random_generator generator;
    // Add prefix of table engine to kv table name.
    std::string engine_prefix =
        txservice::KvTablePrefixOf(table_schema->GetBaseTableName().Engine());

    txservice::KVCatalogInfo kv_info;
    kv_info.kv_table_name_.reserve(engine_prefix.size() + 37);
    kv_info.kv_table_name_.append(engine_prefix);
    kv_info.kv_table_name_.append("t");
    kv_info.kv_table_name_.append(
        boost::lexical_cast<std::string>(generator()));

    std::vector<txservice::TableName> index_names = table_schema->IndexNames();
    for (auto idx_it = index_names.begin(); idx_it < index_names.end();
         ++idx_it)
    {
        std::string index_name;
        index_name.reserve(engine_prefix.size() + 37);
        index_name.append(engine_prefix);
        if (idx_it->Type() == txservice::TableType::Secondary)
        {
            index_name.append("i");
        }
        else
        {
            assert((idx_it->Type() == txservice::TableType::UniqueSecondary));
            index_name.append("u");
        }
        index_name.append(boost::lexical_cast<std::string>(generator()));
        kv_info.kv_index_names_.emplace(*idx_it, std::move(index_name));
    }
    return kv_info.Serialize();
}

txservice::KVCatalogInfo::uptr DataStoreServiceClient::DeserializeKVCatalogInfo(
    const std::string &kv_info_str, size_t &offset) const
{
    txservice::KVCatalogInfo::uptr kv_info =
        std::make_unique<txservice::KVCatalogInfo>();
    kv_info->Deserialize(kv_info_str.data(), offset);
    return kv_info;
}

std::string DataStoreServiceClient::CreateNewKVCatalogInfo(
    const txservice::TableName &table_name,
    const txservice::TableSchema *current_table_schema,
    txservice::AlterTableInfo &alter_table_info)
{
    // Get current kv catalog info.
    const txservice::KVCatalogInfo *current_kv_catalog_info =
        static_cast<const txservice::KVCatalogInfo *>(
            current_table_schema->GetKVCatalogInfo());

    std::string new_kv_info, kv_table_name, new_kv_index_names;

    /* kv table name using current table name */
    kv_table_name = current_kv_catalog_info->kv_table_name_;
    uint32_t kv_val_len = kv_table_name.length();
    new_kv_info
        .append(reinterpret_cast<char *>(&kv_val_len), sizeof(kv_val_len))
        .append(kv_table_name.data(), kv_val_len);

    /* kv index names using new schema index names */
    // 1. remove dropped index kv name
    bool dropped = false;
    for (auto kv_index_it = current_kv_catalog_info->kv_index_names_.cbegin();
         kv_index_it != current_kv_catalog_info->kv_index_names_.cend();
         ++kv_index_it)
    {
        // Check if the index will be dropped.
        dropped = false;
        for (auto drop_index_it = alter_table_info.index_drop_names_.cbegin();
             alter_table_info.index_drop_count_ > 0 &&
             drop_index_it != alter_table_info.index_drop_names_.cend();
             drop_index_it++)
        {
            if (kv_index_it->first == drop_index_it->first)
            {
                dropped = true;
                // Remove dropped index
                alter_table_info.index_drop_names_[kv_index_it->first] =
                    kv_index_it->second;
                break;
            }
        }
        if (!dropped)
        {
            // Use length-prefixed format:
            // [table_name_len][table_name][kv_name_len][kv_name][engine]
            std::string table_name = kv_index_it->first.String();
            size_t table_name_len = table_name.length();
            size_t kv_name_len = kv_index_it->second.length();
            char engine_char = static_cast<char>(kv_index_it->first.Engine());
            new_kv_index_names.append(
                reinterpret_cast<const char *>(&table_name_len),
                sizeof(table_name_len));
            new_kv_index_names.append(table_name);
            new_kv_index_names.append(
                reinterpret_cast<const char *>(&kv_name_len),
                sizeof(kv_name_len));
            new_kv_index_names.append(kv_index_it->second);
            new_kv_index_names.append(1, engine_char);
        }
    }
    assert(alter_table_info.index_drop_names_.size() ==
           alter_table_info.index_drop_count_);

    // 2. add new index
    boost::uuids::random_generator generator;
    std::string engine_prefix = txservice::KvTablePrefixOf(table_name.Engine());
    for (auto add_index_it = alter_table_info.index_add_names_.cbegin();
         alter_table_info.index_add_count_ > 0 &&
         add_index_it != alter_table_info.index_add_names_.cend();
         add_index_it++)
    {
        // get index kv table name
        std::string add_index_kv_name;
        add_index_kv_name.reserve(engine_prefix.size() + 37);
        add_index_kv_name.append(engine_prefix);
        if (add_index_it->first.Type() == txservice::TableType::Secondary)
        {
            add_index_kv_name.append("i");
        }
        else
        {
            assert(add_index_it->first.Type() ==
                   txservice::TableType::UniqueSecondary);
            add_index_kv_name.append("u");
        }
        add_index_kv_name.append(boost::lexical_cast<std::string>(generator()));

        // Use length-prefixed format:
        // [table_name_len][table_name][kv_name_len][kv_name][engine]
        std::string table_name = add_index_it->first.String();
        size_t table_name_len = table_name.length();
        size_t kv_name_len = add_index_kv_name.length();
        char engine_char = static_cast<char>(add_index_it->first.Engine());
        new_kv_index_names.append(
            reinterpret_cast<const char *>(&table_name_len),
            sizeof(table_name_len));
        new_kv_index_names.append(table_name);
        new_kv_index_names.append(reinterpret_cast<const char *>(&kv_name_len),
                                  sizeof(kv_name_len));
        new_kv_index_names.append(add_index_kv_name);
        new_kv_index_names.append(1, engine_char);

        // set index kv table name
        alter_table_info.index_add_names_[add_index_it->first] =
            add_index_kv_name;
    }
    assert(alter_table_info.index_add_names_.size() ==
           alter_table_info.index_add_count_);

    /* create final new kv info */
    kv_val_len = new_kv_index_names.size();
    new_kv_info
        .append(reinterpret_cast<char *>(&kv_val_len), sizeof(kv_val_len))
        .append(new_kv_index_names.data(), kv_val_len);

    return new_kv_info;
}

uint32_t DataStoreServiceClient::HashArchiveKey(
    const std::string &kv_table_name, const txservice::TxKey &tx_key)
{
    std::string_view tablename_sv =
        std::string_view(kv_table_name.data(), kv_table_name.size());
    size_t kv_table_name_hash = std::hash<std::string_view>()(tablename_sv);
    std::string_view key_sv = std::string_view(tx_key.Data(), tx_key.Size());
    size_t key_hash = std::hash<std::string_view>()(key_sv);
    uint32_t partition_id = (kv_table_name_hash ^ (key_hash << 1)) %
                            txservice::total_hash_partitions;
    return partition_id;
}

std::string DataStoreServiceClient::EncodeArchiveKey(
    std::string_view table_name, std::string_view key, uint64_t be_commit_ts)
{
    std::string archive_key;
    archive_key.reserve(table_name.size() + key.size() + KEY_SEPARATOR.size());
    archive_key.append(table_name);
    archive_key.append(KEY_SEPARATOR);
    archive_key.append(key);
    archive_key.append(KEY_SEPARATOR);
    archive_key.append(reinterpret_cast<const char *>(&be_commit_ts),
                       sizeof(uint64_t));
    return archive_key;
}

void DataStoreServiceClient::EncodeArchiveKey(
    std::string_view table_name,
    std::string_view key,
    uint64_t &be_commit_ts,
    std::vector<std::string_view> &keys,
    uint64_t &write_batch_size)
{
    keys.emplace_back(table_name);
    write_batch_size += table_name.size();

    keys.emplace_back(KEY_SEPARATOR);
    write_batch_size += KEY_SEPARATOR.size();

    keys.emplace_back(key);
    write_batch_size += key.size();

    keys.emplace_back(KEY_SEPARATOR);
    write_batch_size += KEY_SEPARATOR.size();

    keys.emplace_back(reinterpret_cast<const char *>(&be_commit_ts),
                      sizeof(uint64_t));
    write_batch_size += sizeof(uint64_t);
}

/**
 * @brief Encodes archive value data for storage.
 *
 * Serializes archive value information including deletion status, unpack info,
 * and encoded blob data into record parts for batch writing. Handles both
 * deleted and non-deleted records with appropriate data encoding.
 *
 * @param is_deleted Whether the record is marked as deleted.
 * @param value Pointer to the transaction record (nullptr for deleted records).
 * @param unpack_info_size Size of the unpack info data.
 * @param encoded_blob_size Size of the encoded blob data.
 * @param record_parts Vector to store the encoded record parts.
 * @param write_batch_size Running total of batch size (updated in place).
 */
void DataStoreServiceClient::EncodeArchiveValue(
    bool is_deleted,
    const txservice::TxRecord *value,
    size_t &unpack_info_size,
    size_t &encoded_blob_size,
    std::vector<std::string_view> &record_parts,
    size_t &write_batch_size)
{
    static const bool deleted = true;
    static const bool not_deleted = false;
    if (is_deleted)
    {
        record_parts.emplace_back(reinterpret_cast<const char *>(&deleted),
                                  sizeof(bool));
        write_batch_size += sizeof(bool);

        record_parts.emplace_back(std::string_view());  // unpack_info_size
        record_parts.emplace_back(std::string_view());  // unpack_info_data
        record_parts.emplace_back(std::string_view());  // encoded_blob_size
        record_parts.emplace_back(std::string_view());  // encoded_blob_data
    }
    else
    {
        record_parts.emplace_back(reinterpret_cast<const char *>(&not_deleted),
                                  sizeof(bool));
        write_batch_size += sizeof(bool);

        // Here copy the similar logic as EloqRecord Serialize function
        // for best of performance.
        record_parts.emplace_back(
            std::string_view(reinterpret_cast<const char *>(&unpack_info_size),
                             sizeof(uint64_t)));
        write_batch_size += sizeof(uint64_t);

        record_parts.emplace_back(value->UnpackInfoData(),
                                  value->UnpackInfoSize());
        write_batch_size += value->UnpackInfoSize();

        record_parts.emplace_back(
            std::string_view(reinterpret_cast<const char *>(&encoded_blob_size),
                             sizeof(uint64_t)));
        write_batch_size += sizeof(uint64_t);

        record_parts.emplace_back(value->EncodedBlobData(),
                                  value->EncodedBlobSize());
        write_batch_size += value->EncodedBlobSize();
    }
}

void DataStoreServiceClient::DecodeArchiveValue(
    const std::string &archive_value, bool &is_deleted, size_t &value_offset)
{
    size_t pos = 0;
    is_deleted = *reinterpret_cast<const bool *>(archive_value.data() + pos);
    pos += sizeof(bool);
    value_offset = pos;
}

/**
 * @brief Writes multiple MVCC archive records to the MVCC archive KV table
 * using sequential batch processing.
 *
 * Groups archive entries from the provided flush tasks by archive partition,
 * serializes keys and values into batch write requests, and dispatches those
 * requests sequentially within each partition. Uses SyncConcurrentRequest for
 * global concurrency control to limit the total number of in-flight requests
 * across all partitions.
 *
 * Key features:
 * - Sequential processing within each partition to maintain ordering
 * - Global concurrency control with max_flying_write_count limit (32)
 * - Automatic batching based on MAX_WRITE_BATCH_SIZE (64MB)
 * - Flow control to prevent overwhelming the system
 *
 * The method waits for all dispatched batches for each partition to complete
 * before returning.
 *
 * Side effects:
 * - Commits serialized archive records to kv_mvcc_archive_name with a default
 * TTL of 1 day.
 * - Converts per-record commit timestamps to big-endian form as part of key
 * encoding (the in-memory commit_ts field of those records is mutated during
 * processing).
 *
 * @param flush_task Map from KV table name to a vector of FlushTaskEntry
 * pointers whose archive vectors contain the FlushRecord entries to write. Only
 * entries with non-empty archive vectors are processed.
 * @return true if all batches for all partitions completed successfully; false
 * if any batch failed (an error will be logged).
 */
bool DataStoreServiceClient::PutArchivesAll(
    std::unordered_map<std::string_view,
                       std::vector<std::unique_ptr<txservice::FlushTaskEntry>>>
        &flush_task,
    const std::function<void()> *yield_fptr,
    const std::function<void()> *resume_fptr)
{
    return PutArchivesAllImpl(flush_task, yield_fptr, resume_fptr);
}

bool DataStoreServiceClient::PutArchivesAllImpl(
    std::unordered_map<std::string_view,
                       std::vector<std::unique_ptr<txservice::FlushTaskEntry>>>
        &flush_task,
    const std::function<void()> *yield_fptr,
    const std::function<void()> *resume_fptr)
{
    std::unordered_map<
        uint32_t,
        std::vector<std::pair<std::string_view, txservice::FlushRecord *>>>
        partitions_map;
    const txservice::NewestTermByNodeGroup newest_terms =
        txservice::FindNewestTerms(flush_task);
    for (auto &[kv_table_name, flush_task_entry] : flush_task)
    {
        // Apply the same batch-wide term fence as PutAll. Otherwise an
        // obsolete task rejected for the base table could still append its
        // in-memory versions to the archive table.
        for (auto &entry : flush_task_entry)
        {
            if (!txservice::IsNewestTerm(*entry, newest_terms))
            {
                continue;
            }
            auto &archive_vec = *entry->archive_vec_;

            if (archive_vec.empty())
            {
                continue;
            }

            for (size_t i = 0; i < archive_vec.size(); ++i)
            {
                txservice::TxKey tx_key = archive_vec[i].Key();
                int32_t partition_id =
                    HashArchiveKey(kv_table_name.data(), tx_key);
                auto [it, inserted] = partitions_map.try_emplace(
                    KvPartitionIdOf(partition_id, false));
                if (inserted)
                {
                    it->second.reserve(
                        archive_vec.size() / txservice::total_hash_partitions *
                        2 * flush_task_entry.size() * flush_task.size());
                }
                it->second.emplace_back(kv_table_name, &archive_vec[i]);
            }
        }
    }

    // Send the batch request
    for (auto &[partition_id, archive_ptrs] : partitions_map)
    {
        std::vector<std::string_view> keys;
        std::vector<std::string_view> records;
        std::vector<uint64_t> records_ts;
        std::vector<uint64_t> records_ttl;
        std::vector<WriteOpType> op_types;
        // temporary storage for the records in between batch
        // for keeping record upack info and encoded blob sizes
        std::vector<size_t> record_tmp_mem_area;
        record_tmp_mem_area.resize(archive_ptrs.size() *
                                   2);  // unpack_info_size + encoded_blob_size
        size_t write_batch_size = 0;
        uint64_t now = txservice::LocalCcShards::ClockTsInMillseconds();
        const uint64_t archive_ttl =
            now +
            1000 * 60 * 60 * 24;  // default ttl is 1 day for archive record

        uint16_t parts_cnt_per_key = 5;
        uint16_t parts_cnt_per_record = 5;

        // Send the batch request
        SyncConcurrentRequest *sync_concurrent =
            sync_concurrent_request_pool_.NextObject();
        PoolableGuard guard(sync_concurrent);
        sync_concurrent->Reset();

        if (yield_fptr != nullptr && resume_fptr != nullptr)
        {
            sync_concurrent->SetCoroCallbacks(yield_fptr, resume_fptr);
        }

        size_t recs_cnt = archive_ptrs.size();
        keys.reserve(recs_cnt * parts_cnt_per_key);
        records.reserve(recs_cnt * parts_cnt_per_record);
        records_ts.reserve(recs_cnt);
        records_ttl.reserve(recs_cnt);
        op_types.reserve(recs_cnt);

        uint32_t data_shard_id = GetShardIdByPartitionId(partition_id, false);

        for (size_t i = 0; i < archive_ptrs.size(); ++i)
        {
            // Start a new batch if done with current partition.
            if (write_batch_size >= MAX_WRITE_BATCH_SIZE)
            {
                // Wait for in-flight requests to decrease if limit reached
                sync_concurrent->WaitForCapacityAndIncrement();
                BatchWriteRecords(kv_mvcc_archive_name,
                                  partition_id,
                                  data_shard_id,
                                  std::move(keys),
                                  std::move(records),
                                  std::move(records_ts),
                                  std::move(records_ttl),
                                  std::move(op_types),
                                  true,
                                  sync_concurrent,
                                  SyncConcurrentRequestCallback,
                                  parts_cnt_per_key,
                                  parts_cnt_per_record);
                keys.clear();
                records.clear();
                records_ts.clear();
                records_ttl.clear();
                op_types.clear();

                keys.reserve(recs_cnt * parts_cnt_per_key);
                records.reserve(recs_cnt * parts_cnt_per_record);
                records_ts.reserve(recs_cnt);
                records_ttl.reserve(recs_cnt);
                op_types.reserve(recs_cnt);
                write_batch_size = 0;
            }

            txservice::FlushRecord &ckpt_rec = *archive_ptrs[i].second;
            std::string_view kv_table_name = archive_ptrs[i].first;
            txservice::TxKey tx_key = ckpt_rec.Key();

            assert(
                ckpt_rec.payload_status_ == txservice::RecordStatus::Normal ||
                ckpt_rec.payload_status_ == txservice::RecordStatus::Deleted);

            records_ts.push_back(ckpt_rec.commit_ts_);
            write_batch_size += sizeof(uint64_t);  // commit_ts

            records_ttl.push_back(archive_ttl);
            write_batch_size += sizeof(uint64_t);  // ttl

            op_types.push_back(WriteOpType::PUT);
            write_batch_size += sizeof(WriteOpType);

            // Encode key
            // convert commit_ts to big endian
            ckpt_rec.commit_ts_ =
                EloqShare::host_to_big_endian(ckpt_rec.commit_ts_);
            EncodeArchiveKey(kv_table_name,
                             std::string_view(tx_key.Data(), tx_key.Size()),
                             ckpt_rec.commit_ts_,
                             keys,
                             write_batch_size);

            // Encode value
            const txservice::TxRecord *rec = ckpt_rec.Payload();
            std::string record_str;
            size_t &unpack_info_size = record_tmp_mem_area[i * 2];
            size_t &encode_blob_size = record_tmp_mem_area[i * 2 + 1];
            if (rec != nullptr)
            {
                unpack_info_size = rec->UnpackInfoSize();
                encode_blob_size = rec->EncodedBlobSize();
            }

            EncodeArchiveValue(
                ckpt_rec.payload_status_ == txservice::RecordStatus::Deleted,
                rec,
                unpack_info_size,
                encode_blob_size,
                records,
                write_batch_size);
        }

        // Send out the last batch of this partition
        if (keys.size() > 0)
        {
            BatchWriteRecords(kv_mvcc_archive_name,
                              partition_id,
                              data_shard_id,
                              std::move(keys),
                              std::move(records),
                              std::move(records_ts),
                              std::move(records_ttl),
                              std::move(op_types),
                              true,
                              sync_concurrent,
                              SyncConcurrentRequestCallback,
                              parts_cnt_per_key,
                              parts_cnt_per_record);
            keys.clear();
            records.clear();
            records_ts.clear();
            records_ttl.clear();
            op_types.clear();

            keys.reserve(recs_cnt * parts_cnt_per_key);
            records.reserve(recs_cnt * parts_cnt_per_record);
            records_ts.reserve(recs_cnt);
            records_ttl.reserve(recs_cnt);
            op_types.reserve(recs_cnt);
            write_batch_size = 0;
            {
                std::unique_lock<bthread::Mutex> lk(sync_concurrent->mux_);
                sync_concurrent->unfinished_request_cnt_++;
            }
        }

        // Wait the result.
        sync_concurrent->WaitForAll();

        if (sync_concurrent->result_.error_code() !=
            remote::DataStoreError::NO_ERROR)
        {
            LOG(ERROR) << "PutArchivesAll failed for error: "
                       << sync_concurrent->result_.error_msg();
            return false;
        }

        if (metrics::enable_kv_metrics)
        {
            metrics::kv_meter->Collect(
                metrics::NAME_KV_FLUSH_ROWS_TOTAL, recs_cnt, "archive");
        }
    }

    return true;
}

/**
 * @brief Copies base table data to archive storage.
 *
 * Reads base table records and copies them to archive storage with concurrent
 * read operations. Manages in-flight read count to control concurrency and
 * handles both hash and range partitioned tables. Uses archive-specific
 * encoding and TTL settings for the copied data.
 *
 * @param flush_task Map of table names to flush task entries containing base
 * records to copy.
 * @return true if all records are successfully copied to archive, false if any
 * operation fails.
 */
bool DataStoreServiceClient::CopyBaseToArchive(
    std::unordered_map<std::string_view,
                       std::vector<std::unique_ptr<txservice::FlushTaskEntry>>>
        &flush_task,
    const std::function<void()> *yield_fptr,
    const std::function<void()> *resume_fptr)
{
    return CopyBaseToArchiveImpl(flush_task, yield_fptr, resume_fptr);
}

bool DataStoreServiceClient::CopyBaseToArchiveImpl(
    std::unordered_map<std::string_view,
                       std::vector<std::unique_ptr<txservice::FlushTaskEntry>>>
        &flush_task,
    const std::function<void()> *yield_fptr,
    const std::function<void()> *resume_fptr)
{
    // Prepare for the copied base table data to be flushed to the archive table
    std::unordered_map<std::string_view,
                       std::vector<std::unique_ptr<txservice::FlushTaskEntry>>>
        archive_flush_task;
    constexpr uint32_t MAX_FLYING_READ_COUNT = 100;
    const txservice::NewestTermByNodeGroup newest_terms =
        txservice::FindNewestTerms(flush_task);
    for (auto &[base_kv_table_name, flush_task_entry] : flush_task)
    {
        if (flush_task_entry.empty())
        {
            continue;
        }
        auto &table_name =
            flush_task_entry.front()->data_sync_task_->table_name_;
        bool is_range_partitioned = !table_name.IsHashPartitioned();
        // CopyBaseToArchive precedes PutAll, so it must fence old terms here;
        // waiting for PutAll's grouping filter would already be too late.
        auto *catalog_factory = GetCatalogFactory(table_name.Engine());
        assert(catalog_factory != nullptr);

        for (auto &entry : flush_task_entry)
        {
            if (!txservice::IsNewestTerm(*entry, newest_terms))
            {
                continue;
            }
            auto &base_vec = *entry->mv_base_vec_;
            if (base_vec.empty())
            {
                continue;
            }

            // Prepare the call back datas for a batch
            std::unique_ptr<std::vector<txservice::FlushRecord>> archive_vec =
                std::make_unique<std::vector<txservice::FlushRecord>>();
            archive_vec->reserve(base_vec.size());
            size_t batch_size = 0;
            bthread::Mutex mtx;
            bthread::ConditionVariable cv;
            size_t flying_cnt = 0;
            int error_code = 0;
            std::atomic<bool> waiting{
                false};  // shared: last callback must notify Wait
            // Use deque: ReadBaseForArchiveCallbackData contains std::atomic
            // which is non-copyable/non-movable; vector requires element
            // move/copy on realloc, deque does not.
            std::deque<ReadBaseForArchiveCallbackData> callback_datas;
            for (size_t i = 0; i < base_vec.size(); ++i)
            {
                callback_datas.emplace_back(
                    mtx, cv, flying_cnt, error_code, waiting, resume_fptr);
            }

            for (size_t base_idx = 0; base_idx < base_vec.size(); ++base_idx)
            {
                txservice::TxKey &tx_key = base_vec[base_idx].first;
                assert(tx_key.Data() != nullptr && tx_key.Size() > 0);

                int32_t partition_id = base_vec[base_idx].second;
                int32_t kv_part_id =
                    KvPartitionIdOf(partition_id, is_range_partitioned);
                uint32_t shard_id =
                    GetShardIdByPartitionId(kv_part_id, is_range_partitioned);

                auto *callback_data = &callback_datas[base_idx];
                callback_data->ResetResult();
                size_t flying_cnt = callback_data->AddFlyingReadCount();

                Read(base_kv_table_name,
                     kv_part_id,
                     shard_id,
                     std::string_view(tx_key.Data(), tx_key.Size()),
                     callback_data,
                     &SyncBatchReadForArchiveCallback);

                if (flying_cnt >= MAX_FLYING_READ_COUNT)
                {
                    if (yield_fptr && resume_fptr)
                    {
                        callback_data->Wait(yield_fptr, resume_fptr);
                    }
                    else
                    {
                        callback_data->Wait();
                    }
                }
                if (callback_data->GetErrorCode() != 0)
                {
                    LOG(ERROR)
                        << "CopyBaseToArchive failed for read base table.";
                    break;
                }
            }
            // Wait the result all return before returning to avoid referencing
            // invalid memory in callback.
            if (yield_fptr && resume_fptr)
            {
                callback_datas[0].Wait(yield_fptr, resume_fptr);
            }
            else
            {
                std::unique_lock<bthread::Mutex> lk(mtx);
                while (flying_cnt > 0)
                {
                    cv.wait(lk);
                }
            }

            if (error_code != 0)
            {
                LOG(ERROR) << "CopyBaseToArchive failed for read base table.";
                return false;
            }

            // Process the results
            for (size_t i = 0; i < base_vec.size(); i++)
            {
                auto &callback_data = callback_datas[i];
                txservice::TxKey tx_key =
                    catalog_factory->CreateTxKey(callback_data.key_str_.data(),
                                                 callback_data.key_str_.size());
                batch_size += callback_data.key_str_.size();
                batch_size += callback_data.value_str_.size();
                std::string_view val = callback_data.value_str_;
                size_t offset = 0;
                bool is_deleted = false;
                std::unique_ptr<txservice::TxRecord> record =
                    catalog_factory->CreateTxRecord();
                if (table_name.Engine() == txservice::TableEngine::EloqKv)
                {
                    // mvcc is not used for EloqKV
                    LOG(WARNING) << "EloqKv engine not support mvcc feature";
                    txservice::TxObject *tx_object =
                        static_cast<txservice::TxObject *>(record.get());
                    record = tx_object->DeserializeObject(val.data(), offset);
                }
                else
                {
                    DeserializeTxRecordStr(val, is_deleted, offset);
                    if (!is_deleted)
                    {
                        record->Deserialize(val.data(), offset);
                    }
                }

                auto &ref = archive_vec->emplace_back();
                ref.SetKey(std::move(tx_key));
                ref.commit_ts_ = callback_data.ts_;
                ref.partition_id_ = callback_data.partition_id_;

                if (!is_deleted)
                {
                    if (table_name.Engine() == txservice::TableEngine::EloqKv)
                    {
                        // should not be here
                        LOG(WARNING)
                            << "EloqKv engine not support mvcc feature";
                        ref.SetNonVersionedPayload(record.get());
                    }
                    else
                    {
                        assert(table_name ==
                                   txservice::Sequences::table_name_ ||
                               table_name.Engine() !=
                                   txservice::TableEngine::None);
                        ref.SetVersionedPayload(std::move(record));
                    }

                    ref.payload_status_ = txservice::RecordStatus::Normal;
                }
                else
                {
                    ref.payload_status_ = txservice::RecordStatus::Deleted;
                }
            }
            // Now all of the data that needs to be copied to the archive
            // table for this kv table name is in the archive_vec We need to
            // wrap it into a FlushTaskEntry and add it to the
            // archive_flush_task
            auto insert_it = archive_flush_task.try_emplace(
                base_kv_table_name,
                std::vector<std::unique_ptr<txservice::FlushTaskEntry>>());
            insert_it.first->second.emplace_back(
                std::make_unique<txservice::FlushTaskEntry>(
                    nullptr,
                    std::move(archive_vec),
                    nullptr,
                    nullptr,
                    entry->data_sync_task_,
                    entry->table_schema_,
                    batch_size));
        }
    }

    if (!archive_flush_task.empty())
    {
        // Put the archive records to the archive table.
        // This is a sync call
        bool ret = PutArchivesAll(archive_flush_task, yield_fptr, resume_fptr);
        if (!ret)
        {
            return false;
        }
    }

    return true;
}

/**
 * @brief Fetches archive records for a specific key from a given timestamp.
 *
 * Retrieves archived versions of a record from the MVCC archive storage.
 * Scans the archive table for records matching the specified key and timestamp
 * range. Currently asserts false as this functionality is not fully
 * implemented.
 *
 * @param table_name The table name to fetch archives for.
 * @param kv_info KV catalog information for the table.
 * @param key The key to fetch archive records for.
 * @param archives Output vector to store the fetched archive records.
 * @param from_ts Starting timestamp for the archive fetch.
 * @return True if the archives are successfully fetched, false otherwise.
 */
bool DataStoreServiceClient::FetchArchives(
    const txservice::TableName &table_name,
    const txservice::KVCatalogInfo *kv_info,
    const txservice::TxKey &key,
    std::vector<txservice::VersionTxRecord> &archives,
    uint64_t from_ts)
{
    LOG(WARNING) << "FetchArchives should not be used because all "
                    "archive versions are fetched from ccmap. (noop)";

    LOG(INFO) << "FetchArchives: table_name: " << table_name.StringView();
    const std::string &kv_table_name = kv_info->GetKvTableName(table_name);
    uint64_t be_from_ts = EloqShare::host_to_big_endian(from_ts);
    std::string lower_bound_key = EncodeArchiveKey(
        kv_table_name, std::string_view(key.Data(), key.Size()), be_from_ts);
    std::string upper_bound_key = EncodeArchiveKey(
        kv_table_name, std::string_view(key.Data(), key.Size()), UINT64_MAX);
    int32_t partition_id = HashArchiveKey(kv_table_name, key);
    int32_t kv_partition_id = KvPartitionIdOf(partition_id, false);
    uint32_t data_shard_id = GetShardIdByPartitionId(kv_partition_id, false);

    size_t batch_size = 100;
    FetchArchivesCallbackData callback_data(kv_mvcc_archive_name,
                                            kv_partition_id,
                                            lower_bound_key,
                                            upper_bound_key,
                                            batch_size,
                                            UINT64_MAX,
                                            true);

    ScanNext(kv_mvcc_archive_name,
             kv_partition_id,
             data_shard_id,
             lower_bound_key,
             upper_bound_key,
             callback_data.session_id_,
             true,
             true,                         // include start key
             false,                        // include end key
             callback_data.scan_forward_,  // scan forward: true
             batch_size,
             nullptr,  // search_condition
             &callback_data,
             &FetchArchivesCallback);
    callback_data.Wait();

    if (callback_data.HasError())
    {
        LOG(ERROR) << "FetchVisibleArchive failed, error:"
                   << callback_data.Result().error_msg()
                   << " table_name: " << table_name.StringView()
                   << " key: " << std::string_view(key.Data(), key.Size());
        return false;
    }

    auto *catalog_factory = GetCatalogFactory(table_name.Engine());
    assert(catalog_factory != nullptr);

    for (size_t i = 0; i < callback_data.archive_values_.size(); ++i)
    {
        const std::string &archive_value_str = callback_data.archive_values_[i];

        bool is_deleted = false;
        std::string value_str;
        size_t value_offset = 0;
        DecodeArchiveValue(archive_value_str, is_deleted, value_offset);

        auto &ref = archives.emplace_back();
        ref.commit_ts_ = callback_data.archive_commit_ts_[i];
        ref.record_status_ = is_deleted ? txservice::RecordStatus::Deleted
                                        : txservice::RecordStatus::Normal;

        if (!is_deleted)
        {
            if (table_name.Engine() == txservice::TableEngine::EloqKv)
            {
                // should not be here
                LOG(WARNING) << "EloqKv engine not support mvcc feature";
            }
            else
            {
                std::unique_ptr<txservice::TxRecord> tmp_rec =
                    catalog_factory->CreateTxRecord();
                tmp_rec->Deserialize(archive_value_str.data(), value_offset);
                ref.record_ = std::move(tmp_rec);
            }
        }
    }

    return true;
}

/**
 * @brief Fetches the visible archive record for a key at a specific timestamp.
 *
 * Retrieves the most recent archive record for a given key that is visible
 * at the specified upper bound timestamp. Scans the archive table in reverse
 * order to find the latest visible version. Currently asserts false as this
 * functionality is not fully implemented.
 *
 * @param table_name The table name to fetch archive for.
 * @param kv_info KV catalog information for the table.
 * @param key The key to fetch archive record for.
 * @param upper_bound_ts The upper bound timestamp for visibility.
 * @param rec Output parameter for the fetched record.
 * @param rec_status Output parameter for the record status.
 * @param commit_ts Output parameter for the commit timestamp.
 * @return True if the visible archive record is successfully fetched, false
 * otherwise.
 */
bool DataStoreServiceClient::FetchVisibleArchive(
    const txservice::TableName &table_name,
    const txservice::KVCatalogInfo *kv_info,
    const txservice::TxKey &key,
    const uint64_t upper_bound_ts,
    txservice::TxRecord &rec,
    txservice::RecordStatus &rec_status,
    uint64_t &commit_ts)
{
    // TODO(lzx): Remove this function if not needed.
    LOG(WARNING) << "FetchVisibleArchive should not be used because all "
                    "archive versions are fetched from ccmap. (noop)";

    const std::string &kv_table_name = kv_info->GetKvTableName(table_name);
    uint64_t be_upper_bound_ts = EloqShare::host_to_big_endian(upper_bound_ts);
    std::string lower_bound_key =
        EncodeArchiveKey(kv_table_name,
                         std::string_view(key.Data(), key.Size()),
                         be_upper_bound_ts);
    std::string upper_bound_key = EncodeArchiveKey(
        kv_table_name, std::string_view(key.Data(), key.Size()), 0);
    int32_t partition_id = HashArchiveKey(kv_table_name, key);
    int32_t kv_partition_id = KvPartitionIdOf(partition_id, false);
    uint32_t data_shard_id = GetShardIdByPartitionId(kv_partition_id, false);
    size_t batch_size = 1;
    FetchArchivesCallbackData callback_data(kv_mvcc_archive_name,
                                            kv_partition_id,
                                            lower_bound_key,
                                            upper_bound_key,
                                            batch_size,
                                            1,  // limit 1
                                            false);
    ScanNext(kv_mvcc_archive_name,
             kv_partition_id,
             data_shard_id,
             lower_bound_key,
             upper_bound_key,
             callback_data.session_id_,
             true,
             true,                         // include start key
             false,                        // include end key
             callback_data.scan_forward_,  // scan forward: false
             batch_size,
             nullptr,  // search condition
             &callback_data,
             &FetchArchivesCallback);
    callback_data.Wait();

    if (callback_data.HasError())
    {
        LOG(ERROR) << "FetchVisibleArchive failed, error:"
                   << callback_data.Result().error_msg()
                   << " table_name: " << table_name.StringView()
                   << " key: " << std::string_view(key.Data(), key.Size());
        return false;
    }

    if (callback_data.archive_values_.empty())
    {
        rec_status = txservice::RecordStatus::Deleted;
        return true;
    }

    assert(callback_data.archive_values_.size() == 1);
    const std::string &archive_value_str = callback_data.archive_values_[0];

    bool is_deleted = false;
    size_t value_offset = 0;
    DecodeArchiveValue(archive_value_str, is_deleted, value_offset);
    commit_ts = callback_data.archive_commit_ts_[0];

    rec_status = is_deleted ? txservice::RecordStatus::Deleted
                            : txservice::RecordStatus::Normal;
    if (!is_deleted)
    {
        if (table_name.Engine() == txservice::TableEngine::EloqKv)
        {
            // should not be here
            LOG(WARNING) << "EloqKv engine not support mvcc feature";
        }
        else
        {
            rec.Deserialize(archive_value_str.data(), value_offset);
        }
    }

    return true;
}

/**
 * @brief Fetches archive records for a fetch record CC operation.
 *
 * Retrieves archive records for a specific key and snapshot read timestamp.
 * Encodes the appropriate key range for scanning the archive table and
 * initiates a scan operation to fetch all relevant archive versions.
 * Sets up the fetch CC object with the necessary scan parameters.
 *
 * @param fetch_cc Fetch record CC object containing key, timestamp, and result
 * storage.
 * @return DataStoreOpStatus indicating the operation status.
 */
txservice::store::DataStoreHandler::DataStoreOpStatus
DataStoreServiceClient::FetchArchives(txservice::FetchRecordCc *fetch_cc)
{
    // 1- fetch the visible version archive.
    // 2- fetch all archives that from the visible version to the latest
    // version.

    const std::string &kv_table_name = fetch_cc->kv_table_name_;
    const txservice::TxKey &key = fetch_cc->tx_key_;

    uint64_t be_read_ts =
        EloqShare::host_to_big_endian(fetch_cc->snapshot_read_ts_);
    fetch_cc->kv_start_key_ = EncodeArchiveKey(
        kv_table_name, std::string_view(key.Data(), key.Size()), be_read_ts);
    fetch_cc->kv_end_key_ = EncodeArchiveKey(
        kv_table_name, std::string_view(key.Data(), key.Size()), 0);
    int32_t partition_id = HashArchiveKey(kv_table_name, key);
    // Also use the partion_id in fetch_cc to store kv partition
    fetch_cc->partition_id_ = KvPartitionIdOf(partition_id, false);
    uint32_t data_shard_id =
        GetShardIdByPartitionId(fetch_cc->partition_id_, false);
    fetch_cc->kv_session_id_.clear();

    ScanNext(kv_mvcc_archive_name,
             fetch_cc->partition_id_,
             data_shard_id,
             fetch_cc->kv_start_key_,
             fetch_cc->kv_end_key_,
             fetch_cc->kv_session_id_,
             true,
             true,   // include start key
             false,  // include end key
             false,  // scan forward: false
             1,
             nullptr,  // search condition
             fetch_cc,
             &FetchRecordArchivesCallback);
    return txservice::store::DataStoreHandler::DataStoreOpStatus::Success;
}

txservice::store::DataStoreHandler::DataStoreOpStatus
DataStoreServiceClient::FetchVisibleArchive(
    txservice::FetchSnapshotCc *fetch_cc)
{
    // Only Fetch the visible version archive.

    const std::string &kv_table_name = fetch_cc->kv_table_name_;
    const txservice::TxKey &key = fetch_cc->tx_key_;

    uint64_t be_read_ts =
        EloqShare::host_to_big_endian(fetch_cc->snapshot_read_ts_);
    fetch_cc->kv_start_key_ = EncodeArchiveKey(
        kv_table_name, std::string_view(key.Data(), key.Size()), be_read_ts);
    fetch_cc->kv_end_key_ = EncodeArchiveKey(
        kv_table_name, std::string_view(key.Data(), key.Size()), 0);
    int32_t partition_id = HashArchiveKey(kv_table_name, key);
    int32_t kv_partition_id = KvPartitionIdOf(partition_id, false);
    uint32_t data_shard_id = GetShardIdByPartitionId(kv_partition_id, false);

    ScanNext(kv_mvcc_archive_name,
             kv_partition_id,
             data_shard_id,
             fetch_cc->kv_start_key_,
             fetch_cc->kv_end_key_,
             "",
             true,
             true,   // include start key
             false,  // include end key
             false,  // scan forward: false
             1,
             nullptr,  // search condition
             fetch_cc,
             &FetchSnapshotArchiveCallback);
    return txservice::store::DataStoreHandler::DataStoreOpStatus::Success;
}

/**
 * @brief Creates a snapshot for backup operations.
 *
 * Initiates a snapshot creation process across all shards in the cluster.
 * Collects shard IDs from the cluster manager and coordinates snapshot creation
 * for both local and remote shards. Waits for completion and returns the
 * backup files generated during the process.
 *
 * @param backup_name The name for the backup snapshot.
 * @param backup_files Output vector to store the generated backup file paths.
 * @param backup_ts The timestamp for the backup.
 * @return true if the snapshot is created successfully, false if any operation
 * fails.
 */
bool DataStoreServiceClient::CreateSnapshotForBackup(
    const std::string &backup_name,
    std::vector<std::string> &backup_files,
    uint64_t backup_ts)
{
    CreateSnapshotForBackupClosure *closure =
        create_snapshot_for_backup_closure_pool_.NextObject();

    std::vector<uint32_t> shard_ids = GetAllDataShards();
    CreateSnapshotForBackupCallbackData *callback_data =
        create_snapshot_for_backup_callback_data_pool_.NextObject();
    PoolableGuard guard(callback_data);

    closure->Reset(*this,
                   std::move(shard_ids),
                   backup_name,
                   backup_ts,
                   &backup_files,
                   callback_data,
                   &CreateSnapshotForBackupCallback);
    CreateSnapshotForBackupInternal(closure);
    callback_data->Wait();

    return !callback_data->HasError();
}

/**
 * @brief Internal method for creating snapshots for backup operations.
 *
 * Processes snapshot creation for individual shards, handling both local and
 * remote shards differently. For local shards, prepares local requests; for
 * remote shards, prepares RPC requests. Manages the closure lifecycle and
 * coordinates completion when all shards are processed.
 *
 * @param closure The closure object managing the snapshot creation process.
 */
void DataStoreServiceClient::CreateSnapshotForBackupInternal(
    CreateSnapshotForBackupClosure *closure)
{
    if (closure->UnfinishedShards().empty())
    {
        // All shards have been processed, complete the operation
        closure->Run();
        return;
    }

    uint32_t shard_id = closure->UnfinishedShards().back();
    closure->UnfinishedShards().pop_back();

    if (IsLocalShard(shard_id))
    {
        // Handle local shard
        closure->PrepareRequest(true);
        data_store_service_->CreateSnapshotForBackup(
            shard_id,
            closure->GetBackupName(),
            closure->GetBackupTs(),
            closure->LocalBackupFilesPtr(),
            &closure->LocalResultRef(),
            closure);
    }
    else
    {
        // Handle remote shard
        closure->PrepareRequest(false);
        uint32_t node_index = GetOwnerNodeIndexOfShard(shard_id);
        closure->SetRemoteNodeIndex(node_index);
        auto *channel = dss_nodes_[node_index].Channel();

        EloqDS::remote::DataStoreRpcService_Stub stub(channel);
        brpc::Controller &cntl = *closure->Controller();
        cntl.set_timeout_ms(30000);  // Longer timeout for backup operations
        auto *req = closure->RemoteRequest();
        auto *resp = closure->RemoteResponse();
        stub.CreateSnapshotForBackup(&cntl, req, resp, closure);
    }
}

/**
 * @brief Determines if range copying is needed.
 *
 * Currently always returns true, indicating that range copying is always
 * required. This method is used to determine whether range data needs to be
 * copied during certain operations.
 *
 * @return Always returns true.
 */
bool DataStoreServiceClient::NeedCopyRange() const
{
    return true;
}

/**
 * @brief Restores transaction cache for a node group.
 *
 * Currently not implemented. This method is a placeholder for restoring
 * transaction cache state for a specific node group and term.
 * Will log an error and assert false if called.
 *
 * @param cc_ng_id The node group ID to restore cache for.
 * @param cc_ng_term The term for the node group.
 */
void DataStoreServiceClient::RestoreTxCache(txservice::NodeGroupId cc_ng_id,
                                            int64_t cc_ng_term)
{
    LOG(ERROR) << "RestoreTxCache not implemented - operation skipped";
    // TODO: Implement if needed
}

/**
 * @brief Handles leader start event.
 *
 * Currently always returns true. This method is called when the node becomes
 * a leader and can be used to perform leader-specific initialization.
 *
 * @param next_leader_node Pointer to store the next leader node ID (unused).
 * @return Always returns true.
 */
bool DataStoreServiceClient::OnLeaderStart(uint32_t ng_id,
                                           int64_t term,
                                           uint32_t *next_leader_node)
{
    if (!bind_data_shard_with_ng_)
    {
        return true;
    }

    if (data_store_service_ != nullptr)
    {
        std::lock_guard<bthread::Mutex> lk(open_data_store_mux_);
        // If the node is standby, close the data store opened before.
        data_store_service_->CloseDataStore(ng_id);

        std::unordered_set<uint16_t> bucket_ids;
        for (auto &[bucket_id, bucket_info] : bucket_infos_)
        {
            if (bucket_info->BucketOwner() == ng_id)
            {
                bucket_ids.insert(bucket_id);
            }
        }
        LOG_IF(FATAL, bucket_ids.empty())
            << "bucket_ids is empty, ng_id: " << ng_id;
        // Binded data store shard with ng.
#ifdef DATA_STORE_TYPE_ELOQDSS_ELOQSTORE
        // Another candidate can write its copy of the data later on.
        data_store_service_->SetEnableLocalStandbyForEloqStore(
            !txservice::Sharder::Instance().OtherCandidates(ng_id).empty());
#endif
        data_store_service_->OpenDataStore(ng_id, std::move(bucket_ids), term);
    }

    Connect();

    return true;
}

bool DataStoreServiceClient::OnLeaderStop(uint32_t ng_id, int64_t term)
{
    if (!bind_data_shard_with_ng_)
    {
        return true;
    }

    if (data_store_service_ != nullptr)
    {
        // Close the data store shard.
        LOG(INFO) << "DataStoreServiceClient::OnLeaderStop closing data store, "
                  << "ng_id=" << ng_id << ", term=" << term << ", role=leader";
        data_store_service_->CloseDataStore(ng_id);
    }
    return true;
}

/**
 * @brief Handles start following event.
 *
 * Currently empty implementation. This method is called when the node starts
 * following another leader and can be used to perform follower-specific
 * initialization.
 */
void DataStoreServiceClient::OnStartFollowing(uint32_t ng_id,
                                              uint32_t leader_node_id,
                                              int64_t term,
                                              int64_t standby_term,
                                              bool resubscribe)
{
    if (!bind_data_shard_with_ng_)
    {
        return;
    }

    if (data_store_service_ != nullptr)
    {
#ifdef DATA_STORE_TYPE_ELOQDSS_ELOQSTORE
        data_store_service_->SetEnableLocalStandbyForEloqStore(true);
#endif
        std::lock_guard<bthread::Mutex> lk(open_data_store_mux_);
        data_store_service_->CloseDataStore(ng_id);
        if (PushesToBackups())
        {
            // A node that has neither led nor had a copy yet must not lead
            // before its first copy is complete.
            std::optional<bool> has_full_copy;
            if (ReadHasFullCopy(ng_id, has_full_copy) &&
                !has_full_copy.has_value())
            {
                WriteHasFullCopy(ng_id, false);
            }
        }
    }

    // Treat leader_node_id as dss_leader_node_id
    uint32_t dss_leader_node_id = leader_node_id;
    uint32_t dss_shard_id = ng_id;

    // Update leader node in cluster_manager if necessary
    auto ng_configs = txservice::Sharder::Instance().GetNodeGroupConfigs();
    auto ng_config_it = ng_configs.find(dss_shard_id);
    assert(ng_config_it != ng_configs.end());
    auto ng_member_configs = ng_config_it->second;
    const txservice::NodeConfig *dss_leader_node_config = nullptr;
    for (const auto &node_config : ng_member_configs)
    {
        if (node_config.node_id_ == dss_leader_node_id)
        {
            dss_leader_node_config = &node_config;
            break;
        }
    }
    assert(dss_leader_node_config != nullptr);
    DSSNode dss_leader_node(dss_leader_node_config->host_name_,
                            TxPort2DssPort(dss_leader_node_config->port_));
    auto &cluster_manager = data_store_service_->GetClusterManager();
    cluster_manager.UpdatePrimaryNode(dss_shard_id, dss_leader_node);
    DLOG(INFO) << "UpdatePrimaryNode, dss_shard_id: " << dss_shard_id
               << ", DSSNode: " << dss_leader_node.host_name_ << ":"
               << dss_leader_node.port_;
    // The shard's version is the leader term it is hosted under: the one
    // number every node derives for this leadership, so that versions from
    // different nodes compare. Never lowered.
    cluster_manager.UpdateDSShardVersion(
        dss_shard_id,
        std::max<uint64_t>(cluster_manager.FetchDSShardVersion(dss_shard_id),
                           static_cast<uint64_t>(term)));
    // Update the client config
    SetupConfig(cluster_manager);

    Connect();
}

void DataStoreServiceClient::OnLeaderChanged(uint32_t ng_id,
                                             uint32_t leader_node_id,
                                             int64_t term)
{
    if (!bind_data_shard_with_ng_)
    {
        return;
    }
    const uint32_t shard_id = ng_id;
    if (shard_id >= dss_shards_.size())
    {
        LOG(ERROR) << "OnLeaderChanged: shard_id " << shard_id
                   << " exceeds array bounds";
        return;
    }

    auto ng_configs = txservice::Sharder::Instance().GetNodeGroupConfigs();
    auto ng_config_it = ng_configs.find(shard_id);
    if (ng_config_it == ng_configs.end())
    {
        LOG(WARNING) << "OnLeaderChanged: no config for node group " << ng_id;
        return;
    }
    const txservice::NodeConfig *leader_config = nullptr;
    for (const auto &node_config : ng_config_it->second)
    {
        if (node_config.node_id_ == leader_node_id)
        {
            leader_config = &node_config;
            break;
        }
    }
    if (leader_config == nullptr)
    {
        LOG(WARNING) << "OnLeaderChanged: node " << leader_node_id
                     << " is not a member of node group " << ng_id;
        return;
    }
    const std::string &host_name = leader_config->host_name_;
    const uint16_t port = TxPort2DssPort(leader_config->port_);

    // The shard's version is the leader term it is hosted under: every node
    // derives the same number for the same leadership, so a redirect's
    // version compares with this node's. Calls arrive in any order; one whose
    // term is below the shard's version is out-dated and moves nothing.
    if (term < 0)
    {
        LOG(WARNING) << "OnLeaderChanged: no term for node " << leader_node_id
                     << " leading node group " << ng_id << "; shard kept";
        return;
    }
    const uint64_t version = static_cast<uint64_t>(term);
    const uint64_t current_version =
        dss_nodes_[dss_shards_[shard_id].load(std::memory_order_acquire)]
            .ShardVersion();
    if (version < current_version)
    {
        LOG(INFO) << "Data shard " << shard_id << " stays: node "
                  << leader_node_id << " leads node group " << ng_id
                  << " at term " << term << ", below the shard's version "
                  << current_version;
        return;
    }
    if (data_store_service_ != nullptr)
    {
        // Keep this node's data store service's view, which answers
        // misrouted requests, in line.
        data_store_service_->GetClusterManager().UpdatePrimaryNodeIfNotOlder(
            shard_id, DSSNode(host_name, port), version);
    }
    for (int attempt = 0; attempt < 100; ++attempt)
    {
        // Checks the version again against the slot it replaces.
        if (UpgradeShardVersion(shard_id, version, host_name, port, true))
        {
            LOG(INFO) << "Data shard " << shard_id
                      << " now at its node group's "
                      << "leader, node " << leader_node_id << " (" << host_name
                      << ":" << port << "), shard version " << version;
            return;
        }
        // Another thread is moving the shard; try again.
        bthread_usleep(1000);
    }
    LOG(ERROR) << "Could not move data shard " << shard_id << " to node "
               << leader_node_id << " (" << host_name << ":" << port << ")";
}

/**
 * @brief Handles shutdown event.
 *
 * Currently empty implementation. This method is called when the node is
 * shutting down and can be used to perform cleanup operations.
 */
void DataStoreServiceClient::OnShutdown()
{
}

std::string DataStoreServiceClient::SnapshotSyncDestPath() const
{
#ifdef DATA_STORE_TYPE_ELOQDSS_ELOQSTORE
    // Absolute, since the primary uses the paths from another directory.
    std::vector<std::string> paths;
    std::vector<uint64_t> weights;
    if (!::eloqstore::ParseStorePathListWithWeights(
            FLAGS_eloq_store_data_path_list, paths, weights))
    {
        return "";
    }
    for (std::string &path : paths)
    {
        path = std::filesystem::absolute(path).string();
    }
    return ::eloqstore::BuildStorePathListWithWeights(paths, weights);
#else
    return std::string("");
#endif
}

bool DataStoreServiceClient::OnSnapshotReceived(
    const txservice::remote::OnSnapshotSyncedRequest *req)
{
    (void) req;
    return true;
}

bool DataStoreServiceClient::OnUpdateStandbyCkptTs(uint32_t ng_id,
                                                   int64_t ng_term,
                                                   uint64_t snapshot_ts,
                                                   bool skip_reload_data)
{
#ifdef DATA_STORE_TYPE_ELOQDSS_ELOQSTORE
    if (!bind_data_shard_with_ng_)
    {
        DLOG(INFO) << "bind_data_shard_with_ng_ is false, return";
        return true;
    }
    assert(data_store_service_ != nullptr);
    if (PushesToBackups())
    {
        // The primary announces a checkpoint only after this node has it.
        return data_store_service_->ReopenInstalled(ng_id, ng_term);
    }
    if (!skip_reload_data)
    {
        const bool reload_ok =
            data_store_service_->ReloadData(ng_id, ng_term, snapshot_ts);
        if (!reload_ok)
        {
            LOG(WARNING)
                << "DataStoreServiceClient::OnUpdateStandbyCkptTs skip ckpt "
                   "update because reload failed, ng_id="
                << ng_id << ", term=" << ng_term
                << ", snapshot_ts=" << snapshot_ts;
            return false;
        }
    }
#endif
    return true;
}

bool DataStoreServiceClient::RequestSyncSnapshot(uint32_t ng_id,
                                                 int64_t ng_term,
                                                 uint64_t snapshot_ts)
{
#ifdef DATA_STORE_TYPE_ELOQDSS_ELOQSTORE
    if (!bind_data_shard_with_ng_)
    {
        return true;
    }
    assert(data_store_service_ != nullptr);
    std::unordered_set<uint16_t> bucket_ids;
    for (auto &[bucket_id, bucket_info] : bucket_infos_)
    {
        if (bucket_info->BucketOwner() == ng_id)
        {
            bucket_ids.insert(bucket_id);
        }
    }
    DLOG(INFO) << "DataStoreServiceClient::RequestSyncSnapshot prepare open "
                  "data store, ng_id="
               << ng_id << ", term=" << ng_term
               << ", bucket_count=" << bucket_ids.size()
               << ", snapshot_ts=" << snapshot_ts;
    {
        std::lock_guard<bthread::Mutex> lk(open_data_store_mux_);
        // A closed store may have been open at a newer term since this
        // request was sent. Leave it alone then: ReloadData() refuses.
        if (data_store_service_->FetchDSShardStatus(ng_id) ==
                DSShardStatus::Closed &&
            ng_term >= data_store_service_->LatestTerm(ng_id))
        {
            data_store_service_->OpenDataStore(
                ng_id, std::move(bucket_ids), ng_term, /*for_standby=*/true);
        }
    }
    if (PushesToBackups())
    {
        // The store has just been opened on the files that the primary pushed.
        return data_store_service_->ReopenInstalled(ng_id, ng_term);
    }
    return data_store_service_->ReloadData(ng_id, ng_term, snapshot_ts);
#else
    (void) ng_id;
    (void) ng_term;
    (void) snapshot_ts;
    return false;
#endif
}

void DataStoreServiceClient::DeleteStandbySnapshotsBefore(uint32_t ng_id,
                                                          uint64_t snapshot_ts)
{
    if (!bind_data_shard_with_ng_)
    {
        return;
    }
    assert(data_store_service_ != nullptr);
#ifdef DATA_STORE_TYPE_ELOQDSS_ELOQSTORE
    data_store_service_->DeleteStandbySnapshotsBefore(ng_id, snapshot_ts);
#else
    (void) ng_id;
    (void) snapshot_ts;
#endif
}

uint64_t DataStoreServiceClient::CurrentStandbySnapshotTs(uint32_t ng_id)
{
    if (!bind_data_shard_with_ng_)
    {
        return 0;
    }
    assert(data_store_service_ != nullptr);
#ifdef DATA_STORE_TYPE_ELOQDSS_ELOQSTORE
    const uint64_t ts = data_store_service_->CurrentStandbySnapshotTs(ng_id);
    DLOG(INFO) << "CurrentStandbySnapshotTs from data_store_service, ng_id="
               << ng_id << ", snapshot_ts=" << ts;
    return ts;
#else
    (void) ng_id;
    return 0;
#endif
}

bool DataStoreServiceClient::PushToBackup(
    uint32_t ng_id,
    const txservice::store::BackupNode &backup,
    const std::string &copy_name,
    const std::function<bool()> &keep_going,
    std::string &pushed)
{
    std::string own_host;
    uint16_t own_port = 0;
    txservice::Sharder::Instance().GetNodeAddress(
        txservice::Sharder::Instance().NodeId(), own_host, own_port);
    std::string addr = "local";
    if (backup.host_ != own_host)
    {
        addr = backup.user_.empty() ? backup.host_
                                    : backup.user_ + "@" + backup.host_;
    }
    return data_store_service_->PushToBackup(ng_id,
                                             backup.node_id_,
                                             addr,
                                             backup.store_paths_,
                                             copy_name,
                                             keep_going,
                                             pushed);
}

void DataStoreServiceClient::OnBackupInstalled(uint32_t ng_id,
                                               uint32_t backup_node_id)
{
    data_store_service_->OnBackupInstalled(ng_id, backup_node_id);
}

void DataStoreServiceClient::SetFinishOnBackups(
    std::function<void(uint32_t, std::function<void(bool)>)> finish_on_backups)
{
    if (data_store_service_ == nullptr)
    {
        return;
    }
    if (!finish_on_backups)
    {
        data_store_service_->SetFinishOnBackups(nullptr);
        return;
    }
    data_store_service_->SetFinishOnBackups(
        [this, finish_on_backups = std::move(finish_on_backups)](
            uint32_t ng_id, std::function<void(bool)> finish)
        {
            if (PushesToBackups() &&
                !creating_prebuilt_tables_.load(std::memory_order_acquire))
            {
                finish_on_backups(ng_id, std::move(finish));
            }
            else
            {
                finish(true);
            }
        });
}

void DataStoreServiceClient::BeginCheckpoint(uint64_t id,
                                             uint64_t unsaved_keys,
                                             uint64_t saved_keys,
                                             std::chrono::microseconds time)
{
    // Data stores on other nodes are not told: they write as fast as they can.
    if (data_store_service_ != nullptr)
    {
        data_store_service_->GetDataStoreFactory()->BeginCheckpoint(
            id, unsaved_keys, saved_keys, time);
    }
}

void DataStoreServiceClient::SetCheckpointTime(uint64_t id,
                                               std::chrono::microseconds time)
{
    if (data_store_service_ != nullptr)
    {
        data_store_service_->GetDataStoreFactory()->SetCheckpointTime(id, time);
    }
}

void DataStoreServiceClient::EndCheckpoint(uint64_t id)
{
    if (data_store_service_ != nullptr)
    {
        data_store_service_->GetDataStoreFactory()->EndCheckpoint(id);
    }
}

void DataStoreServiceClient::HurryCheckpoint()
{
    if (data_store_service_ != nullptr)
    {
        data_store_service_->GetDataStoreFactory()->HurryCheckpoint();
    }
}

bool DataStoreServiceClient::SyncLocalFiles()
{
    return data_store_service_->SyncLocalFiles();
}

bool DataStoreServiceClient::PrepareCopy(const std::string &copy_name)
{
    return data_store_service_->PrepareCopy(copy_name);
}

bool DataStoreServiceClient::InstallPushed(uint32_t ng_id,
                                           const std::string &pushed)
{
    // Not while the store is being opened or closed.
    std::lock_guard<bthread::Mutex> lk(open_data_store_mux_);
    return data_store_service_->InstallPushed(ng_id, pushed);
}

bool DataStoreServiceClient::ReadHasFullCopy(uint32_t ng_id,
                                             std::optional<bool> &has_full_copy)
{
    return data_store_service_->ReadHasFullCopy(ng_id, has_full_copy);
}

bool DataStoreServiceClient::WriteHasFullCopy(uint32_t ng_id,
                                              bool has_full_copy)
{
    return data_store_service_->WriteHasFullCopy(ng_id, has_full_copy);
}

bool DataStoreServiceClient::HasStoredData(uint32_t ng_id)
{
    return data_store_service_->HasLocalData(ng_id);
}

/**
 * @brief Check if the owner of shard is the local DataStoreService node.
 * @param shard_id
 * @return true if the owner of shard is the local DataStoreService node.
 */
bool DataStoreServiceClient::IsLocalShard(uint32_t shard_id)
{
    if (data_store_service_ != nullptr)
    {
        return data_store_service_->IsOwnerOfShard(shard_id);
    }

    return false;
}

uint32_t DataStoreServiceClient::GetShardIdByPartitionId(
    int32_t partition_id, bool is_range_partition) const
{
    uint16_t bucket_id;
    if (is_range_partition)
    {
        bucket_id = txservice::Sharder::MapRangeIdToBucketId(partition_id);
    }
    else
    {
        bucket_id =
            txservice::Sharder::MapHashPartitionIdToBucketId(partition_id);
    }

    auto it = bucket_infos_.find(bucket_id);
    assert(it != bucket_infos_.end());
    if (it != bucket_infos_.end())
    {
        uint32_t shard_id = it->second->BucketOwner();
        assert(dss_shard_ids_.find(shard_id) != dss_shard_ids_.end());
        return shard_id;
    }
    LOG(ERROR) << "Bucket not found for partition_id=" << partition_id
               << " (bucket_id=" << bucket_id << ")";
    return UINT32_MAX;
}

std::vector<uint32_t> DataStoreServiceClient::GetAllDataShards()
{
    // Ensure that the access of dss_shard_ids_ is thread-safe after
    // support shard scaling.
    std::shared_lock<std::shared_mutex> lock(dss_shard_ids_mutex_);
    std::vector<uint32_t> shard_ids;
    shard_ids.reserve(dss_shard_ids_.size());
    for (auto shard_id : dss_shard_ids_)
    {
        shard_ids.push_back(shard_id);
    }

    return shard_ids;
}

void DataStoreServiceClient::InitBucketsInfo(
    const std::set<uint32_t> &node_groups,
    uint64_t version,
    std::unordered_map<uint16_t, std::unique_ptr<txservice::BucketInfo>>
        &ng_bucket_infos)
{
    // Construct bucket info map on startup
    if (node_groups.empty())
    {
        LOG(ERROR) << "InitBucketsInfo called with empty node_groups";
        ng_bucket_infos.clear();
        return;
    }
    // Generate 64 random numbers for each node group as virtual nodes on
    // hashing ring. Each bucket id belongs to the first virtual node that is
    // larger than the bucket id.
    ng_bucket_infos.clear();
    std::map<uint16_t, uint32_t> rand_num_to_ng;
    // use ng id as seed to generate random numbers
    for (auto ng : node_groups)
    {
        // Thread-safe and deterministic random generator
        std::mt19937 rng(ng);
        std::uniform_int_distribution<uint16_t> dist(
            0, txservice::total_range_buckets - 1);
        size_t generated = 0;
        while (generated < 64)
        {
            uint16_t rand_num = dist(rng);
            if (rand_num_to_ng.find(rand_num) == rand_num_to_ng.end())
            {
                generated++;
                rand_num_to_ng.emplace(rand_num, ng);
            }
            if (rand_num_to_ng.size() >= txservice::total_range_buckets)
            {
                LOG(WARNING)
                    << "Cluster has too many node groups, need to reduce the "
                       "number of buckets held by each node group";
                break;
            }
        }
    }

    // Insert bucket ids into the map.
    auto it = rand_num_to_ng.begin();
    for (uint16_t bucket_id = 0; bucket_id < txservice::total_range_buckets;
         bucket_id++)
    {
        // The buckets larger than the last random number belongs to the
        // first virtual node on the ring.
        if (it != rand_num_to_ng.end() && bucket_id >= it->first)
        {
            it++;
        }
        uint32_t ng_id = it == rand_num_to_ng.end()
                             ? rand_num_to_ng.begin()->second
                             : it->second;
        auto insert_res = ng_bucket_infos.try_emplace(
            bucket_id, std::make_unique<txservice::BucketInfo>(ng_id, version));
        if (insert_res.second)
        {
            insert_res.first->second->Set(ng_id, version);
        }
    }
}

uint32_t DataStoreServiceClient::GetOwnerNodeIndexOfShard(
    uint32_t shard_id) const
{
    if (shard_id >= dss_shards_.size())
    {
        LOG(ERROR) << "shard_id " << shard_id << " exceeds array bounds";
        return UINT32_MAX;
    }
    assert(dss_shards_[shard_id].load(std::memory_order_acquire) != UINT32_MAX);
    return dss_shards_[shard_id].load(std::memory_order_acquire);
}

bool DataStoreServiceClient::UpdateOwnerNodeIndexOfShard(
    uint32_t shard_id, uint32_t old_node_index, uint32_t &new_node_index)
{
    if (shard_id >= dss_shards_.size())
    {
        LOG(ERROR) << "shard_id " << shard_id << " exceeds array bounds";
        return false;
    }
    new_node_index = dss_shards_[shard_id].load(std::memory_order_acquire);
    if (new_node_index != old_node_index)
    {
        return true;
    }

    uint64_t expect_val = 0;
    uint64_t current_ts =
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count();

    if (dss_nodes_[old_node_index].expired_ts_.compare_exchange_strong(
            expect_val, current_ts))
    {
        // The old node channle is not updated by other, update it.
        uint32_t free_index = FindFreeNodeIndex();
        if (free_index == dss_nodes_.size())
        {
            LOG(ERROR) << "Find free node index failed";
            dss_nodes_[old_node_index].expired_ts_.store(
                expect_val, std::memory_order_release);
            return false;
        }
        auto &node = dss_nodes_[free_index];
        node.Reset(dss_nodes_[old_node_index].HostName(),
                   dss_nodes_[old_node_index].Port(),
                   dss_nodes_[old_node_index].ShardVersion());
        if (dss_shards_[shard_id].compare_exchange_strong(old_node_index,
                                                          free_index))
        {
            new_node_index = free_index;
            return true;
        }
        else
        {
            DLOG(INFO) << "Other thread updated the data shard, shard_id:"
                       << shard_id;
            node.expired_ts_.store(1, std::memory_order_release);
            new_node_index = old_node_index;
            return true;
        }
    }
    else
    {
        // Other thread is updating the shard. Waiting.
        return false;
    }
}

bool DataStoreServiceClient::CanRetryShardNow(uint32_t shard_id)
{
    if (IsLocalShard(shard_id))
    {
        return true;
    }
    const uint32_t node_index = GetOwnerNodeIndexOfShard(shard_id);
    if (node_index >= dss_nodes_.size())
    {
        return false;
    }
    // brpc::Channel overrides CheckHealth() as protected; ChannelBase
    // declares it public.
    brpc::ChannelBase *channel = dss_nodes_[node_index].Channel();
    return channel->CheckHealth() == 0;
}

uint32_t DataStoreServiceClient::FindFreeNodeIndex()
{
    uint64_t current_ts =
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count();
    for (uint32_t i = 0; i < dss_nodes_.size(); i++)
    {
        uint64_t expired_ts =
            dss_nodes_[i].expired_ts_.load(std::memory_order_acquire);
        if (expired_ts > 0 && expired_ts < current_ts &&
            (current_ts - expired_ts) > NodeExpiredTime &&
            dss_nodes_[i].expired_ts_.compare_exchange_strong(expired_ts, 0))
        {
            return i;
        }
    }
    // not found
    return dss_nodes_.size();
}

void DataStoreServiceClient::HandleShardingError(
    const ::EloqDS::remote::CommonResult &result)
{
    assert(result.error_code() ==
           static_cast<uint32_t>(
               ::EloqDS::remote::DataStoreError::REQUESTED_NODE_NOT_OWNER));

    auto &new_key_sharding = result.new_key_sharding();
    auto error_type = new_key_sharding.type();
    if (error_type ==
        ::EloqDS::remote::KeyShardingErrorType::PrimaryNodeChanged)
    {
        uint32_t shard_id = new_key_sharding.shard_id();
        uint64_t shard_version = new_key_sharding.shard_version();
        auto &primary_node = new_key_sharding.new_primary_node();
        DSSNode new_primary_node;
        while (!UpgradeShardVersion(shard_id,
                                    shard_version,
                                    primary_node.host_name(),
                                    primary_node.port()))
        {
            DLOG(INFO) << "Upgrade shard version failed, shard_id: "
                       << shard_id;
            bthread_usleep(10000);
            continue;
        }
    }
    else
    {
        // the whole node group has changed
        LOG(FATAL) << "The topology of data shards is changed";
        // TODO(lzx): handle the topology of cluster change.
    }
}

bool DataStoreServiceClient::UpgradeShardVersion(uint32_t shard_id,
                                                 uint64_t shard_version,
                                                 const std::string &host_name,
                                                 uint16_t port,
                                                 bool move_if_owner_differs)
{
    if (shard_id >= dss_shards_.size())
    {
        LOG(ERROR) << "shard_id " << shard_id << " exceeds array bounds";
        return false;
    }

    uint32_t node_index = dss_shards_[shard_id].load(std::memory_order_acquire);
    auto &node_ref = dss_nodes_[node_index];
    const uint64_t held_version = node_ref.ShardVersion();
    // Never lowered: a move at an older version changes nothing. Claiming the
    // held slot below fails if another mover replaced it after this check,
    // and the caller checks again.
    const bool owner_differs =
        move_if_owner_differs && shard_version == held_version &&
        (node_ref.HostName() != host_name || node_ref.Port() != port);
    if (held_version < shard_version || owner_differs)
    {
        uint64_t expect_val = 0;
        uint64_t current_ts =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count();
        if (!node_ref.expired_ts_.compare_exchange_strong(expect_val,
                                                          current_ts))
        {
            // Other thread is updating the shard, retry.
            DLOG(INFO) << "Other thread is updating the data shard, shard_id: "
                       << shard_id;
            return false;
        }

        uint32_t free_node_index = FindFreeNodeIndex();
        if (free_node_index == dss_nodes_.size())
        {
            DLOG(INFO) << "Find free node index failed";
            node_ref.expired_ts_.store(expect_val, std::memory_order_release);
            return false;
        }
        auto &free_node_ref = dss_nodes_[free_node_index];
        free_node_ref.Reset(host_name, port, shard_version);
        if (!dss_shards_[shard_id].compare_exchange_strong(node_index,
                                                           free_node_index))
        {
            LOG(WARNING) << "Other thread updated the data shard, shard_id: "
                         << shard_id;
            free_node_ref.expired_ts_.store(1, std::memory_order_release);
        }
    }
    return true;
}

txservice::store::DataStoreHandler::DataStoreOpStatus
DataStoreServiceClient::FetchRecord(
    txservice::FetchRecordCc *fetch_cc,
    txservice::FetchSnapshotCc *fetch_snapshot_cc)
{
    if (fetch_snapshot_cc != nullptr)
    {
        assert(fetch_cc == nullptr);
        return FetchSnapshot(fetch_snapshot_cc);
    }

    if (!fetch_cc->tx_key_.IsOwner())
    {
        fetch_cc->tx_key_ = fetch_cc->tx_key_.Clone();
    }

    if (fetch_cc->only_fetch_archives_)
    {
        return FetchArchives(fetch_cc);
    }

    if (metrics::enable_kv_metrics)
    {
        fetch_cc->start_ = metrics::Clock::now();
    }

    int32_t kv_partition_id = KvPartitionIdOf(
        fetch_cc->partition_id_, !fetch_cc->table_name_.IsHashPartitioned());
    uint32_t shard_id = GetShardIdByPartitionId(
        kv_partition_id, !fetch_cc->table_name_.IsHashPartitioned());

    Read(fetch_cc->kv_table_name_,
         kv_partition_id,
         shard_id,
         std::string_view(fetch_cc->tx_key_.Data(), fetch_cc->tx_key_.Size()),
         fetch_cc,
         &FetchRecordCallback,
         fetch_cc->reopen_);

    return txservice::store::DataStoreHandler::DataStoreOpStatus::Success;
}

txservice::store::DataStoreHandler::DataStoreOpStatus
DataStoreServiceClient::FetchBucketData(
    std::vector<txservice::FetchBucketDataCc *> fetch_bucket_data_ccs)
{
    for (txservice::FetchBucketDataCc *fetch_cc : fetch_bucket_data_ccs)
    {
        FetchBucketData(fetch_cc);
    }

    return txservice::store::DataStoreHandler::DataStoreOpStatus::Success;
}

std::vector<txservice::DataStoreSearchCond>
DataStoreServiceClient::CreateDataSerachCondition(
    int32_t obj_type, const std::string_view &pattern)
{
    std::vector<txservice::DataStoreSearchCond> pushed_cond;
    if (obj_type >= 0)
    {
        char type = static_cast<char>(obj_type);
        pushed_cond.emplace_back("type",
                                 "=",
                                 std::string(&type, 1),
                                 txservice::DataStoreDataType::Blob);
    }

    return pushed_cond;
}

txservice::store::DataStoreHandler::DataStoreOpStatus
DataStoreServiceClient::FetchBucketData(
    txservice::FetchBucketDataCc *fetch_bucket_data_cc)
{
    assert(fetch_bucket_data_cc != nullptr);
    assert(fetch_bucket_data_cc->table_name_.IsHashPartitioned());

    int32_t kv_partition_id =
        KvPartitionIdOf(txservice::Sharder::MapBucketIdToHashPartitionId(
                            fetch_bucket_data_cc->bucket_id_),
                        false);
    uint32_t shard_id = GetShardIdByPartitionId(
        kv_partition_id,
        !fetch_bucket_data_cc->table_name_.IsHashPartitioned());

    fetch_bucket_data_cc->kv_start_key_.clear();
    fetch_bucket_data_cc->kv_end_key_.clear();

    if (fetch_bucket_data_cc->start_key_type_ !=
        txservice::KeyType::NegativeInf)
    {
        assert(fetch_bucket_data_cc->start_key_type_ ==
               txservice::KeyType::Normal);
        fetch_bucket_data_cc->kv_start_key_ = fetch_bucket_data_cc->StartKey();
    }

    if (fetch_bucket_data_cc->end_key_type_ != txservice::KeyType::PositiveInf)
    {
        assert(fetch_bucket_data_cc->end_key_type_ ==
               txservice::KeyType::Normal);
        fetch_bucket_data_cc->kv_end_key_ = fetch_bucket_data_cc->EndKey();
    }

    ScanNext(fetch_bucket_data_cc->kv_table_name_,
             kv_partition_id,
             shard_id,
             fetch_bucket_data_cc->kv_start_key_,
             fetch_bucket_data_cc->kv_end_key_,
             "",
             false,
             fetch_bucket_data_cc->start_key_inclusive_,
             fetch_bucket_data_cc->end_key_inclusive_,
             true,
             fetch_bucket_data_cc->batch_size_,
             fetch_bucket_data_cc->pushdown_cond_,
             fetch_bucket_data_cc,
             &FetchBucketDataCallback);

    return txservice::store::DataStoreHandler::DataStoreOpStatus::Success;
}

txservice::store::DataStoreHandler::DataStoreOpStatus
DataStoreServiceClient::FetchSnapshot(txservice::FetchSnapshotCc *fetch_cc)
{
    if (!fetch_cc->tx_key_.IsOwner())
    {
        fetch_cc->tx_key_ = fetch_cc->tx_key_.Clone();
    }

    if (fetch_cc->only_fetch_archives_)
    {
        return FetchVisibleArchive(fetch_cc);
    }

    if (metrics::enable_kv_metrics)
    {
        fetch_cc->start_ = metrics::Clock::now();
    }

    int32_t kv_part_id = KvPartitionIdOf(
        fetch_cc->partition_id_, !fetch_cc->table_name_.IsHashPartitioned());
    uint32_t shard_id = GetShardIdByPartitionId(
        kv_part_id, !fetch_cc->table_name_.IsHashPartitioned());

    Read(fetch_cc->kv_table_name_,
         kv_part_id,
         shard_id,
         std::string_view(fetch_cc->tx_key_.Data(), fetch_cc->tx_key_.Size()),
         fetch_cc,
         &FetchSnapshotCallback);

    return txservice::store::DataStoreHandler::DataStoreOpStatus::Success;
}

void DataStoreServiceClient::Read(const std::string_view kv_table_name,
                                  const int32_t partition_id,
                                  const uint32_t shard_id,
                                  const std::string_view key,
                                  void *callback_data,
                                  DataStoreCallback callback,
                                  bool reopen)
{
    ReadClosure *read_clouse = read_closure_pool_.NextObject();
    read_clouse->Reset(this,
                       kv_table_name,
                       partition_id,
                       shard_id,
                       key,
                       reopen,
                       callback_data,
                       callback);
    ReadInternal(read_clouse);
}

void DataStoreServiceClient::ReadInternal(ReadClosure *read_closure)
{
    if (IsLocalShard(read_closure->ShardId()))
    {
        read_closure->PrepareRequest(true);
        data_store_service_->Read(read_closure->TableName(),
                                  read_closure->PartitionId(),
                                  read_closure->ShardId(),
                                  read_closure->Key(),
                                  read_closure->Reopen(),
                                  &read_closure->LocalValueRef(),
                                  &read_closure->LocalTsRef(),
                                  &read_closure->LocalTtlRef(),
                                  &read_closure->LocalResultRef(),
                                  read_closure);
    }
    else
    {
        read_closure->PrepareRequest(false);
        uint32_t node_index = GetOwnerNodeIndexOfShard(read_closure->ShardId());
        read_closure->SetRemoteNodeIndex(node_index);
        auto *channel = dss_nodes_[node_index].Channel();

        EloqDS::remote::DataStoreRpcService_Stub stub(channel);
        brpc::Controller &cntl = *read_closure->Controller();
        cntl.set_timeout_ms(60000);
        auto *req = read_closure->ReadRequest();
        auto *resp = read_closure->ReadResponse();
        stub.Read(&cntl, req, resp, read_closure);
    }
}

void DataStoreServiceClient::DeleteRange(const std::string_view table_name,
                                         const int32_t partition_id,
                                         const uint32_t shard_id,
                                         const std::string &start_key,
                                         const std::string &end_key,
                                         const bool skip_wal,
                                         void *callback_data,
                                         DataStoreCallback callback)
{
    DeleteRangeClosure *closure = delete_range_closure_pool_.NextObject();

    closure->Reset(*this,
                   table_name,
                   partition_id,
                   shard_id,
                   start_key,
                   end_key,
                   skip_wal,
                   callback_data,
                   callback);

    DeleteRangeInternal(closure);
}

void DataStoreServiceClient::DeleteRangeInternal(
    DeleteRangeClosure *delete_range_clouse)
{
    if (IsLocalShard(delete_range_clouse->ShardId()))
    {
        delete_range_clouse->PrepareRequest(true);
        data_store_service_->DeleteRange(delete_range_clouse->TableName(),
                                         delete_range_clouse->PartitionId(),
                                         delete_range_clouse->ShardId(),
                                         delete_range_clouse->StartKey(),
                                         delete_range_clouse->EndKey(),
                                         delete_range_clouse->SkipWal(),
                                         delete_range_clouse->Result(),
                                         delete_range_clouse);
    }
    else
    {
        delete_range_clouse->PrepareRequest(false);
        uint32_t node_index =
            GetOwnerNodeIndexOfShard(delete_range_clouse->ShardId());
        delete_range_clouse->SetRemoteNodeIndex(node_index);
        auto *channel = dss_nodes_[node_index].Channel();

        EloqDS::remote::DataStoreRpcService_Stub stub(channel);
        brpc::Controller &cntl = *delete_range_clouse->Controller();
        cntl.set_timeout_ms(60000);
        auto *req = delete_range_clouse->DeleteRangeRequest();
        auto *resp = delete_range_clouse->DeleteRangeResponse();
        stub.DeleteRange(&cntl, req, resp, delete_range_clouse);
    }
}

void DataStoreServiceClient::FlushData(
    const std::vector<std::string> &kv_table_names,
    void *callback_data,
    DataStoreCallback callback)
{
    FlushDataClosure *closure = flush_data_closure_pool_.NextObject();
    std::vector<uint32_t> shard_ids = GetAllDataShards();

    closure->Reset(
        *this, &kv_table_names, std::move(shard_ids), callback_data, callback);

    FlushDataInternal(closure);
}

void DataStoreServiceClient::FlushDataInternal(
    FlushDataClosure *flush_data_closure)
{
    assert(!flush_data_closure->UnfinishedShards().empty());
    uint32_t shard_id = flush_data_closure->UnfinishedShards().back();
    if (IsLocalShard(shard_id))
    {
        flush_data_closure->PrepareRequest(true);
        data_store_service_->FlushData(flush_data_closure->KvTableNames(),
                                       shard_id,
                                       flush_data_closure->Result(),
                                       flush_data_closure);
    }
    else
    {
        flush_data_closure->PrepareRequest(false);
        uint32_t node_index = GetOwnerNodeIndexOfShard(shard_id);
        flush_data_closure->SetRemoteNodeIndex(node_index);
        auto *channel = dss_nodes_[node_index].Channel();

        EloqDS::remote::DataStoreRpcService_Stub stub(channel);
        brpc::Controller &cntl = *flush_data_closure->Controller();
        cntl.set_timeout_ms(60000);
        auto *req = flush_data_closure->FlushDataRequest();
        auto *resp = flush_data_closure->FlushDataResponse();
        stub.FlushData(&cntl, req, resp, flush_data_closure);
    }
}

// NOTICE: the DropTable function is not atomic.
void DataStoreServiceClient::DropTable(std::string_view table_name,
                                       void *callback_data,
                                       DataStoreCallback callback)
{
    DLOG(INFO) << "DropTableWithRetry for table: " << table_name;

    DropTableClosure *closure = drop_table_closure_pool_.NextObject();
    std::vector<uint32_t> shard_ids = GetAllDataShards();
    closure->Reset(
        *this, table_name, std::move(shard_ids), callback_data, callback);

    DropTableInternal(closure);
}

void DataStoreServiceClient::DropTableInternal(
    DropTableClosure *drop_table_closure)
{
    // TODO(lzx): drop table data on all data shards in parallel.
    uint32_t shard_id = drop_table_closure->UnfinishedShards().back();
    if (IsLocalShard(shard_id))
    {
        drop_table_closure->PrepareRequest(true);
        data_store_service_->DropTable(drop_table_closure->TableName(),
                                       shard_id,
                                       drop_table_closure->Result(),
                                       drop_table_closure);
    }
    else
    {
        drop_table_closure->PrepareRequest(false);
        uint32_t node_index = GetOwnerNodeIndexOfShard(shard_id);
        drop_table_closure->SetRemoteNodeIndex(node_index);
        auto *channel = dss_nodes_[node_index].Channel();

        EloqDS::remote::DataStoreRpcService_Stub stub(channel);
        brpc::Controller &cntl = *drop_table_closure->Controller();
        cntl.set_timeout_ms(60000);
        auto *req = drop_table_closure->DropTableRequest();
        auto *resp = drop_table_closure->DropTableResponse();
        stub.DropTable(&cntl, req, resp, drop_table_closure);
    }
}

void DataStoreServiceClient::ScanNext(
    const std::string_view table_name,
    int32_t partition_id,
    uint32_t shard_id,
    const std::string_view start_key,
    const std::string_view end_key,
    const std::string_view session_id,
    bool generate_session_id,
    bool inclusive_start,
    bool inclusive_end,
    bool scan_forward,
    uint32_t batch_size,
    const std::vector<txservice::DataStoreSearchCond> *search_conditions,
    void *callback_data,
    DataStoreCallback callback)
{
    ScanNextClosure *closure = scan_next_closure_pool_.NextObject();
    closure->Reset(*this,
                   table_name,
                   partition_id,
                   shard_id,
                   start_key,
                   end_key,
                   inclusive_start,
                   inclusive_end,
                   scan_forward,
                   session_id,
                   generate_session_id,
                   batch_size,
                   search_conditions,
                   callback_data,
                   callback);
    ScanNextInternal(closure);
}

void DataStoreServiceClient::ScanNextInternal(
    ScanNextClosure *scan_next_closure)
{
    if (IsLocalShard(scan_next_closure->ShardId()))
    {
        scan_next_closure->PrepareRequest(true);
        data_store_service_->ScanNext(
            scan_next_closure->TableName(),
            scan_next_closure->PartitionId(),
            scan_next_closure->ShardId(),
            scan_next_closure->StartKey(),
            scan_next_closure->EndKey(),
            scan_next_closure->InclusiveStart(),
            scan_next_closure->InclusiveEnd(),
            scan_next_closure->ScanForward(),
            scan_next_closure->BatchSize(),
            scan_next_closure->LocalSearchConditionsPtr(),
            &scan_next_closure->LocalItemsRef(),
            &scan_next_closure->LocalSessionIdRef(),
            scan_next_closure->GenerateSessionId(),
            &scan_next_closure->Result(),
            scan_next_closure);
    }
    else
    {
        scan_next_closure->PrepareRequest(false);
        uint32_t node_index =
            GetOwnerNodeIndexOfShard(scan_next_closure->ShardId());
        scan_next_closure->SetRemoteNodeIndex(node_index);
        auto *channel = dss_nodes_[node_index].Channel();

        EloqDS::remote::DataStoreRpcService_Stub stub(channel);
        brpc::Controller &cntl = *scan_next_closure->Controller();
        cntl.set_timeout_ms(60000);
        auto *req = scan_next_closure->ScanNextRequest();
        auto *resp = scan_next_closure->ScanNextResponse();
        stub.ScanNext(&cntl, req, resp, scan_next_closure);
    }
}

void DataStoreServiceClient::ScanClose(const std::string_view table_name,
                                       int32_t partition_id,
                                       uint32_t shard_id,
                                       std::string &session_id,
                                       void *callback_data,
                                       DataStoreCallback callback)
{
    ScanNextClosure *closure = scan_next_closure_pool_.NextObject();
    closure->Reset(*this,
                   table_name,
                   partition_id,
                   shard_id,
                   "",     // start_key (empty for scan close)
                   "",     // end_key (empty for scan close)
                   false,  // inclusive_start
                   false,  // inclusive_end
                   true,   // scan_forward
                   session_id,
                   false,
                   0,  // batch_size 0 for close
                   nullptr,
                   callback_data,
                   callback);
    ScanCloseInternal(closure);
}

void DataStoreServiceClient::ScanCloseInternal(
    ScanNextClosure *scan_next_closure)
{
    if (IsLocalShard(scan_next_closure->ShardId()))
    {
        scan_next_closure->PrepareRequest(true);
        data_store_service_->ScanClose(scan_next_closure->TableName(),
                                       scan_next_closure->PartitionId(),
                                       scan_next_closure->ShardId(),
                                       &scan_next_closure->LocalSessionIdRef(),
                                       &scan_next_closure->LocalResultRef(),
                                       scan_next_closure);
    }
    else
    {
        scan_next_closure->PrepareRequest(false);
        uint32_t node_index =
            GetOwnerNodeIndexOfShard(scan_next_closure->ShardId());
        scan_next_closure->SetRemoteNodeIndex(node_index);
        auto *channel = dss_nodes_[node_index].Channel();

        EloqDS::remote::DataStoreRpcService_Stub stub(channel);
        brpc::Controller &cntl = *scan_next_closure->Controller();
        cntl.set_timeout_ms(60000);
        auto *req = scan_next_closure->ScanNextRequest();
        auto *resp = scan_next_closure->ScanNextResponse();
        stub.ScanClose(&cntl, req, resp, scan_next_closure);
    }
}

bool DataStoreServiceClient::InitTableRanges(
    const txservice::TableName &table_name, uint64_t version)
{
    // init_partition_id and kv_partition_id
    int32_t init_range_id =
        txservice::Sequences::InitialRangePartitionIdOf(table_name);
    // init_partition_id and kv_partition_id
    int32_t kv_partition_id =
        KvPartitionIdOfRangeSlices(table_name, init_range_id);
    uint32_t data_shard_id = GetShardIdByPartitionId(kv_partition_id, false);
    auto catalog_factory = GetCatalogFactory(table_name.Engine());
    assert(catalog_factory != nullptr);

    const txservice::TxKey *neg_inf_key =
        catalog_factory->PackedNegativeInfinity();

    std::vector<std::string_view> keys;
    std::vector<std::string_view> records;
    std::vector<uint64_t> records_ts;
    std::vector<uint64_t> records_ttl;
    std::vector<WriteOpType> op_types;
    SyncCallbackData *callback_data = sync_callback_data_pool_.NextObject();
    PoolableGuard guard(callback_data);
    callback_data->Reset();

    std::string key_str =
        EncodeRangeKey(catalog_factory, table_name, *neg_inf_key);
    std::string rec_str =
        EncodeRangeValue(init_range_id, version, version, 0, 0);

    keys.emplace_back(std::string_view(key_str.data(), key_str.size()));
    records.emplace_back(std::string_view(rec_str.data(), rec_str.size()));
    records_ts.emplace_back(version);
    records_ttl.emplace_back(0);  // no ttl
    op_types.emplace_back(WriteOpType::PUT);
    BatchWriteRecords(kv_range_table_name,
                      kv_partition_id,
                      data_shard_id,
                      std::move(keys),
                      std::move(records),
                      std::move(records_ts),
                      std::move(records_ttl),
                      std::move(op_types),
                      false,
                      callback_data,
                      &SyncCallback);
    callback_data->Wait();
    if (callback_data->Result().error_code() !=
        EloqDS::remote::DataStoreError::NO_ERROR)
    {
        LOG(WARNING) << "InitTableRanges: Failed to write range info.";
        return false;
    }

    return true;
}

bool DataStoreServiceClient::DeleteTableRanges(
    const txservice::TableName &table_name)
{
    std::string start_key;
    start_key.reserve(table_name.StringView().size() + KEY_SEPARATOR.size());
    start_key.append(table_name.StringView());
    start_key.append(KEY_SEPARATOR);

    std::string end_key = start_key;
    end_key.back()++;

    SyncConcurrentRequest *delete_slices_sync_concurrent =
        sync_concurrent_request_pool_.NextObject();
    PoolableGuard delete_slices_req_guard(delete_slices_sync_concurrent);
    delete_slices_sync_concurrent->Reset();
    ssize_t kv_partition_cnt = TotalRangeSlicesKvPartitions();
    for (uint32_t kv_partition_id = 0; kv_partition_id < kv_partition_cnt;
         ++kv_partition_id)
    {
        delete_slices_sync_concurrent->WaitForCapacityAndIncrement();

        // get shard id
        uint32_t data_shard_id =
            GetShardIdByPartitionId(kv_partition_id, false);
        // delete all slices info from {kv_range_slices_table_name} table
        DeleteRange(kv_range_slices_table_name,
                    kv_partition_id,
                    data_shard_id,
                    start_key,
                    end_key,
                    false,
                    delete_slices_sync_concurrent,
                    SyncConcurrentRequestCallback);
    }

    delete_slices_sync_concurrent->WaitForAll();

    if (delete_slices_sync_concurrent->result_.error_code() !=
        EloqDS::remote::DataStoreError::NO_ERROR)
    {
        LOG(ERROR) << "DeleteTableRanges failed, error: "
                   << delete_slices_sync_concurrent->result_.error_msg();
        return false;
    }

    // Reset callback data
    delete_slices_sync_concurrent->Reset();
    assert(delete_slices_sync_concurrent->unfinished_request_cnt_ == 0);
    for (int32_t kv_partition_id = 0; kv_partition_id < kv_partition_cnt;
         ++kv_partition_id)
    {
        delete_slices_sync_concurrent->WaitForCapacityAndIncrement();

        // get shard id
        uint32_t data_shard_id =
            GetShardIdByPartitionId(kv_partition_id, false);
        DeleteRange(kv_range_table_name,
                    kv_partition_id,
                    data_shard_id,
                    start_key,
                    end_key,
                    false,
                    delete_slices_sync_concurrent,
                    SyncConcurrentRequestCallback);
    }

    delete_slices_sync_concurrent->WaitForAll();

    if (delete_slices_sync_concurrent->result_.error_code() !=
        EloqDS::remote::DataStoreError::NO_ERROR)
    {
        LOG(ERROR) << "DeleteTableRanges failed, error: "
                   << delete_slices_sync_concurrent->result_.error_msg();
        return false;
    }

    return true;
}

bool DataStoreServiceClient::InitTableLastRangePartitionId(
    const txservice::TableName &table_name)
{
    int32_t init_range_id =
        txservice::Sequences::InitialRangePartitionIdOf(table_name);

    if (txservice::Sequences::Initialized())
    {
        bool res = txservice::Sequences::InitIdOfTableRangePartition(
            table_name, init_range_id);

        DLOG(INFO) << "UpdateLastRangePartition, table: "
                   << table_name.StringView() << ", res: " << (int) res;
        return res;
    }

    std::vector<std::string_view> keys;
    std::vector<std::string_view> records;
    std::vector<uint64_t> records_ts;
    std::vector<uint64_t> records_ttl;
    std::vector<WriteOpType> op_types;
    SyncCallbackData *callback_data = sync_callback_data_pool_.NextObject();
    PoolableGuard guard(callback_data);
    callback_data->Reset();

    std::pair<txservice::TxKey, txservice::TxRecord::Uptr> seq_pair =
        txservice::Sequences::GetSequenceKeyAndInitRecord(
            table_name,
            txservice::SequenceType::RangePartitionId,
            init_range_id,
            1,
            1,
            init_range_id + 1);

    // See PutAll(): encode is_delete, encoded_blob_data and unpack_info
    std::string encoded_tx_record;
    if (table_name.IsHashPartitioned())
    {
        encoded_tx_record = std::string(seq_pair.second->EncodedBlobData(),
                                        seq_pair.second->EncodedBlobSize());
    }
    else
    {
        encoded_tx_record = SerializeTxRecord(false, seq_pair.second.get());
    }

    int32_t kv_partition_id;
    uint32_t data_shard_id;

    if (txservice::Sequences::table_name_.IsHashPartitioned())
    {
        kv_partition_id = txservice::Sharder::MapKeyHashToHashPartitionId(
            seq_pair.first.Hash());
        data_shard_id = GetShardIdByPartitionId(kv_partition_id, false);
    }
    else
    {
        LOG(ERROR) << "Sequences table must be hash partitioned";
        return false;
    }

    for (int i = 0; i < 3; i++)
    {
        // Write directly into sequence table in kvstore.
        callback_data->Reset();
        keys.emplace_back(
            std::string_view(seq_pair.first.Data(), seq_pair.first.Size()));
        records.emplace_back(std::string_view(encoded_tx_record.data(),
                                              encoded_tx_record.size()));
        records_ts.push_back(100U);
        records_ttl.push_back(0U);
        op_types.push_back(WriteOpType::PUT);

        BatchWriteRecords(txservice::Sequences::kv_table_name_sv_,
                          kv_partition_id,
                          data_shard_id,
                          std::move(keys),
                          std::move(records),
                          std::move(records_ts),
                          std::move(records_ttl),
                          std::move(op_types),
                          false,
                          callback_data,
                          &SyncCallback);
        callback_data->Wait();
        if (callback_data->Result().error_code() ==
            EloqDS::remote::DataStoreError::NO_ERROR)
        {
            DLOG(INFO) << "DataStoreHandler:InitTableLastRangePartitionId "
                          "finished. Table: "
                       << table_name.StringView();
            return true;
        }
        else
        {
            LOG(WARNING) << "DataStoreHandler:InitTableLastRangePartitionId "
                            "failed, retrying. Table: "
                         << table_name.StringView()
                         << " Error: " << callback_data->Result().error_msg();
            bthread_usleep(500000U);
        }
    }
    return false;
}

bool DataStoreServiceClient::DeleteTableStatistics(
    const txservice::TableName &base_table_name)
{
    int32_t kv_partition_id = KvPartitionIdOf(base_table_name);
    uint32_t data_shard_id = GetShardIdByPartitionId(kv_partition_id, false);

    // delete all sample keys from {kv_table_statistics_name} table
    std::string start_key = base_table_name.String();
    std::string end_key = start_key;
    end_key.back()++;

    SyncCallbackData *callback_data = sync_callback_data_pool_.NextObject();
    PoolableGuard guard(callback_data);
    callback_data->Reset();
    DeleteRange(kv_table_statistics_name,
                kv_partition_id,
                data_shard_id,
                start_key,
                end_key,
                false,
                callback_data,
                &SyncCallback);
    callback_data->Wait();

    if (callback_data->Result().error_code() !=
        EloqDS::remote::DataStoreError::NO_ERROR)
    {
        LOG(ERROR) << "DeleteTableStatistics failed, error: "
                   << callback_data->Result().error_msg();
        return false;
    }

    // delete table statistics version from
    // {kv_table_statistics_version_name}
    callback_data->Reset();
    DeleteRange(kv_table_statistics_version_name,
                kv_partition_id,
                data_shard_id,
                start_key,
                end_key,
                false,
                callback_data,
                &SyncCallback);
    callback_data->Wait();

    if (callback_data->Result().error_code() !=
        EloqDS::remote::DataStoreError::NO_ERROR)
    {
        LOG(ERROR) << "DeleteTableStatistics failed, error: "
                   << callback_data->Result().error_msg();
        return false;
    }

    return true;
}

void DataStoreServiceClient::BatchWriteRecords(
    std::string_view kv_table_name,
    int32_t partition_id,
    uint32_t shard_id,
    std::vector<std::string_view> &&key_parts,
    std::vector<std::string_view> &&record_parts,
    std::vector<uint64_t> &&records_ts,
    std::vector<uint64_t> &&records_ttl,
    std::vector<WriteOpType> &&op_types,
    bool skip_wal,
    void *callback_data,
    DataStoreCallback callback,
    uint16_t parts_cnt_per_key,
    uint16_t parts_cnt_per_record)
{
    assert(key_parts.size() % parts_cnt_per_key == 0);
    assert(record_parts.size() % parts_cnt_per_record == 0);
    BatchWriteRecordsClosure *closure = batch_write_closure_pool_.NextObject();

    closure->Reset(*this,
                   kv_table_name,
                   partition_id,
                   shard_id,
                   std::move(key_parts),
                   std::move(record_parts),
                   std::move(records_ts),
                   std::move(records_ttl),
                   std::move(op_types),
                   skip_wal,
                   callback_data,
                   callback,
                   parts_cnt_per_key,
                   parts_cnt_per_record);

    BatchWriteRecordsInternal(closure);
}

void DataStoreServiceClient::BatchWriteRecordsInternal(
    BatchWriteRecordsClosure *closure)
{
    assert(closure != nullptr);

    // A data shard holds the data of the node group whose id it has.
    closure->expiry_clock_ =
        txservice::Sharder::Instance().NodeGroupExpiryClock(closure->shard_id_);

    if (IsLocalShard(closure->shard_id_))
    {
        closure->PrepareRequest(true);
        data_store_service_->BatchWriteRecords(closure->kv_table_name_,
                                               closure->partition_id_,
                                               closure->shard_id_,
                                               closure->key_parts_,
                                               closure->record_parts_,
                                               closure->record_ts_,
                                               closure->record_ttl_,
                                               closure->op_types_,
                                               closure->skip_wal_,
                                               closure->expiry_clock_,
                                               closure->result_,
                                               closure,
                                               closure->PartsCountPerKey(),
                                               closure->PartsCountPerRecord());
    }
    else
    {
        // prepare request
        closure->PrepareRequest(false);
        uint32_t node_index = GetOwnerNodeIndexOfShard(closure->shard_id_);
        closure->SetRemoteNodeIndex(node_index);
        auto *channel = dss_nodes_[node_index].Channel();

        // send request
        remote::DataStoreRpcService_Stub stub(channel);
        brpc::Controller &cntl = *closure->Controller();
        cntl.set_timeout_ms(60000);
        stub.BatchWriteRecords(closure->Controller(),
                               closure->RemoteRequest(),
                               closure->RemoteResponse(),
                               closure);
    }
}

void DataStoreServiceClient::SendNextBatch(PartitionCallbackData *partition)
{
    PartitionBatchRequest &batch = partition->inflight_batch;
    const bool has_batch = partition->partition_state->GetNextBatch(batch);
    assert(has_batch);
    (void) has_batch;
    BatchWriteRecords(partition->table_name,
                      partition->partition_state->partition_id,
                      partition->data_shard_id_,
                      std::move(batch.key_parts),
                      std::move(batch.record_parts),
                      std::move(batch.records_ts),
                      std::move(batch.records_ttl),
                      std::move(batch.op_types),
                      true,  // skip_wal
                      partition,
                      PartitionBatchCallback,
                      batch.parts_cnt_per_key,
                      batch.parts_cnt_per_record);
}

BatchWriteLine &DataStoreServiceClient::WriteLineOf(uint32_t data_shard_id,
                                                    int32_t partition_id)
{
    const auto *local_shards =
        txservice::Sharder::Instance().GetLocalCcShards();
    const uint32_t core_cnt =
        local_shards == nullptr ? 1
                                : static_cast<uint32_t>(local_shards->Count());
    // EloqStore assigns partitions to its cores in the same way
    // (TableIdent::ShardIndex).
    const uint32_t core = static_cast<uint32_t>(partition_id) % core_cnt;
    const uint32_t disk =
        data_store_service_ == nullptr
            ? 0
            : data_store_service_->GetDataStoreFactory()->DiskOfPartition(
                  partition_id);
    std::lock_guard<bthread::Mutex> lk(write_lines_mux_);
    return write_lines_
        .try_emplace(std::tuple{data_shard_id, core, disk},
                     [this](PartitionCallbackData *partition)
                     { SendNextBatch(partition); })
        .first->second;
}

std::string DataStoreServiceClient::SerializeTxRecord(
    bool is_deleted, const txservice::TxRecord *rec)
{
    std::string record;
    record.append(reinterpret_cast<const char *>(&is_deleted), sizeof(bool));
    if (is_deleted)
    {
        return record;
    }
    rec->Serialize(record);
    return record;
}

void DataStoreServiceClient::SerializeTxRecord(
    bool is_deleted,
    const txservice::TxRecord *rec,
    std::vector<size_t> &record_tmp_mem_area,
    std::vector<std::string_view> &record_parts,
    size_t &write_batch_size)
{
    static const bool deleted = true;
    static const bool not_deleted = false;
    if (is_deleted)
    {
        record_parts.emplace_back(reinterpret_cast<const char *>(&deleted),
                                  sizeof(bool));
        write_batch_size += sizeof(bool);
        record_parts.emplace_back(std::string_view());  // unpack_info_size
        record_parts.emplace_back(std::string_view());  // unpack_info_data
        record_parts.emplace_back(std::string_view());  // encoded_blob_size
        record_parts.emplace_back(std::string_view());  // encoded_blob_data
    }
    else
    {
        record_parts.emplace_back(std::string_view(
            reinterpret_cast<const char *>(&not_deleted), sizeof(bool)));
        write_batch_size += sizeof(bool);
        SerializeTxRecord(
            rec, record_tmp_mem_area, record_parts, write_batch_size);
    }
}

void DataStoreServiceClient::SerializeTxRecord(
    const txservice::TxRecord *rec,
    std::vector<size_t> &record_tmp_mem_area,
    std::vector<std::string_view> &record_parts,
    size_t &write_batch_size)
{
    // Here copy the similar logic as EloqRecord Serialize function
    // for best of performance.
    record_tmp_mem_area.emplace_back(rec->UnpackInfoSize());
    size_t *unpack_info_size = &record_tmp_mem_area.back();
    record_parts.emplace_back(std::string_view(
        reinterpret_cast<const char *>(unpack_info_size), sizeof(size_t)));
    write_batch_size += sizeof(size_t);
    record_parts.emplace_back(rec->UnpackInfoData(), rec->UnpackInfoSize());
    write_batch_size += rec->UnpackInfoSize();
    record_tmp_mem_area.emplace_back(rec->EncodedBlobSize());
    uint64_t *encoded_blob_size = &record_tmp_mem_area.back();
    record_parts.emplace_back(std::string_view(
        reinterpret_cast<const char *>(encoded_blob_size), sizeof(size_t)));
    write_batch_size += sizeof(size_t);
    record_parts.emplace_back(rec->EncodedBlobData(), rec->EncodedBlobSize());
    write_batch_size += rec->EncodedBlobSize();
}

bool DataStoreServiceClient::DeserializeTxRecordStr(
    const std::string_view record, bool &is_deleted, size_t &offset)
{
    if (record.size() < (offset + sizeof(bool)))
    {
        return false;
    }

    is_deleted = *reinterpret_cast<const bool *>(record.data() + offset);
    offset += sizeof(bool);
    return true;
}

bool DataStoreServiceClient::InitPreBuiltTables()
{
    uint64_t table_version = 100U;
    std::vector<std::string_view> keys;
    std::vector<std::string_view> records;
    std::vector<uint64_t> records_ts;
    std::vector<uint64_t> records_ttl;
    std::vector<WriteOpType> op_types;
    // Table name with engine prefix.
    std::vector<std::string> keys_with_prefix;

    // Only need to store table catalog to catalog tables.
    for (const auto &[table_name, kv_table_name] : pre_built_table_names_)
    {
        auto tbl_sv = table_name.StringView();
        // check if the table is initialized
        txservice::TableName tablename(tbl_sv,
                                       txservice::TableType::Primary,
                                       txservice::TableEngine::EloqSql);
        std::string catalog_image;
        bool found = false;
        uint64_t version_ts = 0;
        if (!FetchTable(tablename, catalog_image, found, version_ts))
        {
            LOG(WARNING) << "InitPreBuiltTables failed on fetching table.";
            return false;
        }
        if (found)
        {
            assert(catalog_image.size() > 0);
            // update kv_table_name
            // eloqkv catalog image only store kv_table_name.
            pre_built_table_names_.at(table_name) = catalog_image;
            continue;
        }

        if (!table_name.IsHashPartitioned())
        {
            // init table last range partition id
            bool ok = InitTableRanges(tablename, table_version);
            ok &&InitTableLastRangePartitionId(tablename);
            if (!ok)
            {
                LOG(ERROR)
                    << "InitPreBuiltTables failed on initing table ranges.";
                return false;
            }
        }
        keys_with_prefix.emplace_back(
            txservice::KvTablePrefixOf(table_name.Engine()));
        keys_with_prefix.back().append(tbl_sv);

        // write catalog to kvstore
        records.emplace_back(kv_table_name);
        records_ts.emplace_back(table_version);
        records_ttl.emplace_back(0);
        op_types.emplace_back(WriteOpType::PUT);
    }

    if (!keys_with_prefix.empty())
    {
        for (auto &k : keys_with_prefix)
        {
            keys.emplace_back(k);
        }
        // write init catalog to kvstore
        SyncCallbackData *callback_data = sync_callback_data_pool_.NextObject();
        PoolableGuard guard(callback_data);
        callback_data->Reset();
        int32_t partition_id = 0;
        int32_t kv_part_id = KvPartitionIdOf(partition_id, false);
        uint32_t data_shard_id = GetShardIdByPartitionId(kv_part_id, false);
        BatchWriteRecords(kv_table_catalogs_name,
                          kv_part_id,
                          data_shard_id,
                          std::move(keys),
                          std::move(records),
                          std::move(records_ts),
                          std::move(records_ttl),
                          std::move(op_types),
                          false,
                          callback_data,
                          &SyncCallback);
        callback_data->Wait();

        if (callback_data->Result().error_code() !=
            remote::DataStoreError::NO_ERROR)
        {
            LOG(WARNING) << "InitPreBuiltTables failed" << std::endl;
            return false;
        }
    }

    return true;
}

void DataStoreServiceClient::UpsertTable(UpsertTableData *table_data)
{
    std::unique_ptr<UpsertTableData> data_guard(table_data);

    txservice::OperationType op_type = table_data->op_type_;
    auto *table_schema =
        op_type == txservice::OperationType::DropTable ||
                op_type == txservice::OperationType::TruncateTable
            ? table_data->old_table_schema_
            : table_data->new_table_schema_;

    const txservice::TableName &base_table_name =
        table_schema->GetBaseTableName();
    const txservice::KVCatalogInfo *kv_info = table_schema->GetKVCatalogInfo();
    auto *alter_table_info = table_data->alter_table_info_;

    bool ok = true;
    if (op_type == txservice::OperationType::CreateTable)
    {
        // 1- Create kv tables of base and indexes
        // (skip this step for all table data are stored in one cf.)

        // 2- Init table ranges
        if (!base_table_name.IsHashPartitioned())
        {
            // Only range partitioned base table needs to initialize range id.
            ok =
                ok && InitTableRanges(base_table_name, table_schema->Version());
        }
        // sk tables are always range partitioned.
        ok = ok &&
             std::all_of(
                 kv_info->kv_index_names_.begin(),
                 kv_info->kv_index_names_.end(),
                 [this, table_schema](
                     const std::pair<txservice::TableName, std::string> &p)
                 { return InitTableRanges(p.first, table_schema->Version()); });

        // 3- Upsert table catalog

        ok = ok && UpsertCatalog(table_data->new_table_schema_,
                                 table_data->commit_ts_);
    }
    else if (op_type == txservice::OperationType::Update)
    {
        // only update catalog info.
        ok = ok && UpsertCatalog(table_data->new_table_schema_,
                                 table_data->commit_ts_);
    }
    else if (op_type == txservice::OperationType::AddIndex)
    {
        assert(alter_table_info);
        // 1- Create kv table of new index
        // (skip this step for all table data are stored in one cf.)

        // 2- Init table ranges
        // sk index tables are always range partitioned.
        ok = ok &&
             std::all_of(
                 alter_table_info->index_add_names_.begin(),
                 alter_table_info->index_add_names_.end(),
                 [this, table_schema](
                     const std::pair<txservice::TableName, std::string> &p)
                 { return InitTableRanges(p.first, table_schema->Version()); });
        // 3- Upsert table catalog
        ok = ok && UpsertCatalog(table_data->new_table_schema_,
                                 table_data->commit_ts_);
    }
    else if (op_type == txservice::OperationType::DropIndex)
    {
        assert(alter_table_info);
        // 1- Drop kv table of indexes
        ok = ok &&
             std::all_of(
                 alter_table_info->index_drop_names_.begin(),
                 alter_table_info->index_drop_names_.end(),
                 [this](const std::pair<txservice::TableName, std::string> &p)
                 { return DropKvTable(p.second); });

        // 2- Delete table ranges of the dropped index
        // sk index tables are always range partitioned.
        ok = ok &&
             std::all_of(
                 alter_table_info->index_drop_names_.begin(),
                 alter_table_info->index_drop_names_.end(),
                 [this](const std::pair<txservice::TableName, std::string> &p)
                 { return DeleteTableRanges(p.first); });

        // 3- Upsert table catalog
        ok = ok && UpsertCatalog(table_data->new_table_schema_,
                                 table_data->commit_ts_);
    }
    else if (op_type == txservice::OperationType::DropTable)
    {
        // 1- Drop kv tables of base and index tables
        ok = ok && DropKvTable(kv_info->kv_table_name_) &&
             std::all_of(
                 kv_info->kv_index_names_.begin(),
                 kv_info->kv_index_names_.end(),
                 [this](const std::pair<txservice::TableName, std::string> &p)
                 { return DropKvTable(p.second); });

        // 2- Delete table ranges of  base and index tables
        if (!base_table_name.IsHashPartitioned())
        {
            ok = ok && DeleteTableRanges(base_table_name);
        }
        ok = ok &&
             std::all_of(
                 kv_info->kv_index_names_.begin(),
                 kv_info->kv_index_names_.end(),
                 [this](const std::pair<txservice::TableName, std::string> &p)
                 { return DeleteTableRanges(p.first); });

        // 4- Delete table statistics
        ok = ok && DeleteTableStatistics(base_table_name);

        // 5- Delete table catalog
        ok = ok && DeleteCatalog(base_table_name, table_data->commit_ts_);
    }
    else if (op_type == txservice::OperationType::TruncateTable)
    {
        // 1- Drop kv tables of base table
        ok = ok && DropKvTable(kv_info->kv_table_name_);

        // 2- Reset table ranges of  base and index tables
        if (!base_table_name.IsHashPartitioned())
        {
            ok = ok && DeleteTableRanges(base_table_name);
        }
        ok = ok &&
             std::all_of(
                 kv_info->kv_index_names_.begin(),
                 kv_info->kv_index_names_.end(),
                 [this](const std::pair<txservice::TableName, std::string> &p)
                 { return DeleteTableRanges(p.first); });

        if (alter_table_info)
        {
            auto *new_table_schema = table_data->new_table_schema_;
            ok =
                ok &&
                std::all_of(
                    alter_table_info->index_add_names_.begin(),
                    alter_table_info->index_add_names_.end(),
                    [this, new_table_schema](
                        const std::pair<txservice::TableName, std::string> &p) {
                        return InitTableRanges(p.first,
                                               new_table_schema->Version());
                    });
        }

        // 3- Delete table statistics
        ok = ok && DeleteTableStatistics(base_table_name);

        // 4- update table catalog
        ok = ok && UpsertCatalog(table_data->new_table_schema_,
                                 table_data->commit_ts_);
    }
    else
    {
        LOG(ERROR) << "UpsertTable: unknown operation type"
                   << " table name: " << base_table_name.StringView();
        assert(false);
    }

    if (ok)
    {
        table_data->SetFinished();
    }
    else
    {
        table_data->SetError(txservice::CcErrorCode::DATA_STORE_ERR);
    }
}

// The store format of table catalog in kvstore is as follows:
//
// key: base_table_name
// value: catalog_image
bool DataStoreServiceClient::UpsertCatalog(
    const txservice::TableSchema *table_schema, uint64_t write_time)
{
    std::vector<std::string_view> keys;
    std::vector<std::string_view> records;
    std::vector<uint64_t> records_ts;
    std::vector<uint64_t> records_ttl;
    std::vector<WriteOpType> op_types;
    SyncCallbackData *callback_data = sync_callback_data_pool_.NextObject();
    PoolableGuard guard(callback_data);
    callback_data->Reset();

    // Save table catalog image
    const txservice::TableName &base_table_name =
        table_schema->GetBaseTableName();
    const std::string &catalog_image = table_schema->SchemaImage();
    int32_t partition_id = 0;
    uint32_t data_shard_id = GetShardIdByPartitionId(partition_id, false);

    // Add prefix of table engine to key.
    std::string key_str = txservice::KvTablePrefixOf(base_table_name.Engine());
    key_str.append(base_table_name.StringView());

    keys.emplace_back(key_str);
    records.emplace_back(
        std::string_view(catalog_image.data(), catalog_image.size()));
    records_ts.emplace_back(write_time);
    records_ttl.emplace_back(0);  // no ttl
    op_types.emplace_back(WriteOpType::PUT);

    BatchWriteRecords(kv_table_catalogs_name,
                      partition_id,
                      data_shard_id,
                      std::move(keys),
                      std::move(records),
                      std::move(records_ts),
                      std::move(records_ttl),
                      std::move(op_types),
                      false,
                      callback_data,
                      &SyncCallback);

    callback_data->Wait();
    if (callback_data->Result().error_code() !=
        remote::DataStoreError::NO_ERROR)
    {
        LOG(ERROR) << "UpsertCatalog: failed to upsert table catalog, error:"
                   << callback_data->Result().error_msg();
        return false;
    }

    return true;
}

bool DataStoreServiceClient::DeleteCatalog(
    const txservice::TableName &base_table_name, uint64_t write_time)
{
    std::vector<std::string_view> keys;
    std::vector<std::string_view> records;
    std::vector<uint64_t> records_ts;
    std::vector<uint64_t> records_ttl;
    std::vector<WriteOpType> op_types;
    SyncCallbackData *callback_data = sync_callback_data_pool_.NextObject();
    PoolableGuard guard(callback_data);
    callback_data->Reset();

    // Delete table catalog image
    int32_t partition_id = 0;
    uint32_t data_shard_id = GetShardIdByPartitionId(partition_id, false);

    // Add prefix of table engine to key.
    std::string key_str = txservice::KvTablePrefixOf(base_table_name.Engine());
    key_str.append(base_table_name.StringView());

    keys.emplace_back(key_str);
    records.emplace_back(std::string_view());
    records_ts.emplace_back(write_time);
    records_ttl.emplace_back(0);  // no ttl
    op_types.emplace_back(WriteOpType::DELETE);

    BatchWriteRecords(kv_table_catalogs_name,
                      partition_id,
                      data_shard_id,
                      std::move(keys),
                      std::move(records),
                      std::move(records_ts),
                      std::move(records_ttl),
                      std::move(op_types),
                      false,
                      callback_data,
                      &SyncCallback);

    callback_data->Wait();
    if (callback_data->Result().error_code() !=
        remote::DataStoreError::NO_ERROR)
    {
        LOG(ERROR) << "DeleteCatalog: failed to upsert table catalog";
        return false;
    }

    return true;
}

/**
 * @brief For how many records to reserve space in a partition's next batch.
 *
 * @param last_batch_recs How many records the batch before it holds.
 * @param remaining_recs How many records of the partition are left; at least 1.
 * @return The number of records.
 */
static size_t NextBatchCapacity(size_t last_batch_recs, size_t remaining_recs)
{
    return std::min(last_batch_recs + last_batch_recs / 4 + 1, remaining_recs);
}

void DataStoreServiceClient::PreparePartitionBatches(
    EloqDS::PartitionFlushState &partition_state,
    EloqDS::SyncPutAllData *sync_putall,
    bool publish_ckpt_ts_on_complete,
    const std::vector<std::pair<size_t, size_t>> &flush_recs,
    const std::vector<std::unique_ptr<txservice::FlushTaskEntry>> &entries,
    const txservice::TableName &table_name,
    uint16_t parts_cnt_per_key,
    uint16_t parts_cnt_per_record,
    uint64_t now)
{
    assert(table_name.IsHashPartitioned());

    size_t write_batch_size = 0;
    PartitionBatchRequest batch_request;
    batch_request.Reset(
        parts_cnt_per_key, parts_cnt_per_record, flush_recs.size());
    // keep_delete: the flush runs while the node still replays its log, so a
    // deleted key stays in the store until a checkpoint covers it
    // (RecoveryDeleteExpireTs()).
    auto PrepareObjectData = [&](txservice::FlushRecord &ckpt_rec,
                                 bool keep_delete,
                                 size_t &batch_size,
                                 PartitionBatchRequest &batch_request)
    {
        txservice::TxKey tx_key = ckpt_rec.Key();
        if (ckpt_rec.payload_status_ == txservice::RecordStatus::Normal)
        {
            batch_request.key_parts.emplace_back(
                std::string_view(tx_key.Data(), tx_key.Size()));
            batch_size += tx_key.Size();

            const txservice::TxRecord *rec = ckpt_rec.Payload();
            batch_request.record_parts.emplace_back(std::string_view(
                rec->EncodedBlobData(), rec->EncodedBlobSize()));
            batch_size += rec->EncodedBlobSize();

            batch_request.records_ts.push_back(ckpt_rec.commit_ts_);
            batch_size += sizeof(uint64_t);

            // An object that has expired is written like any other: the store
            // drops it once the log has no more updates of it to replay
            // (Sharder::NodeGroupExpiryClock). 0 would mean no TTL.
            batch_request.records_ttl.push_back(
                std::max<uint64_t>(rec->GetTTL(), 1));
            batch_size += sizeof(uint64_t);

            batch_request.op_types.push_back(WriteOpType::PUT);
            batch_size += sizeof(WriteOpType);
        }
        else
        {
            batch_request.key_parts.emplace_back(
                std::string_view(tx_key.Data(), tx_key.Size()));
            batch_size += tx_key.Size();

            batch_request.record_parts.emplace_back(std::string_view());
            batch_size += 0;

            batch_request.records_ts.push_back(ckpt_rec.commit_ts_);
            batch_size += sizeof(uint64_t);

            batch_request.records_ttl.push_back(
                keep_delete
                    ? txservice::RecoveryDeleteExpireTs(ckpt_rec.commit_ts_)
                    : 0);
            batch_size += sizeof(uint64_t);

            batch_request.op_types.push_back(keep_delete ? WriteOpType::PUT
                                                         : WriteOpType::DELETE);
            batch_size += sizeof(WriteOpType);
        }
    };

    auto PrepareRecordData = [&](txservice::FlushRecord &ckpt_rec,
                                 size_t &batch_size,
                                 PartitionBatchRequest &batch_request)
    {
        uint64_t retired_ttl_for_deleted = now + 24 * 60 * 60 * 1000;
        txservice::TxKey tx_key = ckpt_rec.Key();
        bool is_deleted =
            !(ckpt_rec.payload_status_ == txservice::RecordStatus::Normal);

        batch_request.key_parts.emplace_back(
            std::string_view(tx_key.Data(), tx_key.Size()));
        batch_size += tx_key.Size();

        const txservice::TxRecord *rec = ckpt_rec.Payload();
        if (is_deleted)
        {
            batch_request.records_ttl.push_back(retired_ttl_for_deleted);
        }
        else
        {
            batch_request.records_ttl.push_back(0);
        }
        batch_size += sizeof(uint64_t);

        batch_request.op_types.push_back(WriteOpType::PUT);
        batch_size += sizeof(WriteOpType);

        SerializeTxRecord(is_deleted,
                          rec,
                          batch_request.record_tmp_mem_area,
                          batch_request.record_parts,
                          batch_size);

        batch_request.records_ts.push_back(ckpt_rec.commit_ts_);
        batch_size += sizeof(uint64_t);
    };

    const uint64_t max_batch_size = publish_ckpt_ts_on_complete
                                        ? MAX_DURABLE_BATCH_SIZE
                                        : MAX_WRITE_BATCH_SIZE;
    if (publish_ckpt_ts_on_complete)
    {
        partition_state.BeginBatchRecords();
    }
    size_t added_recs = 0;

    // Process records and create batches
    for (auto idx : flush_recs)
    {
        const auto &flush_entry = entries.at(idx.first);
        txservice::FlushRecord &ckpt_rec =
            flush_entry->data_sync_vec_->at(idx.second);

        // Start a new batch if size limit reached
        // or the record_tmp_mem_area is full. Since the record_parts is a
        // vector of string_view that references the record_tmp_mem_area, we
        // cannot allow the record_tmp_mem_area to be resized which will cause
        // the record_parts to be invalid.
        if (write_batch_size >= max_batch_size ||
            batch_request.record_tmp_mem_area.size() ==
                batch_request.record_tmp_mem_area.capacity())
        {
            const size_t batch_recs = batch_request.records_ts.size();
            partition_state.AddBatch(std::move(batch_request));

            batch_request.Reset(
                parts_cnt_per_key,
                parts_cnt_per_record,
                NextBatchCapacity(batch_recs, flush_recs.size() - added_recs));
            write_batch_size = 0;
            if (publish_ckpt_ts_on_complete)
            {
                partition_state.BeginBatchRecords();
            }
        }
        ++added_recs;

        // Every view into this record belongs to this batch, so the record's
        // buffers are freed, and their charged quota is returned, when the
        // batch is written. The batch also remembers which cc entry the record
        // came from, to advance its ckpt ts then. A hash-partitioned task's id
        // is the owning cc shard. It has allocated the buffers, so it frees
        // them too.
        if (publish_ckpt_ts_on_complete && ckpt_rec.cce_ != nullptr)
        {
            partition_state.AddCkptTsEntry(
                flush_entry->data_sync_task_.get(),
                static_cast<size_t>(flush_entry->data_sync_task_->id_),
                ckpt_rec.cce_,
                ckpt_rec.commit_ts_,
                ckpt_rec.post_flush_size_,
                &ckpt_rec);
        }
        else if (publish_ckpt_ts_on_complete)
        {
            partition_state.AddFlushRecord(&ckpt_rec);
        }

        assert(ckpt_rec.payload_status_ == txservice::RecordStatus::Normal ||
               ckpt_rec.payload_status_ == txservice::RecordStatus::Deleted);

        if (table_name.IsObjectTable())
        {
            const auto &status = flush_entry->data_sync_task_->status_;
            PrepareObjectData(ckpt_rec,
                              status != nullptr && status->during_recovery_,
                              write_batch_size,
                              batch_request);
        }
        else
        {
            PrepareRecordData(ckpt_rec, write_batch_size, batch_request);
        }
    }

    // Add the last batch if it has data
    if (batch_request.key_parts.size() > 0)
    {
        partition_state.AddBatch(std::move(batch_request));
    }

    partition_state.ArmCkptTsUpdates(sync_putall);
}

void DataStoreServiceClient::PrepareRangePartitionBatches(
    EloqDS::PartitionFlushState &partition_state,
    EloqDS::SyncPutAllData *sync_putall,
    bool publish_ckpt_ts_on_complete,
    const std::vector<size_t> &flush_recs,
    const std::vector<std::unique_ptr<txservice::FlushTaskEntry>> &entries,
    const txservice::TableName &table_name,
    uint16_t parts_cnt_per_key,
    uint16_t parts_cnt_per_record,
    uint64_t now)
{
    size_t write_batch_size = 0;
    PartitionBatchRequest batch_request;

    auto *local_shards = txservice::Sharder::Instance().GetLocalCcShards();
    // The public handler API is also used by datastore-only tests and tools
    // that have no LocalCcShards. Those callers have no MVCC execution layer,
    // so the range encoding follows the non-MVCC path.
    const bool enabled_mvcc =
        local_shards != nullptr && local_shards->EnableMvcc();

    auto PrepareRecordData = [&](txservice::FlushRecord &ckpt_rec,
                                 size_t &batch_size,
                                 PartitionBatchRequest &batch_request)
    {
        uint64_t retired_ttl_for_deleted = now + 24 * 60 * 60 * 1000;
        txservice::TxKey tx_key = ckpt_rec.Key();
        bool is_deleted =
            !(ckpt_rec.payload_status_ == txservice::RecordStatus::Normal);
        batch_request.key_parts.emplace_back(
            std::string_view(tx_key.Data(), tx_key.Size()));
        batch_size += tx_key.Size();

        const txservice::TxRecord *rec = ckpt_rec.Payload();
        // Convert deleted to put with retired ttl for mvcc enabled case
        if (is_deleted && enabled_mvcc)
        {
            batch_request.records_ttl.push_back(retired_ttl_for_deleted);
        }
        else
        {
            batch_request.records_ttl.push_back(0);
        }
        batch_size += sizeof(uint64_t);

        if (is_deleted && !enabled_mvcc)
        {
            batch_request.op_types.push_back(WriteOpType::DELETE);
        }
        else
        {
            batch_request.op_types.push_back(WriteOpType::PUT);
        }
        batch_size += sizeof(WriteOpType);

        SerializeTxRecord(is_deleted,
                          rec,
                          batch_request.record_tmp_mem_area,
                          batch_request.record_parts,
                          batch_size);

        batch_request.records_ts.push_back(ckpt_rec.commit_ts_);
        batch_size += sizeof(uint64_t);
    };

    size_t rec_cnt = 0;
    for (auto idx : flush_recs)
    {
        rec_cnt += entries.at(idx)->data_sync_vec_->size();
    }
    batch_request.Reset(parts_cnt_per_key, parts_cnt_per_record, rec_cnt);

    const uint64_t max_batch_size = publish_ckpt_ts_on_complete
                                        ? MAX_DURABLE_BATCH_SIZE
                                        : MAX_WRITE_BATCH_SIZE;
    if (publish_ckpt_ts_on_complete)
    {
        partition_state.BeginBatchRecords();
    }
    size_t added_recs = 0;

    // Process records and create batches
    for (auto idx : flush_recs)
    {
        const auto &flush_entry = entries.at(idx);
        const bool collect_ckpt_ts = publish_ckpt_ts_on_complete;
        size_t core_idx = 0;
        if (collect_ckpt_ts)
        {
            assert(local_shards != nullptr);
            // The owning cc shard derives from the range id -- the parent
            // range's id while a split is in flight, since the scanned CCEs
            // stay in the source range's CcMap until split cleanup.
            core_idx = flush_entry->data_sync_task_->CheckpointCceOwnerCore(
                local_shards->Count());
        }

        for (auto &ckpt_rec : *flush_entry->data_sync_vec_)
        {
            // Start a new batch if size limit reached
            // or the record_tmp_mem_area is full. Since the record_parts is a
            // vector of string_view that references the record_tmp_mem_area, we
            // cannot allow the record_tmp_mem_area to be resized which will
            // cause the record_parts to be invalid.
            if (write_batch_size >= max_batch_size ||
                batch_request.record_tmp_mem_area.size() ==
                    batch_request.record_tmp_mem_area.capacity())
            {
                const size_t batch_recs = batch_request.records_ts.size();
                partition_state.AddBatch(std::move(batch_request));

                batch_request.Reset(
                    parts_cnt_per_key,
                    parts_cnt_per_record,
                    NextBatchCapacity(batch_recs, rec_cnt - added_recs));
                write_batch_size = 0;
                if (collect_ckpt_ts)
                {
                    partition_state.BeginBatchRecords();
                }
            }
            ++added_recs;

            if (collect_ckpt_ts)
            {
                // Every view into this record belongs to this batch, so the
                // batch frees the record's buffers, and returns their charged
                // quota, when it is written.
                partition_state.AddFlushRecord(&ckpt_rec);
            }

            if (collect_ckpt_ts && ckpt_rec.cce_ != nullptr)
            {
                partition_state.AddCkptTsEntry(
                    flush_entry->data_sync_task_.get(),
                    core_idx,
                    ckpt_rec.cce_,
                    ckpt_rec.commit_ts_,
                    ckpt_rec.post_flush_size_);
            }

            assert(
                ckpt_rec.payload_status_ == txservice::RecordStatus::Normal ||
                ckpt_rec.payload_status_ == txservice::RecordStatus::Deleted);

            // Currently there is no object table in range partitioned table
            PrepareRecordData(ckpt_rec, write_batch_size, batch_request);
        }
    }

    // Add the last batch if it has data
    if (batch_request.key_parts.size() > 0)
    {
        partition_state.AddBatch(std::move(batch_request));
    }

    partition_state.ArmCkptTsUpdates(sync_putall);
}

}  // namespace EloqDS
