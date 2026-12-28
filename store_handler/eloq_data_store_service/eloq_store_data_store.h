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

#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "checkpoint_push.h"
#include "data_store.h"
#include "data_store_service.h"
#include "eloq_store.h"
#include "eloq_store_config.h"
#include "object_pool.h"

namespace EloqDS
{
class EloqStoreDataStore;

template <typename ReqT>
struct EloqStoreOperationData : public Poolable
{
    EloqStoreOperationData() = default;
    EloqStoreOperationData(const EloqStoreOperationData &rhs) = delete;
    EloqStoreOperationData(EloqStoreOperationData &&rhs) = delete;

    /**
     * @brief Prepares the pooled operation for a request.
     * @param ds_req_ptr The data store request it serves.
     * @param data_store The data store, for an operation that writes.
     */
    void Reset(Poolable *ds_req_ptr, EloqStoreDataStore *data_store = nullptr)
    {
        data_store_request_ptr_ = ds_req_ptr;
        data_store_ = data_store;
    }

    void Clear() override
    {
        if (data_store_request_ptr_)
        {
            data_store_request_ptr_->Clear();
            data_store_request_ptr_->Free();
            data_store_request_ptr_ = nullptr;
        }
    }

    ReqT &EloqStoreRequest()
    {
        return eloq_store_request_;
    }

    Poolable *DataStoreRequest() const
    {
        return data_store_request_ptr_;
    }

    /**
     * @brief The data store that a writing operation belongs to.
     * @return The data store; null for a read.
     */
    EloqStoreDataStore *Store() const
    {
        return data_store_;
    }

private:
    ReqT eloq_store_request_;
    Poolable *data_store_request_ptr_{nullptr};
    EloqStoreDataStore *data_store_{nullptr};  ///< See Store().
};

struct ScanDeleteOperationData : public Poolable
{
private:
    enum struct Stage
    {
        SCAN = 0,
        DELETE = 1,
    };

public:
    ScanDeleteOperationData() = default;
    ScanDeleteOperationData(const ScanDeleteOperationData &rhs) = delete;
    ScanDeleteOperationData(ScanDeleteOperationData &&rhs) = delete;

    /**
     * @brief Prepares the pooled operation for a request.
     * @param ds_req_ptr The data store request it serves.
     * @param data_store The data store.
     * @param store The EloqStore below it.
     */
    void Reset(Poolable *ds_req_ptr,
               EloqStoreDataStore *data_store,
               ::eloqstore::EloqStore *store)
    {
        data_store_request_ptr_ = ds_req_ptr;
        data_store_ = data_store;
        op_ts_ =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::high_resolution_clock::now().time_since_epoch())
                .count();
        op_stage_ = Stage::SCAN;
        eloq_store_ = store;
    }

    void Clear() override
    {
        data_store_request_ptr_->Clear();
        data_store_request_ptr_->Free();
        data_store_request_ptr_ = nullptr;
        entries_.clear();
    }

    ::eloqstore::ScanRequest &EloqStoreScanRequest()
    {
        return kv_scan_req_;
    }

    ::eloqstore::BatchWriteRequest &EloqStoreWriteRequest()
    {
        return kv_write_req_;
    }

    Poolable *DataStoreRequest() const
    {
        return data_store_request_ptr_;
    }

    const std::string &LastScanEndKey() const
    {
        return last_scan_end_key_;
    }

    void UpdateLastScanEndKey(const std::string &key_str, bool scan_drained)
    {
        last_scan_end_key_ = scan_drained ? "" : key_str;
    }

    uint64_t OpTs() const
    {
        return op_ts_;
    }

    void UpdateOperationStage(Stage next_stage)
    {
        op_stage_ = next_stage;
    }

    Stage OperationStage() const
    {
        return op_stage_;
    }

    ::eloqstore::EloqStore *EloqStoreService() const
    {
        return eloq_store_;
    }

    /**
     * @brief The data store that the operation belongs to.
     * @return The data store.
     */
    EloqStoreDataStore *Store() const
    {
        return data_store_;
    }

private:
    ::eloqstore::ScanRequest kv_scan_req_;
    ::eloqstore::BatchWriteRequest kv_write_req_;
    Poolable *data_store_request_ptr_{nullptr};
    uint64_t op_ts_{0};
    std::vector<::eloqstore::WriteDataEntry> entries_;
    std::string last_scan_end_key_{""};
    Stage op_stage_{Stage::SCAN};
    ::eloqstore::EloqStore *eloq_store_{nullptr};
    EloqStoreDataStore *data_store_{nullptr};  ///< See Store().

    friend class EloqStoreDataStore;
};

/**
 * @brief Remembers which partitions were written to, and in which order, so
 * that a push to a backup node sends only those that changed since the last
 * one. Thread-safe.
 */
class PartitionChanges
{
public:
    /**
     * @brief Notes that a partition was written to.
     * @param partition The partition. Its write must have ended.
     */
    void Add(const ::eloqstore::TableIdent &partition)
    {
        std::lock_guard<std::mutex> lk(mux_);
        last_change_.insert_or_assign(partition, ++count_);
    }

    /**
     * @brief Lists the partitions written to since an earlier point.
     * @param since The result of an earlier call; 0 for all that were ever
     * written to.
     * @param[out] partitions The partitions.
     * @return This point, for a later call.
     */
    uint64_t Since(uint64_t since,
                   std::vector<::eloqstore::TableIdent> &partitions) const
    {
        partitions.clear();
        std::lock_guard<std::mutex> lk(mux_);
        for (const auto &[partition, change] : last_change_)
        {
            if (change > since)
            {
                partitions.push_back(partition);
            }
        }
        return count_;
    }

private:
    mutable std::mutex mux_;  ///< Guards the members below.
    uint64_t count_{0};       ///< How many changes there were.
    /** The number of each partition's last change. */
    std::unordered_map<::eloqstore::TableIdent, uint64_t> last_change_;
};

/**
 * @brief The data store of one data shard, on the EloqStore of the process.
 */
class EloqStoreDataStore : public DataStore
{
public:
    struct ArchiveEntry
    {
        uint64_t term{0};
        std::string tag;
    };

    /**
     * @brief Makes the data shard's data store on the factory's store, which
     * must be running (EloqStoreDataStoreFactory::CreateDataStore).
     * @param shard_id The data shard.
     * @param data_store_service The service, which holds the factory.
     */
    EloqStoreDataStore(uint32_t shard_id, DataStoreService *data_store_service);

    ~EloqStoreDataStore() override;

    bool Initialize() override;

    /**
     * @brief Attaches the data shard to the store at its term
     * (EloqStore::AttachShard): its partitions are served in that term from
     * now on, in cloud mode after the shard's term file has been raised.
     *
     * @param term The data shard's term.
     * @param data_shard_id The data shard, the store's data store shard id.
     * @param read_only Whether to attach it read-only: this node reads what
     * the shard's owner writes, and changes nothing in the cloud.
     * @return Whether the shard is attached; false on ExpiredTerm, when a
     * newer term owns the shard.
     */
    bool StartDB(int64_t term,
                 uint32_t data_shard_id,
                 bool read_only = false) override
    {
        LOG(INFO) << "Attaching data shard " << data_shard_id
                  << " to the EloqStore at term " << term << ", owning "
                  << partition_buckets_.size()
                  << " buckets (0: every partition)"
                  << (read_only ? ", read-only" : "");
        ::eloqstore::KvError res =
            store_->AttachShard(data_shard_id, term, read_only);
        if (res != ::eloqstore::KvError::NoError)
        {
            LOG(ERROR) << "Attaching data shard " << data_shard_id
                       << " to the EloqStore failed with error code: "
                       << static_cast<uint32_t>(res);
            return false;
        }
        // What the backups got in an earlier term says nothing about this
        // one, and the shard has nothing loaded that could be outdated.
        {
            std::lock_guard<std::mutex> lk(backups_mux_);
            backups_.clear();
        }
        {
            std::lock_guard<std::mutex> lk(installed_mux_);
            installed_.clear();
        }
        ShareDiskLimit(true);
        return true;
    }

    /**
     * @brief Detaches the data shard from the store (EloqStore::DetachShard):
     * its requests are refused, the ones in flight finish, and the store
     * drops what it holds for its partitions. The store itself keeps running
     * for the other data shards.
     */
    void Shutdown() override
    {
        ShareDiskLimit(false);
        ::eloqstore::KvError res = store_->DetachShard(shard_id_);
        if (res != ::eloqstore::KvError::NoError)
        {
            LOG(ERROR) << "Detaching data shard " << shard_id_
                       << " from the EloqStore failed with error code: "
                       << static_cast<uint32_t>(res);
        }
    }

    /**
     * @brief Read record from data store.
     * @param read_req The pointer of the request.
     */
    void Read(ReadRequest *read_req) override;

    /**
     * @brief flush entries in \@param batch to base table or skindex table in
     * data store, stop and return false if node_group is not longer leader.
     * @param batch
     * @param table_name base table name or sk index name
     * @param table_schema
     * @param node_group
     * @return whether all entries are written to data store successfully
     */
    void BatchWriteRecords(WriteRecordsRequest *batch_write_req) override;

    /**
     * @brief indicate end of flush entries in a single ckpt for \@param batch
     * to base table or skindex table in data store, stop and return false if
     * node_group is not longer leader.
     * @param flush_data_req The pointer of the request.
     */
    void FlushData(FlushDataRequest *flush_data_req) override;

    /**
     * @brief Delete records in a range from data store.
     * @param delete_range_req The pointer of the request.
     */
    void DeleteRange(DeleteRangeRequest *delete_range_req) override;

    /**
     * @brief Create kv table.
     * @param create_table_req The pointer of the request.
     */
    void CreateTable(CreateTableRequest *create_table_req) override;

    /**
     * @brief Drop kv table.
     * @param drop_talbe_req The pointer of the request.
     */
    void DropTable(DropTableRequest *drop_table_req) override;

    /**
     * @brief Fetch next scan result.
     * @param scan_req Scan request.
     */
    void ScanNext(ScanRequest *scan_req) override;

    /**
     * @brief Close scan operation.
     * @param req_shard_id Requested shard id.
     */
    void ScanClose(ScanRequest *scan_req) override;

    /**
     * @brief Switch the data store to read only mode.
     */
    void SwitchToReadOnly() override;

    /**
     * @brief Switch the data store to read write mode.
     */
    void SwitchToReadWrite() override;

    /**
     * @brief Sets the buckets of this data shard, which the store's partition
     * filter checks for it (OwnsPartition).
     *
     * Every data shard's partitions share the store's storage: one cloud
     * store path for the cluster, and in local mode one store path per node.
     * So the operations that sweep it for a data shard (prewarm, archives for
     * backups and pushes, branches, reopen) must pick that shard's
     * partitions. The set belongs to the data shard, not the process: the one
     * store hosts a shard for each node group the node leads.
     *
     * @param bucket_ids The data shard's buckets; empty accepts every
     * partition.
     * @warning Call only while the data shard is detached (Starting, before
     * StartDB), since the store reads the set without a lock once the shard
     * is attached.
     */
    void SetPartitionBuckets(
        const std::unordered_set<uint16_t> &bucket_ids) override;

    void CreateSnapshotForBackup(CreateSnapshotForBackupRequest *req) override;
    void DeleteStandbySnapshot(uint64_t term, std::string_view tag) override;
    bool ListArchiveTags(std::string_view prefix,
                         std::vector<ArchiveEntry> *entries);

    bool ReloadData(int64_t term) override;

    /**
     * @brief Sends a backup node all that was written to this data shard
     * before the call and that the backup does not have. Blocks until the
     * files are there; the backup uses them once it has installed the push
     * (DataStoreService::InstallPushed). One call per backup at a time.
     *
     * @param backup_id The backup's node id.
     * @param location Where its store is.
     * @param copy_name Sends all partitions, as a copy that the backup has
     * prepared for under this name (DataStoreService::PrepareCopy). The first
     * push to a backup must do so. Empty to send those that changed since the
     * last push that the backup installed.
     * @param keep_going Asked several times a second; the push gives up when
     * it returns false.
     * @param[out] pushed What to install.
     * @return Whether the backup has the files.
     */
    bool PushToBackup(uint32_t backup_id,
                      const ::eloqstore::BackupLocation &location,
                      const std::string &copy_name,
                      const std::function<bool()> &keep_going,
                      remote::PushedPartitions &pushed);

    /**
     * @brief Tells that a backup node has installed the last push to it, which
     * the next one builds on.
     * @param backup_id The backup's node id.
     */
    void OnBackupInstalled(uint32_t backup_id);

    /**
     * @brief On a backup node, notes the partitions whose files were replaced
     * by a push, for ReopenInstalled().
     * @param pushed The push, which has been installed.
     */
    void AddInstalled(const remote::PushedPartitions &pushed);

    /**
     * @brief On a backup node, makes the store read the installed files. Does
     * nothing if none were installed since the last call.
     * @return Whether the store now reads the newest ones; if not, the next
     * call tries again.
     */
    bool ReopenInstalled();

private:
    /**
     * @brief Ends a request successfully once every backup node has what this
     * data shard holds now, or with an error if this node stops leading first.
     * @tparam Request A data store request.
     * @param pooled The object to give back to its pool then.
     * @param request The request.
     */
    template <typename Request>
    void FinishOnBackups(Poolable *pooled, Request *request);

    /** @brief What this node knows about the copy of a backup node. */
    struct Backup
    {
        std::unique_ptr<::eloqstore::CheckpointPusher> pusher_;
        uint64_t installed_changes_{0};  ///< The changes that it has.
        uint64_t pushed_changes_{0};     ///< Those in the last push, too.
    };

    /**
     * @brief Hands a write to EloqStore.
     * @param write_req The write. Finished by OnBatchWrite(), or by this call
     * if EloqStore does not take it.
     * @param entries Its records in ascending order of their keys.
     */
    void SubmitBatch(WriteRecordsRequest *write_req,
                     std::vector<::eloqstore::WriteDataEntry> &&entries);

    static void OnRead(::eloqstore::KvRequest *req);
    static void OnBatchWrite(::eloqstore::KvRequest *req);
    static void OnDropTable(::eloqstore::KvRequest *req);
    static void OnDeleteRange(::eloqstore::KvRequest *req);
    static void OnScanNext(::eloqstore::KvRequest *req);
    static void OnScanDelete(::eloqstore::KvRequest *req);
    static void OnFloor(::eloqstore::KvRequest *req);
    void ScanDelete(DeleteRangeRequest *delete_range_req);
    void Floor(ScanRequest *scan_req);

    /**
     * @brief Whether a partition belongs to this data shard; the store's
     * partition filter asks the factory, which asks the shard's data store.
     *
     * Maps the partition to its bucket as the tx service does
     * (Sharder::MapRangeIdToBucketId for range-partitioned tables, the hash
     * partition itself for hash-partitioned ones) and looks the bucket up in
     * partition_buckets_.
     *
     * @param table_ident The partition.
     * @return true if it belongs to this data shard, or if no buckets are set.
     */
    bool OwnsPartition(const ::eloqstore::TableIdent &table_ident) const;

    /**
     * @brief Lets the store divide its disk rate limit anew, with or without
     * this data shard's partitions
     * (EloqStoreDataStoreFactory::SetAttachedBuckets()).
     * @param attached Whether the data shard is attached to the store.
     */
    void ShareDiskLimit(bool attached);

    /**
     * @brief Buckets of this data shard (SetPartitionBuckets); empty accepts
     * every partition.
     *
     * Written only while the data shard is detached and read by the store
     * through its partition filter while it is attached, so it needs no lock.
     */
    std::unordered_set<uint16_t> partition_buckets_;

    /**
     * The store every data shard's data store shares, owned by the factory,
     * which outlives this object's use of it (DataStoreService shuts the
     * data shards down before it destroys the factory).
     */
    ::eloqstore::EloqStore *store_{nullptr};

    PartitionChanges changes_;  ///< The writes that ended.
    std::mutex backups_mux_;    ///< Guards backups_, not what it points to.
    /** The backup nodes that this one pushes to, by node id. */
    std::unordered_map<uint32_t, std::shared_ptr<Backup>> backups_;

    std::mutex installed_mux_;  ///< Guards installed_.
    /** The partitions that ReopenInstalled() has to reopen. */
    std::unordered_set<::eloqstore::TableIdent> installed_;

    friend class EloqStoreDataStoreFactory;
};
}  // namespace EloqDS
