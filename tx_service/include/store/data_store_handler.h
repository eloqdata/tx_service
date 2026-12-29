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

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "catalog_factory.h"
#include "cc_handler_result.h"
#include "cc_req_base.h"
#include "cc_req_misc.h"  // FetchRangeSlicesReq
#include "cc_request.pb.h"
#include "error_messages.h"
#include "range_slice.h"  // SplitRangeInfo
#include "sharder.h"      // NodeConfig
#include "store/backup_node.h"
#include "store/data_store_scanner.h"
#include "tx_key.h"
#include "tx_record.h"
#include "tx_service_metrics.h"
#include "type.h"

namespace txservice
{
class TxService;
struct FetchCatalogCc;
struct FetchTableStatisticsCc;
struct FetchTableRangesCc;
struct SliceDataItem;
class StoreSlice;
struct FetchRecordCc;
struct FetchSnapshotCc;
struct FlushRecord;
struct FlushTaskEntry;

namespace store
{
class DataStoreHandler
{
public:
    enum struct DataStoreOpStatus
    {
        Success = 0,
        Retry,
        Error
    };

    virtual ~DataStoreHandler() = default;

    virtual bool Connect() = 0;

    virtual void ScheduleTimerTasks() {};
    /**
     * @brief flush entries in \@param flush_task to base table or skindex table
     * in data store, stop and return false if the flush failed after max retry
     * times.
     * @param flush_task - the flush task to be flushed. Map key is the kv table
     * name, value is the vector of flush task entries. PutAll only flushes the
     * data_sync_vec_ in each flush task entry.
     * @return whether all entries are written to data store successfully
     */

    virtual bool PutAll(
        std::unordered_map<
            std::string_view,
            std::vector<std::unique_ptr<txservice::FlushTaskEntry>>>
            &flush_task,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr,
        const std::function<void()> *sync_yield_fptr = nullptr,
        const std::function<void(uint64_t, uint64_t)> *partition_progress_fptr =
            nullptr) = 0;

    /**
     * @brief indicate end of flush entries in a single ckpt for \@param batch
     * to base table or skindex table in data store, stop and return false if
     * node_group is not longer leader.
     * @param table_name base table name or sk index name
     * @param node_group
     * @return whether all entries are written to data store successfully
     */
    virtual bool PersistKV(const std::vector<std::string> &kv_table_names,
                           const std::function<void()> *yield_fptr = nullptr,
                           const std::function<void()> *resume_fptr = nullptr)
    {
        (void) yield_fptr;
        (void) resume_fptr;
        return true;
    }

    virtual bool NeedPersistKV()
    {
        return false;
    }

    virtual uint64_t ApproxStoreKeyCount()
    {
        return 0;
    }

    virtual bool CompactStore()
    {
        return false;
    }

    /**
     * @param write_time Orders schema writes for idempotence. Commits use
     * commit_ts. A failed CREATE INDEX rollback normally uses
     * max(the op's timestamp, commit_ts_bound_) + 1 so it overwrites any
     * earlier catalog write for the op. During recovery, rollback uses
     * LocalCcHandler::GetTsBaseValue() instead.
     */
    virtual void UpsertTable(
        const TableSchema *old_table_schema,
        const TableSchema *new_table_schema,
        OperationType op_type,
        uint64_t write_time,
        NodeGroupId ng_id,
        int64_t tx_term,
        CcHandlerResult<Void> *hd_res,
        const txservice::AlterTableInfo *alter_table_info = nullptr,
        CcRequestBase *cc_req = nullptr,
        CcShard *ccs = nullptr,
        CcErrorCode *err_code = nullptr) = 0;

    virtual void FetchTableCatalog(const TableName &ccm_table_name,
                                   FetchCatalogCc *fetch_cc) = 0;

    virtual void FetchTableRanges(FetchTableRangesCc *fetch_cc) = 0;

    virtual void FetchRangeSlices(FetchRangeSlicesReq *fetch_cc) = 0;

    virtual void FetchTableRangeSize(FetchTableRangeSizeCc *fetch_cc) = 0;

    /**
     * @brief Read a row from base table or skindex table in datastore with
     * specified key. Caller should pass in complete primary key or skindex key.
     */
    virtual bool Read(const txservice::TableName &table_name,
                      const txservice::TxKey &key,
                      txservice::TxRecord &rec,
                      bool &found,
                      uint64_t &version_ts,
                      const txservice::TableSchema *table_schema) = 0;

    // Fetch record from datastore asynchronously.
    virtual DataStoreOpStatus FetchRecord(
        FetchRecordCc *fetch_cc, FetchSnapshotCc *fetch_snapshot_cc = nullptr)
    {
        assert(false);
        return DataStoreOpStatus::Error;
    }

    virtual DataStoreOpStatus FetchBucketData(
        FetchBucketDataCc *fetch_bucket_data_cc)
    {
        assert(false && "Unimplemented");
        return DataStoreOpStatus::Error;
    }

    virtual DataStoreOpStatus FetchBucketData(
        std::vector<FetchBucketDataCc *> fetch_bucket_data_ccs)
    {
        assert(false && "Unimplemented");
        return DataStoreOpStatus::Error;
    }

    virtual std::vector<DataStoreSearchCond> CreateDataSerachCondition(
        int32_t obj_type, const std::string_view &pattern)
    {
        return {};
    }

    virtual bool FetchTable(
        const TableName &table_name,
        std::string &schema_image,
        bool &found,
        uint64_t &version_ts,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr) = 0;

    bool FetchTable(const txservice::TableName &table_name,
                    std::string &schema_image,
                    bool &found)
    {
        uint64_t version_ts;
        return FetchTable(
            table_name, schema_image, found, version_ts, nullptr, nullptr);
    }

    virtual void FetchCurrentTableStatistics(
        const TableName &ccm_table_name, FetchTableStatisticsCc *fetch_cc) = 0;

    virtual void FetchTableStatistics(const TableName &ccm_table_name,
                                      FetchTableStatisticsCc *fetch_cc) = 0;

    virtual bool UpsertTableStatistics(
        const TableName &ccm_table_name,
        const std::unordered_map<TableName,
                                 std::pair<uint64_t, std::vector<TxKey>>>
            &sample_pool_map,
        uint64_t version) = 0;

    virtual DataStoreOpStatus LoadRangeSlice(const TableName &table_name,
                                             const KVCatalogInfo *kv_info,
                                             uint32_t partition_id,
                                             FillStoreSliceCc *load_slice_req)
    {
        return DataStoreOpStatus::Error;
    }

    virtual bool UpdateRangeSlices(
        const txservice::TableName &table_name,
        uint64_t version,
        txservice::TxKey range_start_key,
        std::vector<const txservice::StoreSlice *> slices,
        int32_t partition_id,
        uint64_t range_version)
    {
        return false;
    }

    virtual bool UpdateRangeSlices(
        const std::vector<UpdateRangeSlicesReq> &update_range_slice_reqs,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr,
        const std::function<void()> *sync_yield_fptr = nullptr)
    {
        (void) yield_fptr;
        (void) resume_fptr;
        (void) sync_yield_fptr;
        return false;
    }

    /**
     * @brief Upsert list of ranges into range table. This will also update
     * range slice sizes.
     *
     * @param table_name The table whose ranges are written.
     * @param range_info The ranges to write. Only read: the caller keeps them,
     * and retries the call with the same ranges after a failure.
     * @param version The version the range entries are written at.
     * @return true on success.
     */
    virtual bool UpsertRanges(const TableName &table_name,
                              const std::vector<SplitRangeInfo> &range_info,
                              uint64_t version)
    {
        (void) table_name;
        (void) range_info;
        (void) version;
        return false;
    }

    virtual bool DiscoverAllTableNames(
        txservice::TableEngine table_engine,
        std::vector<std::string> &norm_name_vec,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr) = 0;

    //-- database
    virtual bool UpsertDatabase(
        txservice::TableEngine table_engine,
        std::string_view db,
        std::string_view definition,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr) = 0;
    virtual bool DropDatabase(
        txservice::TableEngine table_engine,
        std::string_view db,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr) = 0;
    virtual bool FetchDatabase(
        txservice::TableEngine table_engine,
        std::string_view db,
        std::string &definition,
        bool &found,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr) = 0;
    virtual bool FetchAllDatabase(
        txservice::TableEngine table_engine,
        std::vector<std::string> &dbnames,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr) = 0;

    /**
     * @brief Creates a table's kv table, and nothing else: no catalog row.
     *
     * The counterpart of DropKvTable. Add index calls it for each index being
     * added before its prepare log, and CREATE TABLE for the table and each
     * of its indexes after its prepare log, so that the kv tables exist in
     * every state recovery can reach from a commit log that commits the op;
     * the new schema reaches the kv catalog only after the commit log.
     * Synchronous and idempotent: a retry, or a later create of a table whose
     * kv tables a failed op left behind, creates them again. The default suits
     * a store that keeps no per-table state.
     *
     * @param table_name The table to create.
     * @param version The table's schema version.
     * @return true on success.
     */
    virtual bool CreateKvTable(const TableName &table_name, uint64_t version)
    {
        (void) table_name;
        (void) version;
        return true;
    }

    virtual bool DropKvTable(const std::string &kv_table_name) = 0;

    virtual void DropKvTableAsync(const std::string &kv_table_name) = 0;

    /**
     * @brief Write batch historical versions into DataStore.
     */
    virtual bool PutArchivesAll(
        std::unordered_map<
            std::string_view,
            std::vector<std::unique_ptr<txservice::FlushTaskEntry>>>
            &flush_task,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr) = 0;
    /**
     * @brief Copy record from base/sk table to mvcc_archives.
     */
    virtual bool CopyBaseToArchive(
        std::unordered_map<
            std::string_view,
            std::vector<std::unique_ptr<txservice::FlushTaskEntry>>>
            &flush_task,
        const std::function<void()> *yield_fptr = nullptr,
        const std::function<void()> *resume_fptr = nullptr) = 0;

    /**
     * @brief  Get the latest visible(commit_ts <= upper_bound_ts) historical
     * version.
     */
    virtual bool FetchVisibleArchive(const TableName &table_name,
                                     const txservice::KVCatalogInfo *kv_info,
                                     const TxKey &key,
                                     const uint64_t upper_bound_ts,
                                     TxRecord &rec,
                                     RecordStatus &rec_status,
                                     uint64_t &commit_ts) = 0;

    /**
     * @brief  Fetch all archives whose commit_ts >= from_ts.
     */
    virtual bool FetchArchives(
        const txservice::TableName &table_name,
        const txservice::KVCatalogInfo *kv_info,
        const txservice::TxKey &key,
        std::vector<txservice::VersionTxRecord> &archives,
        uint64_t from_ts) = 0;

    void SetTxService(TxService *tx_service)
    {
        tx_service_ = tx_service;
    }

    virtual bool DeleteOutOfRangeData(const txservice::TableName &table_name,
                                      int32_t partition_id,
                                      const TxKey *start_key,
                                      const TableSchema *table_schema) = 0;

    virtual std::string CreateKVCatalogInfo(
        const TableSchema *table_schema) const = 0;

    virtual KVCatalogInfo::uptr DeserializeKVCatalogInfo(
        const std::string &kv_info_str, size_t &offset) const = 0;

    virtual std::string CreateNewKVCatalogInfo(
        const txservice::TableName &table_name,
        const txservice::TableSchema *current_table_schema,
        txservice::AlterTableInfo &alter_table_info) = 0;

    void RegisterKvMetrics(metrics::MetricsRegistry *metrics_registry,
                           metrics::CommonLabels common_labels = {})
    {
        assert(metrics_registry);
        if (metrics::enable_kv_metrics)
        {
            metrics::kv_meter = std::make_unique<metrics::Meter>(
                metrics_registry, common_labels);
            metrics::kv_meter->Register(metrics::NAME_KV_FLUSH_ROWS_TOTAL,
                                        metrics::Type::Counter,
                                        {{"type", {"base", "archive"}}});
            metrics::kv_meter->Register(metrics::NAME_KV_LOAD_SLICE_TOTAL,
                                        metrics::Type::Counter);
            metrics::kv_meter->Register(metrics::NAME_KV_LOAD_SLICE_DURATION,
                                        metrics::Type::Histogram);
            metrics::kv_meter->Register(metrics::NAME_KV_READ_TOTAL,
                                        metrics::Type::Counter);
            metrics::kv_meter->Register(metrics::NAME_KV_READ_DURATION,
                                        metrics::Type::Histogram);
        }
    };

    virtual bool NeedCopyRange() const = 0;

    virtual bool ByPassDataStore() const
    {
        return false;
    }

    virtual bool IsSharedStorage() const
    {
        return true;
    }

    /**
     * @brief Whether this node can open the node group's last checkpoint
     * without help from the primary that wrote it.
     *
     * True when checkpoints go to storage that outlives the primary and every
     * node can read. False when a standby gets them from the primary: one that
     * has not caught up yet then misses data and must not become the leader.
     * That does not hold if PushesToBackups(): the log then keeps what a
     * standby's data store misses.
     * @return Whether the last checkpoint is readable on its own.
     */
    virtual bool OpensWithoutPrimary() const
    {
        return IsSharedStorage();
    }

    /**
     * @brief Whether this node's data is on its own disks only, and it copies
     * each checkpoint to the backup nodes (PushToBackup()).
     * @return Whether it is.
     */
    virtual bool PushesToBackups() const
    {
        return false;
    }

    /**
     * @brief Waits until the backup nodes have everything that the data store
     * holds now, if the primary has to copy it to them (PushesToBackups()).
     *
     * For data that a range split or an index build has flushed: the log does
     * not repeat it once the operation has ended. Takes until a backup node
     * that is down is back.
     * @return false if this node stopped leading first, so that they may lack
     * it.
     */
    bool StoreOnBackups()
    {
        return !PushesToBackups() || PersistKV({});
    }

    /**
     * @brief Copies to a backup node what was written to a node group's data
     * before the call and the backup does not have. Blocks until the backup
     * has the files; it uses them after InstallPushed().
     * @param ng_id The node group, which this node leads.
     * @param backup The backup.
     * @param copy_name Not empty to send a copy of all data, for which the
     * backup has called PrepareCopy() with this name. The first push must do
     * so. Empty to send what changed since the last push that the backup
     * installed.
     * @param keep_going Asked several times a second; the push gives up when
     * it returns false.
     * @param[out] pushed For the backup's InstallPushed(); empty if it lacked
     * nothing.
     * @return Whether the backup has the files.
     */
    virtual bool PushToBackup(uint32_t ng_id,
                              const BackupNode &backup,
                              const std::string &copy_name,
                              const std::function<bool()> &keep_going,
                              std::string &pushed)
    {
        (void) ng_id;
        (void) backup;
        (void) copy_name;
        (void) keep_going;
        pushed.clear();
        return false;
    }

    /**
     * @brief Tells that a backup node has installed the last push to it, which
     * the next one builds on.
     * @param ng_id The node group.
     * @param backup_node_id The backup.
     */
    virtual void OnBackupInstalled(uint32_t ng_id, uint32_t backup_node_id)
    {
        (void) ng_id;
        (void) backup_node_id;
    }

    /**
     * @brief Sets what happens to a request that must not be lost once it has
     * ended, such as a write to the catalog or a dropped table, when this
     * node's data store has carried it out: the function is given the node
     * group and a second function, which ends the request and must be called
     * once: with true when the backups have the change too, with false, which
     * fails the request, if that is unknown.
     * @param finish_on_backups The function; null to end requests at once.
     */
    virtual void SetFinishOnBackups(
        std::function<void(uint32_t, std::function<void(bool)>)>
            finish_on_backups)
    {
        (void) finish_on_backups;
    }

    /**
     * @brief Tells the data store that a checkpoint starts, so that it can
     * spread the checkpoint's writes over the time until the next one instead
     * of writing them in a burst.
     * @param id Number of the checkpoint, larger than that of any before.
     * @param unsaved_keys Keys in memory that are not in the data store yet.
     * @param saved_keys Keys that were saved since the last call. With what the
     * data store wrote meanwhile it knows what a key takes.
     * @param time How long the writes may take; 0 for as fast as possible.
     */
    virtual void BeginCheckpoint(uint64_t id,
                                 uint64_t unsaved_keys,
                                 uint64_t saved_keys,
                                 std::chrono::microseconds time)
    {
        (void) id;
        (void) unsaved_keys;
        (void) saved_keys;
        (void) time;
    }

    /**
     * @brief Gives a checkpoint that has started less time.
     * @param id The number of the last checkpoint.
     * @param time How long its writes may take, counted from its start.
     */
    virtual void SetCheckpointTime(uint64_t id, std::chrono::microseconds time)
    {
        (void) id;
        (void) time;
    }

    /**
     * @brief Tells the data store that all checkpoints that have started are
     * written.
     * @param id The number of the last one.
     */
    virtual void EndCheckpoint(uint64_t id)
    {
        (void) id;
    }

    /**
     * @brief Lets the data store write as fast as possible until the next
     * checkpoint starts, whatever BeginCheckpoint() said.
     */
    virtual void HurryCheckpoint()
    {
    }

    /**
     * @brief On a backup node, writes the files that the primary is copying to
     * disk. Makes a following InstallPushed() short.
     * @return Whether it did.
     */
    virtual bool SyncLocalFiles()
    {
        return true;
    }

    /**
     * @brief On a backup node, makes room for a copy of all data, and deletes
     * copies that were never installed. What the node has stays as it is.
     * @param copy_name The copy's name, not like that of an earlier one; empty
     * to only delete.
     * @return Whether it did.
     */
    virtual bool PrepareCopy(const std::string &copy_name)
    {
        (void) copy_name;
        return true;
    }

    /**
     * @brief On a backup node, replaces a node group's data by what the
     * primary pushed, durably. A copy of all data makes the node's data
     * complete (ReadHasFullCopy()).
     * @param ng_id The node group.
     * @param pushed The result of the primary's PushToBackup().
     * @return Whether it did.
     */
    virtual bool InstallPushed(uint32_t ng_id, const std::string &pushed)
    {
        (void) ng_id;
        (void) pushed;
        return false;
    }

    /**
     * @brief Reads whether this node's own copy of a node group's data is
     * complete: with the log it gives everything.
     *
     * Once complete, it stays so. The log keeps what a node that is away
     * lacks, and pushes replace each part of the data in one step.
     * @param ng_id The node group.
     * @param[out] has_full_copy Whether it is; unset if there is no record.
     * @return Whether the record could be read.
     */
    virtual bool ReadHasFullCopy(uint32_t ng_id,
                                 std::optional<bool> &has_full_copy)
    {
        (void) ng_id;
        has_full_copy.reset();
        return true;
    }

    /**
     * @brief Records whether this node's own copy of a node group's data is
     * complete.
     * @param ng_id The node group.
     * @param has_full_copy Whether it is.
     * @return Whether the record is on disk.
     */
    virtual bool WriteHasFullCopy(uint32_t ng_id, bool has_full_copy)
    {
        (void) ng_id;
        (void) has_full_copy;
        return true;
    }

    /**
     * @brief Whether this node's own copy of a node group's data has anything
     * in it.
     * @param ng_id The node group.
     * @return Whether it has; true if it cannot tell.
     */
    virtual bool HasStoredData(uint32_t ng_id)
    {
        (void) ng_id;
        return true;
    }

    /**
     * @brief Whether a key deleted by a flush during recovery stays readable
     * as deleted, with the delete's commit timestamp, and an expired object
     * stays readable too, until a checkpoint covers them
     * (Sharder::NodeGroupExpiryClock).
     *
     * A node replaying its log flushes and evicts only if this holds.
     * Otherwise an older write of the key, replayed after its delete was
     * evicted, would bring the key back.
     * @return Whether PutAll() keeps both and FetchRecord() returns them.
     */
    virtual bool KeepsRecoveryDeletes() const
    {
        return false;
    }

    /**
     * @brief Finds the largest leader term that a node group's existing data
     * was written in.
     *
     * The node group's terms must stay above it. Its raft group alone does not
     * ensure that: a new cluster started over the data of an earlier one
     * counts its terms from 1.
     *
     * @param ng_id The node group.
     * @param[out] term The term; 0 when there is no data, or when the store
     * keeps no terms.
     * @return Whether the term could be read. If not, the node must not take
     * part in the node group's elections.
     */
    virtual bool LargestDataTerm(uint32_t ng_id, int64_t &term)
    {
        (void) ng_id;
        term = 0;
        return true;
    }

    virtual bool CreateSnapshotForStandby(
        uint32_t ng_id,
        std::vector<std::string> &snapshot_files,
        uint64_t snapshot_ts)
    {
        (void) ng_id, (void) snapshot_ts;
        (void) snapshot_files;
        assert(false);
        return true;
    }

    virtual bool CreateSnapshotForBackup(const std::string &backup_name,
                                         std::vector<std::string> &backup_files,
                                         uint64_t backup_ts = 0)
    {
        assert(false);
        return true;
    }

    virtual bool SendSnapshotToRemote(uint32_t ng_id,
                                      int64_t ng_term,
                                      std::vector<std::string> &snapshot_files,
                                      const std::string &remote_dest)
    {
        assert(false);
        return true;
    }

    virtual bool RemoveBackupSnapshot(const std::string &backup_name)
    {
        assert(false);
        return true;
    }

    virtual bool OnSnapshotReceived(
        const txservice::remote::OnSnapshotSyncedRequest *req)
    {
        return true;
    }

    virtual bool OnUpdateStandbyCkptTs(uint32_t ng_id,
                                       int64_t ng_term,
                                       uint64_t snapshot_ts,
                                       bool skip_reload_data = false)
    {
        (void) ng_id;
        (void) ng_term;
        (void) snapshot_ts;
        (void) skip_reload_data;
        assert(false);
        return false;
    }

    /**
     * @brief On a standby, opens the data store, or reloads it if it is open,
     * once the primary has flushed what the standby's cache lacks.
     * @param ng_id The node group.
     * @param ng_term The primary's term.
     * @param snapshot_ts When the data store had it.
     * @return Whether the data store is open on the newest data.
     */
    virtual bool RequestSyncSnapshot(uint32_t ng_id,
                                     int64_t ng_term,
                                     uint64_t snapshot_ts)
    {
        (void) ng_id;
        (void) ng_term;
        (void) snapshot_ts;
        assert(false);
        return false;
    }

    /**
     * @brief Deletes the snapshots that pushes to backup nodes
     * (PushToBackup()) have made of a node group's data and left behind.
     * @param ng_id The node group, which this node leads.
     * @param snapshot_ts Snapshots from this time on stay.
     */
    virtual void DeleteStandbySnapshotsBefore(uint32_t ng_id,
                                              uint64_t snapshot_ts)
    {
        (void) ng_id;
        (void) snapshot_ts;
    }

    virtual uint64_t CurrentStandbySnapshotTs(uint32_t ng_id)
    {
        (void) ng_id;
        return 0;
    }

    virtual void OnStartFollowing(uint32_t ng_id,
                                  uint32_t leader_node_id,
                                  int64_t term,
                                  int64_t standby_term,
                                  bool resubscribe)
    {
    }

    virtual bool OnLeaderStart(uint32_t ng_id,
                               int64_t term,
                               uint32_t *next_leader_node)
    {
        return true;
    }

    virtual bool OnLeaderStop(uint32_t ng_id, int64_t term)
    {
        return true;
    }

    /**
     * @brief Notifies the store of a node group's leader at a newer term.
     *
     * Called on every node when it learns of a newer leader term
     * (Sharder::UpdateLeader), also when the leader is the same node,
     * whether or not the node is a member of the group. Does nothing by
     * default; a store whose data shards follow the node groups, each hosted
     * by its group's leader, records the shard's host and version.
     *
     * @param ng_id The node group.
     * @param leader_node_id The node now leading it.
     * @param term The node group's leader term of that node, the one
     * number every node derives for the same leadership, so a store that
     * versions its shards by ownership can take it as the shard's version.
     * Calls may arrive in any order; such a store ignores one whose term is
     * below the shard's version, which leaves the newest leader in place.
     */
    virtual void OnLeaderChanged(uint32_t ng_id,
                                 uint32_t leader_node_id,
                                 int64_t term)
    {
        (void) ng_id;
        (void) leader_node_id;
        (void) term;
    }

    virtual std::string SnapshotSyncDestPath() const
    {
        return std::string("");
    }

    virtual void OnShutdown()
    {
    }

    // Restore Tx service cc maps from KV store using pre built tables
    virtual void RestoreTxCache(NodeGroupId cc_ng_id, int64_t cc_ng_term)
    {
        assert(false);
    }

    virtual bool AppendPreBuiltTable(const txservice::TableName &table_name,
                                     const std::string &kv_table_name)
    {
        return true;
    }

protected:
    TxService *tx_service_{nullptr};
};
}  // namespace store
}  // namespace txservice
