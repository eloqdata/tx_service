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

#include <bthread/moodycamelqueue.h>
#include <butil/time.h>
#include <mimalloc-2.1/mimalloc.h>
#if defined(WITH_JEMALLOC)
#include <jemalloc/jemalloc.h>
#endif

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <deque>
#include <functional>
#include <iostream>
#include <iterator>
#include <map>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "catalog_factory.h"
#include "catalog_key_record.h"
#include "cc/non_blocking_lock.h"
#include "cc_entry.h"
#include "cc_map.h"
#include "cc_req_base.h"
#include "cc_req_misc.h"
#include "cc_req_pool.h"
#include "cc_request.pb.h"
#include "cc_stream_sender.h"
#include "ckpt_schedule.h"
#include "error_messages.h"
#include "meter.h"
#include "metrics.h"
#include "range_bucket_key_record.h"
#include "range_record.h"
#include "reader_writer_cntl.h"
#include "sharder.h"
#include "standby.h"
#include "standby_forward_batch.h"
#include "store/data_store_handler.h"
#include "system_handler.h"
#include "tentry.h"
#include "tx_key.h"
#include "tx_service_common.h"

namespace txservice
{
struct TxObject;
class SingleShardScanner;
class CcMapScanner;
class TxProcessor;
class TxService;
class Checkpointer;
class LocalCcShards;
struct StatisticsEntry;
struct CheckDeadLockResult;
struct DefragShardHeapCc;
struct RetryFailedStandbyMsgCc;
struct ShardCleanCc;

namespace remote
{
class CcStreamSender;
};

#define LOCK_VECTOR_SHRINK_THRESHOLD 2u
#define RESIZE_LOCK_LIMIT 3u
#define LOCK_ARRAY_INIT_SIZE 8192u

// store table catalog information in ccshard
class TableCatalog
{
public:
    TableCatalog() : table_catalog_info_(""), table_catalog_version_("")
    {
    }

    // content of table catalog, same as frm file
    std::string table_catalog_info_;
    // catalog version
    std::string table_catalog_version_;
};

struct InitCcmResult
{
    bool success{false};
    CcErrorCode error{CcErrorCode::NO_ERROR};
    const TableSchema *schema{nullptr};
    /** With REQUESTED_TABLE_SCHEMA_MISMATCH, the version of the schema this
     * node has. */
    uint64_t schema_ts{0};

    static InitCcmResult Success(const TableSchema *schema_ptr)
    {
        return InitCcmResult{true, CcErrorCode::NO_ERROR, schema_ptr};
    }

    static InitCcmResult Failure(CcErrorCode error_code)
    {
        return InitCcmResult{false, error_code, nullptr};
    }

    static InitCcmResult Retry()
    {
        return InitCcmResult{};
    }
};

struct TxLockInfo
{
    using uptr = std::unique_ptr<TxLockInfo>;

    /**
     * @brief Whether a write lock on a table of this type holds the
     * checkpoint back.
     *
     * Data tables do: ckpt_ts must stay below every commit still pending
     * (07-durability-and-recovery.md). So do catalog entries: a DDL's catalog
     * write lock orders it against DML, and a checkpoint taken while it is
     * held must stay below it, so that the DDL's log record lands above the
     * log group's min_ckpt_ts_ (EloqDoc's change data capture relies on it;
     * 03-concurrency-control.md). Range, bucket and cluster-config write
     * locks do not: split and migration operations hold them for long
     * stretches, and nothing downstream needs them ordered.
     *
     * @param type The table type of the locked entry.
     * @return True if the write lock must hold the checkpoint back.
     */
    static bool WriteLockHoldsBackCheckpoint(TableType type)
    {
        return type != TableType::RangePartition &&
               type != TableType::RangeBucket &&
               type != TableType::ClusterConfig;
    }

    TxLockInfo() = delete;
    explicit TxLockInfo(int64_t tx_coord_term)
        : tx_coord_term_(tx_coord_term),
          wlock_ts_(0),
          holds_ckpt_wlock_(false),
          last_recover_ts_(0),
          cce_list_(),
          next_(nullptr)
    {
    }

    ~TxLockInfo()
    {
        // Uses the loop to deallocate the list to avoid recursive deallocation
        // and stack overflow.
        while (next_ != nullptr)
        {
            next_ = std::move(next_->next_);
        }
    }

    void Reset(int64_t tx_term)
    {
        tx_coord_term_ = tx_term;
        wlock_ts_ = 0;
        holds_ckpt_wlock_ = false;
        last_recover_ts_ = 0;
        cce_list_.clear();
        next_ = nullptr;
    }

    // tx coordinator's term.
    int64_t tx_coord_term_;
    /**
     * @brief When the tx last acquired a write lock in this shard, on any
     * table; 0 if it never took one.
     *
     * While the tx holds a write lock that counts (holds_ckpt_wlock_),
     * ActiveTxMinTs keeps the checkpoint below this. That is the guarantee;
     * outside the exclusive section the checkpoint may pass the tx. DML
     * chooses its commit timestamp after its last write lock, and each grant
     * forces the commit above the granting shard's clock (last_vali_ts), so
     * for DML this is also the tightest lower bound on the commit. It is the
     * most recent sign that the tx is alive. Also read by ActiveTxMaxTs, by
     * orphan-lock recovery (the log search's lower bound and the
     * committed-write window), and by the checkpoint stall warning. A
     * downgrade leaves it unchanged: it acquires nothing.
     */
    uint64_t wlock_ts_;
    /**
     * @brief Whether the tx holds, in this shard, a write lock that holds the
     * checkpoint back (WriteLockHoldsBackCheckpoint).
     *
     * Set when such a write lock is taken; cleared by OnWriteLockDowngraded
     * once none remains. A tx's locks span many tables, so this is decided
     * per write lock, from the locked entry's table.
     */
    bool holds_ckpt_wlock_;
    // The last time when the tx is recovered or the tx acquired the latest
    // lock. Gates CheckRecoverTx to once per tx per 5s. The ctor/Reset zero
    // is never observable: UpsertLockHoldingTx — the only path that puts an
    // entry into lock_holding_txs_ — stamps this with Now() on every call,
    // including entry creation, so the gate runs from acquisition time.
    uint64_t last_recover_ts_;
    // A list of cc entries on which the tx has acquired write/read locks.
    absl::flat_hash_set<LruEntry *> cce_list_;

    std::unique_ptr<TxLockInfo> next_{nullptr};
};

#if defined(WITH_JEMALLOC)
class JemallocArenaSwitcher
{
public:
    explicit JemallocArenaSwitcher() = default;

    static bool ReadCurrentArena(uint32_t &current_arena)
    {
        size_t sz = sizeof(uint32_t);
        if (mallctl("thread.arena", &current_arena, &sz, nullptr, 0) != 0)
        {
            LOG(FATAL) << "Failed to read current arena";
            return false;
        }

        return true;
    }

    static bool SwitchToArena(uint32_t arena)
    {
        if (mallctl(
                "thread.arena", nullptr, nullptr, &arena, sizeof(uint32_t)) !=
            0)
        {
            LOG(FATAL) << "Failed to switch arena " << arena;
            return false;
        }

        return true;
    }
};
#endif

class CcShardHeap
{
    static constexpr double high_water = 0.8;
    static constexpr double utilization = 0.8;
    /**
     * Headroom an eviction pass works towards once it has started: the
     * cleaner keeps evicting until this fraction of the limit is free, so the
     * requests it releases have room, and stops evicting above it.
     */
    static constexpr double clean_target_free_ratio = 0.05;

public:
    CcShardHeap(CcShard *cc_shard, size_t limit);
    ~CcShardHeap();

    // Set this heap_ as the default heap for the current thread.
    // return the previous default heap.
    mi_heap_t *SetAsDefaultHeap();

    uint32_t SetAsDefaultArena();

    /**
     * @brief Whether the heap is at its limit, counting reserved bytes as
     * used.
     *
     * A reservation is memory promised to a write whose payload is installed
     * later (TryReserve()); every admission decision treats it as allocated,
     * so a reservation and an allocation are refused by the same test. The
     * output parameters report the allocator's own figures, without the
     * reservations, for callers that measure physical reclamation.
     * @param[out] alloc Bytes the allocator reports as allocated, if not null.
     * @param[out] commit Bytes the allocator reports as committed, if not
     * null.
     * @return True when allocated plus reserved bytes reach the limit, or,
     * with defragmentation enabled, when committed bytes exceed it.
     */
    bool Full(int64_t *alloc = nullptr, int64_t *commit = nullptr) const;

    /**
     * @brief Charges @p bytes to the reservation ledger if they fit.
     *
     * Admitted when the allocator's allocated bytes plus the outstanding
     * reservations plus @p bytes stay within the limit, and the
     * defragmentation condition of Full() does not hold. A refusal leaves the
     * ledger unchanged. Admitted or refused, a non-zero request also starts
     * defragmentation when the heap is fragmented
     * (StartDefragmentIfNeeded()). Must run on the owning shard.
     * @param bytes The payload estimate to reserve; zero always succeeds and
     * changes nothing.
     * @return True when the bytes were charged.
     */
    bool TryReserve(size_t bytes);

    /**
     * @brief Returns @p bytes previously charged through TryReserve().
     *
     * Underflow is an accounting error: the ledger is clamped at zero and the
     * mismatch is asserted in debug builds rather than wrapped. Must run on
     * the owning shard.
     * @param bytes The charge to return.
     */
    void ReleaseReservation(size_t bytes);

    /**
     * @brief Outstanding reserved bytes. Read under the shard ownership
     * contract: from the owning shard, or through shard-executed work.
     * @return The ledger value.
     */
    size_t ReservedBytes() const
    {
        return reserved_bytes_;
    }

    /**
     * @brief The allocator's allocated figure alone, without reservations.
     *
     * For the cleaner's productivity measure and for diagnostics; admission
     * decisions use Full() or TryReserve().
     * @return Allocated bytes as the allocator reports them, or a negative
     * value when the statistics are unavailable.
     */
    int64_t PhysicalAllocated() const;

    bool NeedCleanShard(int64_t &alloc, int64_t &commit) const;

    /**
     * @brief Whether allocated memory is still above the eviction target.
     *
     * Full() is the hard limit at which requests park; this is the lower
     * target an eviction pass works towards once started. A pass may end
     * short of it when no more entries are evictable.
     * @param alloc Bytes currently allocated from this heap.
     * @return True while less than clean_target_free_ratio of the limit is
     * free.
     */
    bool NeedMoreCleaning(int64_t alloc) const
    {
        return alloc > CleanTarget();
    }

    /**
     * @brief The eviction target: once the heap is full, its allocated memory
     * stays between this and the limit.
     * @return The target in bytes.
     */
    int64_t CleanTarget() const
    {
        return static_cast<int64_t>(memory_limit_ *
                                    (1.0 - clean_target_free_ratio));
    }

    /**
     * @brief Whether the given allocator figures call for defragmentation.
     *
     * The heap is fragmented when committed memory is above high_water of the
     * limit while no more than utilization of it is allocated. Always false
     * with jemalloc, which this heap cannot defragment.
     * @param allocated Bytes the allocator reports as allocated.
     * @param committed Bytes the allocator reports as committed.
     * @return True when the figures meet the condition.
     */
    bool IsFragmented(int64_t allocated, int64_t committed) const;

    /**
     * @brief Starts defragmentation if it is enabled, the given figures call
     * for it (IsFragmented()) and none is running (AsyncDefragment()).
     *
     * Called wherever a request asks the heap for memory, with the figures
     * the caller has just read for its own capacity check: entry admission
     * in the cc map, and payload reservation (TryReserve()). Must run on the
     * owning shard.
     * @param allocated Bytes the allocator reports as allocated.
     * @param committed Bytes the allocator reports as committed.
     * @return True if this call started defragmentation.
     */
    bool StartDefragmentIfNeeded(int64_t allocated, int64_t committed);

    mi_heap_t *Heap() const
    {
        return heap_;
    }

    uint32_t ArenaId() const
    {
        return arena_id_;
    }

    size_t Threshold() const
    {
        return memory_limit_;
    }

    // Perform defragmentation asynchronously.
    bool AsyncDefragment();

    bool IsDefragHeapCcOnFly() const
    {
        return defrag_heap_cc_on_fly_;
    }

    void SetDefragHeapCcOnFly(bool on_fly)
    {
        defrag_heap_cc_on_fly_ = on_fly;
    }

    size_t MemoryLimit() const
    {
        return memory_limit_;
    }

private:
    /**
     * @brief Reads the allocator's figures for this heap.
     * @param[out] alloc Allocated bytes.
     * @param[out] commit Committed bytes.
     */
    void AllocatorStats(int64_t &alloc, int64_t &commit) const;

    CcShard *cc_shard_{nullptr};
    mi_heap_t *heap_{nullptr};
    const size_t memory_limit_{0};
    size_t last_failed_collect_ts_{0};
    /**
     * Bytes promised to writes whose payloads are not installed yet: the sum
     * of the charges owned by pending acquire requests and by granted write
     * locks on this shard. Written only by the owning shard.
     */
    size_t reserved_bytes_{0};

    // defrag heap cc for this shard
    std::unique_ptr<DefragShardHeapCc> defrag_heap_cc_{nullptr};
    // indicating the per shard defrag heap cc is on fly
    bool defrag_heap_cc_on_fly_{false};

    uint32_t arena_id_{0};
};

class CcShard
{
public:
    CcShard() = delete;
    CcShard(const CcShard &other) = delete;
    ~CcShard();

    CcShard(uint16_t core_id,
            uint32_t core_cnt,
            uint32_t node_memory_limit_mb,
            bool realtime_sampling,
            uint32_t native_ng_id,
            LocalCcShards &local_shards,
            CatalogFactory *catalog_factory[6],
            SystemHandler *system_handler,
            std::unordered_map<uint32_t, std::vector<NodeConfig>> *ng_configs,
            uint64_t cluster_config_version,
            metrics::MetricsRegistry *metrics_registry = nullptr,
            metrics::CommonLabels common_labels = {},
            uint32_t range_slice_memory_limit_percent = 10,
            uint64_t dirty_memory_size_threshold_mb = 0);

    void Init();

    /**
     * @brief Returns the cc map at this shard given the table name and the cc
     * node group.
     *
     * @param table_name The table name.
     * @param node_group The ID of the cc node group.
     * @return CcMap* The pointer to the cc map.
     */
    CcMap *GetCcm(const TableName &table_name, uint32_t node_group);

    /**
     * Returns the same as GetCcm() for the catalog table, without a lookup for
     * the shard's own cc node group.
     *
     * @param node_group The ID of the cc node group.
     * @return The catalog's cc map.
     */
    CcMap *GetCatalogCcm(uint32_t node_group)
    {
        return IsNative(node_group) ? native_catalog_ccm_
                                    : GetCcm(catalog_ccm_name, node_group);
    }

    /**
     * @brief Starts loading a range's size from the data store
     * (FetchTableRangeSizeCc). If this node does not have the range, loads
     * the table's ranges, which carry its size.
     * @param table_name The data table (owned by its cc map).
     * @param partition_id The range id.
     * @param cc_ng_id The cc node group that owns the range.
     * @param cc_ng_term The node group's leader term.
     */
    void FetchTableRangeSize(const TableName &table_name,
                             int32_t partition_id,
                             NodeGroupId cc_ng_id,
                             int64_t cc_ng_term);

    void AdjustDataKeyStats(const TableName &table_name,
                            int64_t size_delta,
                            int64_t dirty_delta);

    std::pair<size_t, size_t> GetDataKeyStats() const;

    /**
     * @brief What the checkpointer has to know of this shard's unsaved keys to
     * decide when the next checkpoint starts. For the shard's thread.
     * @return The numbers now, of the data tables of all node groups; all 0
     * without a heap of its own.
     */
    UnsavedKeys GetUnsavedKeys() const;

    void InitializeShardHeap()
    {
        if (shard_heap_thread_id_ == 0)
        {
            shard_heap_thread_id_ = mi_thread_id();
        }

        if (!shard_heap_)
        {
            shard_heap_ =
                std::make_unique<CcShardHeap>(this, memory_limit_ * 0.9);
        }

        if (!shard_data_sync_scan_heap_)
        {
            // 10% of the shard heap is reserved for ckpt
            // The distribution of ckpt memory
            // 25% for data sync scan cc
            // 75% for flush data task
            shard_data_sync_scan_heap_ =
                std::make_unique<CcShardHeap>(this, memory_limit_ * 0.1 * 0.25);
        }

        if (!ckpt_heap_)
        {
            ckpt_heap_ = std::make_unique<CcShardHeap>(
                this, std::numeric_limits<int64_t>::max());
        }
    }

    void OverrideHeapThread()
    {
        mi_override_thread(shard_heap_thread_id_);
    }

    mi_threadid_t GetShardHeapThreadId()
    {
        return shard_heap_thread_id_;
    }

    CcShardHeap *GetShardHeap()
    {
        return shard_heap_.get();
    }

    CcShardHeap *GetShardDataSyncScanHeap()
    {
        return shard_data_sync_scan_heap_.get();
    }

    /**
     * @brief The heap for the records that checkpoint scans of
     * hash-partitioned tables export on this core.
     *
     * Each core has its own, so that a scan can allocate without a lock. The
     * core also frees the records, when it marks their entries as saved
     * (UpdateCceCkptTsCc). Other threads may free, but only little: the core's
     * next allocation takes back all they have freed, about 50 us per MB. The
     * heap has no limit of its own, LocalCcShards::DataSyncMemoryController
     * limits what all cores allocate.
     * @return The heap.
     */
    CcShardHeap *GetCkptHeap()
    {
        return ckpt_heap_.get();
    }

    /**
     * @brief Puts a cc request into the shard's request queue to be processed.
     *
     * @param thd_id The thread ID of the producer sending the cc request.
     * Providing the thread ID helps reduce contention, as internally the
     * concurrent queue uses it to dispatch the request to an internal storage
     * allocated for the thread.
     * @param req The pointer to the cc request. The request is either owned by
     * a resource pool or a stack object whose owner thread is blocking on the
     * request.
     */
    void Enqueue(uint32_t thd_id, CcRequestBase *req);

    void Enqueue(uint32_t thd_id, uint32_t shard_code, CcRequestBase *req);

    /**
     * @brief Parks a request that found the shard heap full and schedules the
     * cleaner if it is idle.
     *
     * Counts the park so the cleaner can tell that a request found the heap at
     * its limit after its last release, whoever parked (see
     * MemoryParkCount()). A cleaner that is
     * already sweeping or deferred is left alone: the request joins the wait
     * list and the pass or retry in progress covers it. A request parking for
     * the first time since it was taken into use is stamped with the node's
     * concluded checkpoint cycle count (CcRequestBase::MemoryParkStamp());
     * the stamp survives release and re-park so the cleaner can tell how many
     * cycles the request has been waiting. Must run on the owning shard.
     *
     * On a standby, the writes the primary forwarded hold memory while they
     * wait. When they come to hold FLAGS_standby_parked_write_limit_percent of
     * the shard's memory limit, the standby subscribes again
     * (ResubscribeToPrimary()), which drops them.
     * @param req The pointer to the cc request.
     */
    void EnqueueWaitListIfMemoryFull(CcRequestBase *req);
    /**
     * @brief Dequeue cc requests from the shard's request wait list to process.
     * @param deque_all If true, dequeue all the requests in the wait list.
     * @return True if the wait list is empty, false otherwise.
     */
    bool DequeueWaitListAfterMemoryFree(bool deque_all = false);
    /**
     * @brief Rejects parked requests that may not keep waiting, with
     * OUT_OF_MEMORY.
     *
     * Each request's CcRequestBase::MemoryWaitPolicy() decides. A
     * MemoryWait::kFailFast request is rejected when @p reject_fail_fast is
     * set, which the cleaner does at the end of a pass that is full or freed
     * nothing. A MemoryWait::kFailFast or MemoryWait::kBounded request that
     * has stayed parked across FLAGS_shard_memory_wait_ckpt_cycles concluded
     * checkpoint cycles is rejected regardless: a cycle is a flush or the
     * finding that nothing can be flushed, so the request has had that many
     * chances and whatever holds the memory it needs is held by transactions
     * that are not finishing. A MemoryWait::kUnbounded request (log replay, a
     * write forwarded to a standby) is never rejected. Each rejected request
     * is unlinked before its abort hook runs, since that hook may free it.
     *
     * A MemoryWait::kOverLimit request is not rejected either: once one has
     * waited that many cycles, all of them are released to exceed the limit
     * (LetReplayExceedMemoryLimit()).
     * Must run on the owning shard.
     * @param reject_fail_fast Whether MemoryWait::kFailFast requests are
     * rejected on this call regardless of how long they have waited.
     */
    void AbortRequestsAfterMemoryFree(bool reject_fail_fast = true);

    /**
     * @brief Whether a request that first parked for memory at @p stamp has
     * stayed parked across FLAGS_shard_memory_wait_ckpt_cycles concluded
     * checkpoint cycles.
     *
     * The one statement of the cycle bound, for the cleaner
     * (AbortRequestsAfterMemoryFree()) and for a request that applies the
     * bound to the requests waiting on it (FetchRecordCc). It does not look
     * at the request's wait policy; the caller does.
     * @param stamp CcRequestBase::MemoryParkStamp() of the request.
     * @return False when the request never parked (stamp 0) or the bound is
     * disabled (the flag is 0).
     */
    bool MemoryWaitCyclesExhausted(uint64_t stamp) const;

    /**
     * @brief Whether the log replay of an object table may use memory now
     * although the shard heap is full.
     *
     * Ends the permission once the heap is below its limit again. Must run on
     * the owning shard.
     * @return true while the heap is at its limit and the room that
     * LetReplayExceedMemoryLimit() granted above it is not used up.
     */
    bool ReplayMayExceedMemoryLimit();

    size_t WaitListSizeForMemory();

    /**
     * @brief Takes a request off the memory wait list, and what it holds off
     * ParkedBytes().
     *
     * Every request leaves the list through here, before it is re-enqueued,
     * aborted or freed. Must run on the owning shard.
     * @param req A request on the list.
     */
    void UnlinkParkedRequest(CcRequestBase *req);

    /**
     * @brief Schedules the cleaner unless it is already in use.
     *
     * In use covers queued, executing and deferred (see DeferCleanPass()). In
     * all three cases the pass or retry already pending sees the current
     * state when it runs, so nothing is recorded. Must run on the owning
     * shard.
     */
    void WakeUpShardCleanCc();

    /**
     * @brief Number of requests parked for memory since the shard started.
     *
     * Every park is a request that found the heap at the hard limit. The
     * cleaner snapshots the count when it releases a batch; a later change
     * means a request hit the limit after that release, whether one of the
     * released ones or a new one, which is the only distinction it needs.
     * @return The monotonically increasing park count.
     */
    uint64_t MemoryParkCount() const
    {
        return memory_park_count_;
    }

    /**
     * @brief Consumes the mark left by a flush or split that completed while
     * an eviction pass was running.
     *
     * The pass in progress is not rewound. It finishes without asking for a
     * checkpoint, then runs once more from the LRU head to reach entries the
     * flush made evictable behind its cursor; that pass decides whether to
     * ask. The cleaner also clears the mark when it starts a pass, since a new
     * pass visits every page anyway.
     * @return Whether such a completion was recorded.
     */
    bool TakeCleanRescanRequest()
    {
        return std::exchange(clean_rescan_requested_, false);
    }

    /**
     * @brief Defers the cleaner's next pass after one that ended with
     * requests still parked and nothing more it could evict.
     *
     * The cleaner stays in use, so parkers only join the wait list. The timer
     * thread enqueues it again once the deadline passes
     * (FireCleanRetryIfDue()), or a flush or split completion does so earlier
     * (OnDirtyDataFlushed()). Must run on the owning shard.
     * @param productive Whether the pass reclaimed at least
     * FLAGS_shard_clean_release_kb over the whole pass (see
     * ShardCleanCc::Execute()). A pass under that found almost nothing
     * evictable and doubles the delay up to kCleanRetryMaxBackoff steps; one
     * at or above it resets the delay to the base.
     */
    void DeferCleanPass(bool productive);

    /**
     * @brief Clears the retry backoff when the cleaner goes idle.
     *
     * The backoff paces the retries of one episode of memory pressure. Once a
     * pass ends with nothing parked that episode is over, so the next one
     * starts from the base delay instead of inheriting a stale 1.6 s. Must
     * run on the owning shard.
     */
    void ResetCleanBackoff()
    {
        clean_backoff_ = 0;
    }

    /**
     * @brief Enqueues the deferred cleaner once its deadline has passed.
     *
     * Called from the LocalCcShards timer thread on every tick. Claiming the
     * deadline with a compare-and-swap keeps exactly one retry outstanding:
     * whichever of this and OnDirtyDataFlushed() clears it enqueues the
     * cleaner, and the other does nothing.
     * @param now_us Current steady-clock time in microseconds.
     */
    void FireCleanRetryIfDue(uint64_t now_us);

    /**
     * @brief Wakes the cleaner for state that just became evictable: a
     * checkpoint flush on this shard or a committed range split.
     *
     * A deferred cleaner runs now with its backoff reset. A cleaner that is
     * queued or mid-pass is marked to run one more pass after the current
     * one. An idle one has nothing parked and is left alone. Must run on the
     * owning shard.
     */
    void OnDirtyDataFlushed();

    /**
     * @brief Has the cleaner look at every request parked for memory and
     * release those that can finish without any
     * (CcRequestBase::FinishesWithoutMemory()).
     *
     * For a change that decides this for many parked requests at once: a
     * checkpoint that covers forwarded writes, the end of a subscription, or
     * a standby becoming the leader. The memory such requests hold may be what
     * keeps the heap full, so they are released whatever its state. Also
     * wakes the cleaner like OnDirtyDataFlushed(), since the same changes make
     * entries evictable. Must run on the owning shard.
     */
    void RecheckParkedRequests();

    /**
     * @brief Looks at the next few parked requests of a recheck and releases
     * those that can finish without memory.
     *
     * Called by the cleaner until it returns false. Looking at a bounded
     * number per call keeps the shard responsive with a long wait list.
     * @return Whether parked requests are left to look at.
     */
    bool ReleaseParkedNeedingNoMemory();

    /**
     * @brief The memory held by the requests that are parked for memory
     * (CcRequestBase::ParkedBytes()).
     * @return Bytes.
     */
    size_t ParkedBytes() const
    {
        return parked_bytes_;
    }

    /**
     * @brief Deadline of the deferred retry.
     * @return Steady-clock microseconds, 0 when no retry is pending.
     */
    uint64_t CleanRetryDeadline() const
    {
        return clean_retry_deadline_.load(std::memory_order_acquire);
    }

    /**
     * @brief Consecutive unproductive passes, capped at kCleanRetryMaxBackoff.
     * @return The current backoff step.
     */
    uint8_t CleanBackoff() const
    {
        return clean_backoff_;
    }

    /**
     * @brief Puts a cc request into the shard's request queue to be processed.
     *
     * @param req The pointer to the cc request.
     */
    void Enqueue(CcRequestBase *req);

    /**
     * @brief Puts a cc request into the shard's low priority request queue to
     * be processed. This API is specifically for background job requests.
     *
     * @param thd_id The thread ID of the producer sending the cc request.
     * @param req The pointer to the cc request.
     */
    void EnqueueLowPriorityCcRequest(uint32_t thd_id, CcRequestBase *req);

    /**
     * @brief Puts a cc request into the shard's low priority request queue to
     * be processed. This API is specifically for background job requests.
     *
     * @param req The pointer to the cc request.
     */
    void EnqueueLowPriorityCcRequest(CcRequestBase *req);

    void AbortCcRequests(std::vector<CcRequestBase *> &&reqs,
                         CcErrorCode err_code);

    bool IsIdle()
    {
        return cc_queue_size_.load(std::memory_order_relaxed) == 0 &&
               low_priority_cc_queue_size_.load(std::memory_order_relaxed) ==
                   0 &&
               lazy_free_queue_size_.load(std::memory_order_relaxed) == 0;
    }

    size_t ProcessRequests();

    size_t ProcessLowPriorityRequests();

    void EnqueueLazyFree(std::unique_ptr<TxObject> obj);

    size_t ProcessLazyFreeQueue();

    /**
     * @brief Find an available TEntry in tranaction array and initialize it.
     *
     * The caller forms the transaction number from the entry's identity and
     * the coordinator's global core id (TEntry::GetTxId).
     *
     * @param term The node group's term.
     * @param read_snapshot Whether the transaction reads a snapshot at its
     * start timestamp (snapshot isolation): its start timestamp is then no
     * older than the wall clock, which also advances the timestamp base.
     * @return The transaction's entry.
     */
    TEntry &NewTx(int64_t term, bool read_snapshot = false);

    /**
     * @brief Find an available NonBlockingLock in lock array and initialize it.
     *
     */
    KeyGapLockAndExtraData *NewLock(CcMap *ccm, LruPage *page, LruEntry *entry);

    TEntry *LocateTx(const TxId &tx_id);

    /**
     * @brief Given the tx number, returns the tx entry that describes the tx
     * status.
     *
     * @param tx_number
     * @return TEntry* The pointer to the tx entry.
     */
    TEntry *LocateTx(TxNumber tx_number);

    /**
     * Clean ccentry through the lru list
     * @return A pair, of which the first is the clean count, the second is
     * whether reach to the end of the lru list.
     */
    std::pair<size_t, bool> Clean();

    bool FlushEntryForTest(
        std::unordered_map<std::string_view,
                           std::vector<std::unique_ptr<FlushTaskEntry>>>
            &flush_task_entries,
        bool only_archives);

    /**
     * @brief Notify the checkpoint thread to do checkpoint.
     * @param request_ckpt If true, request a new checkpoint. If false, just
     * notify the checkpoint thread to check whether there is a pending
     * checkpoint request.
     * @param reason Diagnostic label forwarded to the checkpointer; consumed
     * synchronously and ignored when request_ckpt is false.
     */
    void NotifyCkpt(bool request_ckpt = true,
                    const char *reason = "explicit_request");

    /**
     * @brief Speeds up the writes of the running checkpoint
     * (Checkpointer::HurryCkpt()).
     * @param reason Why, for the server log.
     */
    void HurryCkpt(const char *reason);

    /**
     * @brief Whether a data sync operation of any origin, for any node group,
     * is running on this node (Checkpointer::IsOngoingDataSync()).
     * @return false for a shard without a checkpointer (ckpter_ is set by the
     * checkpointer's constructor).
     */
    bool IsOngoingDataSync() const;

    /**
     * @brief Dispatch heavy cpu-bound task, e.g. StoreRange::LoadSlice().
     * @param cc_shard_idx Execute the task on which cc_shard.
     * @param task A cpu-bound task.
     */
    void DispatchTask(uint16_t cc_shard_idx,
                      std::function<bool(CcShard &)> task);

    /**
     * @brief Get the number of ccentries in this ccshard
     *
     */
    size_t Size() const
    {
        return size_;
    }

    uint16_t LocalCoreId() const
    {
        return core_id_;
    }

    uint32_t GlobalCoreId(NodeGroupId ng_id) const
    {
        // The global core ID is a combination of node group ID and the local
        // core ID.
        return (ng_id << 10) | core_id_;
    }

    uint64_t Now() const;
    uint64_t NowInMilliseconds() const;
    void UpdateTsBase(uint64_t ts);

    size_t QueueSize()
    {
        return cc_queue_size_.load(std::memory_order_relaxed);
    }

    size_t LowPriorityQueueSize()
    {
        return low_priority_cc_queue_size_.load(std::memory_order_relaxed);
    }

    CatalogFactory *GetCatalogFactory(TableEngine table_engine)
    {
        return catalog_factory_[static_cast<int>(table_engine) - 1];
    }

    CacheEvictPolicy GetCacheEvictPolicy() const;

    uint64_t LargeObjThresholdBytes() const;

    /**
     * Insert page at the end of the lru list as the most-recently accessed
     * page.
     * @param page
     */
    void UpdateLruList(LruPage *page, bool is_emplace);

    /**
     * Detaches the page from the double linked list. This function is invoked
     * in UpdateLruList or when the cc page is to be kicked out.
     * @param page
     */
    void DetachLru(LruPage *page);

    /**
     * Replace the old page with new page in Lru list
     */
    void ReplaceLru(LruPage *old_page, LruPage *new_page);

    TxLockInfo *UpsertLockHoldingTx(TxNumber txn,
                                    int64_t tx_term,
                                    LruEntry *cce_ptr,
                                    bool is_key_write_lock,
                                    NodeGroupId cc_ng_id,
                                    TableType table_type);

    void DeleteLockHoldingTx(TxNumber txn,
                             LruEntry *cce_ptr,
                             NodeGroupId cc_ng_id);

    /**
     * @brief Called after the tx's write lock on an entry was downgraded to a
     * write intent, so the lock stops holding the checkpoint back.
     *
     * Clears the tx's holds_ckpt_wlock_ unless another write lock of the tx
     * in this shard still counts (TxLockInfo::WriteLockHoldsBackCheckpoint).
     * A later upgrade of the intent back to a write lock sets it again and
     * moves wlock_ts_ to the upgrade time. The downgrade itself leaves
     * wlock_ts_ alone.
     *
     * @param txn The tx whose write lock was downgraded.
     * @param cc_ng_id The node group of the entry.
     * @param table_type The table type of the entry's cc map.
     */
    void OnWriteLockDowngraded(TxNumber txn,
                               NodeGroupId cc_ng_id,
                               TableType table_type);

    void DropLockHoldingTxs(NodeGroupId cc_ng_id);

    void VerifyOrphanLock(NodeGroupId cc_ng_id, TxNumber txn)
    {
        auto locks_it = lock_holding_txs_.find(cc_ng_id);
        if (locks_it == lock_holding_txs_.end())
        {
            return;
        }

        auto tx_it = locks_it->second.find(txn);
        if (tx_it != locks_it->second.end())
        {
            LOG(ERROR) << "txn #" << txn
                       << " has orphan lock(s) after finishing.";
            assert("Orphan lock detected.");
        }
    }

    /**
     * @brief When a tx fails to acquire a lock, it invokes this method to check
     * how long the conflicting tx has been holding the lock. If the conflicting
     * tx has been holding the lock for an extended period of time, tries to
     * recover the conflicting tx.
     *
     * @param txn Tx number of the conflicting tx
     * @param cc_ng_id ID of the cc node group in which the conflict happens
     * @param cc_ng_term Leader term of the cc node group
     */
    void CheckRecoverTx(TxNumber txn, uint32_t cc_ng_id, int64_t cc_ng_term);

    /**
     * @brief Once per tx per 5s: reconciles the tx's registry entry with the
     * actual lock state in place — references whose lock no longer lists
     * the tx are removed immediately (the check is one SearchLock; such a
     * mismatch is a leak by invariant) — and, if real locks remain, starts
     * orphan-lock recovery: a RecoverDeadTxCc probe for locally-coordinated
     * txs, the log-consulting path for remote ones.
     *
     * @return True when the repair emptied the entry; the caller must
     * recycle and erase it (this function cannot: ActiveTxMinTs calls it
     * while iterating lock_holding_txs_).
     */
    bool CheckRecoverTx(TxNumber txn,
                        TxLockInfo &lk_info,
                        uint32_t cc_ng_id,
                        int64_t cc_ng_term);

    void ClearTx(TxNumber txn);

    /**
     * @brief Resolve phase of RecoverDeadTxCc, reached when the tx's owner
     * shard reported a non-alive verdict. Runs on the shard holding the
     * locks, against freshly-read state.
     *
     * @param verdict The owner shard's finding, which decides how write
     * locks are handled:
     * - Verdict::Dead — the owner will never run post-processing again (its
     *   TEntry slot has been reused, or it is resident as Aborted/Finished;
     *   post-processing always completes before either can happen). No code
     *   path remains that would install pending values or release these
     *   locks, so on non-meta tables without a data WAL the write locks are
     *   abort-cleared here.
     * - Verdict::Committed — the commit is decided but post-processing may
     *   still be running, and post-processing is what installs each pending
     *   value and then releases its write lock. Write locks are therefore
     *   left to it, unless committed_write_recover_window_seconds has
     *   passed since the tx's latest write-lock grant in this shard
     *   (@p wlock_ts; a wedged post-processing;
     *   the pending write is then treated as lost per the no-WAL contract).
     *
     * Independent of the verdict: read locks, read intents and data write
     * intents are released (none guard a pending value; the owner's own
     * release, if any, is an idempotent no-op); write locks under a data
     * WAL and all meta write locks/intents are handed to the log-consulting
     * recovery path (Sharder::RecoverTx), which determines the outcome from
     * the log and replays committed records before releasing. References
     * whose lock no longer lists the tx are removed as in CheckRecoverTx.
     */
    void RecoverDeadTxLocks(TxNumber txn,
                            NodeGroupId cc_ng_id,
                            int64_t cc_ng_term,
                            int64_t tx_coord_term,
                            uint64_t wlock_ts,
                            RecoverDeadTxCc::Verdict verdict);

    uint64_t ActiveTxMinTs(NodeGroupId cc_ng_id,
                           TxNumber *pinning_txn,
                           uint64_t *pinning_wlock_ts)
    {
        uint64_t min_ts = UINT64_MAX;

        int64_t cc_ng_term = Sharder::Instance().LeaderTerm(cc_ng_id);
        if (cc_ng_term < 0)
        {
            cc_ng_term = Sharder::Instance().StandbyNodeTerm();
        }

        auto it = lock_holding_txs_.find(cc_ng_id);
        if (it != lock_holding_txs_.end())
        {
            for (auto tx_it = it->second.begin(); tx_it != it->second.end();)
            {
                // Repairs stale registry references in place and launches
                // orphan-lock recovery for locks that are really held. A
                // true return means the entry emptied out and must be
                // erased here: the callee cannot erase while this loop
                // iterates the map. An erased entry stops contributing to
                // the checkpoint watermark immediately.
                if (CheckRecoverTx(
                        tx_it->first, *tx_it->second, cc_ng_id, cc_ng_term))
                {
                    RecycleTxLockInfo(std::move(tx_it->second));
                    auto next_it = std::next(tx_it);
                    it->second.erase(tx_it);
                    tx_it = next_it;
                    continue;
                }

                // Only data-table and catalog write locks count; see
                // TxLockInfo::WriteLockHoldsBackCheckpoint.
                const TxLockInfo &lk_info = *tx_it->second;
                if (lk_info.holds_ckpt_wlock_ && lk_info.wlock_ts_ - 1 < min_ts)
                {
                    assert(lk_info.wlock_ts_ != 0);
                    min_ts = lk_info.wlock_ts_ - 1;
                    *pinning_txn = tx_it->first;
                    *pinning_wlock_ts = lk_info.wlock_ts_;
                }

                ++tx_it;
            }
        }

        if (min_ts == UINT64_MAX)
        {
            // When there is no active tx, since the local ts base is only
            // synced with the clock in every 2 sec, the local ts may fall a
            // little far behind. Re-synced the ts base with the clock to choose
            // an update-to-date ts for checkpoint.
            using namespace std::chrono_literals;

            uint64_t clock_ts =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::system_clock::now().time_since_epoch())
                    .count();

            uint64_t tsb = Now();
            uint64_t max_ts = std::max(tsb, clock_ts);
            UpdateTsBase(max_ts);

            // need to return max_ts - 1 at here, since lock_holding_txs_'s
            // timestamp is read from ts_base_ which could be the same as
            // max_ts. max_ts is possible to be assigned to last_ckpt_ts, while
            // the next ckpt_ts could be read from lock_holding_txs_. Hence it
            // would be possible to trigger assert(ckpt_ts >= last_ckpt_ts_); if
            // we return max_ts directly.
            min_ts = max_ts - 1;
        }

        TryResizeLockArray();

        return min_ts;
    }

    uint64_t ActiveTxMaxTs(NodeGroupId cc_ng_id) const
    {
        uint64_t max_ts = 0;
        auto it = lock_holding_txs_.find(cc_ng_id);
        if (it != lock_holding_txs_.end())
        {
            for (const auto &tx_pair : it->second)
            {
                if (tx_pair.second->holds_ckpt_wlock_)
                {
                    max_ts = std::max(max_ts, tx_pair.second->wlock_ts_);
                }
            }
        }
        return max_ts;
    }

    /**
     * Try to reduce the size of lock array if it becomes sparse.
     *
     */
    void TryResizeLockArray();

    std::pair<bool, const CatalogEntry *> CreateCatalog(
        const TableName &table_name,
        NodeGroupId cc_ng_id,
        const std::string &catalog_image,
        uint64_t commit_ts);

    CatalogEntry *CreateDirtyCatalog(const TableName &table_name,
                                     NodeGroupId cc_ng_id,
                                     const std::string &catalog_image,
                                     uint64_t commit_ts);

    void UpdateDirtyCatalog(const TableName &table_name,
                            const std::string &catalog_image,
                            CatalogEntry *catalog_entry);

    std::pair<bool, const CatalogEntry *> CreateReplayCatalog(
        const TableName &table_name,
        NodeGroupId cc_ng_id,
        const std::string &old_schema_image,
        const std::string &new_schema_image,
        uint64_t old_schema_ts,
        uint64_t dirty_schema_ts);

    CatalogEntry *GetCatalog(const TableName &table_name, NodeGroupId cc_ng_id);

    /**
     * @brief Initialize table_ranges_ in local_cc_shard based on the
     * InitRangeEntry. StoreRange and StoreSlice will also be initialized if the
     * range belongs to this ng.
     *
     * @param table_name
     * @param init_ranges
     * @param ng_id
     * @param fully_cached If range is already fully cached. This will affect
     * the StoreSlice status of the created range. Currently set to true on
     * table create so that we don't need to visit data store once when reading
     * a just created table.
     */
    void InitTableRanges(const TableName &table_name,
                         std::vector<InitRangeEntry> &init_ranges,
                         const NodeGroupId ng_id,
                         bool fully_cached = false);

    std::map<TxKey, TableRangeEntry::uptr> *GetTableRangesForATable(
        const TableName &range_table_name, const NodeGroupId ng_id);

    TableRangeEntry *GetTableRangeEntry(const TableName &table_name,
                                        const NodeGroupId ng_id,
                                        const TxKey &key);

    const TableRangeEntry *GetTableRangeEntry(const TableName &table_name,
                                              const NodeGroupId ng_id,
                                              int32_t range_id);

    const TableRangeEntry *GetTableRangeEntryNoLocking(
        const TableName &table_name, const NodeGroupId ng_id, const TxKey &key);

    bool CheckRangeVersion(const TableName &table_name,
                           const NodeGroupId ng_id,
                           int32_t range_id,
                           uint64_t range_version);

    uint64_t CountRanges(const TableName &table_name,
                         const NodeGroupId ng_id,
                         const NodeGroupId key_ng_id);

    uint64_t CountRangesLockless(const TableName &table_name,
                                 const NodeGroupId ng_id,
                                 const NodeGroupId key_ng_id);

    uint64_t CountSlices(const TableName &table_name,
                         const NodeGroupId ng_id,
                         const NodeGroupId local_ng_id) const;

    void CleanTableRange(const TableName &table_name, const NodeGroupId ng_id);

    std::pair<std::shared_ptr<Statistics>, bool> InitTableStatistics(
        TableSchema *table_schema, NodeGroupId ng_id);

    std::pair<std::shared_ptr<Statistics>, bool> InitTableStatistics(
        TableSchema *table_name,
        TableSchema *dirty_table_schema,
        NodeGroupId ng_id,
        std::unordered_map<TableName, std::pair<uint64_t, std::vector<TxKey>>>
            sample_pool_map);

    StatisticsEntry *GetTableStatistics(const TableName &table_name,
                                        NodeGroupId ng_id);

    const StatisticsEntry *LoadRangesAndStatisticsNx(
        const TableSchema *curr_schema,
        NodeGroupId cc_ng_id,
        int64_t cc_ng_term,
        CcRequestBase *requester);

    void CleanTableStatistics(const TableName &table_name, NodeGroupId ng_id);

    void DropBucketInfo(NodeGroupId ng_id);

    const BucketInfo *GetBucketInfo(uint16_t bucket_id,
                                    NodeGroupId ng_id) const;

    BucketInfo *GetBucketInfo(uint16_t bucket_id, NodeGroupId ng_id);

    NodeGroupId GetBucketOwner(const uint16_t bucket_id,
                               const NodeGroupId ng_id) const;

    const std::unordered_map<uint16_t, std::unique_ptr<BucketInfo>> *
    GetAllBucketInfos(NodeGroupId ng_id) const;

    const BucketInfo *GetRangeOwner(int32_t range_id, NodeGroupId ng_id) const;

    void SetBucketMigrating(bool is_migrating);

    bool IsBucketsMigrating();

    uint32_t NakedBucketsRefCnt()
    {
        return tx_cnt_reading_naked_buckets_;
    }

    void IncrNakedBucketReader()
    {
        tx_cnt_reading_naked_buckets_++;
    }

    void DecrNakedBucketReader()
    {
        assert(tx_cnt_reading_naked_buckets_ > 0);
        tx_cnt_reading_naked_buckets_--;
    }

    /**
     * @brief Fetches the table's catalog from the data store and
     * temporarily caches the demanding cc request in the cc shard. After
     * the catalog is fetched and instantiated in this node, re-enqueues the
     * cc request for re-execution.
     *
     * @param table_name The table name
     * @param requester The cc request that needs to access the input
     * table's cc map but the cc map does not exist due to the missing of
     * the catalog.
     */
    void FetchCatalog(const TableName &table_name,
                      NodeGroupId cc_ng_id,
                      int64_t cc_ng_term,
                      CcRequestBase *requester);
    void RemoveFetchRequest(const TableName &table_name);

    void FetchTableStatistics(const TableName &table_name,
                              NodeGroupId cc_ng_id,
                              int64_t cc_ng_term,
                              CcRequestBase *requester);

    void FetchTableRanges(const TableName &range_table_name,
                          CcRequestBase *requester,
                          NodeGroupId cc_ng_id,
                          int64_t cc_ng_term);

    /**
     * @brief Loads a table's ranges for a range size request, which takes its
     * range's size from the loaded ranges instead of reading it.
     * @param range_table_name The range table.
     * @param requester The size request, re-enqueued when the load finishes.
     * @param cc_ng_id The cc node group whose ranges to load.
     * @param cc_ng_term The node group's leader term.
     */
    void FetchTableRangesForSize(const TableName &range_table_name,
                                 FetchTableRangeSizeCc *requester,
                                 NodeGroupId cc_ng_id,
                                 int64_t cc_ng_term);

    store::DataStoreHandler::DataStoreOpStatus FetchRecord(
        const TableName &table_name,
        const TableSchema *tbl_schema,
        TxKey key,
        LruEntry *cce,
        NodeGroupId cc_ng_id,
        int64_t cc_ng_term,
        CcRequestBase *requester,
        int32_t partition_id,
        bool fetch_from_primary = false,
        uint32_t key_shard_code = 0,
        uint64_t snapshot_read_ts = 0,
        bool only_fetch_archives = false,
        bool reopen = false);

    store::DataStoreHandler::DataStoreOpStatus FetchSnapshot(
        const TableName &table_name,
        const TableSchema *tbl_schema,
        TxKey key,
        NodeGroupId cc_ng_id,
        int64_t cc_ng_term,
        uint64_t snapshot_read_ts,
        bool only_fetch_archive,
        CcRequestBase *requester,
        size_t tuple_idx,
        OnFetchedSnapshot backfill_func,
        int32_t partition_id);

    store::DataStoreHandler::DataStoreOpStatus FetchBucketData(
        const TableName *table_name,
        const TableSchema *table_schema,
        NodeGroupId node_group_id,
        int64_t node_group_term,
        CcShard *ccs,
        bool is_local,
        absl::flat_hash_map<uint16_t, bool> &bucket_ids,
        const std::vector<DataStoreSearchCond> *pushdown_cond_,
        std::string_view start_key,
        KeyType start_key_type,
        bool start_key_inclusive,
        std::string_view end_key,
        KeyType end_key_type,
        bool end_key_inclusive,
        size_t batch_size,
        CcRequestBase *requester,
        OnFetchedBucketData backfill_func);

    store::DataStoreHandler::DataStoreOpStatus FetchBucketData(
        FetchBucketDataCc *fetch_bucket_data_cc);

    /**
     * Removes the active fetch index and transfers ownership to the caller.
     * Keep the returned owner alive while resuming requesters inline so a
     * nested fetch cannot reuse the completing request. Releasing the owner
     * recycles a pooled request or destroys a temporary one; Execute() must
     * then return false to prevent the dispatcher from freeing it again.
     * Callers abandoning a fetch may discard the returned owner immediately.
     */
    /**
     * @brief Ends a record load: forgets it and hands over its ownership.
     * @param request The load, active or given up (GiveUpRecordLoads()).
     * @return Its owner. Destroying it recycles or frees the request.
     */
    FetchRecordCc::uptr RemoveFetchRecordRequest(FetchRecordCc *request);

    /**
     * @brief Whether a record load is active: the entry it loads exists, and
     * the load holds a pin on it.
     * @param request The load.
     * @return False once the load was given up.
     */
    bool IsRecordLoadActive(const FetchRecordCc *request) const;

    /**
     * @brief Gives up every active record load of a node group, before its
     * entries are cleared or change their term.
     *
     * The data store may still be working on them, so the requests live on
     * until it answers; what it answers is dropped. A new load of the same
     * entry, or of one at the same address, starts afresh.
     * @param cc_ng_id The node group.
     * @param keep_entries Whether the entries stay. The loads' pins on them
     * are then released, and the requests that wait for the loads are rejected
     * with NG_TERM_CHANGED.
     */
    void GiveUpRecordLoads(NodeGroupId cc_ng_id, bool keep_entries);

    /**
     * @brief Whether this shard holds a table whose writes a primary does not
     * forward to its standbys: an EloqSQL or EloqDoc one.
     * @param cc_ng_id The native node group.
     */
    bool HoldsUnforwardedData(NodeGroupId cc_ng_id) const;

    /**
     * @brief Readies this shard's part of the memory of a standby that becomes
     * the leader and keeps it: gives up the loads started as a standby and
     * releases the locks of the transactions that read from it. Neither can
     * finish once the standby term has ended, which must be the case already.
     * @param cc_ng_id The native node group.
     */
    void SettleStandbyMemory(NodeGroupId cc_ng_id);

    CcMap *CreateOrUpdatePkCcMap(const TableName &table_name,
                                 const TableSchema *table_schema,
                                 NodeGroupId ng_id,
                                 bool is_create = true,
                                 bool ccm_has_full_entries = false);

    CcMap *CreateOrUpdateSkCcMap(const TableName &index_name,
                                 const TableSchema *table_schema,
                                 NodeGroupId ng_id,
                                 bool is_create = true);

    /**
     * @brief Initializes the request's target CC map if the table schema
     * is available and indicates that the table exists.
     *
     * The request is rejected if the table is being modified, or if the
     * requested schema does not match the target schema. If the schema
     * is not cached locally, an asynchronous FetchCatalog() request is
     * issued to retrieve it from the data store.
     *
     * @return InitCcmResult describing the outcome. success=false with
     * error=CcErrorCode::NO_ERROR indicates that the caller should retry
     * after catalog fetching completes.
     */
    InitCcmResult InitCcm(const TableName &table_name,
                          NodeGroupId cc_ng_id,
                          int64_t cc_ng_term,
                          CcRequestBase *requester);

    void DropCcm(const TableName &table_name, NodeGroupId ng_id);

    /**
     * Clean cc map and update its schema and schema ts. For truncate table
     * operation.
     * @param table_name
     * @param ng_id
     * @param schema_ts
     * @param truncate_table: if the clean operation is part of truncate table.
     * If true, ccm will be set to fully cached after cleared.
     */
    bool CleanCcmPages(const TableName &table_name,
                       NodeGroupId ng_id,
                       uint64_t clean_ts,
                       bool truncate_table = false);

    void UpdateCcmSchema(const TableName &table_name,
                         NodeGroupId node_group_id,
                         const TableSchema *table_schema,
                         uint64_t schema_ts);

    void CleanCcm(const TableName &table_name);

    void CleanCcm(const TableName &table_name, NodeGroupId ng_id);

    /**
     * @brief Drops all cc maps associated with a cc node group. The method is
     * called when this node steps down as the leader of the specified cc node
     * group.
     *
     * @param ng_id The cc node group whose leader has been transferred to
     * another node.
     */
    void DropCcms(NodeGroupId ng_id);

    void CreateOrUpdateRangeCcMap(const TableName &range_table_name,
                                  const TableSchema *table_schema,
                                  NodeGroupId ng_id,
                                  uint64_t schema_ts,
                                  bool is_create = true);

    void DecreaseLockCount();

    /**
     * Used for unit test to verify the lru link is complete.
     */
    void VerifyLruList();

    std::unordered_map<TableName, bool> GetCatalogTableNameSnapshot(
        NodeGroupId cc_ng_id);

    bool IsNative(NodeGroupId ng_id) const
    {
        return ng_id == ng_id_;
    }

    bool EnableMvcc() const;
    void AddActiveSiTx(TxNumber txn, uint64_t start_ts);
    void RemoveActiveSiTx(TxNumber txn);
    void ClearActvieSiTxs();
    // Scan {active_si_txs_} to update {min_si_tx_start_ts_}
    void UpdateLocalMinSiTxStartTs();
    uint64_t LocalMinSiTxStartTs();
    uint64_t GlobalMinSiTxStartTs() const;

    // Active blocking transaction management functions
    void UpsertActiveBlockingTx(TxNumber txn, uint64_t timestamp);
    bool RemoveActiveBlockingTx(TxNumber txn);
    void ClearActiveBlockingTxs();
    size_t ActiveBlockingTxSize() const;
    void RemoveExpiredActiveBlockingTxs();

    // Search lock_holding_txs_, find the entrys with waited transactions and
    // save them into CheckDeadLockResult.
    void CollectLockWaitingInfo(CheckDeadLockResult &dlr);
    const std::unordered_map<NodeGroupId,
                             absl::flat_hash_map<TxNumber, TxLockInfo::uptr>> &
    GetLockHoldingTxs() const
    {
        return lock_holding_txs_;
    }

    LruPage *CleanStart() const
    {
        return clean_start_ccp_;
    }

    void ResetCleanStart(LruPage *ccp = nullptr)
    {
        clean_start_ccp_ = ccp;
    }

    bool OutOfMemory()
    {
        return clean_start_ccp_ != nullptr && clean_start_ccp_ == &tail_ccp_;
    }

    SystemHandler *GetSystemHandler()
    {
        return system_handler_;
    }

    uint64_t &LastReadTs()
    {
        return last_read_ts_;
    }

    void UpdateLastReadTs(uint64_t read_ts)
    {
        last_read_ts_ = std::max(last_read_ts_, read_ts);
    }

    metrics::Meter *GetMeter()
    {
        return meter_.get();
    };

    /**
     * @brief Returns an empty entry for a write that is to be forwarded. It
     * reuses one that ForwardStandbyMessage() is done with, if there is any.
     */
    std::unique_ptr<StandbyForwardEntry> NewStandbyForwardEntry();

    /**
     * @brief On a primary, forwards a committed write to the standbys.
     *
     * The write gets the shard's next sequence id and joins the batch that
     * FlushStandbyMessages() sends. A batch that is full is sent at once.
     * @param entry The write; the shard takes ownership.
     */
    void ForwardStandbyMessage(StandbyForwardEntry *entry);

    /**
     * @brief Sends the writes collected since the last call, as one message.
     *
     * Runs at the end of each processing round of the shard, so a write waits
     * for no longer than its round. While every standby is still behind, i.e.
     * its stream did not take an earlier batch, the writes stay collected until
     * the batch is full: a backlog is then sent in few large messages.
     */
    void FlushStandbyMessages();
    void AddCandidateStandby(uint32_t node_id, uint64_t start_seq_id);
    void RemoveCandidateStandby(uint32_t node_id);
    // Called on the owning shard. Install the subscriber watermark before
    // removing its candidate so cleanup cannot discard the bootstrap history.
    void PromoteCandidateStandby(uint32_t node_id,
                                 uint64_t start_seq_id,
                                 int64_t standby_node_term);
    void CheckAndFreeUnneededEntries();
    void AddSubscribedStandby(uint32_t node_id,
                              uint64_t start_seq_id,
                              int64_t standby_node_term)
    {
        LOG(INFO) << "start forwarding to node " << node_id << " from seq "
                  << start_seq_id << ", seq grp " << core_id_;

        auto ins_res = subscribed_standby_nodes_.try_emplace(
            node_id, std::make_pair(start_seq_id - 1, standby_node_term));
        if (!ins_res.second)
        {
            if (ins_res.first->second.second < standby_node_term)
            {
                ins_res.first->second.first = start_seq_id - 1;
                ins_res.first->second.second = standby_node_term;
                CheckAndFreeUnneededEntries();
            }
        }
        if (start_seq_id < next_forward_sequence_id_)
        {
            // Writes were forwarded since the standby got its start sequence.
            ScheduleStandbyResend();
        }
    }
    uint64_t NextStandbyMessageSequence() const
    {
        return next_forward_sequence_id_;
    }

    /**
     * @brief Sends what the standbys miss: first the retained batches, then
     * the one being collected. Stops at a stream that takes no more, and after
     * a bounded number of writes per standby.
     * @return true if no subscribed standby is behind.
     */
    bool ResendFailedForwardMessages();
    void NotifyStandbyOutOfSync(uint32_t node_id);

    void CollectStandbyMetrics();

    uint64_t GetNextForwardSequnceId() const
    {
        return next_forward_sequence_id_;
    }

    void RemoveSubscribedStandby(uint32_t node_id);

    /** @return Whether any standby is subscribed to this shard's writes. */
    bool HasSubscribedStandby() const
    {
        return !subscribed_standby_nodes_.empty();
    }

    std::vector<uint32_t> GetSubscribedStandbys()
    {
        std::vector<uint32_t> node_ids;
        node_ids.reserve(subscribed_standby_nodes_.size());
        for (auto [node_id, seq_id_and_term] : subscribed_standby_nodes_)
        {
            node_ids.push_back(node_id);
        }
        return node_ids;
    }

    std::vector<uint32_t> GetCandidateStandbys()
    {
        std::vector<uint32_t> node_ids;
        node_ids.reserve(candidate_standby_nodes_.size());
        for (const auto &it : candidate_standby_nodes_)
        {
            node_ids.push_back(it.first);
        }
        return node_ids;
    }

    void ResetStandbySequence();

    void DecrInflightStandbyReqCount(uint32_t seq_grp);

    absl::flat_hash_map<uint32_t, StandbySequenceGroup> &
    GetStandbysequenceGrps()
    {
        return standby_sequence_grps_;
    }

    uint64_t GetStandbyLag(uint32_t node_id) const
    {
        auto it = subscribed_standby_nodes_.find(node_id);
        assert(it != subscribed_standby_nodes_.end());
        return it->second.first;
    }

    /**
     * @brief On a standby, notes that a forwarded message was received, and
     * subscribes to the primary again if it says, or shows, that this node
     * misses some.
     * @param msg The message, of a sequence group this shard owns.
     * @return Whether the message is to be applied; false if it belongs to a
     * subscription that has ended.
     */
    bool UpdateLastReceivedStandbySequenceId(
        const remote::KeyObjectStandbyForwardRequest &msg);
    void SubsribeToPrimaryNode(uint32_t seq_grp, uint64_t seq_id);

    /**
     * @brief On a standby, notes a consistent timestamp of the primary
     * (StandbySequenceGroup::OnConsistentTs()), and subscribes to the primary
     * again if a message was lost.
     * @param seq_grp The sequence group, one this shard owns.
     * @param seq_id The number of the last message forwarded when the
     * timestamp was taken.
     * @param consistent_ts The timestamp.
     * @param standby_node_term The term of the subscription.
     */
    void UpdateStandbyConsistentTs(uint32_t seq_grp,
                                   uint64_t seq_id,
                                   uint64_t consistent_ts,
                                   int64_t standby_node_term);

    /**
     * @brief Up to which commit timestamp this standby has received, and not
     * dropped, every write of this shard's sequence groups.
     *
     * Also valid after the subscription ended, until the node group's memory
     * is cleared.
     * @return The timestamp; 0 if none is known yet; UINT64_MAX if the shard
     * has no sequence group.
     */
    uint64_t MinLastStandbyConsistentTs() const;

    /**
     * @brief Notes that this standby finished a forwarded write without
     * applying it, although nothing it holds covers the write. Its memory is
     * then not consistent from the write on, so it subscribes to the primary
     * again.
     * @param commit_ts The write's commit timestamp.
     */
    void OnStandbyWriteDropped(uint64_t commit_ts);

    void EnqueueWaitListIfSchemaMismatch(CcRequestBase *req);

    /** @brief Re-enqueues every request parked for a newer table schema. */
    void DequeueWaitListAfterSchemaUpdated();

    void UpdateBufferedCommandCnt(int64_t delta);

    void CheckLagAndResubscribe() const;

    /**
     * @brief Ends this standby's subscription and starts a new one at the
     * same primary: drops the cache and every write received so far, and
     * catches up from the primary's next checkpoint.
     *
     * Runs in the background; does nothing while a subscription is already
     * being set up.
     */
    void ResubscribeToPrimary() const;

    bool EnableDefragment() const;

    void ResetRangeSplittingStatus(const TableName &table_name,
                                   uint32_t ng_id,
                                   uint32_t range_id);

    FillStoreSliceCc *NewFillStoreSliceCc()
    {
        return fill_store_slice_cc_pool_.NextRequest();
    }

    InitKeyCacheCc *NewInitKeyCacheCc()
    {
        return init_key_cache_cc_pool_.NextRequest();
    }

    std::shared_ptr<ReaderWriterObject<TableSchema>> FindSchemaCntl(
        const TableName &tbl_name);

    std::shared_ptr<ReaderWriterObject<TableSchema>> FindEmplaceSchemaCntl(
        const TableName &tbl_name);

    void DeleteSchemaCntl(const TableName &tbl_name);

    /**
     * @brief Create a data sync task for triggering the split range operation.
     *
     * @param table_name - The name of the table.
     * @param ng_id - The id of the node group.
     * @param ng_term - The term of the node group.
     * @param range_id - The id of the range.
     * @param data_sync_ts - The timestamp of the data sync.
     * @param is_dirty - Whether the table is dirty (such as the secondary index
     * table that is being built).
     */
    void CreateSplitRangeDataSyncTask(const TableName &table_name,
                                      uint32_t ng_id,
                                      int64_t ng_term,
                                      int32_t range_id,
                                      uint64_t data_sync_ts,
                                      bool is_dirty);

    void ClearNativeSchemaCntl();
    void CollectCacheHit();
    void CollectCacheMiss();

public:
    // native node group
    const uint16_t core_id_;
    const uint16_t core_cnt_;
    const NodeGroupId ng_id_;
    std::atomic<int32_t> meta_data_mux_{};
    LocalCcShards &local_shards_;

    // shard level memory limit.
    uint64_t memory_limit_{0};

    const bool realtime_sampling_{true};

private:
    /**
     * @brief On a standby, subscribes to the primary again if a message of a
     * sequence group was lost (StandbySequenceGroup::ReportLostMessage()).
     * @param seq_grp The sequence group.
     * @param seq_grp_info What was received of it.
     */
    void ResubscribeIfMessageLost(uint32_t seq_grp,
                                  StandbySequenceGroup &seq_grp_info);

    void SetTxProcNotifier(std::atomic<TxProcessorStatus> *tx_proc_status,
                           TxProcCoordinator *tx_coordi)
    {
        tx_proc_status_ = tx_proc_status;
        tx_coordi_ = tx_coordi;
    }

    void NotifyTxProcessor();

    TxLockInfo::uptr GetTxLockInfo(int64_t tx_term);
    void RecycleTxLockInfo(TxLockInfo::uptr lock_info);

    /**
     * @brief The shard's load of a table's ranges, created if none is running.
     * The caller adds its requester, then starts the load if it is new.
     * @param range_table_name The range table.
     * @param cc_ng_id The cc node group whose ranges to load.
     * @param cc_ng_term The node group's leader term.
     * @return The load, and whether it was just created.
     */
    std::pair<FetchTableRangesCc *, bool> TableRangesFetch(
        const TableName &range_table_name,
        NodeGroupId cc_ng_id,
        int64_t cc_ng_term);

    size_t memory_usage_round_ = 1;

    // heap for cc_map memory allocation
    std::unique_ptr<CcShardHeap> shard_heap_{nullptr};
    // heap only for data sync scan
    std::unique_ptr<CcShardHeap> shard_data_sync_scan_heap_{nullptr};
    std::unique_ptr<CcShardHeap> ckpt_heap_{nullptr};  ///< See GetCkptHeap().
    mi_threadid_t shard_heap_thread_id_{0};
    size_t last_failed_collect_ts_{0};

    // all the lock acquire/release on this ccshard. It used to reduce the cost
    // of allocation/dellocation of memory.
    std::vector<KeyGapLockAndExtraData::uptr> lock_vec_;
    // pointer to the next slot in lock array.
    uint32_t next_lock_idx_;
    uint32_t used_lock_count_;

    /**
     * @brief A collection of active tx's that have acquired locks/intentions in
     * this shard and the tx's information, including when the tx acquires the
     * latest write lock, the term of the tx node and a list of pointers to the
     * cc entries containing the tx's locks/intentions.
     *
     */
    std::unordered_map<NodeGroupId,
                       absl::flat_hash_map<TxNumber, TxLockInfo::uptr>>
        lock_holding_txs_;

    TxLockInfo tx_lock_info_head_{0};

    // below are all string owners
    absl::flat_hash_map<TableName, CcMap::uptr> native_ccms_;
    /** The catalog's map in native_ccms_, which is cleaned but never erased. */
    CcMap *native_catalog_ccm_{nullptr};
    std::unordered_map<TableName, std::unordered_map<NodeGroupId, CcMap::uptr>>
        failover_ccms_;

    std::unordered_map<TableName, std::unique_ptr<FetchCc>> fetch_reqs_;

    // Keep a bounded set of reusable shells after a burst of cold reads.
    // Saturation allocates temporary requests rather than limiting reads.
    CcRequestPool<FetchRecordCc> fetch_record_cc_pool_{128};
    // Addresses stay stable across async callbacks. Releasing an owner
    // recycles a pooled request or deletes a temporary one. Declare the map
    // after the pool so these owners are released before the pool is destroyed.
    absl::flat_hash_map<LruEntry *, FetchRecordCc::uptr> fetch_record_reqs_;
    /** The loads given up while the data store still works on them
     * (GiveUpRecordLoads()). */
    absl::flat_hash_map<const FetchRecordCc *, FetchRecordCc::uptr>
        given_up_record_loads_;

    // For load snapshot from kvstore asynchronously
    CcRequestPool<FetchSnapshotCc> fetch_snapshot_cc_pool_;
    // For load bucket data from kvstore asynchronously
    CcRequestPool<FetchBucketDataCc> fetch_bucket_data_cc_pool_;

    // For concurrency execution of cpu-bound tasks.
    CcRequestPool<RunOnTxProcessorCc> run_on_tx_processor_cc_pool_;

    // For orphan-lock recovery probes launched by CheckRecoverTx. Probe
    // volume is bounded by the per-tx 5s gate (last_recover_ts_).
    CcRequestPool<RecoverDeadTxCc> recover_dead_tx_cc_pool_;

    CcRequestPool<FillStoreSliceCc> fill_store_slice_cc_pool_;
    CcRequestPool<InitKeyCacheCc> init_key_cache_cc_pool_;
    CcRequestPool<FetchTableRangeSizeCc> fetch_range_size_cc_pool_;

    // CcRequest queue on this shard/core.
    moodycamel::ConcurrentQueue<CcRequestBase *> cc_queue_;
    std::atomic<uint32_t> cc_queue_size_{0};
    std::array<CcRequestBase *, 64> req_buf_;
    std::vector<moodycamel::ProducerToken> thd_token_;
    // Low priority queue for background job requests
    moodycamel::ConcurrentQueue<CcRequestBase *> low_priority_cc_queue_;
    std::atomic<uint32_t> low_priority_cc_queue_size_{0};
    std::vector<moodycamel::ProducerToken> low_priority_thd_token_;
    std::vector<std::unique_ptr<TxObject>> lazy_free_queue_;
    std::atomic<uint32_t> lazy_free_queue_size_{0};
    // Cc requests parked until memory is freed. Intrusive: parking allocates
    // nothing, which matters because this list grows exactly when the shard
    // heap is exhausted.
    CcRequestList cc_wait_list_for_memory_;
    /** See ParkedBytes(). */
    size_t parked_bytes_{0};
    /**
     * @brief Grants log replay another tenth of the memory limit above what
     * the shard uses now, and re-enqueues the parked replay requests
     * (MemoryWait::kOverLimit).
     *
     * For a recovery whose checkpoints free nothing on this shard, e.g.
     * because an unfinished schema change locks the table until the recovery
     * ends. Going over the limit is better than a node group without a
     * leader; the checkpoints after the recovery free the memory.
     */
    void LetReplayExceedMemoryLimit();
    /**
     * Allocated plus reserved bytes up to which log replay may fill the shard
     * heap; 0 when the heap's own limit applies. See
     * LetReplayExceedMemoryLimit().
     */
    int64_t replay_memory_limit_{0};
    /**
     * Requests at the front of cc_wait_list_for_memory_ that a recheck has yet
     * to look at. See RecheckParkedRequests().
     */
    size_t parked_to_recheck_{0};

    // all the transactions started on this ccshard. Some txs are Ongoing while
    // others are Available, new transaction request has to traverse the array
    // and find an available one.
    std::vector<TEntry> tx_vec_;
    // pointer to the next slot in tx array.
    uint32_t next_tx_idx_;

    /**
     * tx identifier inside a CPU core. It's a uint32 value and will become 0
     * after wraparound. Global tx_number is 64 bits: higher 32 bits are
     * global_core_id, while lower 32 bits are tx_ident.
     *
     * Atomic because the end of a log replay moves it forward from another
     * thread (LocalCcShards::SetTxIdent), while a flush during the recovery
     * may start a transaction on this shard.
     */
    std::atomic<uint32_t> next_tx_ident_;

    /**
     * @brief Makes sure that ResendFailedForwardMessages() runs until no
     * standby is behind.
     */
    void ScheduleStandbyResend();

    /**
     * @brief Adds a copy of pending_standby_batch_ to
     * retained_standby_batches_. If they exceed their memory limit, the oldest
     * ones are dropped, and with them the candidates that need them.
     */
    void RetainPendingStandbyBatch();

    // Standby forward msg related members used on primary node.
    /** The writes that are not sent yet. */
    StandbyForwardBatch pending_standby_batch_;
    /**
     * Batches that a subscribed standby has yet to be sent, or that a
     * candidate will need, by ascending sequence ids.
     */
    std::deque<RetainedStandbyBatch> retained_standby_batches_;
    /** Entries for NewStandbyForwardEntry() to reuse. */
    std::vector<std::unique_ptr<StandbyForwardEntry>>
        free_standby_forward_entries_;
    // Candidate followers: node_id -> start_seq_id
    std::unordered_map<uint32_t, uint64_t> candidate_standby_nodes_;
    /** The memory of retained_standby_batches_ in bytes. */
    uint64_t total_standby_buffer_memory_usage_{0};
    // Memory limit for standby buffer (10% of node memory limit per shard)
    uint64_t standby_buffer_memory_limit_{0};
    uint64_t next_forward_sequence_id_{1};
    std::unordered_map<uint32_t, std::pair<uint64_t, int64_t>>
        subscribed_standby_nodes_;
    std::unique_ptr<RetryFailedStandbyMsgCc> retry_fwd_msg_cc_;
    /**
     * The shard's single eviction request. In use while queued, executing or
     * deferred; idle only when nothing is parked and the heap is at or below
     * the eviction target.
     */
    std::unique_ptr<ShardCleanCc> shard_clean_cc_;
    /**
     * Requests parked for memory since the shard started. See
     * MemoryParkCount().
     */
    uint64_t memory_park_count_{0};
    /**
     * Steady-clock deadline (us) of the deferred eviction retry, 0 when none.
     * Written by this shard; claimed by the timer thread or by this shard.
     */
    std::atomic<uint64_t> clean_retry_deadline_{0};
    /** Consecutive unproductive passes; scales the retry delay. */
    uint8_t clean_backoff_{0};
    /**
     * A flush or split completed while a pass was running. See
     * TakeCleanRescanRequest().
     */
    bool clean_rescan_requested_{false};

    // Standby forward msg related members used on follower node
    CcRequestPool<KeyObjectStandbyForwardCc> key_obj_standby_msg_cc_pool_;
    absl::flat_hash_map<uint32_t, StandbySequenceGroup> standby_sequence_grps_;
    /** The smallest commit timestamp of a write this standby has dropped since
     * it subscribed (OnStandbyWriteDropped()); UINT64_MAX if there is none. */
    uint64_t first_dropped_standby_write_ts_{UINT64_MAX};
    // Cc requests parked until the table schema they saw is updated; intrusive
    // like cc_wait_list_for_memory_, so parking allocates nothing.
    CcRequestList waiting_list_for_schema_;

    // The total number of commands buffered on this shard. If standby node has
    // too many commands buffered, it probably has fallen behind. Resubscribe
    // to the master node to get the full and latest snapshot.
    int64_t buffered_cmd_cnt_{0};

    // Reserved head and tail for the double-linked list of cc entries, which
    // simplifies handling of empty and one-element lists.
    LruPage head_ccp_, tail_ccp_;

    // head --- [small pages] --- protected_head_ --- [large pages] -- tail
    //
    // Declare as a pointer instead of as a dummy page. Eviction policies(SLRU)
    // might share it.
    LruPage *protected_head_page_;

    /**
     * @brief Each time a page is accessed and moved to the tail of the LRU
     * list, the counter is incremented and assigned to the page. Since in a
     * double-linked list there is no way to determine the relative order of two
     * pages, we use the number to indicate if a page precedes or succeeds the
     * other in the list.
     *
     */
    uint64_t access_counter_{0};

    // Page to start looking for cc entries to kick out on LRU chain.
    LruPage *clean_start_ccp_;

    // The number of ccentry in all the ccmap of this ccshard.
    uint64_t size_;

    // The number of keys in data tables only (meta tables excluded).
    size_t data_key_count_{0};
    // The number of committed dirty keys in data tables only.
    size_t dirty_data_key_count_{0};
    /** See UnsavedKeys::became_unsaved_. */
    uint64_t became_dirty_count_{0};
    /** See UnsavedKeys::unsaved_limit_. */
    uint64_t dirty_memory_threshold_bytes_{0};

    Checkpointer *ckpter_;

    /**
     * @brief The node's concluded checkpoint cycle count
     * (Checkpointer::ConcludedCkptCycles()), which ages requests parked for
     * memory.
     * @return The count; 0 for a shard without a checkpointer (ckpter_ is
     * set by the checkpointer's constructor), where no cycle ever concludes.
     */
    uint64_t ConcludedCkptCycles() const;

    /**
     * @brief The variable via which the dedicated processing thread notifies
     * the shard that it enters into the sleep mode.
     *
     */
    std::atomic<TxProcessorStatus> *tx_proc_status_{nullptr};
    TxProcCoordinator *tx_coordi_{nullptr};

    // Catalog handler which is used to execute catalog related callback
    // function at runtime side.
    CatalogFactory *catalog_factory_[5]{
        nullptr, nullptr, nullptr, nullptr, nullptr};

    SystemHandler *const system_handler_;

    absl::flat_hash_map<TableName,
                        std::shared_ptr<ReaderWriterObject<TableSchema>>>
        catalog_rw_cntl_;

    // The max number of cc page to scan in one invocation of Clean().
    static constexpr uint64_t freeBatchSize = 10;
    // The maximum allowed duration(us) of one invocation of Clean().
    static constexpr uint64_t maxDuration = 30;
    /**
     * Base delay (us) before a deferred eviction pass retries: one tick of
     * the LocalCcShards timer thread.
     */
    static constexpr uint64_t kCleanRetryBaseDelayUs = 100'000;
    /**
     * Cap on the backoff step. The delay is the base shifted left by the
     * step, so retries are at most 1.6 s apart.
     */
    static constexpr uint8_t kCleanRetryMaxBackoff = 4;

    // cache all tx info under SI isolation level in this shard,
    // format: {txn->start_ts}
    std::unordered_map<TxNumber, uint64_t> active_si_txs_;
    // min start_ts of tx in "active_si_txs_"
    std::atomic<uint64_t> min_si_tx_start_ts_{1U};
    // last timestamp of updating "min_si_tx_start_ts_"
    uint64_t last_scan_txs_ts_{0U};
    // track the lock sparse number and reduce lock array size if threshold
    // reached.
    uint8_t lock_sparse_num_{0};

    std::unique_ptr<metrics::Meter> meter_;
    size_t standby_metrics_round_{1};

    /**
     * @brief The variable bookkeeps the latest time when any record in this
     * shard is accessed by read tx's. It is used to coordinate with write tx's
     * such that a write tx's commit timestamp is greater than all read tx's
     * that happen before the write tx. To coordinate, the variable is updated
     * in two cases: (1) when a snapshot read is performed with a read ts, the
     * variable is set to max{read_ts, last_read_ts_}, and (2) when PostRead is
     * performed to release read locks or validate version stability, the
     * variable is set to max{commit_ts, last_read_ts_}.
     *
     */
    uint64_t last_read_ts_{0};

    // The number of active tx reading buckets without adding readlock on
    // ccentry in RangeBucketCcMap.
    uint32_t tx_cnt_reading_naked_buckets_{0};

    remote::CcStreamSender *stream_sender_{nullptr};

    // free invalid cces after 2 hours.
    static const uint64_t invalid_cce_expire_time_ = 7200000000;

    // Keep track of all active blocking transactions(e.g. BLMOVE, BLMPOP) whose
    // abort ApplyCc fails to discard the corresponding blocking
    // ApplyCc(exec_rst == ExecResult::Block), uint64_t here is the timestamp
    // when the transaction was inserted into this map.
    std::unordered_map<TxNumber, uint64_t> active_blocking_txs_;

    friend class LocalCcHandler;
    friend class LocalCcShards;
    friend class Checkpointer;
    friend class StandbyHistoryTestPeer;
};
}  // namespace txservice
