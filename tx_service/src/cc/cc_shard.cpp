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
#include "cc/cc_shard.h"

#include <brpc/controller.h>
#include <brpc/reloadable_flags.h>
#include <bthread/bthread.h>
#include <bthread/remote_task_queue.h>

#include <chrono>  // std::chrono
#include <cstdint>
#include <iomanip>  // std::setprecision
#include <string>

#include "cc/catalog_cc_map.h"
#include "cc/cc_map.h"
#include "cc/cc_request.h"
#include "cc/cluster_config_cc_map.h"
#include "cc/non_blocking_lock.h"  // lock_vec_
#include "cc/range_bucket_cc_map.h"
#include "cc_req_misc.h"
#include "cc_request.pb.h"
#include "checkpointer.h"
#include "error_messages.h"
#include "metrics.h"
#include "range_slice.h"
#include "remote_type.h"
#include "rpc_closure.h"
#include "sharder.h"  // Sharder
#include "store/data_store_handler.h"
#include "tx_id.h"
#include "tx_number.h"
#include "tx_object.h"
#include "tx_service_common.h"
#include "tx_start_ts_collector.h"
#include "type.h"
#include "util.h"
#if defined(WITH_JEMALLOC)
#include <jemalloc/jemalloc.h>
#endif

DECLARE_bool(cmd_read_catalog);
DEFINE_uint64(shard_memory_wait_ckpt_cycles,
              5,
              "Concluded checkpoint cycles a request may stay parked for shard "
              "memory before the cleaner rejects it with OUT_OF_MEMORY. A "
              "cycle concludes when every node group on the node has flushed, "
              "found nothing to flush, been skipped because a write lock pins "
              "its checkpoint timestamp, or failed; a flush still running does "
              "not count. Log replay requests are never rejected; those of "
              "an EloqKV table are applied above the memory limit instead. "
              "Zero disables the rule and leaves only the fail-fast rejection "
              "of requests that may not wait, such as those of a transaction "
              "holding a range read lock.");
DEFINE_uint32(standby_parked_write_limit_percent,
              25,
              "Share of a shard's memory limit that the writes a standby has "
              "received but has no memory to apply may hold. Above it the "
              "standby drops its cache and those writes, and subscribes to the "
              "primary again. Zero disables the limit.");

namespace txservice
{
extern bool txservice_skip_wal;

DEFINE_int32(
    committed_write_recover_window_seconds,
    300,
    "Without a data WAL, release a vanished-coordinator committed tx's "
    "write locks once they have been held longer than this window. "
    "Post-processing retries cover transient failures within the window; "
    "past it the pending write is considered lost, which is the accepted "
    "durability contract when the WAL is disabled. <= 0 keeps such locks "
    "forever.");

static bool ValidateRecoverWindow(const char *, int32_t)
{
    return true;
}
BRPC_VALIDATE_GFLAG(committed_write_recover_window_seconds,
                    ValidateRecoverWindow);

DECLARE_double(ckpt_buffer_ratio);
CcShard::CcShard(
    uint16_t core_id,
    uint32_t core_cnt,
    uint32_t node_memory_limit_mb,
    bool realtime_sampling,
    uint32_t ng_id,
    LocalCcShards &local_shards,
    CatalogFactory *catalog_factory[5],
    SystemHandler *system_handler,
    std::unordered_map<uint32_t, std::vector<NodeConfig>> *ng_configs,
    uint64_t cluster_config_version,
    metrics::MetricsRegistry *metrics_registry,
    metrics::CommonLabels common_labels,
    uint32_t range_slice_memory_limit_percent,
    uint64_t dirty_memory_check_interval,
    uint64_t dirty_memory_size_threshold_mb)
    : core_id_(core_id),
      core_cnt_(core_cnt),
      ng_id_(ng_id),
      local_shards_(local_shards),
      realtime_sampling_(realtime_sampling),
      lock_vec_(),
      next_lock_idx_(0),
      used_lock_count_(0),
      lock_holding_txs_(),
      native_ccms_(),
      failover_ccms_(),
      cc_queue_(256),
      req_buf_(),
      low_priority_cc_queue_(256),
      tx_vec_(),
      next_tx_idx_(0),
      next_tx_ident_(0),
      next_forward_sequence_id_(1),
      head_ccp_(nullptr),
      tail_ccp_(nullptr),
      protected_head_page_(&tail_ccp_),
      clean_start_ccp_(nullptr),
      size_(0),
      dirty_memory_check_interval_(dirty_memory_check_interval),
      ckpter_(nullptr),
      catalog_factory_{catalog_factory[0],
                       catalog_factory[1],
                       catalog_factory[2],
                       catalog_factory[3],
                       catalog_factory[4]},
      system_handler_(system_handler),
      active_si_txs_()
{
    fetch_record_reqs_.reserve(64);

    // Reserve range_slice_memory_limit_percent% for range slice info.
    // We update this to dynamically reserve the configured range slice
    // percentage.
    double range_slice_reserve_ratio =
        static_cast<double>(range_slice_memory_limit_percent) / 100.0;
    // 12.5% for data sync memory usage
    double memory_usage_ratio =
        1.0 - range_slice_reserve_ratio - FLAGS_ckpt_buffer_ratio;

    memory_limit_ =
        static_cast<uint64_t>(MB(node_memory_limit_mb) * memory_usage_ratio);
    memory_limit_ /= core_cnt_;

    // Pre-calculate dirty memory threshold in bytes
    if (dirty_memory_size_threshold_mb == 0)
    {
        // Default: 10% of memory limit per shard, with minimum floor of 1 MB
        dirty_memory_threshold_bytes_ =
            static_cast<uint64_t>(memory_limit_ * 0.1);
        if (dirty_memory_threshold_bytes_ == 0)
        {
            dirty_memory_threshold_bytes_ = 1024 * 1024;  // 1 MB minimum
        }
    }
    else
    {
        dirty_memory_threshold_bytes_ =
            dirty_memory_size_threshold_mb * 1024 * 1024;
    }

    // Calculate standby buffer memory limit: 10% of node memory limit per
    // shard. These part of memory is calculated together with shard memory so
    // no need to subtract it from memory_limit_.
    standby_buffer_memory_limit_ =
        (uint64_t) MB(node_memory_limit_mb) * 0.1 / core_cnt_;

    head_ccp_.lru_prev_ = nullptr;
    head_ccp_.lru_next_ = &tail_ccp_;
    tail_ccp_.lru_prev_ = &head_ccp_;
    tail_ccp_.lru_next_ = nullptr;

    thd_token_.reserve((size_t) core_cnt_ + 1);
    for (size_t idx = 0; idx < core_cnt_; ++idx)
    {
        thd_token_.emplace_back(moodycamel::ProducerToken(cc_queue_));
    }

    low_priority_thd_token_.reserve((size_t) core_cnt_ + 1);
    for (size_t idx = 0; idx < core_cnt_; ++idx)
    {
        low_priority_thd_token_.emplace_back(
            moodycamel::ProducerToken(low_priority_cc_queue_));
    }

    // cluster config map is only created on core 0.
    if (core_id_ == 0)
    {
        native_ccms_.try_emplace(cluster_config_ccm_name,
                                 std::make_unique<ClusterConfigCcMap>(
                                     this, ng_id_, cluster_config_version));
    }

    // init meter
    if (metrics::enable_metrics)
    {
        common_labels.emplace("native_ng", std::to_string(ng_id_));
        meter_ =
            std::make_unique<metrics::Meter>(metrics_registry, common_labels);
    }

    if (metrics::enable_metrics)
    {
        meter_->Register(metrics::NAME_MEMORY_LIMIT, metrics::Type::Gauge);
        // 10% memory size is reserved for data sync scan
        meter_->Collect(metrics::NAME_MEMORY_LIMIT, memory_limit_ * 0.9);
    }

    if (metrics::enable_cache_hit_rate)
    {
        meter_->Register(metrics::NAME_CACHE_HIT_OR_MISS_TOTAL,
                         metrics::Type::Counter,
                         {{"type", {"hits", "miss"}}});
    }

    if (metrics::enable_memory_usage)
    {
        meter_->Register(metrics::NAME_MEMORY_USAGE, metrics::Type::Gauge);
        meter_->Register(metrics::NAME_FRAGMENT_RATIO, metrics::Type::Gauge);
        meter_->Register(metrics::NAME_RESIDENT_DATA_KEY_COUNT,
                         metrics::Type::Gauge);
        meter_->Register(metrics::NAME_DIRTY_DATA_KEY_COUNT,
                         metrics::Type::Gauge);
    }

    if (metrics::enable_standby_metrics)
    {
        // NOTICE(lzx): If standby member nodes can be adjust dynamically, all
        // nodes must be registered as "standby_node_id" label values at here.
        std::vector<metrics::LabelGroup> labels;
        labels.emplace_back("standby_node_id", std::vector<std::string>());
        auto &node_ids = labels[0].second;
        const std::vector<NodeConfig> &member_nodes = ng_configs->at(ng_id_);
        for (const auto &node : member_nodes)
        {
            node_ids.emplace_back(std::to_string(node.node_id_));
        }

        std::vector<metrics::LabelGroup> max_standby_lag_labels = labels;

        meter_->Register(metrics::NAME_STANDBY_LAGGING_MESGS,
                         metrics::Type::Gauge,
                         std::move(labels));

        meter_->Register(metrics::NAME_MAX_STANDBY_LAG,
                         metrics::Type::Gauge,
                         std::move(max_standby_lag_labels));

        for (const auto &node : member_nodes)
        {
            meter_->Collect(metrics::NAME_MAX_STANDBY_LAG,
                            txservice_max_standby_lag,
                            std::to_string(node.node_id_));
        }

        meter_->Register(metrics::NAME_STANDBY_OUT_OF_SYNC_COUNT,
                         metrics::Type::Counter);
    }

    last_read_ts_ = Now();

    retry_fwd_msg_cc_ = std::make_unique<RetryFailedStandbyMsgCc>();
    shard_clean_cc_ = std::make_unique<ShardCleanCc>();
}

CcShard::~CcShard()
{
    lazy_free_queue_.clear();
    lazy_free_queue_size_.store(0, std::memory_order_relaxed);

    retained_standby_batches_.clear();
    candidate_standby_nodes_.clear();
}

void CcShard::Init()
{
    InitializeShardHeap();
    mi_heap_t *prev_heap = shard_heap_->SetAsDefaultHeap();
#if defined(WITH_JEMALLOC)
    auto prev_arena = shard_heap_->SetAsDefaultArena();
#endif
    lock_vec_.resize(LOCK_ARRAY_INIT_SIZE);
    for (size_t i = 0; i < LOCK_ARRAY_INIT_SIZE; ++i)
    {
        lock_vec_[i] = std::make_unique<KeyGapLockAndExtraData>();
    }
    retained_standby_batches_.clear();
    candidate_standby_nodes_.clear();
    total_standby_buffer_memory_usage_ = 0;

    tx_vec_.reserve(128);
    for (int idx = 0; idx < 128; ++idx)
    {
        tx_vec_.emplace_back(idx);
    }

    auto [catalog_it, inserted] = native_ccms_.try_emplace(
        catalog_ccm_name,
        std::make_unique<CatalogCcMap>(this, ng_id_, catalog_ccm_name));
    assert(inserted);
    (void) inserted;
    native_catalog_ccm_ = catalog_it->second.get();

    // range bucket map is replicated on every core
    native_ccms_.try_emplace(range_bucket_ccm_name,
                             std::make_unique<RangeBucketCcMap>(
                                 this, ng_id_, range_bucket_ccm_name));
    mi_heap_set_default(prev_heap);

#if defined(WITH_JEMALLOC)
    JemallocArenaSwitcher::SwitchToArena(prev_arena);
#endif
}

CcMap *CcShard::GetCcm(const TableName &table_name, uint32_t node_group)
{
    if (IsNative(node_group))
    {
        auto table_it = native_ccms_.find(table_name);
        if (table_it == native_ccms_.end())
        {
            if (table_name == range_bucket_ccm_name)
            {
                // Initialize range bucket ccm.
                auto insert_it = native_ccms_.emplace(
                    range_bucket_ccm_name,
                    std::make_unique<RangeBucketCcMap>(
                        this, node_group, range_bucket_ccm_name));
                return insert_it.first->second.get();
            }
            if (table_name == cluster_config_ccm_name)
            {
                // cluster config map should only be initialized on core 0.
                assert(core_id_ == 0);
                auto insert_it = native_ccms_.emplace(
                    cluster_config_ccm_name,
                    std::make_unique<ClusterConfigCcMap>(
                        this,
                        node_group,
                        Sharder::Instance().ClusterConfigVersion()));
                return insert_it.first->second.get();
            }
            return nullptr;
        }
        else
        {
            return table_it->second.get();
        }
    }
    else
    {
        auto table_it = failover_ccms_.try_emplace(table_name);
        std::unordered_map<uint32_t, CcMap::uptr> &ng_ccm =
            table_it.first->second;

        auto ccm_it = ng_ccm.find(node_group);
        if (ccm_it != ng_ccm.end())
        {
            return ccm_it->second.get();
        }
        else if (table_name == catalog_ccm_name)
        {
            // The catalog cc map "___catalog" is initialized as one of native
            // cc maps when the cc shard is initialized. The cc map in failed
            // over cc node is initialized lazily, when the cc node becomes the
            // leader.
            auto catalog_it = ng_ccm.find(node_group);
            if (catalog_it != ng_ccm.end())
            {
                return catalog_it->second.get();
            }
            else
            {
                auto insert_it =
                    ng_ccm.emplace(node_group,
                                   std::make_unique<CatalogCcMap>(
                                       this, node_group, catalog_ccm_name));
                return insert_it.first->second.get();
            }
        }
        else if (table_name == range_bucket_ccm_name)
        {
            // range bucket cc map is the same as catalog cc map. It is
            // initialized lazily on failover.
            auto bucket_it = ng_ccm.find(node_group);
            if (bucket_it != ng_ccm.end())
            {
                return bucket_it->second.get();
            }
            else
            {
                auto insert_it = ng_ccm.emplace(
                    node_group,
                    std::make_unique<RangeBucketCcMap>(
                        this, node_group, range_bucket_ccm_name));
                return insert_it.first->second.get();
            }
        }
        else if (table_name == cluster_config_ccm_name)
        {
            // cluster config map should only be initialized on core 0.
            assert(core_id_ == 0);
            auto bucket_it = ng_ccm.find(node_group);
            if (bucket_it != ng_ccm.end())
            {
                return bucket_it->second.get();
            }
            else
            {
                auto insert_it = ng_ccm.emplace(
                    node_group,
                    std::make_unique<ClusterConfigCcMap>(
                        this,
                        node_group,
                        Sharder::Instance().ClusterConfigVersion()));
                return insert_it.first->second.get();
            }
        }
        else
        {
            return nullptr;
        }
    }
}

void CcShard::FetchTableRangeSize(const TableName &table_name,
                                  int32_t partition_id,
                                  NodeGroupId cc_ng_id,
                                  int64_t cc_ng_term)
{
    FetchTableRangeSizeCc *fetch_cc = fetch_range_size_cc_pool_.NextRequest();
    fetch_cc->Reset(table_name, partition_id, this, cc_ng_id, cc_ng_term);
    Enqueue(core_id_, fetch_cc);
}

void CcShard::AdjustDataKeyStats(const TableName &table_name,
                                 int64_t size_delta,
                                 int64_t dirty_delta)
{
    if (table_name.IsMeta())
    {
        return;
    }

    if (size_delta != 0)
    {
        assert(size_delta >= 0 ||
               data_key_count_ >= static_cast<size_t>(-size_delta));
        int64_t new_size = static_cast<int64_t>(data_key_count_) + size_delta;
        if (new_size < 0)
        {
            data_key_count_ = 0;
        }
        else
        {
            data_key_count_ = static_cast<size_t>(new_size);
        }
    }

    if (dirty_delta != 0)
    {
        assert(dirty_delta >= 0 ||
               dirty_data_key_count_ >= static_cast<size_t>(-dirty_delta));
        int64_t new_dirty =
            static_cast<int64_t>(dirty_data_key_count_) + dirty_delta;
        if (new_dirty < 0)
        {
            dirty_data_key_count_ = 0;
        }
        else
        {
            dirty_data_key_count_ = static_cast<size_t>(new_dirty);
        }

        // Check dirty memory thresholds periodically
        if (dirty_memory_check_interval_ > 0 &&
            ++adjust_stats_call_count_ >= dirty_memory_check_interval_)
        {
            adjust_stats_call_count_ = 0;
            CheckAndTriggerCkptByDirtyMemory();
        }
    }
}

std::pair<size_t, size_t> CcShard::GetDataKeyStats() const
{
    return {data_key_count_, dirty_data_key_count_};
}

void CcShard::CheckAndTriggerCkptByDirtyMemory()
{
    if (memory_limit_ == 0 || data_key_count_ == 0 || ckpter_ == nullptr)
    {
        return;
    }

    // Get current memory usage
    if (GetShardHeap() == nullptr)
    {
        return;
    }
    int64_t allocated = 0, committed = 0;
    GetShardHeap()->Full(&allocated, &committed);

    if (allocated <= 0)
    {
        return;
    }

    // Calculate dirty memory
    double dirty_key_ratio = static_cast<double>(dirty_data_key_count_) /
                             static_cast<double>(data_key_count_);
    uint64_t dirty_memory = static_cast<uint64_t>(allocated * dirty_key_ratio);

    // Trigger checkpoint when dirty memory exceeds threshold
    if (dirty_memory > dirty_memory_threshold_bytes_)
    {
        DLOG(INFO) << "Shard " << core_id_
                   << " triggering checkpoint - dirty_memory="
                   << (dirty_memory / (1024 * 1024)) << "MB (threshold="
                   << (dirty_memory_threshold_bytes_ / (1024 * 1024))
                   << "MB), dirty_keys=" << dirty_data_key_count_ << "/"
                   << data_key_count_;

        NotifyCkpt(true, "dirty_memory_threshold");
    }
}

void CcShard::Enqueue(uint32_t thd_id, CcRequestBase *req)
{
    // The memory order in enqueue() of the concurrent queue ensures that the
    // queue size update is visible first.
    cc_queue_size_.fetch_add(1, std::memory_order_relaxed);

    assert(thd_id < thd_token_.size());
    bool ret = cc_queue_.enqueue(thd_token_.at(thd_id), req);
    assert(ret == true);
    (void) ret;

    // Wakes up the tx processor dedicated to this shard when it is asleep. The
    // notify function internally uses a std::mutex before notifying via the
    // condition variable. This is to create a barrier such that the prior queue
    // size update and the enqueue of the cc request precedes notify().
    NotifyTxProcessor();
}

void CcShard::Enqueue(uint32_t thd_id, uint32_t shard_code, CcRequestBase *req)
{
    local_shards_.EnqueueCcRequest(thd_id, shard_code, req);
}

void CcShard::EnqueueWaitListIfMemoryFull(CcRequestBase *req)
{
    if (req->MemoryParkStamp() == 0)
    {
        // First park of this attempt. The stamp is the concluded cycle count
        // plus one so that zero keeps meaning "never parked"; the age of a
        // parked request is the current count plus one, minus the stamp.
        req->SetMemoryParkStamp(ConcludedCkptCycles() + 1);
    }
    cc_wait_list_for_memory_.PushBack(req);
    // Counted even when cache replacement is off: the cleaner then evicts
    // nothing, but it still releases parked requests once the heap is below
    // the limit and defers while it is not.
    ++memory_park_count_;
    WakeUpShardCleanCc();

    const size_t request_bytes = req->ParkedBytes();
    if (request_bytes == 0)
    {
        return;
    }
    parked_bytes_ += request_bytes;
    // Only writes forwarded to a standby hold memory while parked. They leave
    // when a checkpoint covers them; until then they shrink the cache, and
    // past this limit waiting costs more than starting over from the store.
    const uint64_t limit =
        shard_heap_ == nullptr
            ? 0
            : static_cast<uint64_t>(shard_heap_->MemoryLimit()) *
                  FLAGS_standby_parked_write_limit_percent / 100;
    if (limit != 0 && parked_bytes_ >= limit && !txservice_skip_kv)
    {
        LOG_EVERY_SECOND(WARNING)
            << "Subscribe to the primary again: the "
            << cc_wait_list_for_memory_.Size()
            << " requests waiting for memory on shard " << core_id_ << " hold "
            << parked_bytes_ << " bytes, limit " << limit;
        ResubscribeToPrimary();
    }
}

void CcShard::UnlinkParkedRequest(CcRequestBase *req)
{
    const size_t request_bytes = req->ParkedBytes();
    assert(parked_bytes_ >= request_bytes);
    parked_bytes_ -= std::min(parked_bytes_, request_bytes);
    cc_wait_list_for_memory_.Remove(req);
}

bool CcShard::DequeueWaitListAfterMemoryFree(bool deque_all)
{
    // Releases a batch, not the whole list: the caller (ShardCleanCc)
    // re-enqueues itself behind the released requests when this returns
    // false, so between batches those requests execute and consume the freed
    // memory, and the next pass re-checks the heap before releasing more.
    // Releasing everything at once would send the tail of the list into a
    // FindEmplace that fails and re-parks. The batch size only sets the
    // sample period of that feedback loop; 20 vs. dequeue-all measured
    // identically on the tail.
    uint32_t dequeue_cnt = 0;
    while (!cc_wait_list_for_memory_.Empty() && (deque_all || dequeue_cnt < 20))
    {
        // Unlink before re-enqueueing: once on the cc queue, the request is
        // free to execute and park itself again.
        CcRequestBase *req = cc_wait_list_for_memory_.Front();
        UnlinkParkedRequest(req);
        this->Enqueue(LocalCoreId(), req);
        ++dequeue_cnt;
    }

    return cc_wait_list_for_memory_.Empty();
}

void CcShard::RecheckParkedRequests()
{
    parked_to_recheck_ = cc_wait_list_for_memory_.Size();
    OnDirtyDataFlushed();
}

bool CcShard::ReleaseParkedNeedingNoMemory()
{
    constexpr size_t kMaxPerCall = 128;
    for (size_t cnt = 0; cnt < kMaxPerCall && parked_to_recheck_ > 0; ++cnt)
    {
        CcRequestBase *req = cc_wait_list_for_memory_.Front();
        if (req == nullptr)
        {
            // The rest left the list another way since the recheck began.
            parked_to_recheck_ = 0;
            break;
        }
        --parked_to_recheck_;
        if (req->FinishesWithoutMemory())
        {
            UnlinkParkedRequest(req);
            Enqueue(LocalCoreId(), req);
        }
        else
        {
            // Keep waiting. One trip through the list leaves the order of the
            // requests that stay unchanged.
            cc_wait_list_for_memory_.Remove(req);
            cc_wait_list_for_memory_.PushBack(req);
        }
    }
    return parked_to_recheck_ > 0;
}

bool CcShard::MemoryWaitCyclesExhausted(uint64_t stamp) const
{
    // A stamp of s means the request first parked when the concluded cycle
    // count was s - 1; it has waited (cycles + 1) - s cycles since.
    const uint64_t max_wait_cycles = FLAGS_shard_memory_wait_ckpt_cycles;
    return max_wait_cycles != 0 && stamp != 0 &&
           ConcludedCkptCycles() + 1 - stamp >= max_wait_cycles;
}

void CcShard::AbortRequestsAfterMemoryFree(bool reject_fail_fast)
{
    bool replay_waited_out = false;
    for (CcRequestBase *req = cc_wait_list_for_memory_.Front(); req != nullptr;)
    {
        CcRequestBase *next = CcRequestList::NextOf(req);
        const MemoryWait policy = req->MemoryWaitPolicy();
        const bool waited_out =
            policy != MemoryWait::kUnbounded &&
            MemoryWaitCyclesExhausted(req->MemoryParkStamp());
        if (policy == MemoryWait::kOverLimit)
        {
            replay_waited_out = replay_waited_out || waited_out;
        }
        else if ((reject_fail_fast && policy == MemoryWait::kFailFast) ||
                 waited_out)
        {
            // Unlink before aborting: AbortCcRequest may Free() the request
            // back to its pool, where a producer can reuse and re-link it
            // while stale links would still point into this list. An abort
            // hook may also park its request again, at the tail (a store
            // fetch that still has requests waiting on it); this loop then
            // reaches it once more and finds nothing left to reject.
            UnlinkParkedRequest(req);
            req->AbortCcRequest(CcErrorCode::OUT_OF_MEMORY);
        }
        req = next;
    }
    if (replay_waited_out)
    {
        LetReplayExceedMemoryLimit();
    }
}

void CcShard::LetReplayExceedMemoryLimit()
{
    if (shard_heap_ == nullptr)
    {
        return;
    }
    int64_t allocated = 0;
    shard_heap_->Full(&allocated);
    const int64_t used =
        allocated + static_cast<int64_t>(shard_heap_->ReservedBytes());
    const int64_t limit = static_cast<int64_t>(shard_heap_->MemoryLimit());
    replay_memory_limit_ = std::max(used, limit) + limit / 10;
    LOG(WARNING) << "Log replay waited " << FLAGS_shard_memory_wait_ckpt_cycles
                 << " checkpoint cycles for memory on shard " << core_id_
                 << " and goes on above the limit: used " << used
                 << " bytes, limit " << limit << ", now allowed "
                 << replay_memory_limit_;

    for (CcRequestBase *req = cc_wait_list_for_memory_.Front(); req != nullptr;)
    {
        CcRequestBase *next = CcRequestList::NextOf(req);
        if (req->MemoryWaitPolicy() == MemoryWait::kOverLimit)
        {
            UnlinkParkedRequest(req);
            // If it parks again, the new room is used up: it waits as many
            // cycles again.
            req->ClearMemoryParkStamp();
            Enqueue(LocalCoreId(), req);
        }
        req = next;
    }
}

bool CcShard::ReplayMayExceedMemoryLimit()
{
    if (replay_memory_limit_ == 0 || shard_heap_ == nullptr)
    {
        return false;
    }
    int64_t allocated = 0;
    if (!shard_heap_->Full(&allocated))
    {
        replay_memory_limit_ = 0;
        return false;
    }
    return allocated + static_cast<int64_t>(shard_heap_->ReservedBytes()) <
           replay_memory_limit_;
}

size_t CcShard::WaitListSizeForMemory()
{
    return cc_wait_list_for_memory_.Size();
}

void CcShard::WakeUpShardCleanCc()
{
    if (!shard_clean_cc_->InUse())
    {
        shard_clean_cc_->Use();
        Enqueue(core_id_, shard_clean_cc_.get());
    }
}

void CcShard::OnDirtyDataFlushed()
{
    if (clean_retry_deadline_.exchange(0, std::memory_order_acq_rel) != 0)
    {
        // Deferred, and the retry is now ours to run. Newly evictable entries
        // are a reason to start from the base delay again.
        clean_backoff_ = 0;
        Enqueue(core_id_, shard_clean_cc_.get());
    }
    else if (shard_clean_cc_->InUse())
    {
        // Queued or mid-pass -- or deferred with the timer having just claimed
        // the retry. A pass is coming either way; mark it to run once more so
        // entries behind its cursor are reached.
        clean_rescan_requested_ = true;
    }
    // Idle: nothing is parked, so there is nothing to resume.
}

void CcShard::DeferCleanPass(bool productive)
{
    clean_backoff_ = productive
                         ? 0
                         : std::min(static_cast<uint8_t>(clean_backoff_ + 1),
                                    kCleanRetryMaxBackoff);
    const uint64_t now_us =
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count();
    clean_retry_deadline_.store(
        now_us + (kCleanRetryBaseDelayUs << clean_backoff_),
        std::memory_order_release);
}

void CcShard::FireCleanRetryIfDue(uint64_t now_us)
{
    uint64_t deadline = clean_retry_deadline_.load(std::memory_order_acquire);
    if (deadline == 0 || now_us < deadline)
    {
        return;
    }
    if (clean_retry_deadline_.compare_exchange_strong(
            deadline, 0, std::memory_order_acq_rel))
    {
        // From the timer thread: no producer token of this shard's.
        Enqueue(shard_clean_cc_.get());
    }
}

void CcShard::Enqueue(CcRequestBase *req)
{
    cc_queue_size_.fetch_add(1, std::memory_order_relaxed);

    bool ret = cc_queue_.enqueue(req);
    assert(ret == true);
    // This silences the -Wunused-but-set-variable warning without any runtime
    // overhead.
    (void) ret;

    // Wakes up the tx processor dedicated to this shard when it is asleep. The
    // notify function internally uses a std::mutex before notifying via the
    // condition variable. This is to create a barrier such that the prior queue
    // size update and the enqueue of the cc request precedes notify().
    NotifyTxProcessor();
}

void CcShard::EnqueueLowPriorityCcRequest(uint32_t thd_id, CcRequestBase *req)
{
    // The memory order in enqueue() of the concurrent queue ensures that the
    // queue size update is visible first.
    low_priority_cc_queue_size_.fetch_add(1, std::memory_order_relaxed);

    assert(thd_id < low_priority_thd_token_.size());
    bool ret =
        low_priority_cc_queue_.enqueue(low_priority_thd_token_.at(thd_id), req);
    assert(ret == true);
    (void) ret;

    // Wakes up the tx processor dedicated to this shard when it is asleep.
    NotifyTxProcessor();
}

void CcShard::EnqueueLowPriorityCcRequest(CcRequestBase *req)
{
    low_priority_cc_queue_size_.fetch_add(1, std::memory_order_relaxed);

    bool ret = low_priority_cc_queue_.enqueue(req);
    assert(ret == true);
    (void) ret;

    // Wakes up the tx processor dedicated to this shard when it is asleep.
    NotifyTxProcessor();
}

size_t CcShard::ProcessRequests()
{
    size_t total = 0;

    uint32_t queue_size = cc_queue_size_.load(std::memory_order_relaxed);

    if (metrics::enable_memory_usage)
    {
        if (memory_usage_round_++ % metrics::collect_memory_usage_round == 0)
        {
            int64_t allocated, committed;
            mi_thread_stats(&allocated, &committed);
            meter_->Collect(metrics::NAME_MEMORY_USAGE, allocated);
            meter_->Collect(metrics::NAME_FRAGMENT_RATIO,
                            (100 * (static_cast<float>(committed - allocated) /
                                    committed)));
            // These counters are maintained incrementally by all non-meta
            // CCMaps on this shard and include deleted/unknown resident
            // entries. Sampling them here avoids a full cache traversal.
            meter_->Collect(metrics::NAME_RESIDENT_DATA_KEY_COUNT,
                            static_cast<double>(data_key_count_));
            meter_->Collect(metrics::NAME_DIRTY_DATA_KEY_COUNT,
                            static_cast<double>(dirty_data_key_count_));
        }
    }

    if (metrics::enable_standby_metrics)
    {
        if (standby_metrics_round_++ > metrics::collect_standby_metrics_round)
        {
            standby_metrics_round_ = 0;
            CollectStandbyMetrics();
        }
    }

    if (queue_size == 0)
    {
        return total;
    }

    size_t req_cnt = 0;
    do
    {
        req_cnt = cc_queue_.try_dequeue_bulk(req_buf_.begin(), req_buf_.size());
        total += req_cnt;
        assert(cc_queue_size_.load(std::memory_order_relaxed) >= req_cnt);
        cc_queue_size_.fetch_sub(req_cnt, std::memory_order_acq_rel);

        for (size_t i = 0; i < req_cnt; ++i)
        {
            bool finish = req_buf_[i]->Execute(*this);
            if (finish)
            {
                req_buf_[i]->Free();
            }
        }
    } while (req_cnt > (req_buf_.size() >> 1) && total < 1000);

    return total;
}

size_t CcShard::ProcessLowPriorityRequests()
{
    size_t total = 0;
    constexpr uint64_t MAX_PROCESSING_TIME_MICROSECONDS = 50;

    uint32_t low_priority_queue_size =
        low_priority_cc_queue_size_.load(std::memory_order_relaxed);

    if (low_priority_queue_size == 0)
    {
        return 0;
    }

    // Start timing (returns microseconds directly)
    uint64_t start_time_microseconds = ReadTimeMicroseconds();
    uint64_t total_elapsed_microseconds = 0;

    while (total_elapsed_microseconds < MAX_PROCESSING_TIME_MICROSECONDS)
    {
        // Check if queue still has items
        low_priority_queue_size =
            low_priority_cc_queue_size_.load(std::memory_order_relaxed);
        if (low_priority_queue_size == 0)
        {
            break;
        }

        // Dequeue one request
        CcRequestBase *low_priority_req = nullptr;
        bool dequeued = low_priority_cc_queue_.try_dequeue(low_priority_req);

        if (!dequeued || low_priority_req == nullptr)
        {
            // Queue might be empty now, break
            break;
        }

        // Update queue size
        assert(low_priority_cc_queue_size_.load(std::memory_order_relaxed) >=
               1);
        low_priority_cc_queue_size_.fetch_sub(1, std::memory_order_acq_rel);

        // Process the request
        bool finish = low_priority_req->Execute(*this);
        if (finish)
        {
            low_priority_req->Free();
        }
        total++;

        // Check elapsed time (returns microseconds directly)
        uint64_t current_time_microseconds = ReadTimeMicroseconds();
        // Handle potential wraparound (unlikely but safe)
        if (current_time_microseconds >= start_time_microseconds)
        {
            total_elapsed_microseconds =
                current_time_microseconds - start_time_microseconds;
        }
        else
        {
            // Wraparound detected, use max value to break loop
            total_elapsed_microseconds = MAX_PROCESSING_TIME_MICROSECONDS;
        }
    }

    return total;
}

void CcShard::EnqueueLazyFree(std::unique_ptr<TxObject> obj)
{
    if (obj == nullptr)
    {
        return;
    }

    lazy_free_queue_.emplace_back(std::move(obj));
    lazy_free_queue_size_.fetch_add(1, std::memory_order_relaxed);
    NotifyTxProcessor();
}

size_t CcShard::ProcessLazyFreeQueue()
{
    constexpr uint64_t MAX_PROCESSING_TIME_MICROSECONDS = 50;

    if (lazy_free_queue_.empty())
    {
        return 0;
    }

    uint64_t start_time_microseconds = ReadTimeMicroseconds();
    size_t total = 0;

    while (!lazy_free_queue_.empty())
    {
        lazy_free_queue_.pop_back();
        lazy_free_queue_size_.fetch_sub(1, std::memory_order_relaxed);
        ++total;

        uint64_t current_time_microseconds = ReadTimeMicroseconds();
        if (current_time_microseconds < start_time_microseconds ||
            current_time_microseconds - start_time_microseconds >=
                MAX_PROCESSING_TIME_MICROSECONDS)
        {
            break;
        }
    }

    if (lazy_free_queue_.empty())
    {
        lazy_free_queue_.shrink_to_fit();
    }
    else
    {
        NotifyTxProcessor();
    }

    return total;
}

void CcShard::AbortCcRequests(std::vector<CcRequestBase *> &&reqs,
                              CcErrorCode err_code)
{
    // Note: This object ownership is owned by itself. We will delete this
    // object in RequestAborterCc::Free()
    RequestAborterCc *request_aborter =
        new RequestAborterCc(std::move(reqs), err_code);
    Enqueue(request_aborter);
}

TEntry &CcShard::NewTx(int64_t term, bool read_snapshot)
{
    // allocate start timestamp.
    uint64_t start_ts = Now();
    if (read_snapshot)
    {
        // A snapshot read must see what other nodes acknowledged before it
        // started. The timestamp base advances from the wall clock only every
        // 100 ms (LocalCcShards::TimerRun), while another node's commits take
        // timestamps above its own base; so read the wall clock, and advance
        // the base with it.
        const uint64_t wall_ts =
            std::chrono::duration_cast<std::chrono::microseconds>(
                std::chrono::system_clock::now().time_since_epoch())
                .count();
        if (wall_ts > start_ts)
        {
            UpdateTsBase(wall_ts);
            start_ts = wall_ts;
        }
    }

    // Cicurlar iteration to find an available transaction entry.
    size_t cnt = 0;
    while (cnt < tx_vec_.size())
    {
        TEntry &te = tx_vec_[next_tx_idx_];
        if (te.status_ == TxnStatus::Finished ||
            te.status_ == TxnStatus::Committed ||
            te.status_ == TxnStatus::Aborted ||
            te.status_ == TxnStatus::Unknown)
        {
            break;
        }

        ++next_tx_idx_;
        if (next_tx_idx_ >= tx_vec_.size())
        {
            next_tx_idx_ = 0;
        }

        ++cnt;
    }

    if (cnt == tx_vec_.size())
    {
        uint32_t old_size = (uint32_t) tx_vec_.size();
        // Increases the capacity of the tx vector.
        uint32_t new_size = (uint32_t) (tx_vec_.size() * 1.5);
        tx_vec_.reserve(new_size);

        for (uint32_t idx = old_size; idx < new_size; ++idx)
        {
            tx_vec_.emplace_back(idx);
        }

        // position old_size must be an available slot.
        next_tx_idx_ = old_size;
    }

    TEntry &tentry = tx_vec_.at(next_tx_idx_);
    // Reset() set lower_bound ts and commit ts.
    tentry.Reset(
        start_ts, next_tx_ident_.fetch_add(1, std::memory_order_relaxed), term);
    ++next_tx_idx_;
    next_tx_idx_ = next_tx_idx_ == tx_vec_.size() ? 0 : next_tx_idx_;
    return tentry;
}

KeyGapLockAndExtraData *CcShard::NewLock(CcMap *ccm,
                                         LruPage *page,
                                         LruEntry *entry)
{
    // Circular iteration to find an available lock.
    size_t cnt = 0;
    while (cnt < lock_vec_.size())
    {
        KeyGapLockAndExtraData *lk = lock_vec_[next_lock_idx_].get();

        if (lk->GetUsedStatus() == false)
        {
            break;
        }
        ++next_lock_idx_;
        if (next_lock_idx_ >= lock_vec_.size())
        {
            next_lock_idx_ = 0;
        }

        ++cnt;
    }

    if (cnt == lock_vec_.size())
    {
        uint32_t old_size = (uint32_t) lock_vec_.size();
        // Increases the capacity of the lock vector.
        uint32_t new_size = (uint32_t) (lock_vec_.size() * 2);
        lock_vec_.reserve(new_size);

        DLOG(INFO) << "the size of lock array increased to: " << new_size;

        for (uint32_t idx = old_size; idx < new_size; ++idx)
        {
            lock_vec_.emplace_back(std::make_unique<KeyGapLockAndExtraData>());
        }

        // position old_size must be an available slot.
        next_lock_idx_ = old_size;
    }

    KeyGapLockAndExtraData *lk = lock_vec_.at(next_lock_idx_).get();
    assert(!lk->GetUsedStatus());
    lk->Reset(ccm, page, entry);
    lk->SetUsedStatus(true);
    used_lock_count_++;
    ++next_lock_idx_;
    next_lock_idx_ = next_lock_idx_ == lock_vec_.size() ? 0 : next_lock_idx_;
    return lk;
}

TEntry *CcShard::LocateTx(const TxId &tx_id)
{
    if (tx_id.Empty())
    {
        return nullptr;
    }

    TEntry &tentry = tx_vec_.at(tx_id.vec_idx_);
    return tentry.ident_ == tx_id.ident_ ? &tentry : nullptr;
}

TEntry *CcShard::LocateTx(TxNumber tx_number)
{
    // The lower 4 bytes represent the identity on a core, while the higher
    // 4 bytes represent the global core ID.
    uint32_t identity = tx_number & 0xFFFFFFFF;

    for (TEntry &tx_entry : tx_vec_)
    {
        if (tx_entry.ident_ == identity)
        {
            return &tx_entry;
        }
    }

    return nullptr;
}

CacheEvictPolicy CcShard::GetCacheEvictPolicy() const
{
    return local_shards_.cache_evict_policy_;
}

uint64_t CcShard::LargeObjThresholdBytes() const
{
    assert(local_shards_.cache_evict_policy_ == CacheEvictPolicy::LO_LRU);
    return local_shards_.u_cache_evict_policy_.lo_lru.large_obj_threshold_bytes;
}

void CcShard::DetachLru(LruPage *page)
{
    LruPage *prev = page->lru_prev_;
    LruPage *next = page->lru_next_;
    // If page is the head to start looking for cc entry to kickout, move
    // the clean head to the next page
    if (clean_start_ccp_ == page)
    {
        clean_start_ccp_ = page->lru_next_;
    }

    if (GetCacheEvictPolicy() == CacheEvictPolicy::LO_LRU)
    {
        // If page is the head of the protected list, advance the protected list
        // head to the next page.
        if (protected_head_page_ == page)
        {
            assert(protected_head_page_ != &tail_ccp_);
            protected_head_page_ = protected_head_page_->lru_next_;
            assert(protected_head_page_ == &tail_ccp_ ||
                   protected_head_page_->large_obj_page_ == true);
        }
    }

    assert(prev != nullptr && next != nullptr);
    prev->lru_next_ = next;
    next->lru_prev_ = prev;
    page->lru_prev_ = nullptr;
    page->lru_next_ = nullptr;
}

// Replace the old_page with new_page in LRU after defrag recreating the cc page
void CcShard::ReplaceLru(LruPage *old_page, LruPage *new_page)
{
    assert(old_page->lru_prev_ != nullptr && old_page->lru_next_ != nullptr);
    LruPage *lru_prev = old_page->lru_prev_;
    old_page->lru_prev_ = nullptr;
    LruPage *lru_next = old_page->lru_next_;
    old_page->lru_next_ = nullptr;
    // If old page is the head to start looking for cc entry to kickout, move
    // the clean head to the new page
    if (clean_start_ccp_ == old_page)
    {
        clean_start_ccp_ = new_page;
    }

    if (GetCacheEvictPolicy() == CacheEvictPolicy::LO_LRU)
    {
        assert(old_page->large_obj_page_ == new_page->large_obj_page_);
        // If old page is the head of the protected list, move the protected
        // list head to the new page.
        if (protected_head_page_ != &tail_ccp_)
        {
            if (protected_head_page_ == old_page)
            {
                protected_head_page_ = new_page;
            }
            assert(protected_head_page_->large_obj_page_ == true);
        }
        else
        {
            assert(old_page->large_obj_page_ == false);
        }
    }

    lru_prev->lru_next_ = new_page;
    lru_next->lru_prev_ = new_page;
    new_page->lru_next_ = lru_next;
    new_page->lru_prev_ = lru_prev;
}

void CcShard::UpdateLruList(LruPage *page, bool is_emplace)
{
    // We should not add meta cc map page into lru list since they
    // should never be kicked out of memory.
    TableType tbl_type = page->parent_map_->table_name_.Type();
    if (tbl_type != TableType::Primary && tbl_type != TableType::Secondary &&
        tbl_type != TableType::UniqueSecondary)
    {
        assert(page->lru_next_ == nullptr && page->lru_prev_ == nullptr);
        return;
    }

    LruPage *tail_cpp_ptr = &tail_ccp_;
    LruPage **insert_before = nullptr;
    if (GetCacheEvictPolicy() == CacheEvictPolicy::LRU)
    {
        insert_before = &tail_cpp_ptr;
    }
    else if (GetCacheEvictPolicy() == CacheEvictPolicy::LO_LRU)
    {
        // Determine insertion point depending on whether the page holds large
        // object.
        if (page->large_obj_page_)
        {
            insert_before = &tail_cpp_ptr;
        }
        else
        {
            if (protected_head_page_ == page)
            {
                assert(page != &tail_ccp_);
                protected_head_page_ = page->lru_next_;
            }
            insert_before = &protected_head_page_;
        }
    }
    else
    {
        assert(false);
    }

    // page already at the tail/protected_head_page_, do nothing
    if (page->lru_next_ == *insert_before &&
        (*insert_before)->lru_prev_ == page)
    {
        // Even when the page is already at the correct position, we still need
        // to update protected_head_page_ for the case where a large object page
        // sits just before tail_ccp_ while protected_head_page_ has not been
        // set yet (i.e. protected_head_page_ == &tail_ccp_).  This happens in
        // production when EnsureLargeObjOccupyPageAlone() promotes the most-
        // recently-accessed small page (already at tail->lru_prev_) to a large
        // page and calls UpdateLruList immediately after.
        if (GetCacheEvictPolicy() == CacheEvictPolicy::LO_LRU &&
            page->large_obj_page_ && protected_head_page_ == &tail_ccp_)
        {
            protected_head_page_ = page;
        }
        ++access_counter_;
        page->last_access_ts_ = access_counter_;
        return;
    }

    // Remove the page from its current position in the list (if present).
    if (page->lru_next_ != nullptr)
    {
        DetachLru(page);
    }

    LruPage *insert_after = (*insert_before)->lru_prev_;
    insert_after->lru_next_ = page;
    (*insert_before)->lru_prev_ = page;
    page->lru_next_ = *insert_before;
    page->lru_prev_ = insert_after;

    ++access_counter_;
    page->last_access_ts_ = access_counter_;

    if (GetCacheEvictPolicy() == CacheEvictPolicy::LO_LRU)
    {
        // Maintain protected_head_page_: when a large object page is inserted
        // and the protected list was empty (protected_head_page_ ==
        // &tail_ccp_), the new page becomes the protected head.
        if (protected_head_page_ == &tail_ccp_)
        {
            if (page->large_obj_page_)
            {
                protected_head_page_ = page;
            }
        }
        else
        {
            assert(protected_head_page_->large_obj_page_ == true);
        }
    }

    // If the update is a emplace update, these new loaded data might be
    // kickable from cc map. Usually if the clean_start_page is at tail we're
    // not able to load new data into memory, except some special case where we
    // use force_load. In these cases the new loaded data should be able to be
    // kicked from memory once it is unpinned. Set clean_start_page at the new
    // updated page in this case.
    if (is_emplace && clean_start_ccp_ == &tail_ccp_)
    {
        clean_start_ccp_ = page;
    }
}

TxLockInfo *CcShard::UpsertLockHoldingTx(TxNumber txn,
                                         int64_t tx_term,
                                         LruEntry *cce_ptr,
                                         bool is_key_write_lock,
                                         NodeGroupId cc_ng_id,
                                         TableType table_type)
{
    auto [ng_it, is_new_ng] = lock_holding_txs_.try_emplace(cc_ng_id);
    auto [tx_it, is_new_tx] = ng_it->second.try_emplace(txn);

    if (is_new_tx)
    {
        tx_it->second = GetTxLockInfo(tx_term);
    }
    if (cce_ptr != nullptr)
    {
        tx_it->second->cce_list_.emplace(cce_ptr);
    }
    const uint64_t now = Now();
    tx_it->second->last_recover_ts_ = now;

    if (is_key_write_lock)
    {
        // Every write lock moves the stamp: while a counting write lock is
        // held, the checkpoint stays below the latest grant
        // (TxLockInfo::wlock_ts_).
        tx_it->second->wlock_ts_ = now;
        // Decided per write lock, from the locked entry's table: the tx's
        // locks span many tables.
        if (!tx_it->second->holds_ckpt_wlock_ &&
            TxLockInfo::WriteLockHoldsBackCheckpoint(table_type))
        {
            tx_it->second->holds_ckpt_wlock_ = true;
        }
    }
    return tx_it->second.get();
}

void CcShard::OnWriteLockDowngraded(TxNumber txn,
                                    NodeGroupId cc_ng_id,
                                    TableType table_type)
{
    if (!TxLockInfo::WriteLockHoldsBackCheckpoint(table_type))
    {
        // This lock never set holds_ckpt_wlock_.
        return;
    }

    auto ng_it = lock_holding_txs_.find(cc_ng_id);
    if (ng_it == lock_holding_txs_.end())
    {
        return;
    }
    auto tx_it = ng_it->second.find(txn);
    if (tx_it == ng_it->second.end())
    {
        return;
    }
    TxLockInfo &lk_info = *tx_it->second;

    // holds_ckpt_wlock_ covers all of the tx's write locks in the shard. Keep
    // it while another counting write lock remains.
    for (LruEntry *cce : lk_info.cce_list_)
    {
        const NonBlockingLock *lock = cce->GetKeyLock();
        const CcMap *ccm = cce->GetCcMap();
        if (lock != nullptr && ccm != nullptr && lock->HasWriteLock(txn) &&
            TxLockInfo::WriteLockHoldsBackCheckpoint(ccm->table_name_.Type()))
        {
            return;
        }
    }
    lk_info.holds_ckpt_wlock_ = false;
}

void CcShard::DeleteLockHoldingTx(TxNumber txn,
                                  LruEntry *cce_ptr,
                                  NodeGroupId cc_ng_id)
{
    auto ng_it = lock_holding_txs_.find(cc_ng_id);
    if (ng_it == lock_holding_txs_.end())
    {
        return;
    }

    auto tx_it = ng_it->second.find(txn);
    if (tx_it == ng_it->second.end())
    {
        return;
    }
    TxLockInfo::uptr &lk_info = tx_it->second;
    lk_info->cce_list_.erase(cce_ptr);

    if (lk_info->cce_list_.empty())
    {
        RecycleTxLockInfo(std::move(lk_info));
        ng_it->second.erase(tx_it);
    }
}

void CcShard::DropLockHoldingTxs(NodeGroupId cc_ng_id)
{
    auto it = lock_holding_txs_.find(cc_ng_id);
    if (it == lock_holding_txs_.end())
    {
        return;
    }
    for (auto &[txn, lk_info] : it->second)
    {
        RecycleTxLockInfo(std::move(lk_info));
    }

    lock_holding_txs_.erase(cc_ng_id);
}

void CcShard::CheckRecoverTx(TxNumber lock_holding_txn,
                             uint32_t cc_ng_id,
                             int64_t cc_ng_term)
{
    auto ng_it = lock_holding_txs_.find(cc_ng_id);
    if (ng_it == lock_holding_txs_.end())
    {
        return;
    }
    auto tx_it = ng_it->second.find(lock_holding_txn);
    if (tx_it == ng_it->second.end())
    {
        return;
    }

    if (CheckRecoverTx(lock_holding_txn, *tx_it->second, cc_ng_id, cc_ng_term))
    {
        // The in-place repair emptied the entry.
        RecycleTxLockInfo(std::move(tx_it->second));
        ng_it->second.erase(tx_it);
    }
}

bool CcShard::CheckRecoverTx(TxNumber lock_holding_txn,
                             TxLockInfo &lk_info,
                             uint32_t cc_ng_id,
                             int64_t cc_ng_term)
{
    constexpr uint64_t ts_gap =
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::seconds(5))
            .count();

    uint64_t now_ts = Now();

    // If the tx has been holding a lock/intention for an extended period of
    // time (more than 5 seconds), reconciles its registry entry with the
    // actual lock state and inquires the tx's status. If the tx has failed
    // or committed, recovers the orphan lock/intention. Or, does nothing and
    // waits for the tx to make further actions.
    if (now_ts - lk_info.last_recover_ts_ < ts_gap)
    {
        return false;
    }

    // Updates the last_recover_ts field, so that following
    // conflicting tx's will not try recovery immediately,
    // avoiding a flood of recovery requests.
    lk_info.last_recover_ts_ = now_ts;

    // In-place registry/lock reconciliation: a reference whose cc entry lock
    // no longer lists the tx is a leak regardless of the tx's liveness —
    // registration and release are paired on this shard, so a live tx is
    // never legitimately registered without holding the lock. The check is
    // one SearchLock, so repair it right where it is discovered.
    size_t removed_stale = 0;
    bool has_real_lock = false;
    for (auto cce_it = lk_info.cce_list_.begin();
         cce_it != lk_info.cce_list_.end();)
    {
        LruEntry *cce = *cce_it;
        NonBlockingLock *lock = cce->GetKeyLock();
        LockType lk_type = lock != nullptr ? lock->SearchLock(lock_holding_txn)
                                           : LockType::NoLock;
        if (lk_type == LockType::NoLock)
        {
            auto next_it = std::next(cce_it);
            lk_info.cce_list_.erase(cce_it);
            cce_it = next_it;
            ++removed_stale;
        }
        else
        {
            has_real_lock = true;
            ++cce_it;
        }
    }

    if (removed_stale > 0)
    {
        LOG(WARNING) << "Lock registry repair: removed " << removed_stale
                     << " stale reference(s) of txn " << lock_holding_txn
                     << " on core #" << core_id_ << " (ng#" << cc_ng_id
                     << "): the cc entry lock no longer lists the tx.";
    }

    if (!has_real_lock)
    {
        // Nothing is really held; the entry is empty and the caller erases
        // it, un-pinning the checkpoint watermark immediately.
        return true;
    }

    uint32_t tx_node_group = TxNumberNodeGroup(lock_holding_txn);

    CODE_FAULT_INJECTOR("recover_local_txn", { tx_node_group = 12345; })

    if (tx_node_group == Sharder::Instance().NativeNodeGroup() &&
        cc_ng_id == tx_node_group)
    {
        // Locally-coordinated tx holding real locks: probe its liveness on
        // the owner shard via a self-driving cc request. Lock mutation
        // happens in the probe's resolve phase (RecoverDeadTxLocks), never
        // here.
        RecoverDeadTxCc *probe = recover_dead_tx_cc_pool_.NextRequest();
        if (probe != nullptr)
        {
            probe->Reset(lock_holding_txn,
                         cc_ng_id,
                         cc_ng_term,
                         lk_info.tx_coord_term_,
                         lk_info.wlock_ts_,
                         core_id_);
            Enqueue(core_id_, TxNumberGlobalCoreId(lock_holding_txn), probe);
        }
        return false;
    }

    // A tx coordinated by another node group: recovery must ask the
    // remote coordinator (and possibly the log group) for the outcome.
    if (Sharder::Instance().LeaderTerm(cc_ng_id) > 0)
    {
        LOG(WARNING) << "orphan lock detected, lock holding txn: "
                     << lock_holding_txn << ", try to recover";
        Sharder::Instance().RecoverTx(lock_holding_txn,
                                      lk_info.tx_coord_term_,
                                      lk_info.wlock_ts_,
                                      cc_ng_id,
                                      cc_ng_term);
    }
    // else: the cc node group of the participant (where the lock resides)
    // has failed over to a new leader. There is no need to recover the
    // orphan lock in the old leader because the cc map will be cleared
    // anyway.

    return false;
}

void CcShard::ClearTx(TxNumber txn)
{
    for (auto &ng_pair : lock_holding_txs_)
    {
        auto tx_it = ng_pair.second.find(txn);
        if (tx_it == ng_pair.second.end())
        {
            continue;
        }

        TxLockInfo::uptr &lk_info = tx_it->second;
        const bool track_schema_cntl = IsNative(ng_pair.first);
        for (auto &lru_ptr : lk_info->cce_list_)
        {
            // This is only called when a tx is aborted after asking log/tx
            // owner, so the cce is not updated in this case. So we do not need
            // to worry about needing to pop blocking commands from cce.
            NonBlockingLock *lock = lru_ptr->GetKeyLock();
            if (lock != nullptr)
            {
                // The entry's own table, read before the lock is cleared: the
                // tx's locks span many tables.
                const CcMap *ccm = lru_ptr->GetCcMap();
                LockType lt = lock->ClearTx(txn, this);
                if (lt == LockType::WriteLock)
                {
                    lru_ptr->GetKeyGapLockAndExtraData()->ClearTx();
                }

                if (FLAGS_cmd_read_catalog && ccm != nullptr &&
                    ccm->table_name_.Type() == TableType::Catalog)
                {
                    // Do not recycle the lock on Catalog since it's frequently
                    // accessed.
                    continue;
                }

                lru_ptr->RecycleKeyLock(*this);
            }
        }
        if (track_schema_cntl)
        {
            for (auto &[tbl_name, schema_cntl] : catalog_rw_cntl_)
            {
                if (schema_cntl != nullptr)
                {
                    schema_cntl->FinishWriter(txn);
                }
            }
        }
        RecycleTxLockInfo(std::move(lk_info));
        ng_pair.second.erase(tx_it);
    }
}

void CcShard::RecoverDeadTxLocks(TxNumber txn,
                                 NodeGroupId cc_ng_id,
                                 int64_t cc_ng_term,
                                 int64_t tx_coord_term,
                                 uint64_t wlock_ts,
                                 RecoverDeadTxCc::Verdict verdict)
{
    assert(verdict != RecoverDeadTxCc::Verdict::Alive);

    auto ng_it = lock_holding_txs_.find(cc_ng_id);
    if (ng_it == lock_holding_txs_.end())
    {
        return;
    }
    auto tx_it = ng_it->second.find(txn);
    if (tx_it == ng_it->second.end())
    {
        // Released (or cleared by a node-group wipe) between the probe and
        // this resolve. Nothing to do.
        return;
    }

    TxLockInfo &lk_info = *tx_it->second;
    size_t released_reads = 0;
    size_t released_writes = 0;
    size_t removed_stale = 0;
    size_t handoff_writes = 0;
    size_t kept_writes = 0;

    // Locks are released with the type-specific NonBlockingLock methods, so
    // nothing in the loop mutates cce_list_ behind the iterator; a cleared
    // reference is erased in place and the registry entry is finalized once
    // after the loop.
    for (auto cce_it = lk_info.cce_list_.begin();
         cce_it != lk_info.cce_list_.end();)
    {
        LruEntry *cce = *cce_it;
        CcMap *ccm = cce->GetCcMap();
        NonBlockingLock *lock = cce->GetKeyLock();
        LockType lk_type =
            lock != nullptr ? lock->SearchLock(txn) : LockType::NoLock;
        // Whether to return the cce's key-lock struct to the pool after
        // releasing. Catalog entries are exempt while cmd_read_catalog is
        // on: every command reads the catalog, so keeping the hot lock
        // struct avoids recycle churn (mirrors CcShard::ClearTx). Note that
        // whenever lock != nullptr the struct is attached to the cce, and
        // an attached struct always carries the map binding its Reset()
        // set, so ccm is non-null in every branch that consults this — the
        // null check is unreachable hardening only.
        bool recycle_lock =
            ccm == nullptr || !(FLAGS_cmd_read_catalog &&
                                ccm->table_name_.Type() == TableType::Catalog);
        bool release_ref = false;
        switch (lk_type)
        {
        case LockType::ReadLock:
        {
            // Releasing a finished tx's read lock never loses data: reads
            // protect no pending value.
            lock->ReleaseReadLock(txn, this);
            release_ref = true;
            ++released_reads;
            break;
        }
        case LockType::ReadIntent:
        {
            // release_all drops the whole intent count: the owner is gone
            // and will never decrement it itself.
            lock->ReleaseReadIntent(txn, true);
            release_ref = true;
            ++released_reads;
            break;
        }
        case LockType::WriteIntent:
        {
            bool is_meta = ccm != nullptr ? ccm->table_name_.IsMeta() : false;
            if (is_meta)
            {
                // Meta intents are the prepare-stage locks of 2PC ops that
                // log-based recovery owns across stages — hand off.
                ++handoff_writes;
            }
            else
            {
                // A data write intent guards no pending value in any WAL
                // mode: the upgrade to a full write lock happens before the
                // commit decision, which happens before WriteLog, so a log
                // record can never reference an intent-only key. The intent
                // is a read-side reservation and is released like a read
                // lock — no settle/window gating.
                lock->ReleaseWriteIntent(txn, this);
                release_ref = true;
                ++released_writes;
            }
            break;
        }
        case LockType::WriteLock:
        {
            bool is_meta = ccm != nullptr ? ccm->table_name_.IsMeta() : false;
            if (!txservice_skip_wal || is_meta)
            {
                // The log group is the sound authority here: data writes
                // are logged when the WAL is on, and multi-stage 2PC (meta)
                // logs are written even under skip_wal. Hand off regardless
                // of the verdict — the log path determines the outcome and,
                // for a committed tx, replays the records before releasing.
                ++handoff_writes;
            }
            else if (
                verdict == RecoverDeadTxCc::Verdict::Dead ||
                (FLAGS_committed_write_recover_window_seconds > 0 &&
                 Now() > wlock_ts +
                             static_cast<uint64_t>(
                                 FLAGS_committed_write_recover_window_seconds) *
                                 1000000))
            {
                // Data write without a WAL: the log is blind to it, so the
                // decision is local. Under Verdict::Dead the owner will
                // never run post-processing again — the pending write was
                // either fully installed before the TEntry settled, or
                // never will be — so abort-clear is safe. For a
                // resident Committed tx past the recover window, the
                // pending write is considered lost: without a data WAL
                // there is no sound way to recover it — post-processing
                // retries cover transient failures only — and holding the
                // lock forever pins the checkpoint and blocks writers for
                // a value that is already beyond the durability contract.
                //
                // Abort-clearing a write is more than releasing the lock:
                // the pending dirty payload/buffered commands must be
                // discarded too (KeyGapLockAndExtraData::ClearTx). The
                // object argument stays null: this is an abort-side
                // release, the object is unchanged, so parked blocked
                // commands' conditions cannot have become true and they
                // correctly stay parked.
                lock->ReleaseWriteLock(txn, this);
                cce->GetKeyGapLockAndExtraData()->ClearTx();
                release_ref = true;
                ++released_writes;
            }
            else
            {
                // Verdict::Committed within the recover window: the owner's
                // post-processing may still be running, and it is what
                // installs the pending value and then releases this lock —
                // leave it alone.
                ++kept_writes;
            }
            break;
        }
        case LockType::NoLock:
        default:
        {
            // Went stale between the probe's two hops; same repair as
            // CheckRecoverTx's in-place reconciliation.
            release_ref = true;
            ++removed_stale;
            break;
        }
        }

        if (release_ref)
        {
            if (lk_type != LockType::NoLock && recycle_lock)
            {
                cce->RecycleKeyLock(*this);
            }
            auto next_it = std::next(cce_it);
            lk_info.cce_list_.erase(cce_it);
            cce_it = next_it;
        }
        else
        {
            ++cce_it;
        }
    }

    // Finalize the registry entry once: recycle it when nothing is left.
    if (lk_info.cce_list_.empty())
    {
        RecycleTxLockInfo(std::move(tx_it->second));
        ng_it->second.erase(tx_it);
    }

    if (handoff_writes > 0)
    {
        // Hand these write locks to the log-consulting recovery path. This
        // only enqueues a task; the RecoveryService's own thread makes the
        // blocking log_agent_->RecoverTx RPC — it must not run here on the
        // TxProcessor, and the log group replies by shipping committed
        // records back over the RecoveryService's replay stream, which
        // applies them before releasing the locks (a never-committed tx is
        // cleared via ClearTxCc instead).
        Sharder::Instance().RecoverTx(
            txn, tx_coord_term, wlock_ts, cc_ng_id, cc_ng_term);
    }

    LOG(WARNING) << "Orphan lock recovery: txn " << txn
                 << " is not alive but was registered on core #" << core_id_
                 << " (ng#" << cc_ng_id << ", wlock_ts=" << wlock_ts
                 << "): released " << released_reads
                 << " read lock(s)/intent(s) and " << released_writes
                 << " write lock(s)/intent(s), removed " << removed_stale
                 << " stale reference(s), handed " << handoff_writes
                 << " write lock(s)/intent(s) to log-based recovery, left "
                 << kept_writes << " to the owner's post-processing.";
}

void CcShard::VerifyLruList()
{
    LruPage *pre = &head_ccp_;
    for (LruPage *cur = head_ccp_.lru_next_; cur != nullptr;
         cur = cur->lru_next_)
    {
        assert(pre->lru_next_ == cur && cur->lru_prev_ == pre);
        pre = cur;
    }
    assert(pre == &tail_ccp_);
    // This silences the -Wunused-but-set-variable warning without any runtime
    // overhead.
    (void) pre;
}

/**
 * @brief Kick out freeable entries from ccmap.
 *
 * @return A pair, the first of which is the number of freed entries in ccmap,
 * and the second is a bool value that is true if should yield this shard clean
 * operation.
 */
std::pair<size_t, bool> CcShard::Clean()
{
    LruPage *ccp = !txservice_skip_kv && clean_start_ccp_ ? clean_start_ccp_
                                                          : head_ccp_.lru_next_;

    size_t free_cnt = 0;
    bool yield = false;

#ifndef RUNNING_TXSERVICE_CTEST
    size_t clean_page_cnt = 0, scan_page_cnt = 0;
    uint64_t begin_ts =
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::high_resolution_clock::now().time_since_epoch())
            .count();
    while (scan_page_cnt < CcShard::freeBatchSize && ccp != &tail_ccp_)
    {
        // merge and removal might happen during Clean so ccp and ccp->lru_next_
        // might change
        auto [freed, next] = ccp->parent_map_->CleanPageAndReBalance(ccp);
        free_cnt += freed;
        ccp = next;
        ++scan_page_cnt;
        clean_page_cnt = (freed > 0 ? (clean_page_cnt + 1) : clean_page_cnt);
        if (clean_page_cnt % 4 == 0)
        {
            uint64_t current_ts =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::high_resolution_clock::now()
                        .time_since_epoch())
                    .count();
            if (current_ts - begin_ts >= CcShard::maxDuration)
            {
                break;
            }
        }
    }

    yield = ccp != &tail_ccp_;
#else
    ccp = head_ccp_.lru_next_;
    while (ccp != &tail_ccp_)
    {
        // merge and removal might happen during Clean so ccp and ccp->lru_next_
        // might change
        auto [freed, next] = ccp->parent_map_->CleanPageAndReBalance(ccp);
        free_cnt += freed;
        ccp = next;
    }
#endif
    clean_start_ccp_ = ccp;

    return {free_cnt, yield};
}

/**
 * @brief Flush Entry to KvStore. Now, only used for test.
 *
 */
bool CcShard::FlushEntryForTest(
    std::unordered_map<std::string_view,
                       std::vector<std::unique_ptr<FlushTaskEntry>>>
        &flush_task_entries,
    bool only_archives)
{
    // TODO(lzx): Now, only flush archives synchronously for test.
    if (only_archives)
    {
        return ckpter_->FlushArchiveForTest(flush_task_entries);
    }
    else
    {
        return (ckpter_->CkptEntryForTest(flush_task_entries)) &&
               (ckpter_->FlushArchiveForTest(flush_task_entries));
    }
}

void CcShard::NotifyCkpt(bool request_ckpt, const char *reason)
{
    if (ckpter_ != nullptr)
    {
        ckpter_->Notify(request_ckpt, reason);
    }
}

void CcShard::HurryCkpt(const char *reason)
{
    if (ckpter_ != nullptr)
    {
        ckpter_->HurryCkpt(reason);
    }
}

bool CcShard::IsOngoingDataSync() const
{
    return ckpter_ != nullptr && ckpter_->IsOngoingDataSync();
}

uint64_t CcShard::ConcludedCkptCycles() const
{
    return ckpter_ != nullptr ? ckpter_->ConcludedCkptCycles() : 0;
}

void CcShard::DispatchTask(uint16_t cc_shard_idx,
                           std::function<bool(CcShard &)> task)
{
    RunOnTxProcessorCc *cc_req = run_on_tx_processor_cc_pool_.NextRequest();
    cc_req->Reset(std::move(task));

    uint32_t producer_thd_id = core_id_;
    Enqueue(producer_thd_id, cc_shard_idx, cc_req);
}

std::pair<bool, const CatalogEntry *> CcShard::CreateCatalog(
    const TableName &table_name,
    NodeGroupId cc_ng_id,
    const std::string &catalog_image,
    uint64_t commit_ts)
{
    return local_shards_.CreateCatalog(
        table_name, cc_ng_id, catalog_image, commit_ts);
}

std::pair<bool, const CatalogEntry *> CcShard::CreateReplayCatalog(
    const TableName &table_name,
    NodeGroupId cc_ng_id,
    const std::string &old_schema_image,
    const std::string &new_schema_image,
    uint64_t old_schema_ts,
    uint64_t dirty_schema_ts)
{
    return local_shards_.CreateReplayCatalog(table_name,
                                             cc_ng_id,
                                             old_schema_image,
                                             new_schema_image,
                                             old_schema_ts,
                                             dirty_schema_ts);
}

CatalogEntry *CcShard::CreateDirtyCatalog(const TableName &table_name,
                                          NodeGroupId cc_ng_id,
                                          const std::string &catalog_image,
                                          uint64_t commit_ts)
{
    return local_shards_.CreateDirtyCatalog(
        table_name, cc_ng_id, catalog_image, commit_ts);
}

void CcShard::UpdateDirtyCatalog(const TableName &table_name,
                                 const std::string &catalog_image,
                                 CatalogEntry *catalog_entry)
{
    return local_shards_.UpdateDirtyCatalog(
        table_name, catalog_image, catalog_entry);
}

CatalogEntry *CcShard::GetCatalog(const TableName &table_name,
                                  NodeGroupId cc_ng_id)
{
    return local_shards_.GetCatalog(table_name, cc_ng_id);
}

void CcShard::InitTableRanges(const TableName &range_table_name,
                              std::vector<InitRangeEntry> &init_ranges,
                              NodeGroupId ng_id,
                              bool fully_cached)
{
    local_shards_.InitTableRanges(
        range_table_name, init_ranges, ng_id, fully_cached);
}

std::map<TxKey, TableRangeEntry::uptr> *CcShard::GetTableRangesForATable(
    const TableName &range_table_name, const NodeGroupId ng_id)
{
    return local_shards_.GetTableRangesForATable(range_table_name, ng_id);
}

void CcShard::FetchCatalog(const TableName &table_name,
                           NodeGroupId cc_ng_id,
                           int64_t cc_ng_term,
                           CcRequestBase *requester)
{
    assert(cc_ng_term > 0);
    FetchCatalogCc *fetch_req = nullptr;
    auto tab_it = fetch_reqs_.find(table_name);
    if (tab_it != fetch_reqs_.end())
    {
        fetch_req = static_cast<FetchCatalogCc *>(tab_it->second.get());
    }
    else
    {
        assert(!(txservice_skip_kv && (Sharder::Instance().GetPrimaryNodeId() ==
                                       Sharder::Instance().NodeId())));
        // All standby nodes should fetch catalog from primary node.
        bool fetch_from_primary =
            IsStandbyTx(cc_ng_term) &&
            (Sharder::Instance().StandbyNodeTerm() == cc_ng_term ||
             Sharder::Instance().CandidateStandbyNodeTerm() == cc_ng_term) &&
            Sharder::Instance().StandbyBecomingLeaderNodeTerm() == -1;
        std::unique_ptr<FetchCatalogCc> fetch_catalog_cc =
            std::make_unique<FetchCatalogCc>(
                table_name, *this, cc_ng_id, cc_ng_term, fetch_from_primary);

        fetch_req = fetch_catalog_cc.get();
        fetch_reqs_.emplace(table_name, std::move(fetch_catalog_cc));
        if (fetch_from_primary)
        {
            int64_t primary_node_id = Sharder::Instance().GetPrimaryNodeId();
            auto channel =
                Sharder::Instance().GetCcNodeServiceChannel(primary_node_id);
            assert(channel != nullptr);
            if (!channel)
            {
                if (requester)
                {
                    // Renqueue the requester to retry.
                    Enqueue(core_id_, requester);
                }
                RemoveFetchRequest(table_name);
                return;
            }
            FetchCatalogClosure *closure = new FetchCatalogClosure(fetch_req);
            closure->SetChannel(primary_node_id, channel);
            auto req = closure->FetchPayloadRequest();
            CatalogKey key(table_name);
            std::string key_str;
            key.Serialize(key_str);
            req->set_key_str(std::move(key_str));
            req->set_node_group_id(cc_ng_id);
            req->set_table_name_str(catalog_ccm_name.String());
            req->set_table_type(remote::ToRemoteType::ConvertTableType(
                catalog_ccm_name.Type()));
            req->set_table_engine(remote::ToRemoteType::ConvertTableEngine(
                catalog_ccm_name.Engine()));

            int64_t primary_node_term = PrimaryTermFromStandbyTerm(cc_ng_term);
            req->set_primary_leader_term(primary_node_term);
            req->set_key_shard_code(cc_ng_id << 10);
            closure->Controller()->set_timeout_ms(5000);
            closure->Controller()->set_write_to_socket_in_background(true);
            remote::CcRpcService_Stub stub(channel.get());
            stub.FetchCatalog(closure->Controller(),
                              closure->FetchPayloadRequest(),
                              closure->FetchPayloadResponse(),
                              closure);
        }
        else
        {
            local_shards_.store_hd_->FetchTableCatalog(table_name, fetch_req);
        }
    }

    if (requester != nullptr)
    {
        fetch_req->AddRequester(requester);
    }
}

void CcShard::FetchTableStatistics(const TableName &table_name,
                                   NodeGroupId cc_ng_id,
                                   int64_t cc_ng_term,
                                   CcRequestBase *requester)
{
    FetchTableStatisticsCc *fetch_req = nullptr;
    auto tab_it = fetch_reqs_.find(table_name);
    if (tab_it != fetch_reqs_.end())
    {
        fetch_req = static_cast<FetchTableStatisticsCc *>(tab_it->second.get());
    }
    else
    {
        std::unique_ptr<FetchTableStatisticsCc> fetch_statistics_cc =
            std::make_unique<FetchTableStatisticsCc>(
                table_name, *this, cc_ng_id, cc_ng_term);
        fetch_req = fetch_statistics_cc.get();
        fetch_reqs_.emplace(table_name, std::move(fetch_statistics_cc));
    }

    fetch_req->AddRequester(requester);
    if (fetch_req->RequesterCount() == 1)
    {
        local_shards_.store_hd_->FetchCurrentTableStatistics(table_name,
                                                             fetch_req);
    }
}

void CcShard::FetchTableRanges(const TableName &table_name,
                               CcRequestBase *requester,
                               NodeGroupId cc_ng_id,
                               int64_t cc_ng_term)
{
    auto [fetch_req, is_new] =
        TableRangesFetch(table_name, cc_ng_id, cc_ng_term);
    fetch_req->AddRequester(requester);
    if (is_new)
    {
        local_shards_.store_hd_->FetchTableRanges(fetch_req);
    }
}

void CcShard::FetchTableRangesForSize(const TableName &table_name,
                                      FetchTableRangeSizeCc *requester,
                                      NodeGroupId cc_ng_id,
                                      int64_t cc_ng_term)
{
    auto [fetch_req, is_new] =
        TableRangesFetch(table_name, cc_ng_id, cc_ng_term);
    fetch_req->AddSizeRequester(requester);
    if (is_new)
    {
        local_shards_.store_hd_->FetchTableRanges(fetch_req);
    }
}

std::pair<FetchTableRangesCc *, bool> CcShard::TableRangesFetch(
    const TableName &table_name, NodeGroupId cc_ng_id, int64_t cc_ng_term)
{
    auto table_it = fetch_reqs_.find(table_name);
    if (table_it != fetch_reqs_.end())
    {
        return {static_cast<FetchTableRangesCc *>(table_it->second.get()),
                false};
    }

    auto insert_it = fetch_reqs_.try_emplace(table_name, nullptr);
    std::unique_ptr<FetchTableRangesCc> fetch_range_cc =
        std::make_unique<FetchTableRangesCc>(
            insert_it.first->first, *this, cc_ng_id, cc_ng_term);
    FetchTableRangesCc *fetch_req = fetch_range_cc.get();
    insert_it.first->second = std::move(fetch_range_cc);
    return {fetch_req, true};
}

void CcShard::CleanTableRange(const TableName &table_name,
                              const NodeGroupId ng_id)
{
    local_shards_.CleanTableRange(table_name, ng_id);
}

TableRangeEntry *CcShard::GetTableRangeEntry(const TableName &table_name,
                                             const NodeGroupId ng_id,
                                             const TxKey &key)
{
    return local_shards_.GetTableRangeEntry(table_name, ng_id, key);
}

const TableRangeEntry *CcShard::GetTableRangeEntry(const TableName &table_name,
                                                   const NodeGroupId ng_id,
                                                   int32_t range_id)
{
    return local_shards_.GetTableRangeEntry(table_name, ng_id, range_id);
}

const TableRangeEntry *CcShard::GetTableRangeEntryNoLocking(
    const TableName &table_name, const NodeGroupId ng_id, const TxKey &key)
{
    return local_shards_.GetTableRangeEntryNoLocking(table_name, ng_id, key);
}

bool CcShard::CheckRangeVersion(const TableName &table_name,
                                const NodeGroupId ng_id,
                                int32_t range_id,
                                uint64_t range_version)
{
    return local_shards_.CheckRangeVersion(
        table_name, ng_id, range_id, range_version);
}

uint64_t CcShard::CountRanges(const TableName &table_name,
                              const NodeGroupId ng_id,
                              const NodeGroupId key_ng_id)
{
    return local_shards_.CountRanges(table_name, ng_id, key_ng_id);
}

uint64_t CcShard::CountRangesLockless(const TableName &table_name,
                                      const NodeGroupId ng_id,
                                      const NodeGroupId key_ng_id)
{
    return local_shards_.CountRangesLockless(table_name, ng_id, key_ng_id);
}

uint64_t CcShard::CountSlices(const TableName &table_name,
                              const NodeGroupId ng_id,
                              const NodeGroupId local_ng_id) const
{
    return local_shards_.CountSlices(table_name, ng_id, local_ng_id);
}

std::pair<std::shared_ptr<Statistics>, bool> CcShard::InitTableStatistics(
    TableSchema *table_schema, NodeGroupId ng_id)
{
    return local_shards_.InitTableStatistics(table_schema, ng_id);
}

std::pair<std::shared_ptr<Statistics>, bool> CcShard::InitTableStatistics(
    TableSchema *table_schema,
    TableSchema *dirty_table_schema,
    NodeGroupId ng_id,
    std::unordered_map<TableName, std::pair<uint64_t, std::vector<TxKey>>>
        sample_pool_map)
{
    return local_shards_.InitTableStatistics(table_schema,
                                             dirty_table_schema,
                                             ng_id,
                                             std::move(sample_pool_map),
                                             this);
}

StatisticsEntry *CcShard::GetTableStatistics(const TableName &table_name,
                                             NodeGroupId ng_id)
{
    return local_shards_.GetTableStatistics(table_name, ng_id);
}

const StatisticsEntry *CcShard::LoadRangesAndStatisticsNx(
    const TableSchema *curr_schema,
    NodeGroupId cc_ng_id,
    int64_t cc_ng_term,
    CcRequestBase *requester)
{
    const StatisticsEntry *statistics_entry =
        GetTableStatistics(curr_schema->GetBaseTableName(), cc_ng_id);
    if (statistics_entry)
    {
        return statistics_entry;
    }

    assert(!curr_schema->GetBaseTableName().IsHashPartitioned());

    // Initialize table ranges before create table
    // statistics.
    TableName base_range_table_name(
        curr_schema->GetBaseTableName().StringView(),
        TableType::RangePartition,
        curr_schema->GetBaseTableName().Engine());
    const auto *ranges =
        GetTableRangesForATable(base_range_table_name, cc_ng_id);
    if (ranges == nullptr)
    {
        FetchTableRanges(
            base_range_table_name, requester, cc_ng_id, cc_ng_term);
        return nullptr;
    }

    std::vector<TableName> index_names = curr_schema->IndexNames();
    for (const TableName &index_name : index_names)
    {
        TableName index_range_table_name(index_name.StringView(),
                                         TableType::RangePartition,
                                         index_name.Engine());
        const auto *ranges =
            GetTableRangesForATable(index_range_table_name, cc_ng_id);
        if (ranges == nullptr)
        {
            FetchTableRanges(
                index_range_table_name, requester, cc_ng_id, cc_ng_term);
            return nullptr;
        }
    }

    statistics_entry =
        GetTableStatistics(curr_schema->GetBaseTableName(), cc_ng_id);
    if (statistics_entry == nullptr)
    {
        FetchTableStatistics(
            curr_schema->GetBaseTableName(), cc_ng_id, cc_ng_term, requester);
        return nullptr;
    }

    return statistics_entry;
}

void CcShard::CleanTableStatistics(const TableName &table_name,
                                   NodeGroupId ng_id)
{
    return local_shards_.CleanTableStatistics(table_name, ng_id);
}

const BucketInfo *CcShard::GetBucketInfo(uint16_t bucket_id,
                                         NodeGroupId ng_id) const
{
    return local_shards_.GetBucketInfo(bucket_id, ng_id);
}

BucketInfo *CcShard::GetBucketInfo(uint16_t bucket_id, NodeGroupId ng_id)
{
    return local_shards_.GetBucketInfo(bucket_id, ng_id);
}

NodeGroupId CcShard::GetBucketOwner(uint16_t bucket_id, NodeGroupId ng_id) const
{
    return local_shards_.GetBucketOwner(bucket_id, ng_id);
}

const BucketInfo *CcShard::GetRangeOwner(int32_t range_id,
                                         NodeGroupId ng_id) const
{
    return local_shards_.GetRangeOwner(range_id, ng_id);
}

const std::unordered_map<uint16_t, std::unique_ptr<BucketInfo>> *
CcShard::GetAllBucketInfos(NodeGroupId ng_id) const
{
    return local_shards_.GetAllBucketInfos(ng_id);
}

void CcShard::SetBucketMigrating(bool is_migrating)
{
    local_shards_.SetBucketMigrating(is_migrating);
}

bool CcShard::IsBucketsMigrating()
{
    return local_shards_.IsBucketsMigrating();
}

void CcShard::DropBucketInfo(NodeGroupId ng_id)
{
    local_shards_.DropBucketInfo(ng_id);
}

void CcShard::RemoveFetchRequest(const TableName &table_name)
{
    fetch_reqs_.erase(table_name);
}

store::DataStoreHandler::DataStoreOpStatus CcShard::FetchRecord(
    const TableName &table_name,
    const TableSchema *tbl_schema,
    TxKey key,
    LruEntry *cce,
    NodeGroupId cc_ng_id,
    int64_t cc_ng_term,
    CcRequestBase *requester,
    int32_t partition_id,
    bool fetch_from_primary,
    uint32_t key_shard_code,
    uint64_t snapshot_read_ts,
    bool only_fetch_archives,
    bool reopen)
{
    auto tab_it = fetch_record_reqs_.find(cce);
    FetchRecordCc *fetch_req = nullptr;
    if (tab_it == fetch_record_reqs_.end())
    {
        FetchRecordCc::uptr request(fetch_record_cc_pool_.NextRequest(),
                                    FetchRecordCc::Deleter{true});
        if (request == nullptr)
        {
            request = FetchRecordCc::uptr(new FetchRecordCc(),
                                          FetchRecordCc::Deleter{false});
            request->Use();
        }
        fetch_req = request.get();
        fetch_req->Reset(&table_name,
                         tbl_schema,
                         std::move(key),
                         cce,
                         *this,
                         cc_ng_id,
                         cc_ng_term,
                         partition_id,
                         fetch_from_primary,
                         snapshot_read_ts,
                         only_fetch_archives,
                         reopen);
        const bool inserted =
            fetch_record_reqs_.try_emplace(cce, std::move(request)).second;
        assert(inserted);
        (void) inserted;
    }
    else
    {
        fetch_req = tab_it->second.get();
    }
    fetch_req->AddRequester(requester);

    CODE_FAULT_INJECTOR("disable_fetch_record", {
        LOG(INFO) << "FaultInject disable_fetch_record hitted, mark record as "
                     "deleted";
        fetch_req->rec_status_ = RecordStatus::Deleted;
        fetch_req->rec_ts_ = 1;
        fetch_req->SetFinish(static_cast<int>(CcErrorCode::NO_ERROR));
        return store::DataStoreHandler::DataStoreOpStatus::Success;
    });

    if (fetch_req->RequesterCount() == 1)
    {
        // The responsibility of releasing this pin is the FetchRecordCc.
        cce->GetKeyGapLockAndExtraData()->AddPin();
        if (txservice_skip_kv || fetch_from_primary)
        {
            int64_t primary_node_id = Sharder::Instance().GetPrimaryNodeId();
            auto channel =
                Sharder::Instance().GetCcNodeServiceChannel(primary_node_id);
            if (!channel)
            {
                // channel is not established, retry later.
                // Remove fetch req
                RemoveFetchRecordRequest(fetch_req);
                cce->GetKeyGapLockAndExtraData()->ReleasePin();
                cce->RecycleKeyLock(*this);
                return store::DataStoreHandler::DataStoreOpStatus::Retry;
            }

            FetchRecordClosure *closure = new FetchRecordClosure(fetch_req);
            closure->SetChannel(primary_node_id, channel);
            auto req = closure->FetchPayloadRequest();
            std::string key_str;
            key.Serialize(key_str);
            req->set_key_str(std::move(key_str));
            req->set_node_group_id(cc_ng_id);
            req->set_table_name_str(table_name.String());
            req->set_table_type(
                remote::ToRemoteType::ConvertTableType(table_name.Type()));
            req->set_table_engine(
                remote::ToRemoteType::ConvertTableEngine(table_name.Engine()));

            int64_t primary_leader_term =
                PrimaryTermFromStandbyTerm(cc_ng_term);
            req->set_primary_leader_term(primary_leader_term);
            req->set_key_shard_code(key_shard_code);
            closure->Controller()->set_timeout_ms(5000);
            closure->Controller()->set_write_to_socket_in_background(true);
            remote::CcRpcService_Stub stub(channel.get());
            stub.FetchPayload(closure->Controller(),
                              closure->FetchPayloadRequest(),
                              closure->FetchPayloadResponse(),
                              closure);
        }
        else
        {
            auto res = local_shards_.store_hd_->FetchRecord(fetch_req);
            if (res == store::DataStoreHandler::DataStoreOpStatus::Retry)
            {
                // Remove fetch req
                RemoveFetchRecordRequest(fetch_req);
                cce->GetKeyGapLockAndExtraData()->ReleasePin();
                cce->RecycleKeyLock(*this);

                return store::DataStoreHandler::DataStoreOpStatus::Retry;
            }
        }
    }

    if (requester != nullptr)
    {
        // Use pins to prevent the cce from being recycled before the request
        // be processed. We will release the pin when the request be processed
        // again or be aborted.
        // The responsibility of releasing this pin is the ccrequest.
        cce->GetKeyGapLockAndExtraData()->AddPin();
    }

    return store::DataStoreHandler::DataStoreOpStatus::Success;
}

store::DataStoreHandler::DataStoreOpStatus CcShard::FetchSnapshot(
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
    int32_t partition_id)
{
    FetchSnapshotCc *fetch_cc = fetch_snapshot_cc_pool_.NextRequest();
    fetch_cc->Reset(&table_name,
                    tbl_schema,
                    std::move(key),
                    *this,
                    cc_ng_id,
                    cc_ng_term,
                    snapshot_read_ts,
                    only_fetch_archive,
                    requester,
                    tuple_idx,
                    backfill_func,
                    partition_id);

    return local_shards_.store_hd_->FetchRecord(nullptr, fetch_cc);
}

store::DataStoreHandler::DataStoreOpStatus CcShard::FetchBucketData(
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
    OnFetchedBucketData backfill_func)
{
    std::vector<FetchBucketDataCc *> requests;
    requests.reserve(bucket_ids.size());
    for (const auto &[bucket, kv_is_drained] : bucket_ids)
    {
        if (kv_is_drained)
        {
            continue;
        }

        if (is_local)
        {
            ScanNextBatchCc *scan_next_batch_cc =
                static_cast<ScanNextBatchCc *>(requester);
            // increate counter
            scan_next_batch_cc->IncreaseWaitForFetchBucketCnt(core_id_);
        }
        else
        {
            remote::RemoteScanNextBatch *remote_scan_next_batch_cc =
                static_cast<remote::RemoteScanNextBatch *>(requester);
            remote_scan_next_batch_cc->IncreaseWaitForFetchBucketCnt(core_id_);
        }

        FetchBucketDataCc *fetch_bucket_data_cc =
            fetch_bucket_data_cc_pool_.NextRequest();
        fetch_bucket_data_cc->Reset(table_name,
                                    table_schema,
                                    node_group_id,
                                    node_group_term,
                                    ccs,
                                    is_local,
                                    bucket,
                                    pushdown_cond_,
                                    start_key,
                                    start_key_type,
                                    start_key_inclusive,
                                    end_key,
                                    end_key_type,
                                    end_key_inclusive,
                                    batch_size,
                                    requester,
                                    backfill_func);
        requests.push_back(fetch_bucket_data_cc);
    }

    if (!requests.empty())
    {
        auto err_code = local_shards_.store_hd_->FetchBucketData(requests);
        assert(err_code == store::DataStoreHandler::DataStoreOpStatus::Success);
        return err_code;
    }

    return store::DataStoreHandler::DataStoreOpStatus::Success;
}

store::DataStoreHandler::DataStoreOpStatus CcShard::FetchBucketData(
    FetchBucketDataCc *fetch_bucket_data_cc)
{
    auto err_code =
        local_shards_.store_hd_->FetchBucketData(fetch_bucket_data_cc);
    assert(err_code == store::DataStoreHandler::DataStoreOpStatus::Success);
    return err_code;
}

bool CcShard::IsRecordLoadActive(const FetchRecordCc *request) const
{
    auto it = fetch_record_reqs_.find(request->cce_);
    return it != fetch_record_reqs_.end() && it->second.get() == request;
}

FetchRecordCc::uptr CcShard::RemoveFetchRecordRequest(FetchRecordCc *request)
{
    if (IsRecordLoadActive(request))
    {
        auto it = fetch_record_reqs_.find(request->cce_);
        FetchRecordCc::uptr owner = std::move(it->second);
        fetch_record_reqs_.erase(it);
        return owner;
    }
    auto it = given_up_record_loads_.find(request);
    assert(it != given_up_record_loads_.end());
    FetchRecordCc::uptr owner = std::move(it->second);
    given_up_record_loads_.erase(it);
    return owner;
}

void CcShard::GiveUpRecordLoads(NodeGroupId cc_ng_id, bool keep_entries)
{
    std::vector<FetchRecordCc *> loads;
    for (const auto &[cce, request] : fetch_record_reqs_)
    {
        if (request->GetNodeGroupId() == cc_ng_id)
        {
            loads.push_back(request.get());
        }
    }
    for (FetchRecordCc *load : loads)
    {
        if (keep_entries)
        {
            load->ReleaseEntry(*this);
        }
        FetchRecordCc::uptr owner = RemoveFetchRecordRequest(load);
        given_up_record_loads_.try_emplace(load, std::move(owner));
    }
}

bool CcShard::HoldsUnforwardedData(NodeGroupId cc_ng_id) const
{
    assert(cc_ng_id == ng_id_);
    return std::any_of(native_ccms_.begin(),
                       native_ccms_.end(),
                       [](const auto &table)
                       {
                           const TableName &name = table.first;
                           return !name.IsMeta() &&
                                  (name.Engine() == TableEngine::EloqSql ||
                                   name.Engine() == TableEngine::EloqDoc);
                       });
}

void CcShard::SettleStandbyMemory(NodeGroupId cc_ng_id)
{
    GiveUpRecordLoads(cc_ng_id, /*keep_entries=*/true);

    auto ng_it = lock_holding_txs_.find(cc_ng_id);
    if (ng_it == lock_holding_txs_.end())
    {
        return;
    }
    std::vector<TxNumber> txns;
    txns.reserve(ng_it->second.size());
    for (const auto &[txn, lock_info] : ng_it->second)
    {
        txns.push_back(txn);
    }
    for (TxNumber txn : txns)
    {
        ClearTx(txn);
    }
}

CcMap *CcShard::CreateOrUpdatePkCcMap(const TableName &table_name,
                                      const TableSchema *table_schema,
                                      NodeGroupId ng_id,
                                      bool is_create,
                                      bool ccm_has_full_entries)
{
    if (IsNative(ng_id))
    {
        auto ccm_it =
            native_ccms_.try_emplace(table_name,
                                     GetCatalogFactory(table_name.Engine())
                                         ->CreatePkCcMap(table_name,
                                                         table_schema,
                                                         ccm_has_full_entries,
                                                         this,
                                                         ng_id));
        // update table schema for alter table command.
        if (!is_create && !ccm_it.second)
        {
            CcMap *ccm = ccm_it.first->second.get();
            ccm->SetTableSchema(table_schema);
        }
        assert(ccm_it.first->first.IsStringOwner());
        return ccm_it.first->second.get();
    }
    else
    {
        auto fail_ccm_it = failover_ccms_.try_emplace(table_name).first;
        std::unordered_map<NodeGroupId, CcMap::uptr> &ccms =
            fail_ccm_it->second;
        auto ccm_it = ccms.try_emplace(ng_id,
                                       GetCatalogFactory(table_name.Engine())
                                           ->CreatePkCcMap(table_name,
                                                           table_schema,
                                                           ccm_has_full_entries,
                                                           this,
                                                           ng_id));
        // update table schema for alter table command.
        if (!is_create && !ccm_it.second)
        {
            CcMap *ccm = ccm_it.first->second.get();
            ccm->SetTableSchema(table_schema);
        }
        return ccm_it.first->second.get();
    }
}

CcMap *CcShard::CreateOrUpdateSkCcMap(const TableName &index_name,
                                      const TableSchema *table_schema,
                                      NodeGroupId ng_id,
                                      bool is_create)
{
    if (IsNative(ng_id))
    {
        auto ccm_it = native_ccms_.try_emplace(
            index_name,
            GetCatalogFactory(index_name.Engine())
                ->CreateSkCcMap(index_name, table_schema, this, ng_id));
        // update table schema for current sk cc map
        if (!is_create && !ccm_it.second)
        {
            CcMap *ccm = ccm_it.first->second.get();
            ccm->SetTableSchema(table_schema);
        }
        return ccm_it.first->second.get();
    }
    else
    {
        auto fail_ccm_it = failover_ccms_.try_emplace(index_name).first;
        std::unordered_map<NodeGroupId, CcMap::uptr> &ccms =
            fail_ccm_it->second;
        auto ccm_it = ccms.try_emplace(
            ng_id,
            GetCatalogFactory(index_name.Engine())
                ->CreateSkCcMap(index_name, table_schema, this, ng_id));
        // update table schema for current sk cc map
        if (!is_create && !ccm_it.second)
        {
            CcMap *ccm = ccm_it.first->second.get();
            ccm->SetTableSchema(table_schema);
        }
        return ccm_it.first->second.get();
    }
}

InitCcmResult CcShard::InitCcm(const TableName &table_name,
                               NodeGroupId cc_ng_id,
                               int64_t cc_ng_term,
                               CcRequestBase *requester)
{
    const TableName base_table_name{table_name.GetBaseTableNameSV(),
                                    TableType::Primary,
                                    table_name.Engine()};

    CatalogCcMap *catalog_ccm =
        reinterpret_cast<CatalogCcMap *>(GetCcm(catalog_ccm_name, cc_ng_id));

    // Catalog cc map is created eagerly per shard (native) or lazily for
    // failover groups, so reaching here without one indicates a programming
    // error.
    assert(catalog_ccm != nullptr);

    InitCcmResult init_result = catalog_ccm->GetTableSchema(
        table_name, cc_ng_id, cc_ng_term, requester);
    if (!init_result.success)
    {
        // GetTableSchema() failed — the catalog may need to be fetched from the
        // KV store, may not exist (payload status = Deleted), or is currently
        // being modified (write lock acquired).
        return init_result;
    }

    const TableSchema *curr_schema = init_result.schema;
    uint64_t schema_ts = 0;
    assert(curr_schema != nullptr);
    if (curr_schema != nullptr)
    {
        if (table_name.IsBase())
        {
            schema_ts = curr_schema->KeySchema()->SchemaTs();
        }
        else
        {
            const SecondaryKeySchema *index_schema =
                curr_schema->IndexKeySchema(table_name);
            if (index_schema == nullptr)
            {
                // requester->AbortCcRequest(
                //     CcErrorCode::REQUESTED_INDEX_TABLE_NOT_EXISTS);
                return InitCcmResult::Failure(
                    CcErrorCode::REQUESTED_INDEX_TABLE_NOT_EXISTS);
            }
            schema_ts = index_schema->SchemaTs();
        }
    }

    if (curr_schema != nullptr && schema_ts > 0)
    {
        if (const auto request_schema_version = requester->SchemaVersion();
            request_schema_version != 0 && request_schema_version != schema_ts)
        {
            // For DDL operations (e.g., `flushdb` in Redis protocol), if one tx
            // processor completes the operation earlier, it could potentially
            // read data from other tx processors by simply acquiring a read
            // lock on itself. However, other processors might not have
            // completed the DDL operation yet, meaning their schema version
            // could still be old. Initiating ccm with the old version leads to
            // conflicts. Therefore, we explicitly verify the schema version
            // here to prevent such cases.
            // requester->AbortCcRequest(
            //     CcErrorCode::REQUESTED_TABLE_SCHEMA_MISMATCH);
            InitCcmResult mismatch = InitCcmResult::Failure(
                CcErrorCode::REQUESTED_TABLE_SCHEMA_MISMATCH);
            mismatch.schema_ts = schema_ts;
            return mismatch;
        }
#ifdef STATISTICS
        assert(requester != nullptr);
        if (Sharder::Instance().GetLocalCcShards()->store_hd_ != nullptr &&
            !table_name.IsHashPartitioned() &&
            !LoadRangesAndStatisticsNx(
                curr_schema, cc_ng_id, cc_ng_term, requester))
        {
            return InitCcmResult::Retry();
        }
#endif

        std::vector<TableName> index_names = curr_schema->IndexNames();
        bool ccm_has_full_entries = txservice_skip_kv;
        CreateOrUpdatePkCcMap(
            base_table_name, curr_schema, cc_ng_id, true, ccm_has_full_entries);

        for (const TableName &index_name : index_names)
        {
            CreateOrUpdateSkCcMap(index_name, curr_schema, cc_ng_id);
        }
    }

    return InitCcmResult::Success(curr_schema);
}

void CcShard::DropCcm(const TableName &table_name, NodeGroupId ng_id)
{
    if (IsNative(ng_id))
    {
        native_ccms_.erase(table_name);
    }
    else
    {
        auto fail_ccm_it = failover_ccms_.find(table_name);
        if (fail_ccm_it != failover_ccms_.end())
        {
            std::unordered_map<NodeGroupId, CcMap::uptr> &ccms =
                fail_ccm_it->second;
            ccms.erase(ng_id);
            if (ccms.empty())
            {
                failover_ccms_.erase(fail_ccm_it);
            }
        }
    }
}

bool CcShard::CleanCcmPages(const txservice::TableName &table_name,
                            txservice::NodeGroupId ng_id,
                            uint64_t clean_ts,
                            bool truncate_table)
{
    if (IsNative(ng_id))
    {
        auto native_it = native_ccms_.find(table_name);

        if (native_it != native_ccms_.end())
        {
            auto &ccm = native_it->second;

            if (ccm->SchemaTs() >= clean_ts)
            {
                // This request is outdate.
                return true;
            }

            if (!ccm->CleanBatchPages(32))
            {
                // Yield
                return false;
            }

            if (truncate_table)
            {
                ccm->ccm_has_full_entries_ = true;
            }
        }
        // else: 1. This request is outdate, the ccmap was erased.
        // 2. No data in memory
    }
    else
    {
        auto fail_ccm_it = failover_ccms_.find(table_name);
        if (fail_ccm_it != failover_ccms_.end())
        {
            std::unordered_map<NodeGroupId, CcMap::uptr> &ccms =
                fail_ccm_it->second;
            auto it = ccms.find(ng_id);
            if (it != ccms.end())
            {
                auto &ccm = it->second;
                if (ccm->SchemaTs() >= clean_ts)
                {
                    return true;
                }

                if (!ccm->CleanBatchPages(32))
                {
                    // Has more data. Yield to avoid blocking txprocessor
                    return false;
                }

                if (truncate_table)
                {
                    ccm->ccm_has_full_entries_ = true;
                }
            }
        }
    }

    return true;
}

void CcShard::UpdateCcmSchema(const TableName &table_name,
                              NodeGroupId node_group_id,
                              const TableSchema *table_schema,
                              uint64_t schema_ts)
{
    if (IsNative(node_group_id))
    {
        auto native_it = native_ccms_.find(table_name);

        if (native_it != native_ccms_.end())
        {
            auto &ccm = native_it->second;

            ccm->SetTableSchema(table_schema);
            ccm->SetSchemaTs(schema_ts);

            DLOG(INFO) << "Truncate ccm on shard: " << core_id_
                       << ", set new table schema: " << ccm->GetTableSchema()
                       << ", schema ts: " << ccm->SchemaTs();
        }
    }
    else
    {
        auto fail_ccm_it = failover_ccms_.find(table_name);
        if (fail_ccm_it != failover_ccms_.end())
        {
            std::unordered_map<NodeGroupId, CcMap::uptr> &ccms =
                fail_ccm_it->second;
            auto it = ccms.find(node_group_id);
            if (it != ccms.end())
            {
                auto &ccm = it->second;

                ccm->SetTableSchema(table_schema);
                ccm->SetSchemaTs(schema_ts);

                DLOG(INFO) << "Truncate ccm on shard: " << core_id_
                           << ", set new table schema: "
                           << ccm->GetTableSchema()
                           << ", schema ts: " << ccm->SchemaTs();
            }
        }
    }
}

/**
 * @brief Clean ccentries from ccm given a table name.
 *
 * @param table_name
 */
void CcShard::CleanCcm(const TableName &table_name)
{
    auto native_it = native_ccms_.find(table_name);
    if (native_it != native_ccms_.end())
    {
        native_it->second->Clean();
    }

    auto fail_ccm_it = failover_ccms_.find(table_name);
    if (fail_ccm_it != failover_ccms_.end())
    {
        std::unordered_map<NodeGroupId, CcMap::uptr> &ccms =
            fail_ccm_it->second;
        std::unordered_map<NodeGroupId, CcMap::uptr>::iterator it =
            ccms.begin();
        while (it != ccms.end())
        {
            it->second->Clean();
            it++;
        }
    }
}

void CcShard::CleanCcm(const TableName &table_name, NodeGroupId ng_id)
{
    if (IsNative(ng_id))
    {
        auto native_it = native_ccms_.find(table_name);
        if (native_it != native_ccms_.end())
        {
            native_it->second->Clean();
        }
    }
    else
    {
        auto fail_ccm_it = failover_ccms_.find(table_name);
        if (fail_ccm_it != failover_ccms_.end())
        {
            std::unordered_map<NodeGroupId, CcMap::uptr> &ccms =
                fail_ccm_it->second;
            auto it = ccms.find(ng_id);
            if (it != ccms.end())
            {
                it->second->Clean();
            }
        }
    }
}

void CcShard::DropCcms(NodeGroupId ng_id)
{
    if (IsNative(ng_id))
    {
        for (auto &[table_name, ccm] : native_ccms_)
        {
            if (table_name == catalog_ccm_name)
            {
                ccm->Clean();
            }
        }
        absl::erase_if(native_ccms_,
                       [&](const auto &entry)
                       {
                           return entry.first != catalog_ccm_name &&
                                  entry.first != range_bucket_ccm_name;
                       });
        // Drop range bucket ccm last. We might call release cce lock
        // on cce in range bucket ccm in range ccmap desctructor.
        native_ccms_.erase(range_bucket_ccm_name);
    }
    else
    {
        for (auto table_it = failover_ccms_.begin();
             table_it != failover_ccms_.end();)
        {
            if (table_it->first == range_bucket_ccm_name)
            {
                ++table_it;
                continue;
            }
            std::unordered_map<NodeGroupId, CcMap::uptr> &ng_ccm =
                table_it->second;
            ng_ccm.erase(ng_id);
            if (ng_ccm.empty())
            {
                table_it = failover_ccms_.erase(table_it);
            }
            else
            {
                ++table_it;
            }
        }
        auto range_bucket_it = failover_ccms_.find(range_bucket_ccm_name);
        if (range_bucket_it != failover_ccms_.end())
        {
            range_bucket_it->second.erase(ng_id);
            if (range_bucket_it->second.empty())
            {
                failover_ccms_.erase(range_bucket_it);
            }
        }
    }
}

void CcShard::CreateOrUpdateRangeCcMap(const TableName &table_name,
                                       const TableSchema *table_schema,
                                       NodeGroupId ng_id,
                                       uint64_t schema_ts,
                                       bool is_create)
{
    TableName range_table_name(table_name.StringView(),
                               TableType::RangePartition,
                               table_name.Engine());
    if (IsNative(ng_id))
    {
        auto ccm_it = native_ccms_.try_emplace(
            range_table_name,
            GetCatalogFactory(range_table_name.Engine())
                ->CreateRangeMap(
                    range_table_name, table_schema, schema_ts, this, ng_id));
        // update table schema for current range cc map
        if (!is_create && !ccm_it.second)
        {
            CcMap *ccm = ccm_it.first->second.get();
            ccm->SetTableSchema(table_schema);
            ccm->SetSchemaTs(schema_ts);
        }
    }
    else
    {
        auto fail_range_it = failover_ccms_.try_emplace(range_table_name).first;
        std::unordered_map<NodeGroupId, CcMap::uptr> &range_maps =
            fail_range_it->second;
        auto ccm_it = range_maps.try_emplace(
            ng_id,
            GetCatalogFactory(range_table_name.Engine())
                ->CreateRangeMap(
                    range_table_name, table_schema, schema_ts, this, ng_id));
        // update table schema for current range cc map
        if (!is_create && !ccm_it.second)
        {
            CcMap *ccm = ccm_it.first->second.get();
            ccm->SetTableSchema(table_schema);
            ccm->SetSchemaTs(schema_ts);
        }
    }
}

bool CcShard::EnableMvcc() const
{
    return local_shards_.EnableMvcc();
}

void CcShard::AddActiveSiTx(TxNumber txn, uint64_t start_ts)
{
    active_si_txs_.try_emplace(txn, start_ts);

    if (active_si_txs_.size() == 1)
    {
        min_si_tx_start_ts_.store(start_ts);
        last_scan_txs_ts_ = Now();
        return;
    }

    UpdateLocalMinSiTxStartTs();
}

void CcShard::RemoveActiveSiTx(TxNumber txn)
{
    active_si_txs_.erase(txn);

    UpdateLocalMinSiTxStartTs();
}

void CcShard::ClearActvieSiTxs()
{
    active_si_txs_.clear();
    min_si_tx_start_ts_.store(Now());
}

void CcShard::UpsertActiveBlockingTx(TxNumber txn, uint64_t timestamp)
{
    active_blocking_txs_[txn] = timestamp;
}

bool CcShard::RemoveActiveBlockingTx(TxNumber txn)
{
    auto it = active_blocking_txs_.find(txn);
    if (it != active_blocking_txs_.end())
    {
        active_blocking_txs_.erase(it);
        return true;
    }
    return false;
}

void CcShard::ClearActiveBlockingTxs()
{
    active_blocking_txs_.clear();
}

size_t CcShard::ActiveBlockingTxSize() const
{
    return active_blocking_txs_.size();
}

void CcShard::RemoveExpiredActiveBlockingTxs()
{
    // 5s, tune as needed
    static constexpr uint64_t kCleanupPeriodUs = 5000000;
    static thread_local uint64_t last_run_ts = 0;

    uint64_t now_ts = Now();
    if (now_ts - last_run_ts < kCleanupPeriodUs)
    {
        return;
    }

    last_run_ts = now_ts;

    for (auto it = active_blocking_txs_.begin();
         it != active_blocking_txs_.end();)
    {
        if (now_ts - it->second > kCleanupPeriodUs)
        {
            active_blocking_txs_.erase(it++);
        }
        else
        {
            ++it;
        }
    }
}

void CcShard::UpdateLocalMinSiTxStartTs()
{
    uint64_t now_ts = Now();
    if (active_si_txs_.size() == 0)
    {
        min_si_tx_start_ts_.store(now_ts);
        last_scan_txs_ts_ = now_ts;
        return;
    }

    // Scan "active_si_txs_" to update "min_si_tx_start_ts_".
    if (now_ts - last_scan_txs_ts_ < 5000000)
    {
        return;
    }

    uint64_t min_ts = UINT64_MAX;
    for (auto it = active_si_txs_.begin(); it != active_si_txs_.end(); it++)
    {
        uint64_t start_ts = it->second;
        if (start_ts < min_ts)
        {
            min_ts = start_ts;
        }
    }

    min_si_tx_start_ts_.store(min_ts);
    last_scan_txs_ts_ = now_ts;
}

uint64_t CcShard::LocalMinSiTxStartTs()
{
    if (active_si_txs_.size() > 0)
    {
        return min_si_tx_start_ts_.load();
    }
    else
    {
        return Now();
    }
}

uint64_t CcShard::GlobalMinSiTxStartTs() const
{
    return TxStartTsCollector::Instance().GlobalMinSiTxStartTs();
}

void CcShard::DecreaseLockCount()
{
    used_lock_count_--;
}

void CcShard::TryResizeLockArray()
{
    // shrink the lock vector when it becomes sparse.
    if (lock_vec_.size() > LOCK_ARRAY_INIT_SIZE &&
        used_lock_count_ < (lock_vec_.size() >> LOCK_VECTOR_SHRINK_THRESHOLD))
    {
        // shrink lock array size if and only if the lock used count is low
        // for a period of time.
        if (lock_sparse_num_ < RESIZE_LOCK_LIMIT)
        {
            // mark lock array is sparse, but not to shrink the array now.
            lock_sparse_num_++;
            return;
        }
        lock_sparse_num_ = 0;

        uint32_t high_idx = 0;
        uint32_t low_idx = 0;

        // shrink the capacity of the lock vector.
        uint32_t old_size = (uint32_t) lock_vec_.size();
        uint32_t new_size_expect =
            (uint32_t) (old_size >> (LOCK_VECTOR_SHRINK_THRESHOLD - 1u));

        // recycle the recylable slot and keep the unrecylable
        for (high_idx = old_size - 1;
             high_idx >= new_size_expect && high_idx > low_idx;
             high_idx--)
        {
            if (!lock_vec_[high_idx]->SafeToRecycle())
            {
                // find an unused slot
                while (low_idx < high_idx &&
                       !lock_vec_[low_idx]->SafeToRecycle())
                {
                    low_idx++;
                }
                if (low_idx == high_idx)
                {
                    break;
                }

                lock_vec_[low_idx++] = std::move(lock_vec_[high_idx]);
            }
        }

        lock_vec_.resize(high_idx + 1);
        lock_vec_.shrink_to_fit();
        next_lock_idx_ =
            next_lock_idx_ >= lock_vec_.size() ? 0 : next_lock_idx_;

        DLOG(INFO) << "the size of lock array decreased from: " << old_size
                   << " to: " << lock_vec_.size();
    }
}

uint64_t CcShard::Now() const
{
    return local_shards_.TsBase();
}

uint64_t CcShard::NowInMilliseconds() const
{
    return Now() / 1000;
}

void CcShard::UpdateTsBase(uint64_t ts)
{
    local_shards_.UpdateTsBase(ts);
}

void CcShard::CollectLockWaitingInfo(CheckDeadLockResult &dlr)
{
    std::unordered_map<uint64_t, CheckDeadLockResult::EntryLockInfo>
        &entry_lock_info_map = dlr.entry_lock_info_vec_[core_id_];

    for (auto it_ng = lock_holding_txs_.begin();
         it_ng != lock_holding_txs_.end();
         it_ng++)
    {
        for (auto it_tx = it_ng->second.begin(); it_tx != it_ng->second.end();
             it_tx++)
        {
            dlr.txid_ety_lock_count_[core_id_].insert(
                {it_tx->first, it_tx->second->cce_list_.size()});
            for (auto it_cce = it_tx->second->cce_list_.begin();
                 it_cce != it_tx->second->cce_list_.end();
                 it_cce++)
            {
                NonBlockingLock *key_lock = (*it_cce)->GetKeyLock();
                if (key_lock == nullptr)
                {
                    continue;
                }

                std::vector<uint64_t> vct =
                    key_lock->GetBlockTxIds(it_tx->first);
                if (vct.size() == 0)
                {
                    continue;
                }

                auto itet =
                    entry_lock_info_map.try_emplace((uint64_t) (*it_cce));
                itet.first->second.lock_txids.insert(it_tx->first);

                for (uint64_t id : vct)
                {
                    itet.first->second.wait_txids.insert(id);
                }
            }
        }
    }
}

CcShardHeap::CcShardHeap(CcShard *cc_shard, size_t limit)
    : cc_shard_(cc_shard), memory_limit_(limit)
{
    heap_ = mi_heap_new();

    if (cc_shard_->EnableDefragment())
    {
        // Init defrag heap cc
        defrag_heap_cc_ = std::make_unique<DefragShardHeapCc>(this, 16);
    }

#if defined(WITH_JEMALLOC)
    // create arena for each ccshardheap
    size_t sz = sizeof(uint32_t);
    if (mallctl("arenas.create", &arena_id_, &sz, NULL, 0) != 0)
    {
        LOG(FATAL) << "Failed to create jemalloc arena for shard heap";
    }
#endif
}

CcShardHeap::~CcShardHeap()
{
    // destroy heap_ when shutdown cause core
    // remove it since heap will alway be freed when shutdown
    // if (heap_)
    //{
    // mi_heap_destroy(heap_);
    //}

    // TODO: destroy arena ?
}

mi_heap_t *CcShardHeap::SetAsDefaultHeap()
{
    return mi_heap_set_default(heap_);
}

uint32_t CcShardHeap::SetAsDefaultArena()
{
#if defined(WITH_JEMALLOC)
    uint32_t prev_arena;
    JemallocArenaSwitcher::ReadCurrentArena(prev_arena);
    JemallocArenaSwitcher::SwitchToArena(arena_id_);
    return prev_arena;
#else
    assert(false);
    return 0;
#endif
}

void CcShardHeap::AllocatorStats(int64_t &alloc, int64_t &commit) const
{
#if defined(WITH_JEMALLOC)
    // estimate thread memory usage from total process memory
    size_t total_resident = 0;
    size_t total_allocated = 0;
    GetJemallocArenaStat(arena_id_, total_resident, total_allocated);
    alloc = static_cast<int64_t>(total_allocated);
    commit = static_cast<int64_t>(total_resident);
#else
    mi_thread_stats(&alloc, &commit);
#endif
}

int64_t CcShardHeap::PhysicalAllocated() const
{
    int64_t allocated = 0, committed = 0;
    AllocatorStats(allocated, committed);
    return allocated;
}

bool CcShardHeap::Full(int64_t *alloc, int64_t *commit) const
{
    int64_t allocated = 0, committed = 0;
    AllocatorStats(allocated, committed);
    if (alloc != nullptr)
    {
        *alloc = allocated;
    }
    if (commit != nullptr)
    {
        *commit = committed;
    }

    // Reserved bytes are promises to writers and count as used. Allocated
    // bytes below zero are an allocator statistics failure, not an empty
    // heap: the sum with the reservations is still compared as is, so a
    // large reservation keeps the limit honest and a bogus negative figure
    // never admits more than the reservations alone allow.
    const int64_t used = allocated + static_cast<int64_t>(reserved_bytes_);
    if (used >= static_cast<int64_t>(memory_limit_))
    {
        return true;
    }
#if !defined(WITH_JEMALLOC)
    if (cc_shard_->EnableDefragment() &&
        committed > static_cast<int64_t>(memory_limit_))
    {
        return true;
    }
#endif
    return false;
}

bool CcShardHeap::TryReserve(size_t bytes)
{
    if (bytes == 0)
    {
        return true;
    }
    if (bytes > memory_limit_)
    {
        return false;
    }

    int64_t allocated = 0, committed = 0;
    const bool full = Full(&allocated, &committed);
    // A write to a key already in the cc map asks for memory only here: its
    // entry is found without a capacity check, so it never reaches the
    // defragmentation check of entry admission. Without the check here, a
    // heap that is full only because committed memory is over the limit
    // would park such writes with nothing to bring the committed memory
    // down. The figures were just read for Full(), so the check reads
    // nothing more.
    StartDefragmentIfNeeded(allocated, committed);
    if (full)
    {
        return false;
    }
    // Subtractive form: `used > limit - bytes` cannot overflow, and a
    // negative allocated figure is clamped so it does not count as free
    // room.
    const uint64_t used =
        static_cast<uint64_t>(std::max<int64_t>(0, allocated)) +
        reserved_bytes_;
    if (used > memory_limit_ - bytes)
    {
        return false;
    }
    reserved_bytes_ += bytes;
    return true;
}

void CcShardHeap::ReleaseReservation(size_t bytes)
{
    assert(bytes <= reserved_bytes_);
    reserved_bytes_ -= std::min(bytes, reserved_bytes_);
}

bool CcShardHeap::NeedCleanShard(int64_t &alloc, int64_t &commit) const
{
    return alloc >= static_cast<int64_t>(memory_limit_) ||
           (cc_shard_->EnableDefragment() &&
            alloc > (memory_limit_ * CcShardHeap::high_water));
}

bool CcShardHeap::IsFragmented(int64_t allocated, int64_t committed) const
{
#if defined(WITH_JEMALLOC)
    // defragmentation is not supported with jemalloc
    (void) allocated;
    (void) committed;
    return false;

#else
    return committed > (memory_limit_ * CcShardHeap::high_water) &&
           (static_cast<double>(allocated) / static_cast<double>(committed)) <=
               CcShardHeap::utilization;
#endif
}

bool CcShardHeap::StartDefragmentIfNeeded(int64_t allocated, int64_t committed)
{
    if (!cc_shard_->EnableDefragment() || !IsFragmented(allocated, committed) ||
        !AsyncDefragment())
    {
        return false;
    }
    LOG(INFO) << "Found memory fragementation in ccs " << cc_shard_->core_id_
              << ", total comitted memory: " << committed
              << ", actual used memory " << allocated << ", frag ratio "
              << std::setprecision(2)
              << 100 * (static_cast<float>(committed - allocated) / committed);
    return true;
}

bool CcShardHeap::AsyncDefragment()
{
    if (!defrag_heap_cc_on_fly_)
    {
        defrag_heap_cc_on_fly_ = true;
        std::vector<std::pair<uint32_t, int64_t>> node_groups_with_term;

        int64_t standby_node_term = Sharder::Instance().StandbyNodeTerm();
        if (standby_node_term < 0)
        {
            std::vector<uint32_t> node_groups =
                Sharder::Instance().LocalNodeGroups();
            for (auto node_group : node_groups)
            {
                int64_t leader_term =
                    Sharder::Instance().LeaderTerm(node_group);
                if (leader_term < 0)
                {
                    continue;
                }
                node_groups_with_term.emplace_back(node_group, leader_term);
            }
        }
        else
        {
            node_groups_with_term.emplace_back(
                Sharder::Instance().NativeNodeGroup(), standby_node_term);
        }

        defrag_heap_cc_->Reset(std::move(node_groups_with_term));
        cc_shard_->EnqueueLowPriorityCcRequest(defrag_heap_cc_.get());

        LOG(INFO) << "Start defragmentation on shard#" << cc_shard_->core_id_
                  << ", node groups size: "
                  << defrag_heap_cc_->node_groups_.size();
        return true;
    }
    return false;
}

std::unordered_map<TableName, bool> CcShard::GetCatalogTableNameSnapshot(
    NodeGroupId cc_ng_id)
{
    uint64_t ckpt_ts = Now();
    return local_shards_.GetCatalogTableNameSnapshot(cc_ng_id, ckpt_ts);
}

void CcShard::AddCandidateStandby(uint32_t node_id, uint64_t start_seq_id)
{
    candidate_standby_nodes_[node_id] = start_seq_id;
    LOG(INFO) << "Added candidate standby node " << node_id
              << " with start_seq_id " << start_seq_id << " for shard "
              << core_id_;
}

void CcShard::RemoveCandidateStandby(uint32_t node_id)
{
    auto it = candidate_standby_nodes_.find(node_id);
    if (it != candidate_standby_nodes_.end())
    {
        candidate_standby_nodes_.erase(it);
        LOG(INFO) << "Removed candidate standby node " << node_id
                  << " from shard " << core_id_;
        // A candidate can be the only reason these entries were buffered.
        // Successful writes do not schedule a retry that would collect them.
        CheckAndFreeUnneededEntries();
    }
}

void CcShard::PromoteCandidateStandby(uint32_t node_id,
                                      uint64_t start_seq_id,
                                      int64_t standby_node_term)
{
    AddSubscribedStandby(node_id, start_seq_id, standby_node_term);
    RemoveCandidateStandby(node_id);
}

void CcShard::CheckAndFreeUnneededEntries()
{
    // Find the minimum sequence ID that is still needed
    uint64_t min_needed_seq_id = UINT64_MAX;

    // Check subscribed followers: need entries with seq_id > last_sent_seq_id
    // So minimum needed is last_sent_seq_id + 1
    for (const auto &[node_id, last_sent_seq_id_and_term] :
         subscribed_standby_nodes_)
    {
        uint64_t last_sent_seq_id = last_sent_seq_id_and_term.first;
        if (last_sent_seq_id != UINT64_MAX)
        {
            uint64_t needed_seq_id = last_sent_seq_id + 1;
            if (needed_seq_id < min_needed_seq_id)
            {
                min_needed_seq_id = needed_seq_id;
            }
        }
    }

    // Check candidate followers: need entries with seq_id >= start_seq_id
    // So minimum needed is start_seq_id
    for (const auto &[node_id, start_seq_id] : candidate_standby_nodes_)
    {
        if (start_seq_id < min_needed_seq_id)
        {
            min_needed_seq_id = start_seq_id;
        }
    }

    // The batches are in the order of their sequence ids.
    while (!retained_standby_batches_.empty() &&
           retained_standby_batches_.front().last_seq_id_ < min_needed_seq_id)
    {
        total_standby_buffer_memory_usage_ -=
            retained_standby_batches_.front().MemorySize();
        retained_standby_batches_.pop_front();
    }
}

std::unique_ptr<StandbyForwardEntry> CcShard::NewStandbyForwardEntry()
{
    if (free_standby_forward_entries_.empty())
    {
        return std::make_unique<StandbyForwardEntry>();
    }
    std::unique_ptr<StandbyForwardEntry> entry =
        std::move(free_standby_forward_entries_.back());
    free_standby_forward_entries_.pop_back();
    return entry;
}

void CcShard::ForwardStandbyMessage(StandbyForwardEntry *entry)
{
    assert(entry != nullptr);

    // Take ownership of the entry (caller transfers ownership)
    std::unique_ptr<StandbyForwardEntry> entry_ptr(entry);

    const uint64_t seq_id = next_forward_sequence_id_++;
    auto &req = entry_ptr->Request();
    req.set_forward_seq_id(seq_id);
    req.set_forward_seq_grp(core_id_);

    // Drops exactly one forward message and advances the sequence id as
    // if it were sent, so later messages still flow and the standby sees
    // a permanent gap on this key. Self-disarms after the first hit.
    CODE_FAULT_INJECTOR("skip_one_forward_standby_message", {
        LOG(INFO) << "FaultInject skip_one_forward_standby_message, seq_id:"
                  << seq_id;
        FaultInject::Instance().InjectFault("skip_one_forward_standby_message",
                                            "remove");
        FlushStandbyMessages();
        for (auto &[node_id, last_sent_seq_id_and_term] :
             subscribed_standby_nodes_)
        {
            if (last_sent_seq_id_and_term.first == seq_id - 1)
            {
                ++last_sent_seq_id_and_term.first;
            }
        }
        return;
    });

    pending_standby_batch_.Append(entry_ptr->Message());

    // Each running transaction may hold an entry; keep as many as usually run
    // at once, and none that had a large write.
    constexpr size_t max_free_entries = 256;
    constexpr int max_free_entry_bytes = 4096;
    if (free_standby_forward_entries_.size() < max_free_entries &&
        entry_ptr->Message().GetCachedSize() <= max_free_entry_bytes)
    {
        entry_ptr->Reset();
        free_standby_forward_entries_.push_back(std::move(entry_ptr));
    }

    if (pending_standby_batch_.Full())
    {
        FlushStandbyMessages();
    }
}

void CcShard::FlushStandbyMessages()
{
    if (pending_standby_batch_.Empty())
    {
        return;
    }
    if (!stream_sender_)
    {
        stream_sender_ = Sharder::Instance().GetCcStreamSender();
    }

    const uint64_t first_seq_id = pending_standby_batch_.FirstSequenceId();
    const uint64_t last_seq_id = pending_standby_batch_.LastSequenceId();
    butil::IOBuf message;
    bool any_sent = false;
    bool any_behind = false;
    for (auto &[node_id, last_sent_seq_id_and_term] : subscribed_standby_nodes_)
    {
        uint64_t &last_sent_seq_id = last_sent_seq_id_and_term.first;
        if (last_sent_seq_id >= last_seq_id)
        {
            // The standby subscribed after these writes, or it is out of sync
            // (UINT64_MAX) and gets nothing until it subscribes again.
            continue;
        }

        CODE_FAULT_INJECTOR("discard_forward_standby_message", {
            LOG(INFO) << "FaultInject discard_forward_standby_message, seq_id:"
                      << first_seq_id << "-" << last_seq_id;
            continue;
        });

        if (last_sent_seq_id + 1 < first_seq_id)
        {
            // Earlier batches come first.
            any_behind = true;
            continue;
        }

        CODE_FAULT_INJECTOR("forward_standby_message_eagain", {
            if (last_seq_id % 2 == 0)
            {
                LOG(INFO) << "FaultInject forward_standby_message_eagain, "
                             "seq_id:"
                          << first_seq_id << "-" << last_seq_id;
                RetainPendingStandbyBatch();
                pending_standby_batch_.Clear();
                ScheduleStandbyResend();
                return;
            }
        });

        if (message.empty())
        {
            message.append(pending_standby_batch_.Data());
        }
        if (stream_sender_->SendStandbyBatchToNode(node_id, message))
        {
            last_sent_seq_id = last_seq_id;
            any_sent = true;
        }
        else
        {
            any_behind = true;
        }
    }

    if (any_behind)
    {
        ScheduleStandbyResend();
        if (!any_sent && !pending_standby_batch_.Full())
        {
            return;
        }
    }

    const bool candidate_needs_it =
        std::any_of(candidate_standby_nodes_.begin(),
                    candidate_standby_nodes_.end(),
                    [last_seq_id](const auto &candidate)
                    { return candidate.second <= last_seq_id; });
    if (any_behind || candidate_needs_it)
    {
        RetainPendingStandbyBatch();
    }
    pending_standby_batch_.Clear();
}

void CcShard::ScheduleStandbyResend()
{
    if (!retry_fwd_msg_cc_->InUse())
    {
        retry_fwd_msg_cc_->Use();
        Enqueue(retry_fwd_msg_cc_.get());
    }
}

void CcShard::RetainPendingStandbyBatch()
{
    total_standby_buffer_memory_usage_ +=
        retained_standby_batches_.emplace_back(pending_standby_batch_)
            .MemorySize();

    uint64_t largest_removed_seq_id = 0;
    while (total_standby_buffer_memory_usage_ > standby_buffer_memory_limit_ &&
           !retained_standby_batches_.empty())
    {
        const RetainedStandbyBatch &oldest = retained_standby_batches_.front();
        largest_removed_seq_id = oldest.last_seq_id_;
        total_standby_buffer_memory_usage_ -= oldest.MemorySize();
        retained_standby_batches_.pop_front();
    }
    if (largest_removed_seq_id == 0)
    {
        return;
    }

    // A candidate whose first writes are gone cannot subscribe any more. A
    // subscribed standby that misses them is told so when they are to be sent.
    bool removed_candidate = false;
    auto candidate_it = candidate_standby_nodes_.begin();
    while (candidate_it != candidate_standby_nodes_.end())
    {
        if (largest_removed_seq_id >= candidate_it->second)
        {
            LOG(INFO) << "Removing candidate standby node "
                      << candidate_it->first << " because start_seq_id "
                      << candidate_it->second
                      << " is no longer in history (evicted seq_id: "
                      << largest_removed_seq_id << ")";
            candidate_it = candidate_standby_nodes_.erase(candidate_it);
            removed_candidate = true;
        }
        else
        {
            ++candidate_it;
        }
    }
    if (removed_candidate)
    {
        // Batches below the limit may have been kept for them alone.
        CheckAndFreeUnneededEntries();
    }
}

bool CcShard::ResendFailedForwardMessages()
{
    // Ensure stream_sender_ is initialized
    if (!stream_sender_)
    {
        stream_sender_ = Sharder::Instance().GetCcStreamSender();
    }

    // Yields to the shard's other requests after this many writes.
    constexpr uint64_t max_writes = 1024;
    const uint64_t retained_end =
        pending_standby_batch_.Empty()
            ? next_forward_sequence_id_
            : pending_standby_batch_.FirstSequenceId();
    for (auto &[node_id, last_sent_seq_id_and_term] : subscribed_standby_nodes_)
    {
        uint64_t &last_sent_seq_id = last_sent_seq_id_and_term.first;
        if (last_sent_seq_id == UINT64_MAX)
        {
            // Out of sync; the standby is to subscribe again.
            continue;
        }

        const uint64_t max_seq_id = last_sent_seq_id + max_writes;
        auto batch_it = std::partition_point(
            retained_standby_batches_.begin(),
            retained_standby_batches_.end(),
            [last_sent_seq_id](const RetainedStandbyBatch &batch)
            { return batch.last_seq_id_ <= last_sent_seq_id; });
        while (last_sent_seq_id + 1 < retained_end &&
               last_sent_seq_id < max_seq_id)
        {
            if (batch_it == retained_standby_batches_.end() ||
                batch_it->first_seq_id_ > last_sent_seq_id + 1)
            {
                // The next write was evicted.
                NotifyStandbyOutOfSync(node_id);
                break;
            }
            if (!stream_sender_->SendStandbyBatchToNode(node_id,
                                                        batch_it->data_))
            {
                break;
            }
            last_sent_seq_id = batch_it->last_seq_id_;
            ++batch_it;
        }
    }

    // For the standbys that have everything before it now.
    FlushStandbyMessages();
    CheckAndFreeUnneededEntries();

    return std::all_of(subscribed_standby_nodes_.begin(),
                       subscribed_standby_nodes_.end(),
                       [this](const auto &standby)
                       {
                           const uint64_t last_sent = standby.second.first;
                           return last_sent == UINT64_MAX ||
                                  last_sent + 1 >= next_forward_sequence_id_;
                       });
}

void CcShard::NotifyStandbyOutOfSync(uint32_t node_id)
{
    auto seq_node_iter = subscribed_standby_nodes_.find(node_id);
    if (seq_node_iter == subscribed_standby_nodes_.end())
    {
        return;
    }

    if (!stream_sender_)
    {
        stream_sender_ = Sharder::Instance().GetCcStreamSender();
    }
    if (!stream_sender_)
    {
        LOG(WARNING) << "Failed to notify standby " << node_id
                     << " of out of sync state because stream sender is null";
        return;
    }

    // A message it needs has been evicted. Notify standby that it
    // has already fallen behind so it can resubscribe to the primary node.
    remote::CcMessage cc_msg;
    cc_msg.set_type(remote::CcMessage_MessageType::
                        CcMessage_MessageType_KeyObjectStandbyForwardRequest);
    auto req = cc_msg.mutable_key_obj_standby_forward_req();
    req->set_forward_seq_grp(core_id_);
    req->set_forward_seq_id(next_forward_sequence_id_ - 1);
    req->set_primary_leader_term(
        Sharder::Instance().LeaderTerm(Sharder::Instance().NativeNodeGroup()));
    req->set_out_of_sync(true);
    stream_sender_->SendMessageToNode(node_id, cc_msg);

    auto &seq_id_and_term = seq_node_iter->second;
    seq_id_and_term.first = UINT64_MAX;
    // Remove heartbeat target node
    local_shards_.RemoveHeartbeatTargetNode(node_id, seq_id_and_term.second);

    int64_t unsubscribe_standby_term = seq_id_and_term.second;
    for (size_t core_idx = 0; core_idx < core_cnt_; ++core_idx)
    {
        if (core_idx != core_id_)
        {
            DispatchTask(
                core_idx,
                [node_id, unsubscribe_standby_term](CcShard &ccs) -> bool
                {
                    auto subscribe_node_iter =
                        ccs.subscribed_standby_nodes_.find(node_id);
                    if (subscribe_node_iter !=
                        ccs.subscribed_standby_nodes_.end())
                    {
                        if (subscribe_node_iter->second.second <=
                            unsubscribe_standby_term)
                        {
                            subscribe_node_iter->second.first = UINT64_MAX;
                        }
                    }

                    return true;
                });
        }
    }
}

void CcShard::CollectStandbyMetrics()
{
    assert(metrics::enable_standby_metrics);
    for (auto &[node_id, seq_id_and_term] : subscribed_standby_nodes_)
    {
        uint64_t unsent_msgs_count = 0;
        uint64_t &seq_id = seq_id_and_term.first;
        if (seq_id != UINT64_MAX)
        {
            unsent_msgs_count = (next_forward_sequence_id_ - 1 - seq_id);
        }

        meter_->Collect(metrics::NAME_STANDBY_LAGGING_MESGS,
                        unsent_msgs_count,
                        std::to_string(node_id));
    }
}

void CcShard::RemoveSubscribedStandby(uint32_t node_id)
{
    auto seq_id_and_term = subscribed_standby_nodes_.find(node_id);
    if (seq_id_and_term != subscribed_standby_nodes_.end())
    {
        local_shards_.RemoveHeartbeatTargetNode(node_id,
                                                seq_id_and_term->second.second);
        subscribed_standby_nodes_.erase(node_id);
        CheckAndFreeUnneededEntries();
    }
}

bool CcShard::UpdateLastReceivedStandbySequenceId(
    const remote::KeyObjectStandbyForwardRequest &msg)
{
    uint16_t sequence_grp_id = msg.forward_seq_grp();
    uint64_t seq_id = msg.forward_seq_id();
    assert(seq_id != UINT64_MAX);

    auto &seq_grp_info = standby_sequence_grps_.at(sequence_grp_id);
    if (!seq_grp_info.subscribed_ &&
        seq_id >= seq_grp_info.next_expecting_standby_sequence_id_)
    {
        // The subscription ended. Only a message that others overtook before
        // that is still applied.
        return false;
    }

    if (seq_id < seq_grp_info.initial_sequnce_id_)
    {
        // message belongs to an older subscribe epoch
        return false;
    }

    if (msg.out_of_sync())
    {
        // standby has fallen behind too much. Resubscribe to primary node.
        LOG(WARNING) << "Sequence group " << sequence_grp_id
                     << " has fallen behind primary too much. Trying to "
                        "resubscribe.";
        ResubscribeToPrimary();

        // remove this seq grp from subscribed seq grps
        seq_grp_info.Unsubscribe();

        if (metrics::enable_metrics)
        {
            meter_->Collect(metrics::NAME_STANDBY_OUT_OF_SYNC_COUNT, 1);
        }
        return false;
    }

    seq_grp_info.OnReceived(seq_id, Now());
    ResubscribeIfMessageLost(sequence_grp_id, seq_grp_info);
    return true;
}

void CcShard::ResubscribeIfMessageLost(uint32_t seq_grp,
                                       StandbySequenceGroup &seq_grp_info)
{
    if (!seq_grp_info.subscribed_ || !seq_grp_info.ReportLostMessage(Now()))
    {
        return;
    }
    LOG(WARNING) << "Sequence group " << seq_grp
                 << " has lost a message of its primary: received all up to "
                 << seq_grp_info.last_consistent_standby_sequence_id_
                 << ", the latest is "
                 << seq_grp_info.next_expecting_standby_sequence_id_ - 1
                 << ". Trying to resubscribe.";
    ResubscribeToPrimary();
    if (metrics::enable_metrics)
    {
        meter_->Collect(metrics::NAME_STANDBY_OUT_OF_SYNC_COUNT, 1);
    }
}

void CcShard::OnStandbyWriteDropped(uint64_t commit_ts)
{
    LOG(WARNING) << "Standby shard " << core_id_
                 << " dropped a write committed at " << commit_ts;
    first_dropped_standby_write_ts_ =
        std::min(first_dropped_standby_write_ts_, commit_ts);
    ResubscribeToPrimary();
}

void CcShard::ResetStandbySequence()
{
    next_forward_sequence_id_ = 1;
    pending_standby_batch_.Clear();
    retained_standby_batches_.clear();
    total_standby_buffer_memory_usage_ = 0;
    subscribed_standby_nodes_.clear();
    candidate_standby_nodes_.clear();

    for (auto &[grp_id, grp_info] : standby_sequence_grps_)
    {
        grp_info.Unsubscribe();
    }

    standby_sequence_grps_.clear();
    first_dropped_standby_write_ts_ = UINT64_MAX;
}

uint64_t CcShard::MinLastStandbyConsistentTs() const
{
    uint64_t min_ts = first_dropped_standby_write_ts_ == UINT64_MAX
                          ? UINT64_MAX
                          : first_dropped_standby_write_ts_ - 1;
    for (const auto &[grp_id, grp_info] : standby_sequence_grps_)
    {
        min_ts = std::min(grp_info.last_standby_consistent_ts_, min_ts);
    }
    return min_ts;
}

void CcShard::UpdateStandbyConsistentTs(uint32_t seq_grp,
                                        uint64_t seq_id,
                                        uint64_t consistent_ts,
                                        int64_t standby_node_term)

{
    auto &seq_grp_info = standby_sequence_grps_.at(seq_grp);
    if (!seq_grp_info.subscribed_)
    {
        return;
    }

    seq_grp_info.OnConsistentTs(seq_id, consistent_ts, Now());
    ResubscribeIfMessageLost(seq_grp, seq_grp_info);
    if (first_dropped_standby_write_ts_ != UINT64_MAX)
    {
        // The attempt of OnStandbyWriteDropped() is ignored while another
        // subscription is being set up.
        ResubscribeToPrimary();
    }
}

void CcShard::DecrInflightStandbyReqCount(uint32_t seq_grp)
{
    auto iter = standby_sequence_grps_.find(seq_grp);
    if (iter == standby_sequence_grps_.end() ||
        iter->second.subscribed_ == false)
    {
        assert(iter == standby_sequence_grps_.end() ||
               iter->second.finished_stanbdy_req_count_ == 0);
        // update global counter immediately.
        Sharder::Instance().DecrInflightStandbyReqCount(1);
        return;
    }
    else
    {
        // update local counter to reduce modify global atomic variable
        auto &seq_grp_info = iter->second;
        assert(seq_grp_info.subscribed_);
        seq_grp_info.finished_stanbdy_req_count_++;

        if (seq_grp_info.finished_stanbdy_req_count_ >= 10000)
        {
            Sharder::Instance().DecrInflightStandbyReqCount(
                seq_grp_info.finished_stanbdy_req_count_);
            seq_grp_info.finished_stanbdy_req_count_ = 0;
        }
    }
}

void CcShard::SubsribeToPrimaryNode(uint32_t seq_grp, uint64_t seq_id)
{
    auto ins_pair = standby_sequence_grps_.try_emplace(seq_grp);
    ins_pair.first->second.Subscribe(seq_id);

    LOG(INFO) << "subscribed to seq grp " << seq_grp << ", next seq id "
              << seq_id;
}

void CcShard::EnqueueWaitListIfSchemaMismatch(CcRequestBase *req)
{
    waiting_list_for_schema_.PushBack(req);
}

void CcShard::DequeueWaitListAfterSchemaUpdated()
{
    while (!waiting_list_for_schema_.Empty())
    {
        // Unlink before re-enqueueing: once on the cc queue, the request is
        // free to execute and park itself again.
        CcRequestBase *req = waiting_list_for_schema_.PopFront();
        this->Enqueue(req);
    }
}

void CcShard::UpdateBufferedCommandCnt(int64_t delta)
{
    buffered_cmd_cnt_ += delta;
}

void CcShard::CheckLagAndResubscribe() const
{
    if (buffered_cmd_cnt_ >= (int64_t) txservice_max_standby_lag)
    {
        LOG(WARNING) << "Resubscribe to the leader at term "
                     << Sharder::Instance().PrimaryNodeTerm()
                     << ", since buffered cmd cnt has exceeded the threshold: "
                     << buffered_cmd_cnt_;
        ResubscribeToPrimary();
    }
}

void CcShard::ResubscribeToPrimary() const
{
    const int64_t primary_term = Sharder::Instance().PrimaryNodeTerm();
    if (primary_term < 0 ||
        Sharder::Instance().StandbyBecomingLeaderNodeTerm() >= 0)
    {
        // Not a standby, or about to stop being one.
        return;
    }
    const NodeGroupId native_ng = Sharder::Instance().NativeNodeGroup();
    Sharder::Instance().OnStartFollowing(
        native_ng,
        primary_term,
        Sharder::Instance().LeaderNodeId(native_ng),
        true);
}

bool CcShard::EnableDefragment() const
{
    return local_shards_.enable_shard_heap_defragment_;
}

void CcShard::NotifyTxProcessor()
{
    if (tx_coordi_ == nullptr)
    {
        return;
    }
    TxProcessor *processor =
        tx_coordi_->tx_processor_.load(std::memory_order_relaxed);
    if (processor != nullptr)
    {
        processor->NotifyTxProcessor();
    }
}

std::shared_ptr<ReaderWriterObject<TableSchema>> CcShard::FindSchemaCntl(
    const TableName &tbl_name)
{
    auto it = catalog_rw_cntl_.find(tbl_name);
    return it == catalog_rw_cntl_.end() ? nullptr : it->second;
}

std::shared_ptr<ReaderWriterObject<TableSchema>> CcShard::FindEmplaceSchemaCntl(
    const TableName &tbl_name)
{
    auto [it, insert] = catalog_rw_cntl_.try_emplace(tbl_name);
    if (insert)
    {
        it->second = std::make_shared<ReaderWriterObject<TableSchema>>(this);
    }

    return it->second;
}

void CcShard::DeleteSchemaCntl(const TableName &tbl_name)
{
    catalog_rw_cntl_.erase(tbl_name);
}

void CcShard::ClearNativeSchemaCntl()
{
    // When the native cc shard fails over, invalidates all schema reader-writer
    // control blocks. Invalidation ensures that future runtime queries will not
    // use cached schema and falls back to reading the schema via concurrency
    // control. Ongoing runtime queries will continue to use the old schema.
    for (auto &[tbl_name, cntl] : catalog_rw_cntl_)
    {
        cntl->Invalidate();
    }
    catalog_rw_cntl_.clear();
}

TxLockInfo::uptr CcShard::GetTxLockInfo(int64_t tx_term)
{
    TxLockInfo::uptr first_lock_info = std::move(tx_lock_info_head_.next_);

    if (first_lock_info == nullptr)
    {
        first_lock_info = std::make_unique<TxLockInfo>(tx_term);
    }
    else
    {
        tx_lock_info_head_.next_ = std::move(first_lock_info->next_);
        first_lock_info->Reset(tx_term);
    }
    assert(first_lock_info->next_ == nullptr);
    return first_lock_info;
}

void CcShard::RecycleTxLockInfo(TxLockInfo::uptr lock_info)
{
    assert(lock_info->next_ == nullptr);
    lock_info->next_ = std::move(tx_lock_info_head_.next_);
    tx_lock_info_head_.next_ = std::move(lock_info);
}

void CcShard::ResetRangeSplittingStatus(const TableName &table_name,
                                        uint32_t ng_id,
                                        uint32_t range_id)
{
    CcMap *ccm = GetCcm(table_name, ng_id);
    if (ccm == nullptr)
    {
        return;
    }

    ccm->ResetRangeStatus(range_id);
}

void CcShard::CreateSplitRangeDataSyncTask(const TableName &table_name,
                                           uint32_t ng_id,
                                           int64_t ng_term,
                                           int32_t range_id,
                                           uint64_t data_sync_ts,
                                           bool is_dirty)
{
    local_shards_.CreateSplitRangeDataSyncTask(
        table_name, ng_id, ng_term, range_id, data_sync_ts, is_dirty);
}

void CcShard::CollectCacheHit()
{
    assert(metrics::enable_cache_hit_rate);
    meter_->Collect(metrics::NAME_CACHE_HIT_OR_MISS_TOTAL, 1, "hits");
}

void CcShard::CollectCacheMiss()
{
    assert(metrics::enable_cache_hit_rate);
    meter_->Collect(metrics::NAME_CACHE_HIT_OR_MISS_TOTAL, 1, "miss");
}

}  // namespace txservice
