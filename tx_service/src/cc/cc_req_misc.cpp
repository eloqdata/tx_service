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
#include "cc/cc_req_misc.h"

#include <bthread/bthread.h>
#include <gflags/gflags.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <mutex>
#include <string_view>
#include <system_error>
#include <unordered_map>
#include <variant>
#include <vector>

#include "cc/cc_map.h"
#include "cc/cc_shard.h"
#include "cc/local_cc_shards.h"
#include "error_messages.h"
#include "range_record.h"
#include "range_slice.h"
#include "sharder.h"
#include "statistics.h"
#include "tx_id.h"
#include "tx_record.h"
#include "tx_service.h"
#include "type.h"

DEFINE_uint64(shard_clean_release_kb,
              256,
              "Kilobytes the shard cleaner must reclaim, after a request found "
              "the shard heap at its limit, before it releases parked requests "
              "again. Released requests then follow the pace of eviction; a "
              "larger value releases fewer, larger batches. A cleaner pass "
              "that reclaims less than this over its whole sweep found almost "
              "nothing evictable: it asks for a checkpoint and its retry backs "
              "off. Zero means any reclaimed amount.");

namespace txservice
{
FetchCc::FetchCc(CcShard &ccs, NodeGroupId cc_ng_id, int64_t cc_ng_term)
    : ccs_(&ccs), cc_ng_id_(cc_ng_id), cc_ng_term_(cc_ng_term)
{
}

void FetchCc::AddRequester(CcRequestBase *requester)
{
    requesters_.emplace_back(requester);
}

size_t FetchCc::RequesterCount() const
{
    return requesters_.size();
}

NodeGroupId FetchCc::GetNodeGroupId() const
{
    return cc_ng_id_;
}

int64_t FetchCc::LeaderTerm() const
{
    return cc_ng_term_;
}

FetchCatalogCc::FetchCatalogCc(const TableName &table_name,
                               CcShard &ccs,
                               uint32_t cc_ng_id,
                               int64_t cc_ng_term,
                               bool fetch_from_primary)
    : FetchCc(ccs, cc_ng_id, cc_ng_term),
      table_name_(table_name.StringView().data(),
                  table_name.StringView().size(),
                  table_name.Type(),
                  table_name.Engine()),
      fetch_from_primary_(fetch_from_primary)
{
}

bool FetchCatalogCc::ValidTermCheck()
{
    if (fetch_from_primary_)
    {
        int64_t standby_term = Sharder::Instance().StandbyNodeTerm();
        if (standby_term < 0)
        {
            standby_term = Sharder::Instance().CandidateStandbyNodeTerm();
        }

        if (standby_term != cc_ng_term_ ||
            Sharder::Instance().StandbyBecomingLeaderNodeTerm() != -1)
        {
            DLOG(WARNING)
                << "FetchCatalogCc from primary, standby_term changed. "
                   "standby_term: "
                << standby_term << ", original term: " << cc_ng_term_
                << ", becoming leader term: "
                << Sharder::Instance().StandbyBecomingLeaderNodeTerm();
            return false;
        }
    }
    else
    {
        int64_t cc_ng_term = Sharder::Instance().LeaderTerm(cc_ng_id_);
        if (cc_ng_term < 0)
        {
            cc_ng_term = Sharder::Instance().CandidateLeaderTerm(cc_ng_id_);
        }

        if (cc_ng_term != cc_ng_term_)
        {
            return false;
        }
    }

    return true;
}

bool FetchCatalogCc::Execute(CcShard &ccs)
{
    if (error_code_ == 0)
    {
        if (ValidTermCheck())
        {
            // If on_leader_stop and Enqueue(ClearCcNodeGroup) happens at this
            // time, the creating catalog will be cleaned by ClearCcNodeGroup,
            // and the running cc_requests will check term invalid.
            if (status_ == RecordStatus::Normal)
            {
                assert(commit_ts_ > 0);
                ccs.CreateCatalog(
                    table_name_, cc_ng_id_, catalog_image_, commit_ts_);
            }
            else
            {
                assert(status_ == RecordStatus::Deleted);
                assert(catalog_image_.empty());
                // The catalog of the specified table does not exists. The
                // version of the non-existent catalog starts from the beginning
                // of history, i.e., ts=1.
                ccs.CreateCatalog(table_name_, cc_ng_id_, catalog_image_, 1);
            }

            for (CcRequestBase *req : requesters_)
            {
                ccs.Enqueue(ccs.core_id_, req);
            }
        }
        else
        {
            for (CcRequestBase *req : requesters_)
            {
                req->AbortCcRequest(CcErrorCode::NG_TERM_CHANGED);
            }
        }
    }
    else
    {
        for (CcRequestBase *req : requesters_)
        {
            req->AbortCcRequest(static_cast<CcErrorCode>(error_code_));
        }
    }

    ccs.RemoveFetchRequest(table_name_);
    return false;
}

void FetchCatalogCc::SetFinish(RecordStatus status, int err)
{
    status_ = status;
    error_code_ = err;

    CODE_FAULT_INJECTOR("FetchCatalogCc_SetFinish_Error", {
        status_ = RecordStatus::Unknown;
        error_code_ = static_cast<int>(CcErrorCode::DATA_STORE_ERR);
        commit_ts_ = 0;
        catalog_image_.clear();
    });
    ccs_->Enqueue(this);
}

FetchTableStatisticsCc::FetchTableStatisticsCc(const TableName &table_name,
                                               CcShard &ccs,
                                               uint32_t cc_ng_id,
                                               int64_t cc_ng_term)
    : FetchCc(ccs, cc_ng_id, cc_ng_term),
      table_name_(table_name.StringView().data(),
                  table_name.StringView().size(),
                  table_name.Type(),
                  table_name.Engine())
{
}

bool FetchTableStatisticsCc::Execute(CcShard &ccs)
{
    if (error_code_ == 0)
    {
        int64_t cc_ng_candid_term =
            Sharder::Instance().CandidateLeaderTerm(cc_ng_id_);
        int64_t cc_ng_term = Sharder::Instance().LeaderTerm(cc_ng_id_);

        if (std::max(cc_ng_candid_term, cc_ng_term) == cc_ng_term_)
        {
            // If on_leader_stop and Enqueue(ClearCcNodeGroup) happens at this
            // time, the creating catalog will be cleaned by ClearCcNodeGroup,
            // and the running cc_requests will check term invalid.

            CatalogEntry *catalog_entry =
                ccs.GetCatalog(table_name_, cc_ng_id_);
            ccs.InitTableStatistics(catalog_entry->schema_.get(),
                                    catalog_entry->dirty_schema_.get(),
                                    cc_ng_id_,
                                    std::move(sample_pool_map_));
            for (CcRequestBase *req : requesters_)
            {
                ccs.Enqueue(ccs.core_id_, req);
            }
        }
        else
        {
            for (CcRequestBase *req : requesters_)
            {
                req->AbortCcRequest(CcErrorCode::NG_TERM_CHANGED);
            }
        }
    }
    else
    {
        for (CcRequestBase *req : requesters_)
        {
            req->AbortCcRequest(CcErrorCode::DATA_STORE_ERR);
        }
    }

    ccs.RemoveFetchRequest(table_name_);
    return false;
}

void FetchTableStatisticsCc::SetFinish(int err)
{
    error_code_ = err;

    CODE_FAULT_INJECTOR("FetchTableStatisticsCc_SetFinish_Error", {
        error_code_ = static_cast<int>(CcErrorCode::DATA_STORE_ERR);
        current_version_ = 0;
        sample_pool_map_.clear();
    });
    ccs_->Enqueue(this);
}

FetchTableRangesCc::FetchTableRangesCc(const TableName &table_name,
                                       CcShard &ccs,
                                       NodeGroupId cc_ng_id,
                                       int64_t cc_ng_term)
    : FetchCc(ccs, cc_ng_id, cc_ng_term), table_name_(table_name)
{
}

bool FetchTableRangesCc::Execute(CcShard &ccs)
{
    if (error_code_ == 0)
    {
        int64_t cc_ng_candid_term =
            Sharder::Instance().CandidateLeaderTerm(cc_ng_id_);
        int64_t cc_ng_term = Sharder::Instance().LeaderTerm(cc_ng_id_);

        if (std::max(cc_ng_candid_term, cc_ng_term) == cc_ng_term_)
        {
            // If on_leader_stop and Enqueue(ClearCcNodeGroup) happens at this
            // time, the creating catalog will be cleaned by ClearCcNodeGroup,
            // and the running cc_requests will check term invalid.

            // Hand each waiting size request its range's size before the
            // ranges' keys move into the range map. A request whose range did
            // not load gets none, and fails when it runs.
            for (CcRequestBase *req = size_requesters_.Front(); req != nullptr;
                 req = CcRequestList::NextOf(req))
            {
                auto *size_req = static_cast<FetchTableRangeSizeCc *>(req);
                for (const InitRangeEntry &range : ranges_vec_)
                {
                    if (range.partition_id_ == size_req->partition_id_)
                    {
                        size_req->SetSizeFromRanges(range.range_size_);
                        break;
                    }
                }
            }
            ccs.InitTableRanges(table_name_, ranges_vec_, cc_ng_id_);
            for (CcRequestBase *req : requesters_)
            {
                ccs.Enqueue(ccs.core_id_, req);
            }
            while (!size_requesters_.Empty())
            {
                ccs.Enqueue(ccs.core_id_, size_requesters_.PopFront());
            }
        }
        else
        {
            for (CcRequestBase *req : requesters_)
            {
                req->AbortCcRequest(CcErrorCode::NG_TERM_CHANGED);
            }
            while (!size_requesters_.Empty())
            {
                size_requesters_.PopFront()->AbortCcRequest(
                    CcErrorCode::NG_TERM_CHANGED);
            }
        }
    }
    else
    {
        for (CcRequestBase *req : requesters_)
        {
            req->AbortCcRequest(CcErrorCode::DATA_STORE_ERR);
        }
        while (!size_requesters_.Empty())
        {
            size_requesters_.PopFront()->AbortCcRequest(
                CcErrorCode::DATA_STORE_ERR);
        }
    }

    ccs.RemoveFetchRequest(table_name_);
    return false;
}

void FetchTableRangesCc::AppendTableRanges(int32_t kv_part_id,
                                           std::vector<InitRangeEntry> &&ranges)
{
    for (auto &range : ranges)
    {
        partition_ranges_vec_.at(kv_part_id).push_back(std::move(range));
    }
}

void FetchTableRangesCc::AppendTableRange(int32_t kv_part_id,
                                          InitRangeEntry &&range)
{
    partition_ranges_vec_.at(kv_part_id).push_back(std::move(range));
}

void FetchTableRangesCc::AddSizeRequester(FetchTableRangeSizeCc *requester)
{
    size_requesters_.PushBack(requester);
}

bool FetchTableRangesCc::EmptyRanges() const
{
    for (const auto &vec : partition_ranges_vec_)
    {
        if (!vec.empty())
        {
            return false;
        }
    }

    return true;
}

void FetchTableRangesCc::SetFinish(int err)
{
    error_code_ = err;
    CODE_FAULT_INJECTOR("FetchTableRangesCc_SetFinish_Error", {
        error_code_ = static_cast<int>(CcErrorCode::DATA_STORE_ERR);
        ranges_vec_.clear();
        partition_ranges_vec_.clear();
    });
    ccs_->Enqueue(this);
}

void FetchTableRangesCc::Merge()
{
    using Entry = txservice::InitRangeEntry;
    auto cmp = [](const std::pair<Entry *, size_t> &lhs,
                  const std::pair<Entry *, size_t> &rhs)
    { return rhs.first->key_ < lhs.first->key_; };
    std::priority_queue<std::pair<Entry *, size_t>,
                        std::vector<std::pair<Entry *, size_t>>,
                        decltype(cmp)>
        pq(cmp);

    size_t total_range_cnt = 0;
    for (size_t i = 0; i < partition_ranges_vec_.size(); ++i)
    {
        if (!partition_ranges_vec_[i].empty())
        {
            total_range_cnt += partition_ranges_vec_[i].size();
            pq.emplace(&partition_ranges_vec_[i][0], i);
        }
    }

    ranges_vec_.clear();
    ranges_vec_.reserve(total_range_cnt);
    std::vector<size_t> idx(partition_ranges_vec_.size(), 0);
    while (!pq.empty())
    {
        auto [ent, vec_idx] = pq.top();
        pq.pop();
        ranges_vec_.push_back(std::move(*ent));
        if (++idx[vec_idx] < partition_ranges_vec_[vec_idx].size())
        {
            pq.emplace(&partition_ranges_vec_[vec_idx][idx[vec_idx]], vec_idx);
        }
    }

    partition_ranges_vec_.clear();
    assert(partition_ranges_vec_.empty());
    assert(!ranges_vec_.empty());
}

void FetchRangeSlicesReq::SetFinish(CcErrorCode err)
{
    if (err == CcErrorCode::NO_ERROR)
    {
        LocalCcShards *shards = Sharder::Instance().GetLocalCcShards();
        size_t estimate_rec_size = UINT64_MAX;
        if (table_name_.IsBase() && txservice_enable_key_cache)
        {
            // Get estiamte record size for key cache
            auto schema = shards->GetSharedTableSchema(
                TableName(table_name_.GetBaseTableNameSV(),
                          TableType::Primary,
                          table_name_.Engine()),
                cc_ng_id_);
            auto stats = schema->StatisticsObject();
            if (stats)
            {
                estimate_rec_size = stats->EstimateRecordSize();
            }
        }
        std::unique_lock<WritePreferSharedMutex> lk(range_entry_->mux_);
        assert(range_entry_->RangeSlices() == nullptr);

        std::unique_lock<std::mutex> heap_lk(shards->table_ranges_heap_mux_);
        bool is_override_thd = mi_is_override_thread();
        mi_threadid_t prev_thd =
            mi_override_thread(shards->GetTableRangesHeapThreadId());
        mi_heap_t *prev_heap =
            mi_heap_set_default(shards->GetTableRangesHeap());

#if defined(WITH_JEMALLOC)
        uint32_t prev_arena;
        JemallocArenaSwitcher::ReadCurrentArena(prev_arena);
        // override arena id
        auto table_range_arena_id = shards->GetTableRangesArenaId();
        JemallocArenaSwitcher::SwitchToArena(table_range_arena_id);
#endif

        range_entry_->InitRangeSlices(std::move(slice_info_),
                                      cc_ng_id_,
                                      table_name_.IsBase(),
                                      false,
                                      estimate_rec_size);
        bool range_slice_mem_full = shards->TableRangesMemoryFull();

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
        JemallocArenaSwitcher::SwitchToArena(prev_arena);
#endif
        heap_lk.unlock();

        for (auto [req, ccs] : requesters_)
        {
            ccs->Enqueue(req);
        }
        range_entry_->fetch_range_slices_req_ = nullptr;
        if (range_slice_mem_full)
        {
            lk.unlock();
            shards->KickoutRangeSlices();
        }
    }
    else
    {
        // We need to make sure that the CcMap::Execute(CcRequest ) and
        // CcRequest::ABortCcRequest(...) functions occur on the same thread.
        // Otherwise, AbortCcRequest is not safe behavior.
        std::unique_lock<WritePreferSharedMutex> lk(range_entry_->mux_);
        std::unordered_map<CcShard *, std::vector<CcRequestBase *>>
            waiting_reqs;

        for (auto [req, ccs] : requesters_)
        {
            waiting_reqs[ccs].push_back(req);
        }

        for (auto &[ccs, reqs] : waiting_reqs)
        {
            ccs->AbortCcRequests(std::move(reqs), err);
        }
        range_entry_->fetch_range_slices_req_ = nullptr;
    }
}

bool ClearCcNodeGroup::Execute(CcShard &ccs)
{
    ccs.GiveUpRecordLoads(cc_ng_id_, /*keep_entries=*/false);
    ccs.DropLockHoldingTxs(cc_ng_id_);
    ccs.DropCcms(cc_ng_id_);
    ccs.ResetStandbySequence();

    if (ccs.IsNative(cc_ng_id_))
    {
        ccs.ClearActvieSiTxs();
        ccs.ClearNativeSchemaCntl();
        ccs.ClearActiveBlockingTxs();
    }

    uint16_t finished = finish_cnt_.fetch_add(1, std::memory_order_acq_rel);
    if (finished + 1 == core_cnt_)
    {
        ccs.local_shards_.DropTableStatistics(cc_ng_id_);
        ccs.local_shards_.DropCatalogs(cc_ng_id_);
        ccs.local_shards_.DropTableRanges(cc_ng_id_);
        ccs.local_shards_.DropBucketInfo(cc_ng_id_);
        LOG(INFO) << "ccshard: " << ccs.core_id_
                  << "; clear ccmaps and catalogs of node group: " << cc_ng_id_;
        done_.store(true, std::memory_order_release);
    }

    // The owner of this request is the raft thread that downgrades the cc
    // ng leader to a non-leader node. The request is not in a resource pool
    // and re-used. So, always returns false.
    return false;
}

void ClearCcNodeGroup::Wait()
{
    uint64_t interval_us = 100;
    constexpr uint64_t max_interval = 100000;
    while (!done_.load(std::memory_order_acquire))
    {
        bthread_usleep(interval_us);
        interval_us <<= 1;
        if (interval_us > max_interval)
            interval_us = max_interval;
    }
}

void InitKeyCacheCc::SetFinish(bool succ)
{
    if (succ)
    {
        slice_->SetKeyCacheValidity(succ);
    }
    slice_->SetLoadingKeyCache(false);

    pause_pos_ = TxKey();

    // Unpin the slice.
    range_->UnpinSlice(slice_, true);
    std::unique_lock<std::mutex> slice_lk(slice_->slice_mux_);
    slice_->init_key_cache_cc_ = nullptr;
}

bool InitKeyCacheCc::Execute(CcShard &ccs)
{
    int64_t cc_ng_candid_term = Sharder::Instance().CandidateLeaderTerm(ng_id_);
    int64_t cc_ng_term = Sharder::Instance().LeaderTerm(ng_id_);
    if (std::max(cc_ng_candid_term, cc_ng_term) != term_)
    {
        SetFinish(false);
        return true;
    }

    CcMap *ccm = ccs.GetCcm(tbl_name_, ng_id_);
    if (ccm == nullptr)
    {
        SetFinish(true);
        return true;
    }

    return ccm->Execute(*this);
}
StoreRange &InitKeyCacheCc::Range()
{
    return *range_;
}

StoreSlice &InitKeyCacheCc::Slice()
{
    return *slice_;
}

void InitKeyCacheCc::SetPauseKey(TxKey &key)
{
    pause_pos_ = key.Clone();
}

TxKey &InitKeyCacheCc::PauseKey()
{
    return pause_pos_;
}

void FillStoreSliceCc::Reset(const TableName &table_name,
                             NodeGroupId cc_ng_id,
                             int64_t cc_ng_term,
                             const KeySchema *key_schema,
                             const RecordSchema *rec_schema,
                             uint64_t schema_ts,
                             StoreSlice *slice,
                             StoreRange *range,
                             bool force_load,
                             uint64_t snapshot_ts,
                             LocalCcShards &cc_shards)
{
    assert(slice != nullptr);
    assert(range != nullptr);

    table_name_ = &table_name;
    cc_ng_id_ = cc_ng_id;
    cc_ng_term_ = cc_ng_term;
    force_load_ = force_load;

    next_idx_ = 0;
    slice_data_.clear();

    range_slice_ = slice;
    range_ = range;

    key_schema_ = key_schema;
    rec_schema_ = rec_schema;
    start_key_ = slice->StartTxKey();
    end_key_ = slice->EndTxKey();
    schema_ts_ = schema_ts;
    snapshot_ts_ = snapshot_ts;
    cc_ng_id_ = cc_ng_id;
    cc_ng_term_ = cc_ng_term;
    slice_size_ = 0;
    rec_cnt_ = 0;
    err_code_ = CcErrorCode::NO_ERROR;
}

void FillStoreSliceCc::SetKvFinish(bool success)
{
    CODE_FAULT_INJECTOR("LoadRangeSliceRequest_SetFinish_Error", {
        success = false;
        slice_data_.clear();
        slice_size_ = 0;
        snapshot_ts_ = 0;
    });

    if (metrics::enable_kv_metrics)
    {
        metrics::kv_meter->Collect(metrics::NAME_KV_LOAD_SLICE_TOTAL, 1);
        metrics::kv_meter->CollectDuration(metrics::NAME_KV_LOAD_SLICE_DURATION,
                                           start_);
    }

    // Update the slice's last load ts.
    uint64_t cur_ts = LocalCcShards::ClockTs();
    range_slice_->UpdateLastLoadTs(cur_ts);
    if (success)
    {
        StartFilling();
    }
    else
    {
        // We need to abort and recycle this request explicitly if
        // `FillStoreSliceCc::SetKvFinished` called by
        // `DataStoreHandler::OnLoadRangeSlice()`. Because this request already
        // resides in the `slice.cc_queue` at this point.
        TerminateFilling();
        Free();
    }
}

bool FillStoreSliceCc::Execute(CcShard &ccs)
{
    int64_t cc_ng_candid_term =
        Sharder::Instance().CandidateLeaderTerm(cc_ng_id_);
    int64_t cc_ng_term = Sharder::Instance().LeaderTerm(cc_ng_id_);
    if (std::max(cc_ng_candid_term, cc_ng_term) != cc_ng_term_)
    {
        SetError(CcErrorCode::NG_TERM_CHANGED);
        return true;
    }

    CcMap *ccm = ccs.GetCcm(*table_name_, cc_ng_id_);

    if (ccm == nullptr)
    {
        InitCcmResult init_res =
            ccs.InitCcm(*table_name_,
                        cc_ng_id_,
                        std::max(cc_ng_term, cc_ng_candid_term),
                        this);

        if (!init_res.success)
        {
            assert(init_res.error == CcErrorCode::NO_ERROR);
            // The table's schema is not available yet. Cannot initialize the cc
            // map. The request will be re-executed after the schema is fetched
            // from the data store.
            return false;
        }
        // Successfully load table catalog from data store.
        assert(init_res.schema != nullptr);
        assert(init_res.schema->Version() > 0);
        // For a filling range slice request, there must be a prior
        // request reading and locking the table's schema, to prevent
        // others from dropping the table. Hence, the table's schema
        // must be avaliable.
        ccm = ccs.GetCcm(*table_name_, cc_ng_id_);
        assert(ccm != nullptr);
    }

    return ccm->Execute(*this);
}

void FillStoreSliceCc::AddDataItem(
    TxKey key,
    std::unique_ptr<txservice::TxRecord> &&record,
    uint64_t version_ts,
    bool is_deleted)
{
    slice_size_ += key.Size();
    slice_size_ += record->Size();

    if (!is_deleted)
    {
        rec_cnt_++;
    }

    slice_data_.emplace_back(
        std::move(key), std::move(record), version_ts, is_deleted);
}

void FillStoreSliceCc::SetFinish(CcShard *cc_shard)
{
    if (err_code_ == CcErrorCode::NO_ERROR)
    {
        bool init_key_cache =
            txservice_enable_key_cache && table_name_->IsBase();
        // Cache  the pointer since FillStoreSliceCc will be freed after
        // CommitLoading.

        const TableName *tbl_name = table_name_;
        auto cc_ng_id = cc_ng_id_;
        auto cc_ng_term = cc_ng_term_;
        if (init_key_cache && rec_cnt_ > 0)
        {
            LocalCcShards *shards = Sharder::Instance().GetLocalCcShards();
            size_t estimate_rec_size = UINT64_MAX;

            // Get estiamte record size for key cache
            auto schema = shards->GetSharedTableSchema(
                TableName(table_name_->GetBaseTableNameSV(),
                          TableType::Primary,
                          table_name_->Engine()),
                cc_ng_id_);
            auto stats = schema->StatisticsObject();
            assert(slice_size_ > 0);
            estimate_rec_size = slice_size_ / rec_cnt_;
            if (stats)
            {
                // Update estimate size in table stats with the loaded
                // slice.
                stats->SetEstimateRecordSize(estimate_rec_size);
            }
        }
        range_slice_->CommitLoading(*range_, slice_size_);
        if (init_key_cache)
        {
            range_slice_->InitKeyCache(
                cc_shard, range_, tbl_name, cc_ng_id, cc_ng_term);
        }
    }
    else
    {
        range_slice_->SetLoadingError(*range_, err_code_);
    }

    next_idx_ = 0;
    slice_data_.clear();
}

void FillStoreSliceCc::SetError(CcErrorCode err_code)
{
    err_code_ = err_code;
    range_slice_->SetLoadingError(*range_, err_code_);
    next_idx_ = 0;
    slice_data_.clear();
}

void FillStoreSliceCc::StartFilling()
{
    range_slice_->StartLoading(this, *Sharder::Instance().GetLocalCcShards());
}

void FillStoreSliceCc::TerminateFilling()
{
    // The method is called when there is an error of reading the data store.
    // The slice has not been filled into memory. So, the out-of-memory flag is
    // false.
    range_slice_->SetLoadingError(*range_, CcErrorCode::DATA_STORE_ERR);
    next_idx_ = 0;
    slice_data_.clear();
}

int32_t FillStoreSliceCc::PartitionId() const
{
    assert(range_ != nullptr);
    return range_->PartitionId();
}

FetchRecordCc::FetchRecordCc(const TableName *tbl_name,
                             const TableSchema *tbl_schema,
                             TxKey tx_key,
                             LruEntry *cce,
                             CcShard &ccs,
                             NodeGroupId cc_ng_id,
                             int64_t cc_ng_term,
                             int32_t partition_id,
                             bool fetch_from_primary,
                             uint64_t snapshot_read_ts,
                             bool only_fetch_archives,
                             bool reopen)
    : FetchCc(ccs, cc_ng_id, cc_ng_term),
      table_name_(tbl_name->StringView(), tbl_name->Type(), tbl_name->Engine()),
      table_schema_(tbl_schema),
      kv_table_name_(
          table_schema_->GetKVCatalogInfo()->GetKvTableName(table_name_)),
      tx_key_(std::move(tx_key)),
      cce_(cce),
      lock_(cce->GetKeyGapLockAndExtraData()),
      snapshot_read_ts_(snapshot_read_ts),
      partition_id_(partition_id),
      fetch_from_primary_(fetch_from_primary),
      only_fetch_archives_(only_fetch_archives),
      reopen_(reopen)
{
}

void FetchRecordCc::Deleter::operator()(FetchRecordCc *request) const
{
    if (pooled_)
    {
        request->Free();
    }
    else
    {
        delete request;
    }
}

void FetchRecordCc::Free()
{
    // BackFill and all retry/reopen paths must be finished before the owner
    // releases this request. clear() alone keeps large strings allocated in
    // idle pool slots, including after a later missing-key or tiny-value read.
    std::string().swap(rec_str_);
    archive_records_.reset();
    tx_key_ = TxKey();
    std::string().swap(kv_session_id_);
    std::string().swap(kv_start_key_);
    std::string().swap(kv_end_key_);
    std::vector<CcRequestBase *>().swap(requesters_);
    cce_ = nullptr;
    lock_ = nullptr;
    table_schema_ = nullptr;
    CcRequestBase::Free();
}

void FetchRecordCc::Reset(const TableName *tbl_name,
                          const TableSchema *tbl_schema,
                          TxKey tx_key,
                          LruEntry *cce,
                          CcShard &ccs,
                          NodeGroupId cc_ng_id,
                          int64_t cc_ng_term,
                          int32_t partition_id,
                          bool fetch_from_primary,
                          uint64_t snapshot_read_ts,
                          bool only_fetch_archives,
                          bool reopen)
{
    // A request never migrates between shards: its pool and active-fetch map
    // are both owned by the shard captured on first use.
    assert(ccs_ == nullptr || ccs_ == &ccs);
    ccs_ = &ccs;
    cc_ng_id_ = cc_ng_id;
    cc_ng_term_ = cc_ng_term;
    requesters_.clear();
    start_ = metrics::TimePoint{};

    table_name_ =
        TableName(tbl_name->StringView(), tbl_name->Type(), tbl_name->Engine());
    table_schema_ = tbl_schema;
    kv_table_name_ =
        table_schema_->GetKVCatalogInfo()->GetKvTableName(table_name_);
    tx_key_ = std::move(tx_key);
    cce_ = cce;
    lock_ = cce->GetKeyGapLockAndExtraData();
    rec_ts_ = 0;
    snapshot_read_ts_ = snapshot_read_ts;
    archive_records_.reset();
    rec_str_.clear();
    kv_session_id_.clear();
    kv_start_key_.clear();
    kv_end_key_.clear();
    error_code_ = 0;
    partition_id_ = partition_id;
    rec_status_ = RecordStatus::Unknown;
    fetch_from_primary_ = fetch_from_primary;
    only_fetch_archives_ = only_fetch_archives;
    reopen_ = reopen;
}

bool FetchRecordCc::ValidTermCheck()
{
    if (fetch_from_primary_)
    {
        if (Sharder::Instance().StandbyNodeTerm() != cc_ng_term_ &&
            Sharder::Instance().CandidateStandbyNodeTerm() != cc_ng_term_)
        {
            return false;
        }
    }
    else
    {
        int64_t cc_ng_candid_term =
            Sharder::Instance().CandidateLeaderTerm(cc_ng_id_);
        int64_t cc_ng_term = Sharder::Instance().LeaderTerm(cc_ng_id_);
        int64_t standby_node_term = Sharder::Instance().StandbyNodeTerm();

        if (std::max({cc_ng_candid_term, cc_ng_term, standby_node_term}) !=
            cc_ng_term_)
        {
            return false;
        }
    }

    return true;
}

bool FetchRecordCc::Execute(CcShard &ccs)
{
    if (!ValidTermCheck() || !ccs.IsRecordLoadActive(this))
    {
        EndAfterTermChange(ccs);
        return false;
    }

#ifdef DATA_STORE_TYPE_ELOQDSS_ELOQSTORE
    bool should_reopen = false;
#endif
    bool resume_requesters_inline = false;

    if (lock_->GetCcEntry() != nullptr)
    {
        assert(lock_->GetCcMap() != nullptr);
        assert(lock_->GetCcEntry() == cce_);
        // if the referenced cce is already invalid, we do not need to care
        // about the fetch result and pending reqs since they are all
        // invalid.

        // The store has answered and nothing is installed yet. On a full
        // heap the fetch parks here; the shard cleaner re-enqueues it once
        // there is room, or rejects the requests waiting on it
        // (AbortCcRequest()).
        if (MustWaitForMemory(ccs))
        {
            ccs.EnqueueWaitListIfMemoryFull(this);
            return false;
        }

        bool succ;
        if (only_fetch_archives_)
        {
            succ = lock_->GetCcMap()->BackFillArchives(
                cce_, *archive_records_, true);
        }
        else
        {
            if (snapshot_read_ts_ > 0 && archive_records_ != nullptr &&
                archive_records_->size() > 0)
            {
                succ = lock_->GetCcMap()->BackFillArchives(
                    cce_, *archive_records_, false);
            }

            succ = lock_->GetCcMap()->BackFill(
                cce_, rec_ts_, rec_status_, rec_str_);
        }

        if (!succ)
        {
            // Retry if backfill failed.
            ccs.Enqueue(ccs.core_id_, this);
            return false;
        }
        if (error_code_ == 0)
        {
            resume_requesters_inline = true;
        }
        else
        {
            // TODO(liunyl): key object forward req can only be aborted if
            // term changes. retry if data store op failed.
            AbortRequesters(ccs, CcErrorCode::DATA_STORE_ERR);
        }

#ifdef DATA_STORE_TYPE_ELOQDSS_ELOQSTORE
        // A standby whose buffered commands need a newer version than the
        // store returned waits for the primary's next checkpoint. A recovering
        // leader gets the missing commands from the log instead.
        // An archives-only fetch goes through BackFillArchives instead of
        // BackFill, so its buffered commands are untouched and their presence
        // proves nothing.
        should_reopen =
            error_code_ == 0 && !only_fetch_archives_ &&
            cce_->HasBufferedCommandList() &&
            Sharder::Instance().LeaderOrCandidateTerm(cc_ng_id_) < 0;
#endif
    }

#ifdef DATA_STORE_TYPE_ELOQDSS_ELOQSTORE
    if (should_reopen)
    {
        // This fetch remains the active single-flight request while it is
        // re-armed below. Keep a queue boundary so resumed requesters cannot
        // coalesce a nested fetch into this request before the new operation
        // has been installed.
        for (CcRequestBase *req : requesters_)
        {
            if (req != nullptr)
            {
                ccs.Enqueue(ccs.core_id_, req);
            }
        }

        // Re-arm this request in place rather than erasing it and issuing a
        // new one: FetchRecord coalesces by cce, so a fresh call would be
        // merged into this still-registered request and never dispatched,
        // while erasing first would destroy *this along with the key and
        // table name the reopen needs.
        //
        // The requesters were woken above. Keep a null placeholder so
        // RequesterCount() stays non-zero while the reopen is in flight,
        // otherwise a request that coalesces onto this one would see a count
        // of 1 and submit it to the data store a second time.
        requesters_.clear();
        requesters_.emplace_back(nullptr);

        // Re-derive the key from the entry. It points into the entry's page,
        // which outlives the fetch because the entry stays pinned.
        tx_key_ = cce_->GetCcMap()->KeyOfEntry(cce_);

        rec_str_.clear();
        rec_status_ = RecordStatus::Unknown;
        rec_ts_ = 0;
        error_code_ = 0;
        fetch_from_primary_ = false;
        snapshot_read_ts_ = 0;
        only_fetch_archives_ = false;
        archive_records_ = nullptr;
        reopen_ = true;
        assert(cce_->GetKeyGapLockAndExtraData() != nullptr);

        // BackFill released the pin taken for the original fetch.
        cce_->GetKeyGapLockAndExtraData()->AddPin();

        auto res = ccs.local_shards_.store_hd_->FetchRecord(this);
        if (res == store::DataStoreHandler::DataStoreOpStatus::Retry)
        {
            // Gives up on the reopen, as the previous shape did when its
            // FetchRecord returned Retry.
            cce_->GetKeyGapLockAndExtraData()->ReleasePin();
            cce_->RecycleKeyLock(ccs);
            // Removing the active owner can destroy a temporary request.
            ccs.RemoveFetchRecordRequest(this);
        }
        return false;
    }
#endif

    std::vector<CcRequestBase *> ready_requesters;
    if (resume_requesters_inline)
    {
        // Detach the list before making the key available for another fetch.
        // A resumed snapshot reader may request another version of this same
        // key, which must register a new FetchRecordCc rather than mutate the
        // list being iterated here.
        ready_requesters.swap(requesters_);
    }

    // Remove the completed single-flight operation before resuming waiters,
    // but retain ownership until they finish. A nested fetch must neither
    // coalesce into this request nor recycle its pooled shell. The owner also
    // keeps temporary overflow requests alive throughout inline completion.
    auto finishing_fetch = ccs.RemoveFetchRecordRequest(this);
    for (CcRequestBase *req : ready_requesters)
    {
        if (req != nullptr && req->Execute(ccs))
        {
            req->Free();
        }
    }
    // finishing_fetch releases this request; the dispatcher must not touch it.
    return false;
}

void FetchRecordCc::SetFinish(int err)
{
    error_code_ = err;
    ccs_->Enqueue(this);
}

MemoryWait FetchRecordCc::MemoryWaitPolicy() const
{
    // The fetch waits no longer than its least patient waiting request.
    // MemoryWait::kUnbounded is left only when no request that can be
    // rejected waits.
    MemoryWait policy = MemoryWait::kUnbounded;
    for (const CcRequestBase *req : requesters_)
    {
        if (req == nullptr)
        {
            // Issued with no waiting request: nobody waits here.
            continue;
        }
        const MemoryWait req_policy = req->MemoryWaitPolicy();
        if (req_policy == MemoryWait::kFailFast)
        {
            return MemoryWait::kFailFast;
        }
        if (req_policy == MemoryWait::kBounded)
        {
            policy = MemoryWait::kBounded;
        }
    }
    return policy;
}

bool FetchRecordCc::InstallsPayload() const
{
    if (!only_fetch_archives_ && rec_status_ == RecordStatus::Normal)
    {
        return true;
    }
    if (archive_records_ != nullptr)
    {
        for (const auto &archive_record : *archive_records_)
        {
            if (std::get<1>(archive_record) == RecordStatus::Normal)
            {
                return true;
            }
        }
    }
    return false;
}

bool FetchRecordCc::MustWaitForMemory(CcShard &ccs) const
{
    CcShardHeap *heap = ccs.GetShardHeap();
    if (heap == nullptr || error_code_ != 0 || !InstallsPayload())
    {
        return false;
    }

    int64_t allocated = 0, committed = 0;
    const bool full = heap->Full(&allocated, &committed);
    heap->StartDefragmentIfNeeded(allocated, committed);

    return full && MemoryWaitPolicy() != MemoryWait::kUnbounded &&
           !table_name_.IsMeta() && table_name_ != sequence_table_name;
}

void FetchRecordCc::AbortRequesters(CcShard &ccs, CcErrorCode err_code)
{
    for (CcRequestBase *req : requesters_)
    {
        if (req)
        {
            // Release the pin added by the ccrequest.
            cce_->GetKeyGapLockAndExtraData()->ReleasePin();
            req->AbortCcRequest(err_code);
        }
    }
    cce_->RecycleKeyLock(ccs);
}

void FetchRecordCc::ReleaseEntry(CcShard &ccs)
{
    if (lock_->GetCcEntry() == cce_)
    {
        cce_->GetKeyGapLockAndExtraData()->ReleasePin();
        AbortRequesters(ccs, CcErrorCode::NG_TERM_CHANGED);
    }
    else
    {
        // The entry was dropped, with its lock and pins.
        for (CcRequestBase *req : requesters_)
        {
            if (req != nullptr)
            {
                req->AbortCcRequest(CcErrorCode::NG_TERM_CHANGED);
            }
        }
    }
    requesters_.clear();
}

void FetchRecordCc::EndAfterTermChange(CcShard &ccs)
{
    if (ccs.IsRecordLoadActive(this))
    {
        // Clearing the entries, or keeping them for the next term, gives the
        // load up first (CcShard::GiveUpRecordLoads()): neither has happened
        // yet.
        ReleaseEntry(ccs);
    }
    else
    {
        // The entry must not be accessed.
        for (CcRequestBase *req : requesters_)
        {
            if (req != nullptr)
            {
                req->AbortCcRequest(CcErrorCode::NG_TERM_CHANGED);
            }
        }
    }
    // Returns this request to its pool or destroys it.
    ccs.RemoveFetchRecordRequest(this);
}

void FetchRecordCc::AbortCcRequest(CcErrorCode err_code)
{
    assert(err_code != CcErrorCode::NO_ERROR);
    CcShard &ccs = *ccs_;

    if (!ValidTermCheck() || !ccs.IsRecordLoadActive(this))
    {
        EndAfterTermChange(ccs);
        return;
    }
    if (lock_->GetCcEntry() != nullptr)
    {
        assert(lock_->GetCcMap() != nullptr);
        assert(lock_->GetCcEntry() == cce_);

        // A rejection for memory applies to each waiting request by its own
        // policy, not to the fetch as a whole: a fail-fast request is
        // rejected, a bounded one only once the fetch has waited out the
        // checkpoint-cycle bound, and an issuer that waits on nothing (log
        // replay and the like) or a request that may wait without bound is
        // never rejected. Any other error rejects every waiting request.
        //
        // The loop below only sorts the waiting requests into the two lists;
        // it rejects nobody.
        const bool for_memory = err_code == CcErrorCode::OUT_OF_MEMORY;
        const bool waited_out =
            ccs.MemoryWaitCyclesExhausted(MemoryParkStamp());
        std::vector<CcRequestBase *> rejected;
        std::vector<CcRequestBase *> kept;
        for (CcRequestBase *req : requesters_)
        {
            const MemoryWait policy = req == nullptr ? MemoryWait::kUnbounded
                                                     : req->MemoryWaitPolicy();
            const bool reject = !for_memory ||
                                policy == MemoryWait::kFailFast ||
                                (policy == MemoryWait::kBounded && waited_out);
            // A null entry is never rejected for memory and has nothing to
            // reject otherwise.
            if (reject && req != nullptr)
            {
                rejected.push_back(req);
            }
            else
            {
                kept.push_back(req);
            }
        }

        if (for_memory && !kept.empty())
        {
            // The fetch lives on for the requests it keeps, with the record
            // it fetched, so the store is not read again. Only the requests
            // sorted into `rejected` are rejected, here. The list is replaced
            // before any abort hook runs.
            requesters_.swap(kept);
            for (CcRequestBase *req : rejected)
            {
                // Release the pin added by the ccrequest.
                cce_->GetKeyGapLockAndExtraData()->ReleasePin();
                req->AbortCcRequest(err_code);
            }

            if (MemoryWaitPolicy() == MemoryWait::kUnbounded)
            {
                // Nobody left can be rejected, so the fetch no longer waits:
                // its next execution installs the record.
                ccs.Enqueue(ccs.core_id_, this);
            }
            else
            {
                // Bounded requests still wait. Back on the wait list, not the
                // shard queue: the park stamp is kept, so the wait is still
                // measured from the first park, and the cleaner that is
                // rejecting requests now finds the list occupied and defers
                // instead of starting a new pass for a re-executed fetch.
                ccs.EnqueueWaitListIfMemoryFull(this);
            }
            return;
        }

        // The fetch ends: there is no requester to be kept and all requesters
        // are to be rejected. Drop the fetched record as a failed store read
        // does: back-filling an unknown status installs nothing and releases
        // the pin the fetch holds on the entry. AbortRequesters() then rejects
        // every waiting request still in requesters_, releasing the pin each
        // holds, and recycles the entry's key lock.
        lock_->GetCcMap()->BackFill(
            cce_, 0, RecordStatus::Unknown, std::string());
        AbortRequesters(ccs, err_code);
    }

    // Removing the active owner returns this request to its pool or destroys
    // it; nothing may touch it afterwards.
    ccs.RemoveFetchRecordRequest(this);
}

bool RecoverDeadTxCc::Execute(CcShard &ccs)
{
    if (phase_ == Phase::Probe)
    {
        // Running on the tx's owner shard: read liveness inline. Dead when
        // the TEntry slot has been reused (LocateTx misses) or still holds
        // the ident with Aborted/Finished status — post-processing is
        // provably done or never coming, so the tx will never release its
        // locks itself. A resident Committed status gets its own verdict:
        // the commit is decided but post-processing may still be in flight,
        // which permits releasing read locks (the owner's release is an
        // idempotent no-op) but forbids abort-clearing write locks — the
        // pending value may not be installed yet.
        TEntry *te = ccs.LocateTx(tx_number_);
        if (te == nullptr || te->status_ == TxnStatus::Aborted ||
            te->status_ == TxnStatus::Finished)
        {
            verdict_ = Verdict::Dead;
        }
        else if (te->status_ == TxnStatus::Committed)
        {
            verdict_ = Verdict::Committed;
        }
        else
        {
            verdict_ = Verdict::Alive;
        }

        phase_ = Phase::Resolve;
        // Hop back to the shard holding the locks.
        ccs.Enqueue(ccs.core_id_, origin_core_, this);
        return false;
    }

    // Resolve phase, on the shard holding the locks. Stale registry
    // references were already repaired in place by CheckRecoverTx when the
    // probe was launched; only real locks remain to recover.
    if (verdict_ != Verdict::Alive)
    {
        ccs.RecoverDeadTxLocks(tx_number_,
                               cc_ng_id_,
                               cc_ng_term_,
                               tx_coord_term_,
                               wlock_ts_,
                               verdict_);
    }

    // Returning true lets the tx processor call Free(), recycling this
    // request to its shard's pool.
    return true;
}

void FetchBucketDataCc::Reset(
    const TableName *table_name,
    const TableSchema *table_schema,
    NodeGroupId node_group_id,
    int64_t node_group_term,
    CcShard *ccs,
    bool is_local,
    uint16_t bucket_id,
    const std::vector<DataStoreSearchCond> *pushdown_cond,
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
    table_name_ = TableName(
        table_name->StringView(), table_name->Type(), table_name->Engine());
    kv_table_name_ =
        table_schema->GetKVCatalogInfo()->GetKvTableName(table_name_);
    node_group_id_ = node_group_id;
    node_group_term_ = node_group_term;
    ccs_ = ccs;
    is_local_ = is_local;
    bucket_id_ = bucket_id;
    pushdown_cond_ = pushdown_cond;
    start_key_ = start_key;
    start_key_type_ = start_key_type;
    start_key_inclusive_ = start_key_inclusive;
    end_key_ = end_key;
    end_key_type_ = end_key_type;
    end_key_inclusive_ = end_key_inclusive;
    assert(std::holds_alternative<std::string_view>(start_key_));
    assert(std::holds_alternative<std::string_view>(end_key_));

    batch_size_ = batch_size;
    requester_ = requester;
    err_code_ = 0;

    bucket_data_items_.clear();
    is_drained_ = false;
    backfill_func_ = backfill_func;

    kv_start_key_.clear();
    kv_end_key_.clear();
}

bool FetchBucketDataCc::ValidTermCheck()
{
    int64_t ng_leader_term = Sharder::Instance().LeaderTerm(node_group_id_);
    int64_t standby_node_term = Sharder::Instance().StandbyNodeTerm();

    if (std::max(ng_leader_term, standby_node_term) != node_group_term_)
    {
        return false;
    }

    return true;
}

void FetchBucketDataCc::AddDataItem(std::string &&key_str,
                                    std::string &&rec_str,
                                    uint64_t version,
                                    bool is_deleted)
{
    bucket_data_items_.emplace_back(
        std::move(key_str), std::move(rec_str), version, is_deleted);
}

bool FetchBucketDataCc::Execute(CcShard &ccs)
{
    if (!ValidTermCheck())
    {
        err_code_ = static_cast<int32_t>(CcErrorCode::NG_TERM_CHANGED);
    }

    if (err_code_ != 0)
    {
        if (is_local_)
        {
            ScanNextBatchCc *req = static_cast<ScanNextBatchCc *>(requester_);
            req->DecreaseWaitForFetchBucketCnt(ccs.core_id_);
            req->SetErrorCode(static_cast<CcErrorCode>(err_code_));
            if (req->IsWaitForFetchBucket(ccs.core_id_) &&
                req->WaitForFetchBucketCnt(ccs.core_id_) == 0)
            {
                ccs_->Enqueue(requester_);
            }
        }
        else
        {
            remote::RemoteScanNextBatch *req =
                static_cast<remote::RemoteScanNextBatch *>(requester_);
            req->DecreaseWaitForFetchBucketCnt(ccs.core_id_);
            req->SetErrorCode(static_cast<CcErrorCode>(err_code_));
            if (req->IsWaitForFetchBucket(ccs.core_id_) &&
                req->WaitForFetchBucketCnt(ccs.core_id_) == 0)
            {
                ccs_->Enqueue(requester_);
            }
        }
    }
    else
    {
        (*backfill_func_)(this, requester_);
    }

    return true;
}

void FetchBucketDataCc::SetFinish(int32_t err)
{
    err_code_ = err;
    ccs_->Enqueue(this);
}

void FetchSnapshotCc::Reset(const TableName *tbl_name,
                            const TableSchema *tbl_schema,
                            TxKey tx_key,
                            CcShard &ccs,
                            NodeGroupId cc_ng_id,
                            int64_t cc_ng_term,
                            uint64_t snapshot_read_ts,
                            bool only_fetch_archive,
                            CcRequestBase *requester,
                            size_t tuple_idx,
                            OnFetchedSnapshot backfill_func,
                            int32_t partition_id)

{
    ccs_ = &ccs;
    cc_ng_id_ = cc_ng_id;
    cc_ng_term_ = cc_ng_term;
    table_name_ =
        TableName(tbl_name->StringView(), tbl_name->Type(), tbl_name->Engine());
    table_schema_ = tbl_schema;
    kv_table_name_ =
        table_schema_->GetKVCatalogInfo()->GetKvTableName(table_name_);
    tx_key_ = std::move(tx_key);
    partition_id_ = partition_id;
    snapshot_read_ts_ = snapshot_read_ts;
    only_fetch_archives_ = only_fetch_archive;
    requester_ = requester;
    tuple_idx_ = tuple_idx;
    backfill_func_ = backfill_func;
    rec_str_.clear();
}

bool FetchSnapshotCc::ValidTermCheck()
{
    int64_t cc_ng_term = Sharder::Instance().LeaderTerm(cc_ng_id_);

    if (cc_ng_term != cc_ng_term_)
    {
        return false;
    }

    return true;
}

bool FetchSnapshotCc::Execute(CcShard &ccs)
{
    if (!ValidTermCheck())
    {
        // term has changed and the ccm has been erased already. It is no
        // longer safe to access cce. Just abort all the reqs.
        requester_->AbortCcRequest(CcErrorCode::NG_TERM_CHANGED);
        error_code_ = static_cast<int>(CcErrorCode::NG_TERM_CHANGED);
    }
    else if (error_code_ != 0)
    {
        requester_->AbortCcRequest(CcErrorCode::DATA_STORE_ERR);
    }
    else
    {
        assert(backfill_func_ != nullptr && requester_ != nullptr);
        (*backfill_func_)(this, requester_);
    }

    return true;
}

void FetchSnapshotCc::SetFinish(int err)
{
    error_code_ = err;
    ccs_->Enqueue(this);
}

bool RunOnTxProcessorCc::Execute(CcShard &ccs)
{
    if (task_)
    {
        bool done = task_(ccs);
        if (!done)
        {
            ccs.Enqueue(this);
            return false;
        }
    }
    return true;
}

void WaitableCc::Wait()
{
    uint64_t interval_us = 100;
    constexpr uint64_t max_interval = 100000;
    while (!IsFinished())
    {
        bthread_usleep(interval_us);
        interval_us <<= 1;
        if (interval_us > max_interval)
            interval_us = max_interval;
    }
}

bool UpdateCceCkptTsCc::Execute(CcShard &ccs)
{
    assert(indices_.count(ccs.core_id_) > 0);

    auto &index = indices_[ccs.core_id_];
    auto &records = cce_entries_[ccs.core_id_];
    assert(index < records.size());

    if (index >= records.size())
    {
        // Set finished. We don't care error code.
        SetFinished();
        return false;
    }

    int64_t ng_leader_term =
        Sharder::Instance().LeaderOrCandidateTerm(node_group_id_);
    int64_t standby_node_term = Sharder::Instance().StandbyNodeTerm();
    int64_t current_term = std::max(ng_leader_term, standby_node_term);

    const bool term_changed = current_term < 0 || current_term != term_;
    const bool free_records = records[index].record_ != nullptr;
    if (term_changed && !free_records)
    {
        SetFinished();
        return false;
    }

    const size_t last_index =
        std::min(index + (free_records ? FREE_BATCH_SIZE : SCAN_BATCH_SIZE),
                 records.size());

    CcMap *ccm =
        term_changed ? nullptr : ccs.GetCcm(table_name_, node_group_id_);
    assert(term_changed || ccm != nullptr);

    bool range_partitioned = !table_name_.IsHashPartitioned();
    bool versioned_payload = table_name_.Engine() != TableEngine::EloqKv;

    for (; index < last_index; ++index)
    {
        const CkptTsEntry &ref = records[index];
        if (ref.record_ != nullptr)
        {
            ref.record_->ReleaseMemory();
        }
        if (term_changed)
        {
            // The entry may be gone.
            continue;
        }
        if (range_partitioned)
        {
            if (versioned_payload)
            {
                VersionedLruEntry<true, true> *v_entry =
                    static_cast<VersionedLruEntry<true, true> *>(ref.cce_);

                assert(v_entry->CommitTs() > 1);
                bool was_dirty = v_entry->IsDirty();
                v_entry->entry_info_.SetDataStoreSize(ref.post_flush_size_);

                v_entry->SetCkptTs(ref.commit_ts_);
                v_entry->ClearBeingCkpt();
                ccm->OnEntryFlushed(was_dirty, v_entry->IsPersistent());
            }
            else
            {
                VersionedLruEntry<false, true> *v_entry =
                    static_cast<VersionedLruEntry<false, true> *>(ref.cce_);
                assert(v_entry->CommitTs() > 1);
                bool was_dirty = v_entry->IsDirty();
                v_entry->entry_info_.SetDataStoreSize(ref.post_flush_size_);

                v_entry->SetCkptTs(ref.commit_ts_);
                v_entry->ClearBeingCkpt();
                ccm->OnEntryFlushed(was_dirty, v_entry->IsPersistent());
            }
        }
        else
        {
            if (versioned_payload)
            {
                VersionedLruEntry<true, false> *v_entry =
                    static_cast<VersionedLruEntry<true, false> *>(ref.cce_);

                assert(v_entry->CommitTs() > 1);
                bool was_dirty = v_entry->IsDirty();
                v_entry->SetCkptTs(ref.commit_ts_);
                v_entry->ClearBeingCkpt();
                ccm->OnEntryFlushed(was_dirty, v_entry->IsPersistent());
            }
            else
            {
                VersionedLruEntry<false, false> *v_entry =
                    static_cast<VersionedLruEntry<false, false> *>(ref.cce_);

                assert(v_entry->CommitTs() > 1);
                bool was_dirty = v_entry->IsDirty();
                v_entry->SetCkptTs(ref.commit_ts_);
                v_entry->ClearBeingCkpt();
                ccm->OnEntryFlushed(was_dirty, v_entry->IsPersistent());
            }
        }
    }

    if (index == records.size())
    {
        // The entries this request covers on this shard are now flushed, so
        // the cleaner may evict the ones it skipped as dirty.
        // CcShard::OnDirtyDataFlushed() starts a deferred cleaner pass at
        // once, or marks a pass still running to sweep once more from the LRU
        // head. Calling it here, on the shard just updated, keeps the
        // notification in step with the flush instead of waiting for the
        // whole flush task to end.
        if (!term_changed)
        {
            ccs.OnDirtyDataFlushed();
        }
        SetFinished();
    }
    else
    {
        ccs.Enqueue(ccs.core_id_, this);
    }
    return false;
}

bool WaitNoNakedBucketRefCc::Execute(CcShard &ccs)
{
    std::unique_lock<bthread::Mutex> lk(mutex_);

    if (ccs.NakedBucketsRefCnt() != 0)
    {
        // re-enqueue until NakedBucketsRefCnt() is zero.
        ccs.Enqueue(this);
        return false;
    }

    if (ccs.core_id_ < ccs.core_cnt_ - 1)
    {
        // move to next core.
        ccs.local_shards_.EnqueueCcRequest(
            ccs.core_id_, ccs.core_id_ + 1, this);
        return false;
    }

    // at last core, set finish.
    finish_ = true;
    cv_.notify_one();

    return false;
}

RestoreCcMapCc::RestoreCcMapCc()
    : table_name_(nullptr),
      cc_ng_id_(0),
      cc_ng_term_(0),
      core_cnt_(0),
      finished_cnt_(0),
      slice_data_(),
      decoded_slice_data_(),
      next_idxs_(),
      cancel_data_loading_on_error_(nullptr),
      data_item_decoded_(),
      error_code_(CcErrorCode::NO_ERROR),
      total_cnt_(0)
{
}

void RestoreCcMapCc::Reset(
    const TableName *table_name,
    uint32_t cc_group_id,
    int64_t cc_group_term,
    const uint16_t core_cnt,
    std::atomic<CcErrorCode> *cancel_data_loading_on_error)
{
    table_name_ = table_name;
    cc_ng_id_ = cc_group_id;
    cc_ng_term_ = cc_group_term;
    core_cnt_ = core_cnt;
    cancel_data_loading_on_error_ = cancel_data_loading_on_error;
    error_code_ = CcErrorCode::NO_ERROR;
    finished_cnt_ = 0;
    slice_data_.clear();
    slice_data_.resize(core_cnt_);
    decoded_slice_data_.clear();
    decoded_slice_data_.resize(core_cnt_);
    next_idxs_.clear();
    next_idxs_.resize(core_cnt_);
    data_item_decoded_.clear();
    data_item_decoded_.resize(core_cnt_);
    std::fill(data_item_decoded_.begin(), data_item_decoded_.end(), 0);
    next_idxs_.clear();
    next_idxs_.resize(core_cnt_);
    std::fill(next_idxs_.begin(), next_idxs_.end(), 0);
    total_cnt_ = 0;
}

bool RestoreCcMapCc::Execute(CcShard &ccs)
{
    int64_t cc_ng_candid_term =
        Sharder::Instance().CandidateLeaderTerm(cc_ng_id_);
    int64_t cc_ng_term = Sharder::Instance().LeaderTerm(cc_ng_id_);
    int64_t standby_candid_term =
        Sharder::Instance().CandidateStandbyNodeTerm();
    int64_t standby_term = Sharder::Instance().StandbyNodeTerm();

    // what ever this is a primary or standby node, either term matched is ok
    if (std::max(cc_ng_candid_term, cc_ng_term) != cc_ng_term_ &&
        std::max(standby_candid_term, standby_term) != cc_ng_term_)
    {
        cancel_data_loading_on_error_->store(CcErrorCode::NG_TERM_CHANGED,
                                             std::memory_order_release);
        SetFinished(CcErrorCode::NG_TERM_CHANGED);
        return false;
    }

    if (cancel_data_loading_on_error_->load(std::memory_order_acquire) !=
        CcErrorCode::NO_ERROR)
    {
        SetFinished(CcErrorCode::FORCE_FAIL);
        return false;
    }

    CcMap *ccm = ccs.GetCcm(*table_name_, cc_ng_id_);

    if (ccm == nullptr)
    {
        InitCcmResult init_res =
            ccs.InitCcm(*table_name_,
                        cc_ng_id_,
                        std::max(cc_ng_term, cc_ng_candid_term),
                        this);

        if (!init_res.success)
        {
            assert(init_res.error == CcErrorCode::NO_ERROR);
            // The table's schema is not available yet. Cannot initialize the cc
            // map. The request will be re-executed after the schema is fetched
            // from the data store.
            return false;
        }
        // Successfully load table catalog from data store.
        assert(init_res.schema != nullptr);
        assert(init_res.schema->Version() > 0);
        // For a filling range slice request, there must be a prior
        // request reading and locking the table's schema, to prevent
        // others from dropping the table. Hence, the table's schema
        // must be avaliable.
        ccm = ccs.GetCcm(*table_name_, cc_ng_id_);
        assert(ccm != nullptr);
    }

    ccm->Execute(*this);

    return false;
}

void RestoreCcMapCc::SetFinished(CcErrorCode error_code)
{
    std::unique_lock<bthread::Mutex> lk(req_mux_);

    if (error_code != CcErrorCode::NO_ERROR &&
        error_code_ == CcErrorCode::NO_ERROR)
    {
        error_code_ = error_code;

        if (cancel_data_loading_on_error_->load(std::memory_order_acquire) ==
            CcErrorCode::NO_ERROR)
        {
            CcErrorCode expected = CcErrorCode::NO_ERROR;
            cancel_data_loading_on_error_->compare_exchange_strong(expected,
                                                                   error_code_);
        }
        DLOG(INFO) << "RestoreCcMapCc " << this
                   << " error: " << static_cast<int>(error_code_);
    }

    if (++finished_cnt_ == core_cnt_)
    {
        Free();
    }
}

std::deque<SliceDataItem> &RestoreCcMapCc::DecodedSliceData(uint16_t core_id)
{
    assert(core_id < decoded_slice_data_.size());
    return decoded_slice_data_[core_id];
}

std::deque<RawSliceDataItem> &RestoreCcMapCc::SliceData(uint16_t core_id)
{
    assert(core_id < slice_data_.size());
    return slice_data_[core_id];
}

void RestoreCcMapCc::AddDataItem(uint16_t core_id,
                                 std::string &&key_str,
                                 std::string &&rec_str,
                                 uint64_t version_ts,
                                 bool is_deleted)
{
    assert(core_id < slice_data_.size());
    slice_data_[core_id].emplace_back(
        std::move(key_str), std::move(rec_str), version_ts, is_deleted);
}

void RestoreCcMapCc::DecodedDataItem(
    uint16_t core_id,
    TxKey &&key,
    std::unique_ptr<txservice::TxRecord> &&record,
    uint64_t version_ts,
    bool is_deleted)
{
    assert(core_id < decoded_slice_data_.size());
    decoded_slice_data_[core_id].emplace_back(
        std::move(key), std::move(record), version_ts, is_deleted);
}

/**
 * @brief Advances the shard cleaner's pass by one execution.
 *
 * Terms:
 *   hard limit  CcShardHeap::Full(): allocated plus reserved at the limit
 *               (or, with defragmentation, committed over it). Reserved
 *               bytes are payloads promised to writers that have not
 *               installed yet; every figure below except the reclaimed
 *               amount counts them as used.
 *   park        a request whose memory does not fit below the hard limit
 *               waits on the shard's wait list; every park is counted
 *               (CcShard::MemoryParkCount()).
 *   target      CcShardHeap::NeedMoreCleaning(): the heap is above the
 *               target while less than 5% of the limit is free, counting
 *               reservations. A pass that has started evicts down to it.
 *   pass        one sweep of the LRU chain from its head, started when the
 *               cleaner is scheduled; it reaches the tail once it has visited
 *               every page.
 *
 * One execution takes these steps in order:
 *   0. While a recheck of the parked requests is under way
 *      (CcShard::RecheckParkedRequests()), look at the next few, release those
 *      that can finish without memory, and end the execution re-enqueued.
 *   1. Evict one batch (CcShard::Clean(): 10 pages or 30 us), if the pass
 *      has not reached the tail and any of these holds:
 *      - the heap is above the target;
 *      - a request has parked since this pass started or last released: its
 *        memory did not fit, however much room the target leaves;
 *      - the heap is at the hard limit and the defragmentation path's rule
 *        (CcShardHeap::NeedCleanShard()) asks for eviction.
 *   2. Release 20 parked requests, if requests are parked, the heap is below
 *      the hard limit, and any of these holds:
 *      - no request has parked since this pass started or last released, so
 *        the free room is not known to be used up;
 *      - a request has parked since this pass started or last released, and
 *        the pass has reclaimed FLAGS_shard_clean_release_kb since then,
 *        summed over its batches. That request found the heap at its hard
 *        limit, so releasing at once would hand the waiters the same full
 *        heap; the next release instead waits for that much eviction, and
 *        the waiters follow its pace;
 *      - a request has parked since this pass started or last released, and
 *        the pass is at the tail and has reclaimed anything since then:
 *        eviction can reclaim no more.
 *      A release re-enqueues the cleaner and ends this execution.
 *   3. Otherwise end with one outcome. Step 1's condition is checked again:
 *      when it holds, eviction is still wanted. That says the heap still
 *      needs room, not that evictable pages are left.
 *      idle      eviction is not wanted and nothing is parked: the pass ends
 *                and the retry backoff clears, as the episode of pressure it
 *                paced is over.
 *      continue  eviction is still wanted and the pass has not reached the
 *                tail: re-enqueue, so the next execution evicts the next
 *                batch.
 *      end       otherwise: the pass reached the tail while eviction is still
 *                wanted, or requests are parked at the hard limit while
 *                eviction is not wanted, so this pass may evict nothing.
 *                - Abort the requests that may not wait for memory
 *                  (MemoryWait::kFailFast) if the heap is full or the pass
 *                  freed nothing, and any request that may be rejected
 *                  (not log replay, not a write forwarded to a standby)
 *                  parked across FLAGS_shard_memory_wait_ckpt_cycles
 *                  concluded checkpoint cycles
 *                  (CcShard::AbortRequestsAfterMemoryFree()). Log replay of
 *                  an object table parked that long goes on above the hard
 *                  limit (MemoryWait::kOverLimit).
 *                - Ask for a checkpoint if the pass reached the tail with
 *                  requests still parked, however much it reclaimed, or if it
 *                  reclaimed less than FLAGS_shard_clean_release_kb over the
 *                  whole pass (not since the last release), meaning the sweep
 *                  found almost nothing evictable. Do not ask if a flush or
 *                  range split completed on this shard during the pass
 *                  (CcShard::TakeCleanRescanRequest()): the pass that runs
 *                  next decides. Do not ask while this shard's heap is being
 *                  defragmented or a data sync operation is running either.
 *                - Then run once more at once if a flush or range split
 *                  completed on this shard during the pass, stop (clearing
 *                  the backoff) if nothing is parked, or defer
 *                  (CcShard::DeferCleanPass()). The retry delay doubles after
 *                  a pass that reclaimed less than
 *                  FLAGS_shard_clean_release_kb over the whole pass, since
 *                  sweeping such a chain again soon finds no more.
 *
 * Re-enqueuing uses the shard's own producer token, as the released requests
 * do, so the next execution runs after every released request has either
 * finished or parked again.
 * @param ccs The shard whose pass this execution advances.
 * @return true once the cleaner is idle and a later park may schedule it
 *         again; false while it stays in use, re-enqueued or deferred.
 */
bool ShardCleanCc::Execute(CcShard &ccs)
{
    CcShardHeap *shard_heap = ccs.GetShardHeap();
    if (shard_heap == nullptr)
    {
        // No heap accounting, so nothing is ever full: let everything parked
        // run and finish.
        ccs.DequeueWaitListAfterMemoryFree(/*deque_all=*/true);
        return true;
    }

    // Step 0: release the parked requests that can finish without memory,
    // after an event that may have turned some into such.
    if (ccs.ReleaseParkedNeedingNoMemory())
    {
        ccs.Enqueue(ccs.core_id_, this);
        return false;
    }

    // Full() and the eviction target count reserved bytes as used; the
    // allocator's own figure (heap_alloc) is kept for measuring what the
    // pass reclaimed, since a reservation returned mid-pass is not an evicted
    // entry.
    int64_t heap_alloc = 0, heap_commit = 0;
    bool heap_full = shard_heap->Full(&heap_alloc, &heap_commit);
    auto effective_alloc = [&]() -> int64_t
    { return heap_alloc + static_cast<int64_t>(shard_heap->ReservedBytes()); };
    if (!pass_started_)
    {
        // A pass starts from the LRU head and visits every page, so a flush
        // that completed before this point needs no separate mark.
        pass_started_ = true;
        freed_in_pass_ = 0;
        reclaimed_in_pass_ = 0;
        park_snapshot_ = ccs.MemoryParkCount();
        reclaimed_since_release_ = 0;
        ccs.ResetCleanStart();
        ccs.TakeCleanRescanRequest();
    }

    // A request that has parked since this pass started or last released,
    // whichever request it was, found the heap at its hard limit: the room the
    // pass started with, or the room its last release handed out, is used up.
    const bool parked_since_release = ccs.MemoryParkCount() != park_snapshot_;
    // With cache replacement disabled there is nothing to sweep: the pass is
    // over before it starts, and the cleaner only releases or defers.
    bool at_tail = !txservice_enable_cache_replacement || ccs.OutOfMemory();
    bool above_target = shard_heap->NeedMoreCleaning(effective_alloc());
    // Full() with allocated memory under the target happens only with
    // defragmentation, when committed memory is over the limit;
    // NeedCleanShard() keeps that path's rule of evicting only above its
    // high-water mark.
    auto want_evict = [&]()
    {
        int64_t effective = effective_alloc();
        return above_target || parked_since_release ||
               (heap_full &&
                shard_heap->NeedCleanShard(effective, heap_commit));
    };

    // Step 1: evict one batch.
    if (!at_tail && want_evict())
    {
        const int64_t alloc_before = heap_alloc;
        auto [freed, more] = ccs.Clean();
        freed_in_pass_ += freed;
        at_tail = !more;
        heap_full = shard_heap->Full(&heap_alloc, &heap_commit);
        above_target = shard_heap->NeedMoreCleaning(effective_alloc());
        const int64_t reclaimed =
            std::max<int64_t>(0, alloc_before - heap_alloc);
        reclaimed_since_release_ += reclaimed;
        reclaimed_in_pass_ += reclaimed;
    }

    // Step 2: release 20 parked requests. If a request has parked since this
    // pass started or last released, the room the last release handed out is
    // used up, so the next release waits until the pass has reclaimed
    // release_bytes since then. At the tail eviction can reclaim no more, so
    // any amount is enough; with none, nothing is released, so a request that
    // keeps parking at the tail cannot keep the pass alive, and its retry is
    // paced by the backoff. A setting of zero counts as one byte, so that
    // reclaiming nothing never qualifies.
    const int64_t release_bytes = std::max<int64_t>(
        1, static_cast<int64_t>(FLAGS_shard_clean_release_kb) * 1024);
    if (!heap_full && ccs.WaitListSizeForMemory() > 0 &&
        (!parked_since_release || reclaimed_since_release_ >= release_bytes ||
         (at_tail && reclaimed_since_release_ > 0)))
    {
        ccs.DequeueWaitListAfterMemoryFree();
        park_snapshot_ = ccs.MemoryParkCount();
        reclaimed_since_release_ = 0;
        ccs.Enqueue(ccs.core_id_, this);
        return false;
    }

    // Step 3: end the execution as idle, continue or end of pass. Eviction
    // is still wanted while the heap needs room, whether or not evictable
    // pages are left.
    const bool eviction_wanted = want_evict();
    if (!eviction_wanted && ccs.WaitListSizeForMemory() == 0)
    {
        pass_started_ = false;
        ccs.ResetCleanStart();
        ccs.ResetCleanBackoff();
        return true;
    }
    if (eviction_wanted && !at_tail)
    {
        ccs.Enqueue(ccs.core_id_, this);
        return false;
    }

    // End of pass: it reached the tail while eviction is still wanted, or
    // requests are parked at the hard limit while eviction is not wanted.
    // Requests that may not wait for memory (MemoryWait::kFailFast) are
    // rejected when the heap is full or the pass freed nothing, since their
    // wait could block a range split. Requests that have stayed parked across
    // the configured number of concluded checkpoint cycles are rejected
    // regardless of fullness, except log replay and writes forwarded to a
    // standby (MemoryWait::kUnbounded): a request can fail to fit below the
    // limit, and a rule gated on Full()
    // would never reach it.
    ccs.AbortRequestsAfterMemoryFree(heap_full || freed_in_pass_ == 0);
    // Whether the sweep found at least release_bytes of evictable entries
    // over the whole pass, releases included. A pass that found less left a
    // chain of dirty, locked or pinned entries, which only a flush changes.
    const bool productive = reclaimed_in_pass_ >= release_bytes;
    // A flush or range split completed on this shard during the pass, so
    // entries the pass already swept past may be evictable now.
    const bool rescan = ccs.TakeCleanRescanRequest();
    // Ask for a checkpoint when eviction cannot make the room that is needed:
    // the pass reached the tail with requests still parked, however much it
    // reclaimed, or the sweep found almost nothing evictable. Not when a flush
    // or range split completed on this shard during the pass: the pass that
    // runs next, at once, decides. Not while this shard's heap is being
    // defragmented, since the defragmentation request releases parked
    // requests itself, nor while a data sync operation is running, whose
    // flushes make entries evictable.
    const bool parked_at_tail = at_tail && ccs.WaitListSizeForMemory() > 0;
    if (!rescan && (parked_at_tail || !productive) &&
        !shard_heap->IsDefragHeapCcOnFly())
    {
        if (!ccs.IsOngoingDataSync())
        {
            ccs.NotifyCkpt(true, "memory_pressure");
        }
        else if (parked_at_tail)
        {
            // The requests wait for the running flushes.
            ccs.HurryCkpt("memory_pressure");
        }
    }
    pass_started_ = false;
    ccs.ResetCleanStart();

    if (rescan)
    {
        ccs.Enqueue(ccs.core_id_, this);
        return false;
    }
    if (ccs.WaitListSizeForMemory() == 0)
    {
        ccs.ResetCleanBackoff();
        return true;
    }
    ccs.DeferCleanPass(productive);
    return false;
}

void FetchTableRangeSizeCc::Reset(const TableName &table_name,
                                  int32_t partition_id,
                                  CcShard *ccs,
                                  NodeGroupId ng_id,
                                  int64_t ng_term)
{
    table_name_ = &table_name;
    partition_id_ = partition_id;
    start_key_ = TxKey();
    node_group_id_ = ng_id;
    node_group_term_ = ng_term;
    ccs_ = ccs;
    error_code_ = 0;
    store_range_size_ = 0;
    stage_ = Stage::FindRange;
}

bool FetchTableRangeSizeCc::ValidTermCheck()
{
    int64_t ng_leader_term = Sharder::Instance().LeaderTerm(node_group_id_);
    return ng_leader_term == node_group_term_;
}

bool FetchTableRangeSizeCc::Execute(CcShard &ccs)
{
    if (!ValidTermCheck())
    {
        error_code_ = static_cast<uint32_t>(CcErrorCode::NG_TERM_CHANGED);
    }

    if (error_code_ == 0)
    {
        switch (stage_)
        {
        case Stage::FindRange:
        {
            const TableName range_table_name(table_name_->StringView(),
                                             TableType::RangePartition,
                                             table_name_->Engine());
            const TableRangeEntry *range_entry = ccs.GetTableRangeEntry(
                range_table_name, node_group_id_, partition_id_);
            if (range_entry == nullptr)
            {
                // This node does not have the range yet. Load the table's
                // ranges, which carry the range's size.
                LOG(INFO) << "Range " << partition_id_ << " of table "
                          << table_name_->StringView()
                          << " is not installed on ng#" << node_group_id_
                          << " yet; loading the table's ranges, which carry "
                             "its size";
                stage_ = Stage::LoadRanges;
                ccs.FetchTableRangesForSize(
                    range_table_name, this, node_group_id_, node_group_term_);
                return false;
            }
            TxKey start_key = range_entry->GetRangeInfo()->StartTxKey();
            start_key_ = start_key.GetShallowCopy();
            stage_ = Stage::ReadSize;
            ccs.local_shards_.store_hd_->FetchTableRangeSize(this);
            return false;
        }
        case Stage::LoadRanges:
            // The table's ranges loaded without this range: the data store
            // does not have it either. A later write loads the size again.
            error_code_ = static_cast<uint32_t>(CcErrorCode::GET_RANGE_ID_ERR);
            break;
        case Stage::ReadSize:
            // SetFinish() moves the request on before it runs again.
            assert(false);
            break;
        case Stage::ApplySize:
            break;
        }
    }

    bool succ = (error_code_ == 0);
    CcMap *ccm = ccs.GetCcm(*table_name_, node_group_id_);
    if (ccm == nullptr)
    {
        assert(error_code_ != 0);
        return true;
    }
    bool need_split = ccm->InitRangeSize(
        static_cast<uint32_t>(partition_id_), store_range_size_, succ);

    if (need_split)
    {
        uint64_t data_sync_ts = ccs.local_shards_.ClockTs();
        ccs.CreateSplitRangeDataSyncTask(*table_name_,
                                         node_group_id_,
                                         node_group_term_,
                                         partition_id_,
                                         data_sync_ts,
                                         false);
    }

    return true;
}

void FetchTableRangeSizeCc::AbortCcRequest(CcErrorCode err_code)
{
    // Execute() resets the range size to unset and frees the request.
    error_code_ = static_cast<uint32_t>(err_code);
    ccs_->Enqueue(this);
}

void FetchTableRangeSizeCc::SetFinish(uint32_t error)
{
    error_code_ = error;
    stage_ = Stage::ApplySize;
    ccs_->Enqueue(this);
}

void FetchTableRangeSizeCc::SetSizeFromRanges(int32_t range_size)
{
    // The range load re-enqueues the request.
    store_range_size_ = range_size;
    stage_ = Stage::ApplySize;
}

}  // namespace txservice
