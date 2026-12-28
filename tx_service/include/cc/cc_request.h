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

#include <bthread/condition_variable.h>
#include <bthread/mutex.h>
#include <butil/iobuf.h>
#include <google/protobuf/stubs/callback.h>
#include <mimalloc-2.1/mimalloc.h>

#include <algorithm>  // std::min
#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <iomanip>
#include <iostream>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "catalog_key_record.h"
#include "cc/cc_map.h"
#include "cc/cc_shard.h"
#include "cc/ccm_scanner.h"
#include "cc_entry.h"
#include "cc_handler_result.h"
#include "cc_protocol.h"
#include "cc_req_base.h"
#include "cc_req_misc.h"
#include "cc_req_pool.h"
#include "cc_stream_sender.h"
#include "constants.h"
#include "dead_lock_check.h"
#include "error_messages.h"  // CcErrorCode
#include "fault/fault_inject.h"
#include "proto/cc_request.pb.h"
#include "random_pairing.h"
#include "range_slice.h"
#include "read_write_entry.h"
#include "remote/cc_stream_receiver.h"
#include "remote/remote_type.h"
#include "scan.h"
#include "sharder.h"
#include "statistics.h"
#include "tx_command.h"
#include "tx_execution.h"
#include "tx_id.h"
#include "tx_key.h"
#include "tx_operation_result.h"
#include "tx_record.h"
#include "tx_service_common.h"
#include "type.h"
#include "util.h"
#if defined(WITH_JEMALLOC)
#include <jemalloc/jemalloc.h>
#endif

namespace txservice
{
DECLARE_uint64(hash_partition_data_sync_scan_batch_size);
DECLARE_uint64(hash_partition_data_sync_scan_data_size);
thread_local inline CcRequestPool<ReplayLogCc> replay_cc_pool_;
thread_local inline CcRequestPool<KeyObjectStandbyForwardCc>
    key_obj_standby_forward_pool_;

template <typename KeyT,
          typename ValueT,
          bool VersionedRecord,
          bool RangePartitioned>
class TemplateCcMap;

template <typename SkT, typename PkT>
class SkCcMap;

class CcMap;

struct LruPage;

template <typename RequestT, typename ResultType>
struct TemplatedCcRequest : public CcRequestBase
{
public:
    TemplatedCcRequest() : res_(), table_name_(nullptr), ccm_(nullptr)
    {
    }

    virtual ~TemplatedCcRequest() = default;

    virtual bool ValidTermCheck()
    {
        int64_t cc_ng_term = Sharder::Instance().LeaderTerm(node_group_id_);

        if (ng_term_ < 0)
        {
            ng_term_ = cc_ng_term;
        }

        if (cc_ng_term < 0 || cc_ng_term != ng_term_)
        {
            return false;
        }
        else
        {
            return true;
        }
    }

    /**
     * @brief Hook run before this dispatcher publishes a terminal error on
     * the request's behalf, such as a failed term check on a resumed
     * request.
     *
     * The default does nothing. A request that owns shard resources across
     * a wait (AcquireCc's payload reservation) overrides it to return them,
     * so that a failure the map never sees still cleans up before the result
     * is published.
     * @param err_code The error about to be published.
     */
    virtual void OnDispatcherError(CcErrorCode err_code)
    {
    }

    bool Execute(CcShard &ccs) override
    {
        if (!ValidTermCheck())
        {
            OnDispatcherError(CcErrorCode::REQUESTED_NODE_NOT_LEADER);
            res_->SetError(CcErrorCode::REQUESTED_NODE_NOT_LEADER);
            return true;
        }

        CcMap *ccm = nullptr;
        RequestT *typed_req = static_cast<RequestT *>(this);

        if (parallel_req_ || ccm_ == nullptr)
        {
            // assert(table_name_ != nullptr);
            assert(table_name_->StringView() != empty_sv);
            ccm = ccs.GetCcm(*table_name_, node_group_id_);

            if (ccm == nullptr)
            {
                if (table_name_->Type() == TableType::RangePartition)
                {
                    // Get original table name for the range table name
                    const TableName base_table_name{
                        table_name_->GetBaseTableNameSV(),
                        TableType::Primary,
                        table_name_->Engine()};
                    const CatalogEntry *catalog_entry =
                        ccs.GetCatalog(base_table_name, node_group_id_);
                    if (catalog_entry == nullptr)
                    {
                        ccs.FetchCatalog(
                            base_table_name, node_group_id_, ng_term_, this);
                        return false;
                    }
                    if (catalog_entry->schema_ == nullptr)
                    {
                        // This error occurs when a DDL transaction is in its
                        // commit phase: commit operations execute sequentially
                        // across all shards, but the dirty schema commit (which
                        // updates the table catalog entry in the localccshard)
                        // only happens on the last shard. Consequently,
                        // concurrent requests may encounter `schema_ ==
                        // nullptr` because the schema update hasn't been
                        // applied to the localccshard yet. The request will be
                        // automatically retried in
                        // `ReadLocalOperation::Forward()`.
                        res_->SetError(CcErrorCode::REQUESTED_TABLE_NOT_EXISTS);
                        return true;
                    }
                    TableSchema *table_schema = catalog_entry->schema_.get();

                    // The request is toward a special cc map that contains a
                    // table's range meta data.
                    std::map<TxKey, TableRangeEntry::uptr> *ranges =
                        ccs.GetTableRangesForATable(*table_name_,
                                                    node_group_id_);
                    if (ranges != nullptr)
                    {
                        ccs.CreateOrUpdateRangeCcMap(*table_name_,
                                                     table_schema,
                                                     node_group_id_,
                                                     table_schema->Version());
                        ccm = ccs.GetCcm(*table_name_, node_group_id_);
                    }
                    else
                    {
                        // The local node does not contain the table's ranges.
                        // The FetchTableRanges() method will send an async
                        // request toward the data store to fetch the table's
                        // ranges and initializes the table's range cc map.
                        // After fetching is finished, this cc request is
                        // re-enqueued for re-execution.
                        ccs.FetchTableRanges(
                            *table_name_, this, node_group_id_, ng_term_);
                        return false;
                    }
                }
                else
                {
                    // Find base table name for index table.
                    // Fetch/Get Catalog is based on base table name, but Get
                    // ccmap is based on the real table name, for example, index
                    // should get the corresponding sk_ccmap.
                    assert(!table_name_->IsMeta());
                    InitCcmResult init_res = ccs.InitCcm(
                        *table_name_, node_group_id_, ng_term_, this);
                    if (!init_res.success)
                    {
                        // InitCcm failure.
                        // the catalog may need to be fetched from the
                        // KV store, may not exist (payload status = Deleted),
                        // or is currently being modified (write lock acquired).
                        //
                        // In the first case, the requester will be re-enqueued
                        // after FetchCatalog() completes fetching the catalog
                        // from the data store. In the latter cases, the request
                        // is marked as errored.
                        if (init_res.error != CcErrorCode::NO_ERROR)
                        {
                            AbortCcRequest(init_res.error);
                        }
                        // The req is aborted or will be re-enqueued.
                        return false;
                    }
                    else
                    {
                        assert(init_res.schema != nullptr);
                        // InitCcm success.
                        ccm = ccs.GetCcm(*table_name_, node_group_id_);
                    }
                }
            }
            if (!parallel_req_)
            {
                ccm_ = ccm;
            }
            assert(ccm != nullptr);
            assert(ccs.core_id_ == ccm->shard_->core_id_);
            return ccm->Execute(*typed_req);
        }
        else
        {
            // non parallel request which is executed again, e.g. initial
            // execution blocked by lock.
            assert(ccm_ != nullptr);
            assert(ccs.core_id_ == ccm_->shard_->core_id_);
            return ccm_->Execute(*typed_req);
        }
    }

    CcHandlerResult<ResultType> *Result()
    {
        return res_;
    }

    CcMap *Ccm()
    {
        return ccm_;
    }

    virtual const TableName *GetTableName() const
    {
        return table_name_;
    }

    uint32_t NodeGroupId() const
    {
        return node_group_id_;
    }

    int64_t TxTerm() const
    {
        return tx_term_;
    }

    void Reset(const TableName *tname,
               CcHandlerResult<ResultType> *res,
               uint32_t node_group_id,
               uint64_t tx_number,
               int64_t tx_term,
               CcProtocol proto = CcProtocol::OCC,
               IsolationLevel iso_level = IsolationLevel::ReadCommitted,
               int64_t ng_term = INIT_TERM)
    {
        res_ = res;
        table_name_ = tname;
        ccm_ = nullptr;
        node_group_id_ = node_group_id;
        ng_term_ = ng_term;

        tx_number_ = tx_number;
        tx_term_ = tx_term;
        proto_ = proto;
        isolation_level_ = iso_level;
    }

    // This method must be called on the same tx processor as the cc request.
    void AbortCcRequest(CcErrorCode err_code) override
    {
        assert(err_code != CcErrorCode::NO_ERROR);
        bool finished = res_->SetError(err_code);

        if (finished)
        {
            Free();
        }
    }

protected:
    CcHandlerResult<ResultType> *res_{nullptr};
    const TableName *table_name_{nullptr};
    // track the ccmap for ccrequest, it has two usages: a. ccreq is blocked by
    // lock and need to be re-execute. b. ccreq records the ccentry address, and
    // need to use ccentry to find the corresponding ccmap and ccshard.
    CcMap *ccm_{nullptr};

    // The term of the cc node group on which the request is first processed.
    // The term is matched, when the request is blocked and resumed on the same
    // cc node group. The request is terminated if the cc node group has failed
    // since first execution and the term changes.
    int64_t ng_term_{-1};

    // The term of which the request comes from. We have a cache of the largest
    // invalid term on each node group. If the term is smaller than the invalid
    // term, we reject the request directly since the tx coordinate node is no
    // longer the leader of ng.
    int64_t tx_term_{-1};

    uint32_t node_group_id_{0};
    // whether request is running on multi threads in parallel. e.g.
    // RemoteScanOpen.
    bool parallel_req_{false};
};

/**
 * @brief Commit-time write-lock acquisition for one key on one shard.
 *
 * Besides the lock, the request owns a payload reservation while it is
 * pending: before it tries the write lock it charges the shard heap with the
 * estimated size of the value the transaction will install in PostWrite, so
 * admission sees memory promised to writers that have not installed yet. The
 * charge moves to the granted write lock on success, returns to the heap on
 * every terminal failure, and stays on the request while it waits in a lock
 * queue. A request that finds its own transaction's write lock already on the
 * entry (a re-sent acquisition) takes no charge: the lock keeps the one it was
 * granted with. See
 * docs/plans/2026-10-29-payload-reservation-before-write-lock.md.
 */
struct AcquireCc
    : public TemplatedCcRequest<AcquireCc, std::vector<AcquireKeyResult>>
{
public:
    /** Who owns the payload charge of the current attempt. */
    enum class ReservePhase : uint8_t
    {
        /** Nothing charged: a fresh attempt, or parked for memory. */
        kUncharged = 0,
        /** The request charged the heap and still owns the charge. */
        kRequestOwned,
        /** The charge is on the write lock, transferred on grant or already
         *  there from an earlier grant to the same transaction. */
        kLockOwned
    };

    AcquireCc()
        : key_ptr_(nullptr),
          key_str_(nullptr),
          key_shard_code_(0),
          ts_(0),
          schema_version_(0),
          is_insert_(false)
    {
    }

    virtual ~AcquireCc() = default;

    AcquireCc(const AcquireCc &rhs) = delete;
    AcquireCc(AcquireCc &&rhs) = delete;

    /**
     * @brief Resets the request for a local acquisition.
     * @param reserve_bytes Payload estimate to reserve on the destination
     * shard before the lock attempt; 0 for deletes and payload-less callers.
     */
    void Reset(const TableName *tname,
               const uint64_t schema_version,
               const TxKey *key,
               const uint32_t key_shard_code,
               TxNumber txn,
               int64_t tx_term,
               uint64_t ts,
               bool is_insert,
               CcHandlerResult<std::vector<AcquireKeyResult>> *res,
               uint32_t hd_res_idx,
               CcProtocol proto,
               IsolationLevel iso_level,
               bool abort_if_oom,
               size_t reserve_bytes = 0)
    {
        uint32_t ng_id = Sharder::Instance().ShardToCcNodeGroup(key_shard_code);
        TemplatedCcRequest<AcquireCc, std::vector<AcquireKeyResult>>::Reset(
            tname, res, ng_id, txn, tx_term, proto, iso_level);

        key_ptr_ = key->KeyPtr();
        key_str_ = nullptr;
        key_shard_code_ = key_shard_code;
        ts_ = ts;
        schema_version_ = schema_version;
        is_insert_ = is_insert;
        cce_ptr_ = nullptr;
        hd_result_idx_ = hd_res_idx;
        is_local_ = true;
        block_by_lock_ = false;
        abort_if_oom_ = abort_if_oom;
        ResetReservation(reserve_bytes);
    }

    /**
     * @brief Resets the request for a remote acquisition.
     * @param reserve_bytes Payload estimate sent by the coordinator; 0 from
     * coordinators that predate the field.
     */
    void Reset(const TableName *tname,
               uint64_t schema_version,
               const std::string *key_str,
               const uint32_t key_shard_code,
               TxNumber txn,
               int64_t tx_term,
               uint64_t ts,
               bool is_insert,
               CcHandlerResult<std::vector<AcquireKeyResult>> *res,
               uint32_t hd_res_idx,
               CcProtocol proto,
               IsolationLevel iso_level,
               bool abort_if_oom,
               size_t reserve_bytes = 0)
    {
        uint32_t ng_id = Sharder::Instance().ShardToCcNodeGroup(key_shard_code);
        TemplatedCcRequest<AcquireCc, std::vector<AcquireKeyResult>>::Reset(
            tname, res, ng_id, txn, tx_term, proto, iso_level);

        key_ptr_ = nullptr;
        key_str_ = key_str;
        key_shard_code_ = key_shard_code;
        ts_ = ts;
        schema_version_ = schema_version;
        is_insert_ = is_insert;
        cce_ptr_ = nullptr;
        hd_result_idx_ = hd_res_idx;
        is_local_ = false;
        block_by_lock_ = false;
        abort_if_oom_ = abort_if_oom;
        ResetReservation(reserve_bytes);
    }

    /** @return The payload estimate this attempt reserves. */
    size_t RequestedBytes() const
    {
        return requested_bytes_;
    }

    /** @return Who owns the charge of the current attempt. */
    ReservePhase Phase() const
    {
        return phase_;
    }

    /** @return Bytes currently charged to the heap on this request's behalf. */
    size_t OwnedBytes() const
    {
        return owned_bytes_;
    }

    /**
     * @brief Charges the requested bytes to @p heap before the lock attempt.
     *
     * Fails only when the bytes do not fit; nothing is charged then and the
     * caller parks the request for memory. A null heap (no shard memory
     * limit) or a zero budget charges nothing and succeeds. Must run on the
     * owning shard.
     * @param heap The destination shard's heap, or null.
     * @return True when the request now owns its charge.
     */
    bool ChargeReservation(CcShardHeap *heap)
    {
        assert(phase_ == ReservePhase::kUncharged && owned_bytes_ == 0);
        if (heap != nullptr && requested_bytes_ != 0)
        {
            if (!heap->TryReserve(requested_bytes_))
            {
                return false;
            }
            owned_bytes_ = requested_bytes_;
            charged_heap_ = heap;
        }
        phase_ = ReservePhase::kRequestOwned;
        return true;
    }

    /**
     * @brief Records that the entry's write lock, already held by this
     * transaction, owns the charge. No new charge is taken.
     */
    void MarkReservationLockOwned()
    {
        assert(phase_ == ReservePhase::kUncharged && owned_bytes_ == 0);
        phase_ = ReservePhase::kLockOwned;
    }

    /**
     * @brief Proceeds without a charge, for tables that entry admission also
     * exempts from the shard memory limit.
     *
     * The sequence table hands out range ids, and range split commits
     * through it to free memory; parking its acquisition for memory would
     * make reclamation wait for itself. The attempt then behaves like a
     * zero-byte reservation: it owns nothing, and the transfer on grant moves
     * nothing.
     */
    void ExemptReservation()
    {
        assert(phase_ == ReservePhase::kUncharged && owned_bytes_ == 0);
        phase_ = ReservePhase::kRequestOwned;
    }

    /**
     * @brief Returns the request-owned charge to the heap, if any.
     *
     * The single rollback for every terminal failure of a pending
     * acquisition: immediate conflicts, dispatcher errors, cancellation from
     * a lock queue, and external abort. Idempotent, and a no-op once the
     * charge has moved to the lock.
     */
    void ReleaseRequestReservation()
    {
        if (phase_ != ReservePhase::kRequestOwned)
        {
            return;
        }
        if (owned_bytes_ != 0)
        {
            assert(charged_heap_ != nullptr);
            charged_heap_->ReleaseReservation(owned_bytes_);
            owned_bytes_ = 0;
        }
        charged_heap_ = nullptr;
        phase_ = ReservePhase::kUncharged;
    }

    /**
     * @brief Moves the request-owned charge onto the granted write lock.
     *
     * The heap's ledger does not change: the same bytes change owner. A
     * request whose charge is already lock-owned (held-lock shortcut) is left
     * alone, so a post-grant retry cannot transfer twice.
     * @param lock The write lock this transaction now holds on the entry.
     */
    void TransferReservationToLock(NonBlockingLock *lock)
    {
        if (phase_ != ReservePhase::kRequestOwned)
        {
            assert(phase_ == ReservePhase::kLockOwned);
            return;
        }
        if (owned_bytes_ != 0)
        {
            assert(lock != nullptr);
            lock->AddReservedBytes(owned_bytes_);
            owned_bytes_ = 0;
        }
        charged_heap_ = nullptr;
        phase_ = ReservePhase::kLockOwned;
    }

    /**
     * @brief Returns the request-owned charge before the result is
     * published, then completes the request with @p err_code.
     * @param err_code The error to publish.
     */
    void AbortCcRequest(CcErrorCode err_code) override
    {
        ReleaseRequestReservation();
        TemplatedCcRequest<AcquireCc, std::vector<AcquireKeyResult>>::
            AbortCcRequest(err_code);
    }

    void OnDispatcherError(CcErrorCode err_code) override
    {
        ReleaseRequestReservation();
    }

    /**
     * @brief Returns the request to its pool. A charge still owned here is a
     * missing terminal cleanup, not something to return late; it is asserted.
     */
    void Free() override
    {
        assert(owned_bytes_ == 0 && phase_ != ReservePhase::kRequestOwned);
        CcRequestBase::Free();
    }

    const void *Key() const
    {
        return key_ptr_;
    }

    const std::string *KeyStr() const
    {
        return key_str_;
    }

    uint64_t Ts() const
    {
        return ts_;
    }

    uint64_t SchemaVersion() const override
    {
        return schema_version_;
    }

    bool IsInsert() const
    {
        return is_insert_;
    }

    uint32_t KeyShardCode() const
    {
        return key_shard_code_;
    }

    void SetCcePtr(LruEntry *ptr)
    {
        cce_ptr_ = ptr;
    }

    LruEntry *CcePtr() const
    {
        return cce_ptr_;
    }

    uint32_t HandlerResultIndex() const
    {
        return hd_result_idx_;
    }

    bool IsLocal() const
    {
        return is_local_;
    }

    bool BlockedByLock() const
    {
        return block_by_lock_;
    }

    void SetBlockedByLock(bool val)
    {
        block_by_lock_ = val;
    }

    /** @return TxMemoryWaitPolicy() of the transaction's abort_if_oom_. */
    MemoryWait MemoryWaitPolicy() const override
    {
        return TxMemoryWaitPolicy(abort_if_oom_);
    }

private:
    /**
     * @brief Starts a fresh attempt's reservation state. A charge left from
     * the previous attempt is a missing terminal cleanup and is asserted.
     * @param reserve_bytes The new attempt's payload estimate.
     */
    void ResetReservation(size_t reserve_bytes)
    {
        assert(owned_bytes_ == 0 && phase_ != ReservePhase::kRequestOwned);
        requested_bytes_ = reserve_bytes;
        owned_bytes_ = 0;
        charged_heap_ = nullptr;
        phase_ = ReservePhase::kUncharged;
    }

    const void *key_ptr_;
    const std::string *key_str_;
    uint32_t key_shard_code_;
    uint64_t ts_;
    uint64_t schema_version_;
    bool is_insert_;
    // The pointer of the cc entry to which this request is directed. The
    // pointer is set, when the request locates the cc entry but is
    // blocked due to conflicts in 2PL. After the request is unblocked and
    // acquires the lock, the request's execution resumes without further lookup
    // of the cc entry.
    // TODO: use lock_ptr_ when we allow the ccentry to move to another memory
    // address
    LruEntry *cce_ptr_{nullptr};
    uint32_t hd_result_idx_{0};
    bool is_local_{true};
    bool block_by_lock_{false};
    bool abort_if_oom_{false};
    /** Payload estimate of this attempt, fixed at Reset(). */
    size_t requested_bytes_{0};
    /** Bytes charged to charged_heap_ and still owned by the request. */
    size_t owned_bytes_{0};
    /** The heap owned_bytes_ were charged to; null when nothing is owned. */
    CcShardHeap *charged_heap_{nullptr};
    /** Who owns the charge; see ReservePhase. */
    ReservePhase phase_{ReservePhase::kUncharged};
};

struct AcquireAllCc : public TemplatedCcRequest<AcquireAllCc, AcquireAllResult>
{
public:
    AcquireAllCc()
    {
        parallel_req_ = true;
    }
    virtual ~AcquireAllCc() = default;

    AcquireAllCc(const AcquireAllCc &rhs) = delete;
    AcquireAllCc(AcquireAllCc &&rhs) = delete;

    void Reset(const TableName *tname,
               const TxKey *key,
               uint32_t node_group_id,
               TxNumber tx_number,
               int64_t tx_term,
               bool is_insert,
               CcHandlerResult<AcquireAllResult> *res,
               uint16_t core_cnt,
               CcProtocol proto,
               CcOperation cc_op,
               IsolationLevel iso_level = IsolationLevel::ReadCommitted,
               bool abort_if_oom = false)
    {
        TemplatedCcRequest<AcquireAllCc, AcquireAllResult>::Reset(
            tname, res, node_group_id, tx_number, tx_term, proto, iso_level);

        key_ptr_ = key->KeyPtr();
        key_str_ = nullptr;
        key_str_type_ = nullptr;
        is_insert_ = is_insert;
        decoded_key_ = TxKey();
        cc_op_ = cc_op;
        cce_ptr_.clear();
        cce_ptr_.resize(core_cnt, nullptr);
        is_local_ = true;
        res->Value().last_vali_ts_ = 0;
        abort_if_oom_ = abort_if_oom;
    }

    void Reset(const TableName *tname,
               const std::string *key_str,
               const KeyType *key_str_type,
               uint32_t node_group_id,
               TxNumber tx_number,
               int64_t tx_term,
               bool is_insert,
               CcHandlerResult<AcquireAllResult> *res,
               uint16_t core_cnt,
               CcProtocol proto,
               CcOperation cc_op,
               IsolationLevel iso_level = IsolationLevel::ReadCommitted,
               bool abort_if_oom = false)
    {
        TemplatedCcRequest<AcquireAllCc, AcquireAllResult>::Reset(
            tname, res, node_group_id, tx_number, tx_term, proto, iso_level);

        key_ptr_ = nullptr;
        key_str_ = key_str;
        key_str_type_ = key_str_type;
        is_insert_ = is_insert;
        decoded_key_ = TxKey();
        cc_op_ = cc_op;
        cce_ptr_.clear();
        cce_ptr_.resize(core_cnt, nullptr);
        is_local_ = false;
        res->Value().last_vali_ts_ = 0;
        abort_if_oom_ = abort_if_oom;
    }

    const void *Key() const
    {
        return key_ptr_;
    }

    const std::string *KeyStr() const
    {
        return key_str_;
    }

    const KeyType *KeyStrType() const
    {
        return key_str_type_;
    }

    bool IsInsert() const
    {
        return is_insert_;
    }

    CcOperation CcOp() const
    {
        return cc_op_;
    }

    void SetDecodedKey(TxKey decoded_key)
    {
        assert(decoded_key.IsOwner());
        decoded_key_ = std::move(decoded_key);
        key_ptr_ = decoded_key_.KeyPtr();
    }

    void SetTxKey(const void *key)
    {
        key_ptr_ = key;
    }

    void SetCcePtr(LruEntry *ptr, uint16_t idx)
    {
        cce_ptr_[idx] = ptr;
    }

    LruEntry *CcePtr(uint16_t idx) const
    {
        return cce_ptr_[idx];
    }

    bool IsLocal() const
    {
        return is_local_;
    }

    void SetLastValidTs(uint64_t ts)
    {
        // All cores will try to update last valid ts, so we need mutex
        // protection here.
        std::lock_guard<std::mutex> lk(mux_);
        res_->Value().last_vali_ts_ = std::max(res_->Value().last_vali_ts_, ts);
    }

    /** @return TxMemoryWaitPolicy() of the transaction's abort_if_oom_. */
    MemoryWait MemoryWaitPolicy() const override
    {
        return TxMemoryWaitPolicy(abort_if_oom_);
    }

protected:
    // protects acquire all res in concurrent update from different cores.
    std::mutex mux_;

private:
    const void *key_ptr_{nullptr};
    const std::string *key_str_{nullptr};
    const KeyType *key_str_type_{nullptr};
    TxKey decoded_key_{};
    bool is_insert_{false};
    CcOperation cc_op_{CcOperation::Write};
    bool is_local_{true};
    // The pointer of the cc entry to which this request is directed. The
    // pointer is set, when the request locates the cc entry but is
    // blocked due to conflicts in 2PL. After the request is unblocked and
    // acquires the lock, the request's execution resumes without further lookup
    // of the cc entry.
    std::vector<LruEntry *> cce_ptr_;
    bool abort_if_oom_{false};
};

struct PostWriteCc : public TemplatedCcRequest<PostWriteCc, PostProcessResult>
{
public:
    PostWriteCc()
        : cce_addr_(nullptr),
          commit_ts_(0),
          is_remote_(false),
          is_initial_insert_(false),
          payload_(nullptr),
          key_(nullptr)
    {
    }

    PostWriteCc(const PostWriteCc &rhs) = delete;
    PostWriteCc(PostWriteCc &&rhs) = delete;

    bool ValidTermCheck() override
    {
        int64_t cc_ng_term = Sharder::Instance().LeaderTerm(node_group_id_);
        if (cce_addr_ != nullptr)
        {
            if (cce_addr_->Term() != cc_ng_term)
            {
                return false;
            }

            assert(cce_addr_->CceLockPtr() != 0);
            KeyGapLockAndExtraData *lock =
                reinterpret_cast<KeyGapLockAndExtraData *>(
                    cce_addr_->CceLockPtr());
            if (lock->GetCcMap() == nullptr)
            {
                assert(lock->GetCcEntry() == nullptr);
                assert(lock->GetCcPage() == nullptr);
                return false;
            }
            else
            {
                ccm_ = lock->GetCcMap();
            }

            return true;
        }
        else
        {
            assert(table_name_ != nullptr);
            if (ng_term_ < 0)
            {
                ng_term_ = cc_ng_term;
            }

            if (cc_ng_term < 0 || cc_ng_term != ng_term_)
            {
                return false;
            }
            else
            {
                return true;
            }
        }
    }

    void Reset(const CcEntryAddr *addr,
               uint64_t tx_number,
               int64_t tx_term,
               uint64_t ts,
               const TxRecord *rec,
               OperationType operation_type,
               uint32_t key_shard_code,
               CcHandlerResult<PostProcessResult> *res,
               int32_t partition_id = -1,
               bool on_dirty_range = false)
    {
        TemplatedCcRequest<PostWriteCc, PostProcessResult>::Reset(
            nullptr, res, addr->NodeGroupId(), tx_number, tx_term);

        cce_addr_ = addr;
        commit_ts_ = ts;
        payload_ = rec;
        operation_type_ = operation_type;
        key_shard_code_ = key_shard_code;
        key_ = nullptr;
        is_remote_ = false;
        ccm_ = nullptr;
        is_initial_insert_ = false;
        partition_id_ = partition_id;
        on_dirty_range_ = on_dirty_range;
    }

    void Reset(const TxKey *key,
               const TableName &table_name,
               uint32_t ng_id,
               uint64_t tx_number,
               int64_t tx_term,
               uint64_t ts,
               const TxRecord *rec,
               OperationType operation_type,
               uint32_t key_shard_code,
               CcHandlerResult<PostProcessResult> *res,
               bool initial_insertion = false,
               int64_t ng_term = INIT_TERM,
               int32_t partition_id = -1,
               bool on_dirty_range = false)
    {
        TemplatedCcRequest<PostWriteCc, PostProcessResult>::Reset(
            &table_name,
            res,
            ng_id,
            tx_number,
            tx_term,
            CcProtocol::OCC,
            IsolationLevel::ReadCommitted,
            ng_term);

        cce_addr_ = nullptr;
        key_ = key != nullptr ? key->KeyPtr() : nullptr;
        commit_ts_ = ts;
        payload_ = rec;
        operation_type_ = operation_type;
        key_shard_code_ = key_shard_code;
        is_remote_ = false;
        ccm_ = nullptr;
        is_initial_insert_ = initial_insertion;
        partition_id_ = partition_id;
        on_dirty_range_ = on_dirty_range;
    }

    void Reset(const CcEntryAddr *addr,
               uint64_t tx_number,
               int64_t tx_term,
               uint64_t ts,
               const std::string *rec,
               OperationType operation_type,
               uint32_t key_shard_code,
               CcHandlerResult<PostProcessResult> *res,
               int32_t partition_id = -1,
               bool on_dirty_range = false)
    {
        TemplatedCcRequest<PostWriteCc, PostProcessResult>::Reset(
            nullptr, res, addr->NodeGroupId(), tx_number, tx_term);

        cce_addr_ = addr;
        key_str_ = nullptr;
        commit_ts_ = ts;
        payload_str_ = rec;
        operation_type_ = operation_type;
        key_shard_code_ = key_shard_code;
        is_remote_ = true;
        ccm_ = nullptr;
        is_initial_insert_ = false;
        partition_id_ = partition_id;
        on_dirty_range_ = on_dirty_range;
    }

    void Reset(const TableName *table_name,
               const std::string *key_str,
               uint32_t node_group_id,
               uint64_t tx_number,
               int64_t tx_term,
               uint64_t ts,
               const std::string *rec,
               OperationType operation_type,
               uint32_t key_shard_code,
               CcHandlerResult<PostProcessResult> *res,
               bool initial_insertion = false,
               int64_t ng_term = INIT_TERM,
               int32_t partition_id = -1,
               bool on_dirty_range = false)
    {
        TemplatedCcRequest<PostWriteCc, PostProcessResult>::Reset(
            table_name,
            res,
            node_group_id,
            tx_number,
            tx_term,
            CcProtocol::OCC,
            IsolationLevel::ReadCommitted,
            ng_term);

        cce_addr_ = nullptr;
        key_str_ = key_str;
        commit_ts_ = ts;
        payload_str_ = rec;
        operation_type_ = operation_type;
        key_shard_code_ = key_shard_code;
        is_remote_ = true;
        ccm_ = nullptr;
        is_initial_insert_ = initial_insertion;
        partition_id_ = partition_id;
        on_dirty_range_ = on_dirty_range;
    }

    const CcEntryAddr *CceAddr() const
    {
        return cce_addr_;
    }

    uint64_t CommitTs() const
    {
        return commit_ts_;
    }

    const TxRecord *Payload() const
    {
        return is_remote_ ? nullptr : payload_;
    }

    const std::string *PayloadStr() const
    {
        return is_remote_ ? payload_str_ : nullptr;
    }

    OperationType GetOperationType() const
    {
        return operation_type_;
    }

    uint32_t KeyShardCode() const
    {
        return key_shard_code_;
    }

    int32_t PartitionId() const
    {
        return partition_id_;
    }

    const void *Key() const
    {
        return is_remote_ ? nullptr : key_;
    }

    const std::string *KeyStr() const
    {
        return is_remote_ ? key_str_ : nullptr;
    }

    bool IsInitialInsert() const
    {
        return is_initial_insert_;
    }

    bool OnDirtyRange() const
    {
        return on_dirty_range_;
    }

    bool NeedUpdateRangeSize() const
    {
        return partition_id_ >= 0;
    }

private:
    const CcEntryAddr *cce_addr_;
    uint64_t commit_ts_;
    bool is_remote_;
    bool is_initial_insert_;
    union
    {
        const TxRecord *payload_;
        const std::string *payload_str_;
    };
    OperationType operation_type_;
    uint32_t key_shard_code_;
    union
    {
        const void *key_;
        const std::string *key_str_;
    };
    int32_t partition_id_{-1};
    // True if the key is located in a splitting range.
    bool on_dirty_range_{false};
};

struct PostWriteAllCc
    : public TemplatedCcRequest<PostWriteAllCc, PostProcessResult>
{
public:
    PostWriteAllCc() = default;
    PostWriteAllCc(const PostWriteAllCc &rhs) = delete;
    PostWriteAllCc(PostWriteAllCc &&rhs) = delete;

    void Reset(const TableName *tname,
               const TxKey *key,
               uint32_t node_group_id,
               uint64_t tx_number,
               uint64_t ts,
               TxRecord *rec,
               OperationType op_type,
               CcHandlerResult<PostProcessResult> *res,
               PostWriteType commit_type,
               int64_t tx_term,
               bool abort_if_oom)
    {
        TemplatedCcRequest<PostWriteAllCc, PostProcessResult>::Reset(
            tname, res, node_group_id, tx_number, tx_term, CcProtocol::OCC);

        key_ = key->KeyPtr();
        key_str_ = nullptr;
        key_str_type_ = nullptr;
        decoded_key_ = TxKey();
        commit_ts_ = ts;
        payload_ = rec;
        payload_str_ = nullptr;
        decoded_payload_ = nullptr;
        op_type_ = op_type;
        commit_type_ = commit_type;
        abort_if_oom_ = abort_if_oom;
    }

    void Reset(const TableName *tname,
               const TxKey *key,
               uint32_t node_group_id,
               uint64_t tx_number,
               uint64_t ts,
               std::unique_ptr<TxRecord> rec,
               OperationType op_type,
               CcHandlerResult<PostProcessResult> *res,
               PostWriteType commit_type,
               int64_t tx_term,
               bool abort_if_oom)
    {
        TemplatedCcRequest<PostWriteAllCc, PostProcessResult>::Reset(
            tname, res, node_group_id, tx_number, tx_term, CcProtocol::OCC);

        key_ = key->KeyPtr();
        key_str_type_ = nullptr;
        key_str_ = nullptr;
        decoded_key_ = TxKey();
        commit_ts_ = ts;
        payload_ = rec.get();
        payload_str_ = nullptr;
        decoded_payload_ = std::move(rec);
        op_type_ = op_type;
        commit_type_ = commit_type;
        abort_if_oom_ = abort_if_oom;
    }

    void Reset(const TableName *tname,
               const std::string *key_str,
               KeyType *key_str_type,
               uint32_t node_group_id,
               uint64_t tx_number,
               uint64_t ts,
               const std::string *rec,
               OperationType op_type,
               CcHandlerResult<PostProcessResult> *res,
               PostWriteType commit_type,
               int64_t tx_term,
               bool abort_if_oom)
    {
        TemplatedCcRequest<PostWriteAllCc, PostProcessResult>::Reset(
            tname, res, node_group_id, tx_number, tx_term, CcProtocol::OCC);

        key_ = nullptr;
        key_str_ = key_str;
        key_str_type_ = key_str_type;
        decoded_key_ = TxKey();
        commit_ts_ = ts;
        payload_ = nullptr;
        payload_str_ = rec;
        decoded_payload_ = nullptr;
        op_type_ = op_type;
        commit_type_ = commit_type;
        abort_if_oom_ = abort_if_oom;
    }

    uint64_t CommitTs() const
    {
        return commit_ts_;
    }

    TxRecord *Payload() const
    {
        return payload_;
    }

    const std::string *PayloadStr() const
    {
        return payload_str_;
    }

    OperationType OpType() const
    {
        return op_type_;
    }

    void SetTxKey(const void *key)
    {
        key_ = key;
    }

    const void *Key() const
    {
        return key_;
    }

    const std::string *KeyStr() const
    {
        return key_str_;
    }

    const KeyType *KeyStrType() const
    {
        return key_str_type_;
    }

    void SetDecodedKey(TxKey decoded_key)
    {
        decoded_key_ = std::move(decoded_key);
        key_ = decoded_key_.KeyPtr();
    }

    const TxRecord *DecodedPayload() const
    {
        return decoded_payload_ == nullptr ? nullptr : decoded_payload_.get();
    }

    void SetDecodedPayload(std::unique_ptr<TxRecord> decoded_rec)
    {
        decoded_payload_ = std::move(decoded_rec);
        payload_ = decoded_payload_.get();
    }

    PostWriteType CommitType() const
    {
        return commit_type_;
    }

    void ResetCcm()
    {
        ccm_ = nullptr;
    }

    /** @return TxMemoryWaitPolicy() of the transaction's abort_if_oom_. */
    MemoryWait MemoryWaitPolicy() const override
    {
        return TxMemoryWaitPolicy(abort_if_oom_);
    }

private:
    const void *key_{nullptr};
    const std::string *key_str_{nullptr};
    const KeyType *key_str_type_{nullptr};
    TxKey decoded_key_;
    uint64_t commit_ts_{0};
    TxRecord *payload_{nullptr};
    const std::string *payload_str_{nullptr};
    /**
     * @brief When the PostWriteAllCc request is a remote request or is a local
     * request but dispatched to a non-native cc node group, decoded_payload_
     * owns a record on which the request is executed.
     *
     * Need to set to nullptr after PostWriteAll is finished, in order to
     * decrease the use count of TableSchema shared pointer inside
     * CatalogRecord.
     *
     */
    std::unique_ptr<TxRecord> decoded_payload_{nullptr};
    OperationType op_type_{OperationType::Update};
    PostWriteType commit_type_;
    bool abort_if_oom_{false};
};

struct PostReadCc : public TemplatedCcRequest<PostReadCc, PostProcessResult>
{
public:
    PostReadCc()
        : cce_addr_(nullptr),
          commit_ts_(0),
          key_ts_(0),
          gap_ts_(0),
          post_read_type_(PostReadType::Release)
    {
    }

    PostReadCc(const PostReadCc &rhs) = delete;
    PostReadCc(PostReadCc &&rhs) = delete;

    bool ValidTermCheck() override
    {
        // A flush during recovery holds its read lock at the candidate term.
        int64_t cc_ng_term =
            Sharder::Instance().LeaderOrCandidateTerm(node_group_id_);
        int64_t standby_node_term = Sharder::Instance().StandbyNodeTerm();
        cc_ng_term = std::max(cc_ng_term, standby_node_term);

        assert(cce_addr_ != nullptr);
        if (cce_addr_->Term() != cc_ng_term)
        {
            return false;
        }

        assert(cce_addr_->CceLockPtr() != 0);
        KeyGapLockAndExtraData *lock =
            reinterpret_cast<KeyGapLockAndExtraData *>(cce_addr_->CceLockPtr());
        if (lock->GetCcMap() == nullptr)
        {
            assert(lock->GetCcEntry() == nullptr);
            assert(lock->GetCcPage() == nullptr);
            return false;
        }
        else
        {
            ccm_ = lock->GetCcMap();
        }

        assert(ccm_ != nullptr);
        return true;
    }

    void Reset(const CcEntryAddr *addr,
               uint64_t tx_number,
               int64_t tx_term,
               uint64_t commit_ts,
               uint64_t key_ts,
               uint64_t gap_ts,
               PostReadType post_read_type,
               CcHandlerResult<PostProcessResult> *res)
    {
        TemplatedCcRequest<PostReadCc, PostProcessResult>::Reset(
            nullptr, res, addr->NodeGroupId(), tx_number, tx_term);

        cce_addr_ = addr;
        commit_ts_ = commit_ts;
        key_ts_ = key_ts;
        gap_ts_ = gap_ts;
        post_read_type_ = post_read_type;
        ccm_ = nullptr;
    }

    const CcEntryAddr *CceAddr() const
    {
        return cce_addr_;
    }

    uint64_t CommitTs() const
    {
        return commit_ts_;
    }

    uint64_t KeyTs() const
    {
        return key_ts_;
    }

    uint64_t GapTs() const
    {
        return gap_ts_;
    }

    PostReadType GetPostReadType() const
    {
        return post_read_type_;
    }

private:
    const CcEntryAddr *cce_addr_;
    uint64_t commit_ts_;
    uint64_t key_ts_;
    uint64_t gap_ts_;
    PostReadType post_read_type_;
};

struct ReadCc : public TemplatedCcRequest<ReadCc, ReadKeyResult>
{
public:
    enum BlockType
    {
        NotBlocked,
        BlockByLock,
        // If CcEntry's CommitTs is less than read_ts when do
        // "PkReadCorrespondingSk" or "SnapshotRead", there must be a
        // PostWriteCc request has not done, then, this read should wait until
        // it is completed.
        BlockByPostWrite,
        // Blocked by FetchRecord
        BlockByFetchBaseRecord,
        // Blocked by FetchArchive
        BlockByFetchArchiveRecord
    };
    ReadCc()
        : key_ptr_(nullptr),
          key_str_(nullptr),
          partition_id_(-1),
          rec_(nullptr),
          rec_str_(nullptr),
          ts_(0),
          type_(ReadType::Inside),
          is_for_write_(false)
    {
    }

    ReadCc(const ReadCc &rhs) = delete;
    ReadCc(ReadCc &&rhs) = delete;

    bool ValidTermCheck() override
    {
        int64_t cc_ng_term = -1;
        if (is_in_recovering_)
        {
            cc_ng_term =
                Sharder::Instance().CandidateLeaderTerm(node_group_id_);
        }
        if (cc_ng_term < 0)
        {
            cc_ng_term = Sharder::Instance().LeaderTerm(node_group_id_);
            cc_ng_term =
                std::max(cc_ng_term, Sharder::Instance().StandbyNodeTerm());
        }

        auto &tmp_cce_addr = res_->Value().cce_addr_;
        if (tmp_cce_addr.CceLockPtr() != 0)
        {
            if (tmp_cce_addr.Term() != cc_ng_term)
            {
                return false;
            }

            KeyGapLockAndExtraData *lock =
                reinterpret_cast<KeyGapLockAndExtraData *>(
                    tmp_cce_addr.CceLockPtr());
            if (lock->GetCcMap() == nullptr)
            {
                assert(lock->GetCcEntry() == nullptr);
                assert(lock->GetCcPage() == nullptr);
                return false;
            }
            else
            {
                ccm_ = lock->GetCcMap();
            }

            assert(ccm_ != nullptr);
        }
        else
        {
            if (ng_term_ < 0)
            {
                ng_term_ = cc_ng_term;
            }

            if (cc_ng_term < 0 || cc_ng_term != ng_term_)
            {
                return false;
            }
            else
            {
                return true;
            }
        }

        return true;
    }

    void Reset(const TableName *tn,
               const uint64_t schema_version,
               const TxKey *key,
               uint32_t key_shard_code,
               TxRecord *rec,
               ReadType read_type,
               uint64_t tx_number,
               int64_t tx_term,
               uint64_t ts,
               CcHandlerResult<ReadKeyResult> *res,
               IsolationLevel iso_level,
               CcProtocol protocol,
               bool is_for_write = false,
               bool is_covering_keys = false,
               std::vector<VersionTxRecord> *archives = nullptr,
               bool is_in_recovering = false,
               bool point_read_on_miss = false,
               int32_t partition_id = -1,
               bool abort_if_oom = false)
    {
        uint32_t ng_id = Sharder::Instance().ShardToCcNodeGroup(key_shard_code);
        TemplatedCcRequest<ReadCc, ReadKeyResult>::Reset(
            nullptr, res, ng_id, tx_number, tx_term, protocol, iso_level);

        key_ptr_ = key->KeyPtr();
        key_str_ = nullptr;
        key_shard_code_ = key_shard_code;
        partition_id_ = partition_id;
        rec_ = rec;
        rec_str_ = nullptr;
        ts_ = ts;
        schema_version_ = schema_version;
        type_ = read_type;
        is_for_write_ = is_for_write;
        cce_ptr_ = nullptr;
        archives_ = archives;
        is_local_ = true;
        is_in_recovering_ = is_in_recovering;
        is_covering_keys_ = is_covering_keys;
        point_read_on_cache_miss_ = point_read_on_miss;
        blk_type_ = NotBlocked;
        cache_hit_miss_collected_ = false;

        ccm_ = nullptr;
        if (!res->Value().cce_addr_.Empty())
        {
            table_name_ = nullptr;
        }
        else
        {
            table_name_ = tn;
        }
        abort_if_oom_ = abort_if_oom;
    }

    void Reset(const TableName *tn,
               const uint64_t schema_version,
               const std::string *key_str,
               uint32_t key_shard_code,
               std::string *rec_str,
               ReadType read_type,
               uint64_t tx_number,
               int64_t tx_term,
               uint64_t ts,
               CcHandlerResult<ReadKeyResult> *res,
               IsolationLevel iso_level,
               CcProtocol protocol,
               bool is_for_write = false,
               bool is_covering_keys = false,
               std::vector<VersionTxRecord> *archives = nullptr,
               bool point_read_on_miss = false,
               int32_t partition_id = -1,
               bool abort_if_oom = false)
    {
        uint32_t ng_id = Sharder::Instance().ShardToCcNodeGroup(key_shard_code);
        TemplatedCcRequest<ReadCc, ReadKeyResult>::Reset(
            nullptr, res, ng_id, tx_number, tx_term, protocol, iso_level);

        key_ptr_ = nullptr;
        key_str_ = key_str;
        partition_id_ = partition_id;
        key_shard_code_ = key_shard_code;
        rec_ = nullptr;
        rec_str_ = rec_str;
        ts_ = ts;
        schema_version_ = schema_version;
        type_ = read_type;
        is_for_write_ = is_for_write;
        cce_ptr_ = nullptr;
        archives_ = archives;
        is_local_ = false;
        is_in_recovering_ = false;
        is_covering_keys_ = is_covering_keys;
        point_read_on_cache_miss_ = point_read_on_miss;
        blk_type_ = NotBlocked;
        cache_hit_miss_collected_ = false;

        ccm_ = nullptr;
        if (!res->Value().cce_addr_.Empty())
        {
            table_name_ = nullptr;
        }
        else
        {
            table_name_ = tn;
        }
        abort_if_oom_ = abort_if_oom;
    }

    void Reset(const TableName *tn,
               const uint64_t schema_version,
               const std::string &key_str,
               uint32_t key_shard_code,
               TxRecord *rec,
               ReadType read_type,
               uint64_t tx_number,
               int64_t tx_term,
               uint64_t ts,
               CcHandlerResult<ReadKeyResult> *res,
               IsolationLevel iso_level,
               CcProtocol protocol,
               bool is_for_write = false,
               bool is_covering_keys = false,
               std::vector<VersionTxRecord> *archives = nullptr,
               bool point_read_on_miss = false,
               int32_t partition_id = -1,
               bool abort_if_oom = false)
    {
        uint32_t ng_id = Sharder::Instance().ShardToCcNodeGroup(key_shard_code);
        TemplatedCcRequest<ReadCc, ReadKeyResult>::Reset(
            nullptr, res, ng_id, tx_number, tx_term, protocol, iso_level);

        key_ptr_ = nullptr;
        key_str_ = &key_str;
        key_shard_code_ = key_shard_code;
        partition_id_ = partition_id;
        rec_ = rec;
        rec_str_ = nullptr;
        ts_ = ts;
        schema_version_ = schema_version;
        type_ = read_type;
        is_for_write_ = is_for_write;
        cce_ptr_ = nullptr;
        archives_ = archives;
        is_local_ = true;
        is_in_recovering_ = false;
        is_covering_keys_ = is_covering_keys;
        point_read_on_cache_miss_ = point_read_on_miss;
        blk_type_ = NotBlocked;
        cache_hit_miss_collected_ = false;

        ccm_ = nullptr;
        if (!res->Value().cce_addr_.Empty())
        {
            table_name_ = nullptr;
        }
        else
        {
            table_name_ = tn;
        }
        abort_if_oom_ = abort_if_oom;
    }

    uint32_t KeyShardCode() const
    {
        return key_shard_code_;
    }

    int32_t PartitionId() const
    {
        assert(partition_id_ >= 0);
        return partition_id_;
    }

    const void *Key() const
    {
        return key_ptr_;
    }

    const std::string *KeyBlob() const
    {
        return key_str_;
    }

    TxRecord *Record()
    {
        return rec_;
    }

    std::string *RecordBlob()
    {
        return rec_str_;
    }

    uint64_t ReadTimestamp() const
    {
        return ts_;
    }

    void SetReadTimestamp(uint64_t ts)
    {
        ts_ = ts;
    }

    ReadType Type() const
    {
        return type_;
    }

    bool IsForWrite() const
    {
        return is_for_write_;
    }

    void SetReadType(ReadType type)
    {
        type_ = type;
    }

    void SetCcePtr(LruEntry *ptr)
    {
        cce_ptr_ = ptr;
    }

    LruEntry *CcePtr() const
    {
        return cce_ptr_;
    }

    void SetArchivesPtr(std::vector<VersionTxRecord> *ptr)
    {
        archives_ = ptr;
    }

    std::vector<VersionTxRecord> *ArchivesPtr() const
    {
        return archives_;
    }

    bool IsLocal() const
    {
        return is_local_;
    }

    bool IsInRecovering() const
    {
        return is_in_recovering_;
    }

    bool IsCoveringKeys() const
    {
        return is_covering_keys_;
    }

    bool PointReadOnCacheMiss() const
    {
        return point_read_on_cache_miss_;
    }

    BlockType BlockedBy() const
    {
        return blk_type_;
    }

    void SetBlockType(BlockType blk)
    {
        blk_type_ = blk;
    }

    uint64_t SchemaVersion() const override
    {
        return schema_version_;
    }

    bool CacheHitMissCollected() const
    {
        return cache_hit_miss_collected_;
    }

    void SetCacheHitMissCollected()
    {
        cache_hit_miss_collected_ = true;
    }

    /** @return TxMemoryWaitPolicy() of the transaction's abort_if_oom_. */
    MemoryWait MemoryWaitPolicy() const override
    {
        return TxMemoryWaitPolicy(abort_if_oom_);
    }

private:
    const void *key_ptr_;
    const std::string *key_str_;
    /**
     * @brief The key sharding code shards a key into one of the cores in the tx
     * service. The lower 10 bits of the sharding code are drawn from the lower
     * 10 bits of the hash code of the key. They shard the key into one core
     * given a node. The remaining 22 bits of the sharding code shard the key
     * into one of the nodes of the tx service. When the tx service is hash
     * partitioned, the higher 22 bits represent the cc node group ID. When the
     * tx service is range partitioned, the higher 22 bits represent the range
     * ID.
     *
     */
    uint32_t key_shard_code_;
    int32_t partition_id_{-1};
    TxRecord *rec_;
    std::string *rec_str_;
    uint64_t ts_;
    uint64_t schema_version_;
    ReadType type_;
    bool is_for_write_;
    // The pointer of the cc entry to which this request is directed. The
    // pointer is set, when the request locates the cc entry but is
    // blocked due to conflicts in 2PL. After the request is unblocked and
    // acquires the lock, the request's execution resumes without further lookup
    // of the cc entry.
    // TODO: use lock_ptr_ when we allow the ccentry to move to another memory
    // address
    LruEntry *cce_ptr_{nullptr};
    bool is_local_{true};

    // Is issued in a recovering process
    bool is_in_recovering_{false};
    // Reserved for unique sk read
    bool is_covering_keys_{false};
    bool point_read_on_cache_miss_{false};
    BlockType blk_type_{BlockType::NotBlocked};

    std::vector<VersionTxRecord> *archives_{nullptr};

    // Request will be executed more than once when FetchRecord.
    bool cache_hit_miss_collected_{false};
    bool abort_if_oom_{false};
};

enum struct ScanBlockingType
{
    NoBlocking = 0,
    BlockOnLock,
    BlockOnFuture,
    BlockOnWaitSnapshots,
    BlockOnFetchBucket,
};

struct ScanOpenBatchCc
    : public TemplatedCcRequest<ScanOpenBatchCc, ScanOpenResult>
{
public:
    ScanOpenBatchCc() = default;

    void Reset(const TableName *tn,
               const uint64_t schema_version,
               ScanIndexType type,
               uint32_t ng_id,
               const TxKey *start_key,
               bool inclusive,
               ScanDirection direction,
               uint64_t tx_number,
               const uint64_t ts,
               ScanCache *cache,
               int64_t term,
               CcHandlerResult<ScanOpenResult> *res,
               IsolationLevel iso_level,
               CcProtocol protocol,
               bool is_for_write,
               bool is_delta,
               bool is_covering_keys,
               bool is_require_keys,
               bool is_require_recs,
               bool is_include_floor_cce = false,
               int32_t obj_type = -1,
               const std::string_view &scan_pattern = {})
    {
        TemplatedCcRequest<ScanOpenBatchCc, ScanOpenResult>::Reset(
            tn, res, ng_id, tx_number, term, protocol, iso_level);

        index_type_ = type;
        start_key_ = start_key->KeyPtr();
        inclusive_ = inclusive;
        direct_ = direction;
        ts_ = ts;
        schema_version_ = schema_version;
        scan_cache_ = cache;
        is_for_write_ = is_for_write;
        is_ckpt_delta_ = is_delta;
        is_covering_keys_ = is_covering_keys;
        is_include_floor_cce_ = is_include_floor_cce;
        is_require_keys_ = is_require_keys;
        is_require_recs_ = is_require_recs;
        cce_ptr_ = nullptr;
        cce_ptr_scan_type_ = ScanType::ScanUnknow;
        obj_type_ = obj_type;
        scan_pattern_ = scan_pattern;
    }
    bool ValidTermCheck() override
    {
        bool is_standby_tx = IsStandbyTx(TxTerm());
        int64_t cc_ng_term = -1;
        if (is_standby_tx)
        {
            assert(node_group_id_ == Sharder::Instance().NativeNodeGroup());
            cc_ng_term = Sharder::Instance().StandbyNodeTerm();
        }
        else
        {
            cc_ng_term = Sharder::Instance().LeaderTerm(node_group_id_);
        }

        if (ng_term_ < 0)
        {
            ng_term_ = cc_ng_term;
        }

        if (cc_ng_term < 0 || cc_ng_term != ng_term_)
        {
            return false;
        }
        else
        {
            return true;
        }
    }

    bool IsForWrite() const
    {
        return is_for_write_;
    }

    bool IsCoveringKeys() const
    {
        return is_covering_keys_;
    }

    bool IsRequireKeys() const
    {
        return is_require_keys_;
    }

    bool IsRequireRecs() const
    {
        return is_require_recs_;
    }

    uint64_t ReadTimestamp() const
    {
        return ts_;
    }

    uint64_t SchemaVersion() const override
    {
        return schema_version_;
    }

    void SetCcePtr(LruEntry *ptr)
    {
        cce_ptr_ = ptr;
    }

    LruEntry *CcePtr() const
    {
        return cce_ptr_;
    }

    ScanType CcePtrScanType()
    {
        return cce_ptr_scan_type_;
    }

    void SetCcePtrScanType(ScanType scan_type)
    {
        cce_ptr_scan_type_ = scan_type;
    }

    void SetIsWaitForPostWrite(bool is_wait)
    {
        is_wait_for_post_write_ = is_wait;
    }

    bool IsWaitForPostWrite() const
    {
        return is_wait_for_post_write_;
    }
    int32_t GetRedisObjectType() const
    {
        return obj_type_;
    }
    const std::string_view &GetRedisScanPattern() const
    {
        return scan_pattern_;
    }

private:
    ScanIndexType index_type_{ScanIndexType::Primary};
    const void *start_key_{nullptr};
    bool inclusive_{false};
    ScanDirection direct_{ScanDirection::Forward};
    uint64_t ts_{0};
    uint64_t schema_version_{0};
    ScanCache *scan_cache_{nullptr};
    bool is_for_write_{false};
    bool is_covering_keys_{false};
    bool is_require_keys_{true};
    bool is_require_recs_{true};
    bool is_ckpt_delta_{false};
    // If always include floor_cce in scan result
    bool is_include_floor_cce_{false};
    // Record the scan type of the blocked cce
    ScanType cce_ptr_scan_type_{ScanType::ScanUnknow};

    // The pointer of the cc entry to which this request is directed. The
    // pointer is set, when the request locates the cc entry but is
    // blocked due to conflicts in 2PL. After the request is unblocked and
    // acquires the lock, the request's execution resumes without further lookup
    // of the cc entry.
    // TODO: use lock_ptr_ when we allow the ccentry to move to another memory
    // address
    LruEntry *cce_ptr_{nullptr};

    bool is_wait_for_post_write_{false};
    int32_t obj_type_{-1};
    std::string_view scan_pattern_;

    template <typename KeyT,
              typename ValueT,
              bool VersionedRecord,
              bool RangePartitioned>
    friend class TemplateCcMap;

    template <typename SkT, typename PkT>
    friend class SkCcMap;

    friend class CcMap;

    template <typename KeyT>
    friend class RangeCcMap;

    friend std::ostream &operator<<(std::ostream &outs,
                                    txservice::ScanOpenBatchCc *r);
};

struct ScanNextBatchCc
    : public TemplatedCcRequest<ScanNextBatchCc, ScanNextResult>
{
public:
    static constexpr size_t KvBucketBatchSize = 16;
    static constexpr size_t ScanBatchSize = 128;

    ScanNextBatchCc() = default;

    bool ValidTermCheck() override
    {
        bool is_standby_tx = IsStandbyTx(TxTerm());
        int64_t cc_ng_term = -1;
        if (is_standby_tx)
        {
            assert(node_group_id_ == Sharder::Instance().NativeNodeGroup());
            cc_ng_term = Sharder::Instance().StandbyNodeTerm();
        }
        else
        {
            cc_ng_term = Sharder::Instance().LeaderTerm(node_group_id_);
        }

        if (ng_term_ < 0)
        {
            ng_term_ = cc_ng_term;
        }

        if (cc_ng_term < 0 || cc_ng_term != ng_term_)
        {
            return false;
        }
        else
        {
            return true;
        }
    }

    void Reset(const TableName &table_name,
               const uint32_t &ng_id,
               int64_t ng_term,
               TxNumber tx_number,
               const uint64_t &ts,
               const TxKey &end_key,
               bool end_key_inclusive,
               BucketScanPlan *bucket_scan_plan,
               const std::vector<DataStoreSearchCond> *pushdown_cond,
               int64_t tx_term,
               CcHandlerResult<ScanNextResult> *next_res,
               IsolationLevel iso_level,
               CcProtocol protocol,
               bool is_for_write,
               bool is_delta,
               bool is_covering_keys,
               bool is_require_keys,
               bool is_require_recs,
               int32_t obj_type = -1,
               const std::string_view &scan_pattern = {})
    {
        TemplatedCcRequest<ScanNextBatchCc, ScanNextResult>::Reset(&table_name,
                                                                   next_res,
                                                                   ng_id,
                                                                   tx_number,
                                                                   tx_term,
                                                                   protocol,
                                                                   iso_level);

        parallel_req_ = true;

        ng_term_ = ng_term;  // bucket owner term
        ts_ = ts;
        is_for_write_ = is_for_write;
        is_ckpt_delta_ = is_delta;
        is_covering_keys_ = is_covering_keys;
        is_require_keys_ = is_require_keys;
        is_require_recs_ = is_require_recs;
        ccm_ = nullptr;
        obj_type_ = obj_type;
        scan_pattern_ = scan_pattern;

        end_key_ = end_key.GetShallowCopy();
        end_key_inclusive_ = end_key_inclusive;

        bucket_scan_progress_ =
            bucket_scan_plan->GetBucketScanProgress(node_group_id_);
        assert(bucket_scan_progress_ != nullptr);

        pushdown_cond_ = pushdown_cond;

        unfinished_core_cnt_ = bucket_scan_progress_->size();
        assert(unfinished_core_cnt_ != 0);

        wait_for_fetch_bucket_cnt_.clear();
        blocking_info_.clear();
        for (const auto &[core_id, scan_progress] : *bucket_scan_progress_)
        {
            wait_for_fetch_bucket_cnt_[core_id] = 0;
            auto [iter, inserted] = blocking_info_.try_emplace(core_id);
            iter->second.cce_lock_addr_ = 0;
            iter->second.scan_type_ = ScanType::ScanUnknow;
            iter->second.type_ = ScanBlockingType::NoBlocking;
        }
    }

    bool Execute(CcShard &ccs) override
    {
        if (!ValidTermCheck())
        {
            // Do not modify res_ directly since there could be other cores
            // still working on this cc req.
            return SetError(ccs.core_id_,
                            CcErrorCode::REQUESTED_NODE_NOT_LEADER);
        }

        CcMap *ccm = nullptr;

        // assert(table_name_ != nullptr);
        assert(table_name_->StringView() != empty_sv);
        ccm = ccs.GetCcm(*table_name_, node_group_id_);

        if (ccm == nullptr)
        {
            if (table_name_->Type() == TableType::RangePartition)
            {
                // Get original table name for the range table name
                const TableName base_table_name{
                    table_name_->GetBaseTableNameSV(),
                    TableType::Primary,
                    table_name_->Engine()};
                const CatalogEntry *catalog_entry =
                    ccs.GetCatalog(base_table_name, node_group_id_);
                if (catalog_entry == nullptr)
                {
                    ccs.FetchCatalog(
                        base_table_name, node_group_id_, ng_term_, this);
                    return false;
                }
                if (catalog_entry->schema_ == nullptr)
                {
                    if (catalog_entry->dirty_schema_ == nullptr)
                    {
                        res_->SetError(CcErrorCode::REQUESTED_TABLE_NOT_EXISTS);
                        return true;
                    }
                    else
                    {
                        DLOG(INFO)
                            << "PostWriteAllCc is executing, retry "
                            << catalog_entry->dirty_schema_->GetBaseTableName()
                                   .StringView();
                        ccs.Enqueue(this);
                        return false;
                    }
                }
                TableSchema *table_schema = catalog_entry->schema_.get();

                // The request is toward a special cc map that contains a
                // table's range meta data.
                std::map<TxKey, TableRangeEntry::uptr> *ranges =
                    ccs.GetTableRangesForATable(*table_name_, node_group_id_);
                if (ranges != nullptr)
                {
                    ccs.CreateOrUpdateRangeCcMap(*table_name_,
                                                 table_schema,
                                                 node_group_id_,
                                                 table_schema->Version());
                    ccm = ccs.GetCcm(*table_name_, node_group_id_);
                }
                else
                {
                    // The local node does not contain the table's ranges.
                    // The FetchTableRanges() method will send an async
                    // request toward the data store to fetch the table's
                    // ranges and initializes the table's range cc map.
                    // After fetching is finished, this cc request is
                    // re-enqueued for re-execution.
                    ccs.FetchTableRanges(
                        *table_name_, this, node_group_id_, ng_term_);
                    return false;
                }
            }
            else
            {
                // Find base table name for index table.
                // Fetch/Get Catalog is based on base table name, but Get
                // ccmap is based on the real table name, for example, index
                // should get the corresponding sk_ccmap.
                assert(!table_name_->IsMeta());
                InitCcmResult init_res =
                    ccs.InitCcm(*table_name_, node_group_id_, ng_term_, this);
                if (!init_res.success)
                {
                    // InitCcm failure.
                    // the catalog may need to be fetched from the
                    // KV store, may not exist (payload status = Deleted),
                    // or is currently being modified (write lock acquired).
                    //
                    // In the first case, the requester will be re-enqueued
                    // after FetchCatalog() completes fetching the catalog
                    // from the data store. In the latter cases, the request
                    // is marked as errored.
                    if (init_res.error != CcErrorCode::NO_ERROR)
                    {
                        return SetError(ccs.core_id_, init_res.error);
                    }
                    // The req will be re-enqueued.
                    return false;
                }
                else
                {
                    assert(init_res.schema != nullptr);
                    // InitCcm success.
                    ccm = ccs.GetCcm(*table_name_, node_group_id_);
                }
            }
        }

        assert(ccm != nullptr);
        return ccm->Execute(*this);
    }

    ScanCache *GetLocalMemoryCache(uint32_t shard_code)
    {
        return res_->Value().ccm_scanner_->Cache(shard_code);
    }

    ScanCache *GetLocalKvCache(uint32_t shard_code,
                               uint16_t bucket_id,
                               size_t batch_size)
    {
        return res_->Value().ccm_scanner_->KvCache(
            shard_code, bucket_id, batch_size);
    }

    void SetErrorCode(CcErrorCode err_code)
    {
        CcErrorCode expected = CcErrorCode::NO_ERROR;
        err_.compare_exchange_strong(expected,
                                     err_code,
                                     std::memory_order_relaxed,
                                     std::memory_order_relaxed);
    }

    CcErrorCode ErrorCode()
    {
        return err_.load(std::memory_order_relaxed);
    }

    bool SetFinish(uint16_t core_id)
    {
        if (WaitForFetchBucketCnt(core_id) > 0)
        {
            SetIsWaitForFetchBucket(core_id);
            return false;
        }

        CcErrorCode err_code = err_.load(std::memory_order_relaxed);
        if (err_code == CcErrorCode::NO_ERROR)
        {
            BucketScanProgress &progress = bucket_scan_progress_->at(core_id);
            // Merge data
            uint32_t shard_code = (NodeGroupId() << 10) + core_id;
            auto last_key = res_->Value().ccm_scanner_->Merge(
                shard_code,
                progress.memory_scan_is_finished_,
                progress.scan_buckets_);
            res_->Value().current_scan_plan_->UpdateNodeGroupTerm(
                node_group_id_, ng_term_);
            progress.pause_key_ = last_key.Clone();
            progress.pause_key_inclusive_ = false;
        }

        uint16_t remaining_cnt =
            unfinished_core_cnt_.fetch_sub(1, std::memory_order_acq_rel);
        if (remaining_cnt == 1)
        {
            err_code = err_.load(std::memory_order_relaxed);
            if (err_code == CcErrorCode::NO_ERROR)
            {
                res_->SetFinished();
            }
            else
            {
                res_->SetError(err_code);
            }
        }

        return remaining_cnt == 1;
    }

    bool SetError(uint16_t core_id, CcErrorCode err)
    {
        SetErrorCode(err);

        if (WaitForFetchBucketCnt(core_id) > 0)
        {
            SetIsWaitForFetchBucket(core_id);
            return false;
        }

        return SetFinish(core_id);
    }

    bool IsForWrite() const
    {
        return is_for_write_;
    }

    bool IsCoveringKeys() const
    {
        return is_covering_keys_;
    }

    bool IsRequireKeys() const
    {
        return is_require_keys_;
    }

    bool IsRequireRecs() const
    {
        return is_require_recs_;
    }

    uint64_t ReadTimestamp() const
    {
        return ts_;
    }

    std::pair<uint64_t, uint64_t> BlockingCceLockAddr(uint16_t core_id)
    {
        assert(blocking_info_.count(core_id) > 0);
        ScanBlockingInfo &blocking_info = blocking_info_[core_id];
        return {blocking_info.cce_lock_addr_, blocking_info.end_cce_lock_addr_};
    }

    std::pair<ScanBlockingType, ScanType> BlockingPair(uint16_t core_id)
    {
        assert(blocking_info_.count(core_id) > 0);
        return {blocking_info_[core_id].type_,
                blocking_info_[core_id].scan_type_};
    }

    void SetBlockingInfo(uint16_t core_id,
                         uint64_t cce_lock_addr,
                         uint64_t end_cce_lock_addr,
                         ScanType scan_type,
                         ScanBlockingType blocking_type)
    {
        assert(blocking_info_.count(core_id) > 0);
        blocking_info_[core_id] = {
            cce_lock_addr, end_cce_lock_addr, scan_type, blocking_type};
    }

    int32_t GetRedisObjectType() const
    {
        return obj_type_;
    }

    const std::string_view &GetRedisScanPattern() const
    {
        return scan_pattern_;
    }

    int64_t NodeGroupTerm() const
    {
        return ng_term_;
    }

    size_t WaitForFetchBucketCnt(uint16_t core_id)
    {
        assert(wait_for_fetch_bucket_cnt_.count(core_id) > 0);
        return wait_for_fetch_bucket_cnt_[core_id];
    }

    void DecreaseWaitForFetchBucketCnt(uint16_t core_id)
    {
        assert(wait_for_fetch_bucket_cnt_.count(core_id) > 0);
        wait_for_fetch_bucket_cnt_[core_id]--;
    }

    void IncreaseWaitForFetchBucketCnt(uint16_t core_id)
    {
        assert(wait_for_fetch_bucket_cnt_.count(core_id) > 0);
        wait_for_fetch_bucket_cnt_[core_id]++;
    }

    bool IsWaitForFetchBucket(uint16_t core_id)
    {
        assert(blocking_info_.count(core_id) > 0);
        return blocking_info_[core_id].type_ ==
               ScanBlockingType::BlockOnFetchBucket;
    }

    void SetIsWaitForFetchBucket(uint16_t core_id)
    {
        assert(blocking_info_.count(core_id) > 0);
        blocking_info_[core_id].type_ = ScanBlockingType::BlockOnFetchBucket;
    }

    const TxKey &StartKey(uint16_t core_id)
    {
        assert(bucket_scan_progress_->count(core_id) > 0);
        return bucket_scan_progress_->at(core_id).pause_key_;
    }

    bool StartKeyInlcuisve(uint16_t core_id)
    {
        assert(bucket_scan_progress_->count(core_id) > 0);
        return bucket_scan_progress_->at(core_id).pause_key_inclusive_;
    }

    const TxKey &EndKey()
    {
        return end_key_;
    }

    bool EndKeyInclusive()
    {
        return end_key_inclusive_;
    }

    bool ShardIsDrained(uint16_t core_id)
    {
        return bucket_scan_progress_->at(core_id).AllFinished();
    }

    absl::flat_hash_map<uint16_t, bool> &BucketIds(uint16_t core_id)
    {
        return bucket_scan_progress_->at(core_id).scan_buckets_;
    }

    absl::flat_hash_map<uint16_t, BucketScanProgress> *GetBucketScanProgress()
    {
        return bucket_scan_progress_;
    }

private:
    uint64_t ts_{0};

    bool is_for_write_{false};
    bool is_covering_keys_{false};
    bool is_ckpt_delta_{false};
    bool is_require_keys_{true};
    bool is_require_recs_{true};

    int32_t obj_type_{-1};
    std::string_view scan_pattern_;

    std::atomic<uint16_t> unfinished_core_cnt_{0};
    std::atomic<CcErrorCode> err_{CcErrorCode::NO_ERROR};

    TxKey end_key_;
    bool end_key_inclusive_{false};
    absl::flat_hash_map<uint16_t, BucketScanProgress> *bucket_scan_progress_{
        nullptr};
    const std::vector<DataStoreSearchCond> *pushdown_cond_;

    struct ScanBlockingInfo
    {
        uint64_t cce_lock_addr_;
        uint64_t end_cce_lock_addr_;
        ScanType scan_type_;
        ScanBlockingType type_;
    };

    absl::flat_hash_map<uint16_t, size_t> wait_for_fetch_bucket_cnt_;
    absl::flat_hash_map<uint16_t, ScanBlockingInfo> blocking_info_;

    template <typename KeyT,
              typename ValueT,
              bool VersionedRecord,
              bool RangePartitioned>
    friend class TemplateCcMap;

    template <typename SkT, typename PkT>
    friend class SkCcMap;

    template <typename KeyT>
    friend class RangeCcMap;

    friend std::ostream &operator<<(std::ostream &outs,
                                    txservice::ScanNextBatchCc *r);
};

struct ScanCloseCc : public TemplatedCcRequest<ScanCloseCc, Void>
{
public:
    ScanCloseCc() : alias_(0), key_(nullptr), inclusive_(false)
    {
    }

    ~ScanCloseCc() = default;

    ScanCloseCc(const ScanCloseCc &rhs) = delete;
    ScanCloseCc(ScanCloseCc &&rhs) = delete;

    size_t alias_;
    const TxKey *key_;
    bool inclusive_;
};

struct ScanSliceCc
    : public TemplatedCcRequest<ScanSliceCc, RangeScanSliceResult>
{
public:
    ScanSliceCc()
        : start_key_(nullptr),
          end_key_(nullptr),
          start_key_type_(RangeKeyType::RawPtr),
          end_key_type_(RangeKeyType::RawPtr),
          schema_version_(0)
    {
    }

    ~ScanSliceCc()
    {
        if (start_key_type_ == RangeKeyType::UniquePtr)
        {
            start_key_uptr_.~TxKey();
        }
        if (end_key_type_ == RangeKeyType::UniquePtr)
        {
            end_key_uptr_.~TxKey();
        }
    }

    void Set(const TableName &tbl_name,
             uint64_t schema_version,
             uint32_t range_id,
             uint32_t ng_id,
             int64_t ng_term,
             const TxKey *start_key,
             bool start_inclusive,
             const TxKey *end_key,
             bool end_inclusive,
             uint64_t read_ts,
             TxNumber tx_number,
             int64_t tx_term,
             CcHandlerResult<RangeScanSliceResult> &hd_res,
             IsolationLevel iso_level,
             CcProtocol protocol,
             bool read_for_write,
             bool is_covering_keys,
             bool is_require_keys,
             bool is_require_recs,
             uint32_t prefetch_size)
    {
        assert(hd_res.Value().is_local_);

        TemplatedCcRequest<ScanSliceCc, RangeScanSliceResult>::Reset(
            &tbl_name, &hd_res, ng_id, tx_number, tx_term, protocol, iso_level);

        schema_version_ = schema_version;
        range_id_ = range_id;

        if (start_key_type_ == RangeKeyType::UniquePtr)
        {
            start_key_uptr_.~TxKey();
        }
        start_key_ = start_key != nullptr ? start_key->KeyPtr() : nullptr;
        start_key_type_ = RangeKeyType::RawPtr;
        start_inclusive_ = start_inclusive;

        if (end_key_type_ == RangeKeyType::UniquePtr)
        {
            end_key_uptr_.~TxKey();
        }
        end_key_ = end_key != nullptr ? end_key->KeyPtr() : nullptr;
        end_key_type_ = RangeKeyType::RawPtr;
        end_inclusive_ = end_inclusive;

        direction_ = hd_res.Value().ccm_scanner_->Direction();
        ts_ = read_ts;
        cc_ng_term_ = ng_term;
        read_for_write_ = read_for_write;
        is_covering_keys_ = is_covering_keys;
        is_require_keys_ = is_require_keys;
        is_require_recs_ = is_require_recs;

        range_slice_id_.Reset();
        last_pinned_slice_ = nullptr;
        prefetch_size_ = prefetch_size;
        err_ = CcErrorCode::NO_ERROR;
        cache_hit_miss_collected_ = false;
        blocking_info_.Reset();
    }

    void Set(const TableName &tbl_name,
             uint64_t schema_version,
             uint32_t range_id,
             uint32_t ng_id,
             int64_t ng_term,
             const std::string *start_key_str,
             bool start_inclusive,
             const std::string *end_key_str,
             bool end_inclusive,
             ScanDirection direction,
             uint64_t read_ts,
             TxNumber tx_number,
             int64_t tx_term,
             CcHandlerResult<RangeScanSliceResult> &hd_res,
             IsolationLevel iso_level,
             CcProtocol protocol,
             bool read_for_write,
             bool is_covering_keys,
             bool is_require_keys,
             bool is_require_recs,
             uint32_t prefetch_size)
    {
        assert(!hd_res.Value().is_local_);

        TemplatedCcRequest<ScanSliceCc, RangeScanSliceResult>::Reset(
            &tbl_name, &hd_res, ng_id, tx_number, tx_term, protocol, iso_level);

        schema_version_ = schema_version;
        range_id_ = range_id;

        if (start_key_type_ == RangeKeyType::UniquePtr)
        {
            start_key_uptr_.~TxKey();
        }
        start_key_str_ = start_key_str;
        start_key_type_ = RangeKeyType::Binary;
        start_inclusive_ = start_inclusive;

        if (end_key_type_ == RangeKeyType::UniquePtr)
        {
            end_key_uptr_.~TxKey();
        }
        end_key_str_ = end_key_str;
        end_key_type_ = RangeKeyType::Binary;
        end_inclusive_ = end_inclusive;

        direction_ = direction;
        ts_ = read_ts;
        cc_ng_term_ = ng_term;
        read_for_write_ = read_for_write;
        is_covering_keys_ = is_covering_keys;
        is_require_keys_ = is_require_keys;
        is_require_recs_ = is_require_recs;
        prefetch_size_ = prefetch_size;

        range_slice_id_.Reset();
        last_pinned_slice_ = nullptr;
        err_ = CcErrorCode::NO_ERROR;
        cache_hit_miss_collected_ = false;
        blocking_info_.Reset();
    }

    bool Execute(CcShard &ccs) override
    {
        if (!ValidTermCheck())
        {
            // Do not modify res_ directly since there could be other cores
            // still working on this cc req.
            SetError(CcErrorCode::REQUESTED_NODE_NOT_LEADER);
            return true;
        }

        CcMap *ccm = nullptr;

        if (parallel_req_ || ccm_ == nullptr)
        {
            // assert(table_name_ != nullptr);
            assert(table_name_->StringView() != empty_sv);
            ccm = ccs.GetCcm(*table_name_, node_group_id_);

            if (ccm == nullptr)
            {
                // Find base table name for index table.
                // Fetch/Get Catalog is based on base table name, but Get
                // ccmap is based on the real table name, for example, index
                // should get the corresponding sk_ccmap.
                assert(!table_name_->IsMeta());
                InitCcmResult init_res =
                    ccs.InitCcm(*table_name_, node_group_id_, ng_term_, this);
                if (!init_res.success)
                {
                    // InitCcm failure.
                    // the catalog may need to be fetched from the
                    // KV store, may not exist (payload status = Deleted),
                    // or is currently being modified (write lock acquired).
                    //
                    // In the first case, the requester will be re-enqueued
                    // after FetchCatalog() completes fetching the catalog
                    // from the data store. In the latter cases, the request
                    // is marked as errored.
                    if (init_res.error != CcErrorCode::NO_ERROR)
                    {
                        SetError(init_res.error);
                        return true;
                    }
                    // The req will be re-enqueued.
                    return false;
                }

                assert(init_res.schema != nullptr);
                ccm = ccs.GetCcm(*table_name_, node_group_id_);
            }
            if (!parallel_req_)
            {
                ccm_ = ccm;
            }
            assert(ccm != nullptr);
            return ccm->Execute(*this);
        }
        else
        {
            // non parallel request which is executed again, e.g. initial
            // execution blocked by lock.
            assert(ccm_ != nullptr);
            return ccm_->Execute(*this);
        }
    }

    void AbortCcRequest(CcErrorCode err_code) override
    {
        SetError(err_code);
        // If the request has pinned any slice, unpin it.
        if (range_slice_id_.Range() != nullptr)
        {
            UnpinSlices();
        }
        Free();
    }

    bool IsLocal() const
    {
        return start_key_type_ == RangeKeyType::RawPtr;
    }

    uint32_t RangeId() const
    {
        return range_id_;
    }

    int64_t RangeCcNgTerm() const
    {
        return cc_ng_term_;
    }

    /**
     * @brief Set the term of the cc node group where the range resides. The
     * method is used by the first scan of the range to notify the sender the
     * range's hosting cc ng's term. The remaining scans in the range are
     * expected to observe the same term, as they rely on pointer stability to
     * resume a scan where last scan batch stops.
     *
     * @param cc_ng_term
     */
    void SetRangeCcNgTerm(int64_t cc_ng_term)
    {
        assert(cc_ng_term_ < 0 || cc_ng_term_ == cc_ng_term);
        cc_ng_term_ = cc_ng_term;

        if (IsLocal())
        {
            res_->Value().ccm_scanner_->SetPartitionNgTerm(cc_ng_term);
        }
    }

    const void *StartKey() const
    {
        switch (start_key_type_)
        {
        case RangeKeyType::RawPtr:
            return start_key_;
        case RangeKeyType::Binary:
            return nullptr;
        case RangeKeyType::UniquePtr:
            return start_key_uptr_.KeyPtr();
        default:
            return nullptr;
        }
    }

    const void *EndKey() const
    {
        switch (end_key_type_)
        {
        case RangeKeyType::RawPtr:
            return end_key_;
        case RangeKeyType::Binary:
            return nullptr;
        case RangeKeyType::UniquePtr:
            return end_key_uptr_.KeyPtr();
        default:
            return nullptr;
        }
    }

    const std::string *StartKeyStr() const
    {
        return start_key_type_ == RangeKeyType::Binary ? start_key_str_
                                                       : nullptr;
    }

    const std::string *EndKeyStr() const
    {
        return end_key_type_ == RangeKeyType::Binary ? end_key_str_ : nullptr;
    }

    void SetStartKey(TxKey start_key)
    {
        if (start_key_type_ == RangeKeyType::UniquePtr)
        {
            start_key_uptr_ = std::move(start_key);
        }
        else
        {
            start_key_type_ = RangeKeyType::UniquePtr;
            // Clears the ownership bit, so that the following move assignment
            // does not accidentally trigger de-allocation.
            start_key_uptr_.Release();
            start_key_uptr_ = std::move(start_key);
        }
    }

    void SetEndKey(TxKey end_key)
    {
        if (end_key_type_ == RangeKeyType::UniquePtr)
        {
            end_key_uptr_ = std::move(end_key);
        }
        else
        {
            end_key_type_ = RangeKeyType::UniquePtr;
            end_key_uptr_.Release();
            // Clears the ownership bit, so that the following move assignment
            // does not accidentally trigger de-allocation.
            end_key_uptr_ = std::move(end_key);
        }
    }

    bool StartInclusive() const
    {
        return start_inclusive_;
    }

    bool EndInclusive() const
    {
        return end_inclusive_;
    }

    ScanDirection Direction() const
    {
        return direction_;
    }

    uint64_t ReadTimestamp() const
    {
        return ts_;
    }

    ScanCache *GetLocalScanCache()
    {
        assert(IsLocal());
        return res_->Value().ccm_scanner_->Cache(0);
    }

    RemoteScanSliceCache *GetRemoteScanCache()
    {
        assert(!IsLocal());
        RangeScanSliceResult &slice_result = res_->Value();
        assert(slice_result.remote_scan_caches_ != nullptr);
        return slice_result.remote_scan_caches_;
    }

    CcScanner *GetLocalScanner()
    {
        return IsLocal() ? res_->Value().ccm_scanner_ : nullptr;
    }

    uint64_t BlockingCceLockAddr() const
    {
        return blocking_info_.cce_lock_addr_;
    }

    std::pair<ScanBlockingType, ScanType> BlockingPair() const
    {
        return {blocking_info_.type_, blocking_info_.scan_type_};
    }

    void SetBlockingInfo(uint64_t cce_lock_addr,
                         ScanType scan_type,
                         ScanBlockingType blocking_type)
    {
        blocking_info_.cce_lock_addr_ = cce_lock_addr;
        blocking_info_.scan_type_ = scan_type;
        blocking_info_.type_ = blocking_type;
    }

    void SetPriorCceLockAddr(uint64_t addr)
    {
        blocking_info_.cce_lock_addr_ = addr;
        blocking_info_.scan_type_ = ScanType::ScanUnknow;
        blocking_info_.type_ = ScanBlockingType::NoBlocking;
    }

    /**
     * @brief Notifies the scan slice request that the scan at the calling core
     * has finished.
     *
     */
    void SetFinish()
    {
        if (err_ == CcErrorCode::NO_ERROR)
        {
            res_->SetFinished();
        }
        else
        {
            res_->SetError(err_);
        }
    }

    void SetError(CcErrorCode err)
    {
        if (err_ == CcErrorCode::NO_ERROR)
        {
            err_ = err;
        }

        res_->SetError(err_);
    }

    void DeferSetError(CcErrorCode err)
    {
        if (err_ == CcErrorCode::NO_ERROR)
        {
            err_ = err;
        }
    }

    CcErrorCode GetError() const
    {
        return err_;
    }

    bool IsForWrite() const
    {
        return read_for_write_;
    }

    const RangeSliceId &SliceId() const
    {
        return range_slice_id_;
    }

    bool IsCoveringKeys() const
    {
        return is_covering_keys_;
    }

    bool IsRequireKeys() const
    {
        return is_require_keys_;
    }

    bool IsRequireRecords() const
    {
        return is_require_recs_;
    }

    /**
     * @brief Returns the number of slices to prefetch when loading a cache-miss
     * slice.
     *
     * @return uint32_t Number of slices to prefetch
     */
    uint32_t PrefetchSize() const
    {
        return prefetch_size_;
    }

    void PinSlices(const RangeSliceId &slice, const StoreSlice *last_slice)
    {
        range_slice_id_ = slice;
        last_pinned_slice_ = last_slice;
    }

    const StoreSlice *LastPinnedSlice() const
    {
        return last_pinned_slice_;
    }

    void UnpinSlices()
    {
        range_slice_id_.Range()->BatchUnpinSlices(
            range_slice_id_.Slice(),
            last_pinned_slice_,
            direction_ == ScanDirection::Forward);
    }

    uint64_t SchemaVersion() const override
    {
        return schema_version_;
    }

    bool CacheHitMissCollected() const
    {
        return cache_hit_miss_collected_;
    }

    void SetCacheHitMissCollected()
    {
        cache_hit_miss_collected_ = true;
    }

    bool IsWaitForSnapshot() const
    {
        return blocking_info_.type_ == ScanBlockingType::BlockOnWaitSnapshots;
    }

    void SetIsWaitForSnapshot()
    {
        blocking_info_.type_ = ScanBlockingType::BlockOnWaitSnapshots;
    }

    size_t WaitForSnapshotCnt() const
    {
        return wait_for_snapshot_cnt_;
    }

    void DecreaseWaitForSnapshotCnt()
    {
        assert(wait_for_snapshot_cnt_ > 0);
        wait_for_snapshot_cnt_--;
    }

    void IncreaseWaitForSnapshotCnt()
    {
        wait_for_snapshot_cnt_++;
    }

    /**
     * @brief A slice scan always fails fast.
     *
     * The scan takes a read lock on each range before scanning its first
     * slice and keeps it while it scans the rest (TransactionExecution's
     * ScanNextOperation handling), so it always holds one. The request never
     * parks for memory itself; the policy applies when a slice load it waits
     * on runs out of memory, and the scan then fails instead of retrying the
     * load while it still holds the range read lock.
     * @return MemoryWait::kFailFast.
     */
    MemoryWait MemoryWaitPolicy() const override
    {
        return MemoryWait::kFailFast;
    }

private:
    enum struct RangeKeyType : uint8_t
    {
        RawPtr,
        Binary,
        UniquePtr
    };

    union
    {
        const void *start_key_;
        const std::string *start_key_str_;
        TxKey start_key_uptr_;
    };

    union
    {
        const void *end_key_;
        const std::string *end_key_str_;
        TxKey end_key_uptr_;
    };

    RangeKeyType start_key_type_;
    RangeKeyType end_key_type_;
    uint64_t schema_version_;
    bool start_inclusive_{false};
    bool end_inclusive_{false};

    ScanDirection direction_{ScanDirection::Forward};
    /**
     * @brief Number of slices to prefetch when a cache-miss slice is loaded.
     *
     */
    uint32_t prefetch_size_{0};
    bool read_for_write_{false};
    bool is_covering_keys_{false};

    /**
     * For select count(*), we can skip copying keys and vals. We can
     * skip merge-sort.
     */
    bool is_require_keys_{true};
    bool is_require_recs_{true};

    uint32_t range_id_{0};

    CcErrorCode err_{CcErrorCode::NO_ERROR};

    uint64_t ts_{0};

    const StoreSlice *last_pinned_slice_{nullptr};

    int64_t cc_ng_term_{-1};

    struct ScanBlockingInfo
    {
        void Reset()
        {
            cce_lock_addr_ = 0;
            scan_type_ = ScanType::ScanUnknow;
            type_ = ScanBlockingType::NoBlocking;
        }

        uint64_t cce_lock_addr_{0};
        ScanType scan_type_{ScanType::ScanUnknow};
        ScanBlockingType type_{ScanBlockingType::NoBlocking};
    };
    ScanBlockingInfo blocking_info_;

    size_t wait_for_snapshot_cnt_{0};

    RangeSliceId range_slice_id_;

    // Request will be executed more than once.
    bool cache_hit_miss_collected_{false};
};

struct CkptTsCc : public CcRequestBase
{
public:
    CkptTsCc(size_t shard_cnt, NodeGroupId ng_id)
        : ckpt_ts_(UINT64_MAX), unfinish_cnt_(shard_cnt), cc_ng_id_(ng_id)
    {
        for (size_t i = 0; i < unfinish_cnt_; i++)
        {
            memory_allocated_vec_.emplace_back(0);
            memory_committed_vec_.emplace_back(0);
            heap_full_vec_.emplace_back(0);
            standby_msg_seq_id_vec_.emplace_back(0);
            total_key_cnt_vec_.emplace_back(0);
            dirty_key_cnt_vec_.emplace_back(0);
            pinning_txn_vec_.emplace_back(0);
            pinning_wlock_ts_vec_.emplace_back(UINT64_MAX);
        }
    }

    CkptTsCc() = delete;
    CkptTsCc(const CkptTsCc &) = delete;
    CkptTsCc(CkptTsCc &&) = delete;

    bool Execute(CcShard &ccs) override
    {
        uint64_t tx_min_ts = 0;
        if (Sharder::Instance().StandbyNodeTerm() > 0)
        {
            tx_min_ts = ccs.MinLastStandbyConsistentTs();
        }
        else
        {
            tx_min_ts =
                ccs.ActiveTxMinTs(cc_ng_id_,
                                  &pinning_txn_vec_[ccs.LocalCoreId()],
                                  &pinning_wlock_ts_vec_[ccs.LocalCoreId()]);
            standby_msg_seq_id_vec_[ccs.core_id_] =
                ccs.NextStandbyMessageSequence() - 1;
            if (ccs.core_id_ == 0)
            {
                subscribed_node_ids_ = ccs.GetSubscribedStandbys();
            }
        }

        int64_t allocated, committed;
        bool full = ccs.GetShardHeap()->Full(&allocated, &committed);

        uint64_t old_val = ckpt_ts_.load(std::memory_order_relaxed);
        if (old_val > tx_min_ts)
        {
            while (!ckpt_ts_.compare_exchange_weak(
                       old_val, tx_min_ts, std::memory_order_acq_rel) &&
                   old_val > tx_min_ts)
                ;
        }
        memory_allocated_vec_[ccs.LocalCoreId()] = allocated;
        memory_committed_vec_[ccs.LocalCoreId()] = committed;
        heap_full_vec_[ccs.LocalCoreId()] = full ? 1 : 0;
        auto [total_keys, dirty_keys] = ccs.GetDataKeyStats();
        total_key_cnt_vec_[ccs.LocalCoreId()] = total_keys;
        dirty_key_cnt_vec_[ccs.LocalCoreId()] = dirty_keys;

        unfinish_cnt_.fetch_sub(1, std::memory_order_acq_rel);

        // return false since CkptTsCc is not reused and does not need to
        // call CcRequestBase::Free
        return false;
    }

    void Wait();

    uint64_t GetCkptTs() const
    {
        return ckpt_ts_.load(std::memory_order_relaxed);
    }

    struct PinningTxInfo
    {
        TxNumber txn_{0};
        uint64_t wlock_ts_{UINT64_MAX};
        uint16_t core_id_{0};
    };

    /**
     * @brief The write-lock-holding tx that determined the node group's
     * checkpoint timestamp, i.e. the tx with the minimum wlock_ts (latest
     * write-lock time) across all shards. txn_ == 0 when no such tx exists (the
     * checkpoint ts came from the clock).
     */
    PinningTxInfo GetPinningTx() const
    {
        PinningTxInfo info;
        for (size_t core = 0; core < pinning_wlock_ts_vec_.size(); ++core)
        {
            if (pinning_txn_vec_[core] != 0 &&
                pinning_wlock_ts_vec_[core] < info.wlock_ts_)
            {
                info.txn_ = pinning_txn_vec_[core];
                info.wlock_ts_ = pinning_wlock_ts_vec_[core];
                info.core_id_ = static_cast<uint16_t>(core);
            }
        }
        return info;
    }

    uint64_t GetMemUsage() const
    {
        uint64_t total_usage = 0;
        for (uint64_t shard_usage : memory_allocated_vec_)
        {
            total_usage += shard_usage;
        }
        // return in kb
        return total_usage / 1024;
    }

    /**
     * @brief The keys, over all shards and node groups, that have changed since
     * they were last written to the data store.
     * @return Their number when the shards executed the request.
     */
    uint64_t DirtyKeys() const
    {
        uint64_t dirty_keys = 0;
        for (size_t shard_dirty_keys : dirty_key_cnt_vec_)
        {
            dirty_keys += shard_dirty_keys;
        }
        return dirty_keys;
    }

    uint64_t GetMemCommited() const
    {
        uint64_t total_cmt = 0;
        for (uint64_t shard_cmt : memory_committed_vec_)
        {
            total_cmt += shard_cmt;
        }
        // return in kb
        return total_cmt / 1024;
    }

    std::vector<uint64_t> GetStandbySequenceIds() const
    {
        return standby_msg_seq_id_vec_;
    }

    void ShardMemoryUsageReport()
    {
        for (uint16_t core_id = 0; core_id < memory_allocated_vec_.size();
             core_id++)
        {
            uint64_t &allocated = memory_allocated_vec_[core_id];
            uint64_t &committed = memory_committed_vec_[core_id];
            bool heap_full = heap_full_vec_[core_id] != 0;
            size_t total_keys = total_key_cnt_vec_[core_id];
            size_t dirty_keys = dirty_key_cnt_vec_[core_id];
            double dirty_ratio = total_keys == 0
                                     ? 0.0
                                     : static_cast<double>(dirty_keys) /
                                           static_cast<double>(total_keys);

            LOG(INFO) << "ccs " << core_id << " memory usage report, committed "
                      << committed << ", allocated " << allocated
                      << ", frag ratio " << std::setprecision(2)
                      << 100 * (static_cast<float>(committed - allocated) /
                                committed)
                      << " , heap full: " << heap_full
                      << ", dirty key ratio: " << std::setprecision(4)
                      << dirty_ratio << " (" << dirty_keys << "/" << total_keys
                      << ")";
        }
    }

    void UpdateStandbyConsistentTs()
    {
        if (subscribed_node_ids_.empty())
        {
            return;
        }
        int64_t ng_term = Sharder::Instance().LeaderTerm(cc_ng_id_);
        if (ng_term < 0)
        {
            return;
        }
        brpc::Controller cntl;
        remote::UpdateStandbyConsistentTsRequest req;
        remote::UpdateStandbyConsistentTsResponse resp;
        req.set_ng_term(ng_term);
        req.set_node_group_id(cc_ng_id_);
        req.set_consistent_ts(ckpt_ts_);
        for (uint64_t seq_id : standby_msg_seq_id_vec_)
        {
            req.add_seq_ids(seq_id);
        }
        for (uint32_t node_id : subscribed_node_ids_)
        {
            auto channel = Sharder::Instance().GetCcNodeServiceChannel(node_id);
            if (channel)
            {
                remote::CcRpcService_Stub stub(channel.get());
                cntl.Reset();
                cntl.set_timeout_ms(500);
                resp.Clear();

                // We don't care about response
                stub.UpdateStandbyConsistentTs(&cntl, &req, &resp, nullptr);
            }
        }
    }

private:
    std::atomic<uint64_t> ckpt_ts_;
    std::atomic<size_t> unfinish_cnt_;
    std::vector<uint64_t> memory_allocated_vec_;
    std::vector<uint64_t> memory_committed_vec_;
    std::vector<size_t> total_key_cnt_vec_;
    std::vector<size_t> dirty_key_cnt_vec_;
    std::vector<uint64_t> standby_msg_seq_id_vec_;
    std::vector<uint32_t> subscribed_node_ids_;
    std::vector<int8_t> heap_full_vec_;
    /**
     * @brief Per-shard tx (and, in pinning_wlock_ts_vec_, its latest
     * write-lock ts) that produced the shard's minimum in ActiveTxMinTs.
     * 0 / UINT64_MAX when no tx in the shard holds the checkpoint back. Only
     * filled on the leader path.
     */
    std::vector<TxNumber> pinning_txn_vec_;
    std::vector<uint64_t> pinning_wlock_ts_vec_;
    NodeGroupId cc_ng_id_;
};

struct ActiveTxMaxTsCc : public CcRequestBase
{
public:
    ActiveTxMaxTsCc(size_t shard_cnt, NodeGroupId ng_id)
        : active_tx_max_ts_(0), unfinish_cnt_(shard_cnt), cc_ng_id_(ng_id)
    {
    }

    ActiveTxMaxTsCc() = delete;
    ActiveTxMaxTsCc(const ActiveTxMaxTsCc &) = delete;
    ActiveTxMaxTsCc(ActiveTxMaxTsCc &&) = delete;

    bool Execute(CcShard &ccs) override
    {
        uint64_t shard_active_tx_max_ts = ccs.ActiveTxMaxTs(cc_ng_id_);

        uint64_t old_val = active_tx_max_ts_.load(std::memory_order_relaxed);
        while (old_val < shard_active_tx_max_ts &&
               !active_tx_max_ts_.compare_exchange_weak(
                   old_val, shard_active_tx_max_ts, std::memory_order_acq_rel))
            ;

        unfinish_cnt_.fetch_sub(1, std::memory_order_acq_rel);

        // return false since ActiveTxMaxTsCc is not reused and does not need
        // to call CcRequestBase::Free
        return false;
    }

    void Wait();

    uint64_t GetActiveTxMaxTs() const
    {
        return active_tx_max_ts_.load(std::memory_order_relaxed);
    }

private:
    std::atomic<uint64_t> active_tx_max_ts_;
    std::atomic<size_t> unfinish_cnt_;
    NodeGroupId cc_ng_id_;
};

struct ProcessRemoteScanRespCc : public CcRequestBase
{
public:
    static constexpr size_t SCAN_BATCH_SIZE = 256;

    ProcessRemoteScanRespCc() = default;

    void Reset(remote::CcStreamReceiver *receiver,
               std::unique_ptr<remote::ScanSliceResponse> resp_msg,
               CcHandlerResult<RangeScanSliceResult> *hd_res)
    {
        receiver_ = receiver;
        resp_msg_ = std::move(resp_msg);
        hd_res_ = hd_res;
        cur_tuple_idx_ = 0;
        key_offset_ = 0;
        rec_offset_ = 0;
    }

    ProcessRemoteScanRespCc(const ProcessRemoteScanRespCc &) = delete;
    ProcessRemoteScanRespCc &operator=(const ProcessRemoteScanRespCc &) =
        delete;

    bool Execute(CcShard &ccs) override
    {
        size_t scan_cnt = 0;

        do
        {
            uint32_t remote_core_idx = resp_msg_->core_id();
            const uint64_t *key_ts_ptr =
                (const uint64_t *) resp_msg_->key_ts().data();

            const uint64_t *gap_ts_ptr =
                (const uint64_t *) resp_msg_->gap_ts().data();

            const uint64_t *term_ptr =
                (const uint64_t *) resp_msg_->term().data();

            const uint64_t *cce_lock_ptr_ptr =
                (const uint64_t *) resp_msg_->cce_lock_ptr().data();

            const remote::RecordStatusType *rec_status_ptr =
                (const remote::RecordStatusType *) resp_msg_->rec_status()
                    .data();

            RangeScanSliceResult &scan_slice_result = hd_res_->Value();
            CcScanner &range_scanner = *scan_slice_result.ccm_scanner_;
            ScanCache *shard_cache = range_scanner.Cache(0);

            size_t tuple_cnt = TupleCnt();

            for (; cur_tuple_idx_ < tuple_cnt && scan_cnt < SCAN_BATCH_SIZE;
                 ++cur_tuple_idx_, ++scan_cnt)
            {
                RecordStatus rec_status =
                    remote::ToLocalType::ConvertRecordStatusType(
                        rec_status_ptr[cur_tuple_idx_]);

                shard_cache->AddScanTuple(resp_msg_->keys(),
                                          key_offset_,
                                          key_ts_ptr[cur_tuple_idx_],
                                          resp_msg_->records(),
                                          rec_offset_,
                                          rec_status,
                                          -1,
                                          gap_ts_ptr[cur_tuple_idx_],
                                          cce_lock_ptr_ptr[cur_tuple_idx_],
                                          term_ptr[cur_tuple_idx_],
                                          remote_core_idx,
                                          scan_slice_result.cc_ng_id_,
                                          true);
            }

            if (cur_tuple_idx_ == tuple_cnt)
            {
                // No more data
                SetFinished();
                return true;
            }

            //  To avoid blocking other request for a long time, we only process
            // ScanBatchSize number of data in each round.
        } while (scan_cnt < SCAN_BATCH_SIZE);

        // Put this request to CcQueue again.
        ccs.Enqueue(this);
        return false;
    }

    void SetFinished()
    {
        if (resp_msg_->error_code() != 0)
        {
            hd_res_->SetError(remote::ToLocalType::ConvertCcErrorCode(
                resp_msg_->error_code()));
        }
        else
        {
            hd_res_->SetFinished();
        }

        TransactionExecution *txm =
            reinterpret_cast<TransactionExecution *>(resp_msg_->txm_addr());
        txm->ReleaseSharedForwardLatch();

        // Recycle message
        receiver_->RecycleScanSliceResp(std::move(resp_msg_));
    }

private:
    size_t TupleCnt() const
    {
        const char *tuple_cnt_info = resp_msg_->tuple_cnt().data();
        return *(reinterpret_cast<const size_t *>(tuple_cnt_info));
    }

    remote::CcStreamReceiver *receiver_{nullptr};
    std::unique_ptr<remote::ScanSliceResponse> resp_msg_{nullptr};
    // current_tuple_idx}.
    size_t cur_tuple_idx_;

    // We need to store key/rec offset so that we could restart from pause
    // point.
    size_t key_offset_;
    size_t rec_offset_;

    // Next remote core idx we need to process.
    std::atomic<size_t> next_remote_core_idx_{0};
    CcHandlerResult<RangeScanSliceResult> *hd_res_{nullptr};
};

struct DefragShardHeapCc : public CcRequestBase
{
public:
    DefragShardHeapCc() = delete;
    ~DefragShardHeapCc() = default;

    DefragShardHeapCc(CcShardHeap *heap, size_t scan_batch_size)
        : heap_(heap),
          scan_batch_size_(scan_batch_size),
          node_groups_(),
          tables_()
    {
    }

    DefragShardHeapCc(const DefragShardHeapCc &other) = delete;

    DefragShardHeapCc(DefragShardHeapCc &&other)
        : scan_batch_size_(other.scan_batch_size_),
          node_groups_(std::move(other.node_groups_)),
          tables_(std::move(other.tables_)),
          err_(other.err_),
          current_node_group_idx_(other.current_node_group_idx_),
          current_table_idx_(other.current_table_idx_),
          pause_pos_(std::move(other.pause_pos_)),
          defrag_cnt_(other.defrag_cnt_),
          lock_cnt_(other.lock_cnt_),
          kv_load_cnt_(other.kv_load_cnt_),
          ckpt_cnt_(other.ckpt_cnt_),
          non_frag_cnt_(other.non_frag_cnt_),
          total_cnt_(other.total_cnt_),
          ccmp_key_defraged_(other.ccmp_key_defraged_),
          run_count_(other.run_count_)
    {
    }

    void Reset(std::vector<std::pair<uint32_t, int64_t>> node_groups)
    {
        assert(node_groups.size() > 0);
        node_groups_ = std::move(node_groups);
        current_node_group_idx_ = 0;
        current_table_idx_ = -1;
        err_ = CcErrorCode::NO_ERROR;

        tables_.clear();
        pause_pos_ = {TxKey(), false};
        defrag_cnt_ = 0;
        lock_cnt_ = 0;
        kv_load_cnt_ = 0;
        ckpt_cnt_ = 0;
        non_frag_cnt_ = 0;
        total_cnt_ = 0;
        ccmp_key_defraged_ = false;
        run_count_ = 0;
    }

    bool Execute(CcShard &ccs) override
    {
        assert(ccs.GetShardHeapThreadId() == mi_thread_id());
        run_count_++;
        if (run_count_ % 20 == 0 && !heap_->Full())
        {
            // Dequeue a batch ccrequests from wait list if heap is not full
            // anymore every 20 scan batch
            ccs.DequeueWaitListAfterMemoryFree();
        }

        if (static_cast<size_t>(current_node_group_idx_) < node_groups_.size())
        {
            auto &[current_node_group_id, current_node_group_term] =
                node_groups_[current_node_group_idx_];

            // check leader term of current node group
            int64_t cc_ng_term =
                Sharder::Instance().LeaderTerm(current_node_group_id);
            if (cc_ng_term < 0 || cc_ng_term != current_node_group_term)
            {
                // move to process next node group if term not matched
                tables_.clear();
                current_table_idx_ = -1;
                current_node_group_idx_++;
                ccs.Enqueue(this);
                return false;
            }

            // init tables for current node group
            if (current_table_idx_ == -1)
            {
                std::unordered_map<TableName, bool> tables =
                    ccs.GetCatalogTableNameSnapshot(current_node_group_id);
                for (auto &table : tables)
                {
                    if (table.first.IsMeta())
                    {
                        continue;
                    }
                    tables_.push_back(table.first);
                    // also need to defrag range cc map
                    TableName range_table_name{table.first.String(),
                                               TableType::RangePartition,
                                               table.first.Engine()};
                    tables_.push_back(std::move(range_table_name));
                }
                current_table_idx_ = 0;
            }
        }
        else
        {
            // this is the end of the defrag heap cc scan
            heap_->SetDefragHeapCcOnFly(false);
            // deque cc request in wait list after defragmentation
            ccs.DequeueWaitListAfterMemoryFree(true);

            int64_t allocated, committed;
            mi_thread_stats(&allocated, &committed);
            LOG(INFO) << "Memory state after defragmentation in ccs "
                      << ccs.core_id_
                      << ", total comitted memory: " << committed
                      << ", actual used memory " << allocated << ", frag ratio "
                      << std::setprecision(2)
                      << 100 * (static_cast<float>(committed - allocated) /
                                committed);
            assert(ccs.GetShardHeapThreadId() == mi_thread_id());
            return false;
        }

        // if current table is drain, then move to next table
        if (IsCurrentTableDrained())
        {
            if (static_cast<size_t>(current_table_idx_) < tables_.size())
            {
                if (total_cnt_ > 0)
                {
                    float defrag_ratio =
                        static_cast<float>(defrag_cnt_) / total_cnt_;
                    DLOG(INFO) << "Defragmentation table "
                               << tables_.at(current_table_idx_).String()
                               << " table type: "
                               << static_cast<int>(
                                      tables_.at(current_table_idx_).Type())
                               << " ngid: "
                               << node_groups_[current_node_group_idx_].first
                               << " finished on core " << ccs.core_id_
                               << ", defrag count: " << defrag_cnt_
                               << ", lock count: " << lock_cnt_
                               << ", ckpt count: " << ckpt_cnt_
                               << ", kv load count: " << kv_load_cnt_
                               << ", non frag count: " << non_frag_cnt_
                               << ", total count: " << total_cnt_
                               << std::setprecision(2)
                               << ", defrag ratio: " << 100 * defrag_ratio;
                }
                defrag_cnt_ = 0;
                lock_cnt_ = 0;
                ckpt_cnt_ = 0;
                kv_load_cnt_ = 0;
                non_frag_cnt_ = 0;
                total_cnt_ = 0;
                current_table_idx_++;
            }

            // reset table state
            ccmp_key_defraged_ = false;
            pause_pos_ = {TxKey(), false};

            // if run out of tables
            if (static_cast<size_t>(current_table_idx_) == tables_.size())
            {
                tables_.clear();
                current_table_idx_ = -1;
                current_node_group_idx_++;
                ccs.Enqueue(this);
                return false;
            }
        }

        auto &table_name = tables_.at(current_table_idx_);

        CcMap *ccm =
            ccs.GetCcm(table_name, node_groups_[current_node_group_idx_].first);
        // if ccm is not exist anymore for some reason, just skip it
        if (ccm != nullptr)
        {
            ccm->Execute(*this);
            assert(ccs.GetShardHeapThreadId() == mi_thread_id());
        }
        else
        // if ccm if dropped, move to next table
        {
            pause_pos_ = {TxKey(), true};
            ccs.Enqueue(this);
        }

        return false;
    }

    void SetError(CcErrorCode err)
    {
        err_ = err;
    }

    void AbortCcRequest(CcErrorCode err_code) override
    {
        assert(err_code != CcErrorCode::NO_ERROR);
        err_ = err_code;
    }

    bool IsError()
    {
        return err_ != CcErrorCode::NO_ERROR;
    }

    CcErrorCode ErrorCode()
    {
        return err_;
    }

    bool IsCurrentTableDrained() const
    {
        return pause_pos_.second;
    }

    uint32_t CurrentNodeGroupId()
    {
        return node_groups_[current_node_group_idx_].first;
    }

    std::pair<TxKey, bool> &PausePos()
    {
        return pause_pos_;
    }

    CcShardHeap *const heap_{nullptr};
    const size_t scan_batch_size_;

    std::vector<std::pair<uint32_t, int64_t>> node_groups_;
    std::vector<TableName> tables_;
    CcErrorCode err_{CcErrorCode::NO_ERROR};
    // the node groups
    int32_t current_node_group_idx_{0};
    // the table of current node groups being defragmented while this defrag cc
    // is in flying
    int32_t current_table_idx_{-1};

    std::pair<TxKey, bool> pause_pos_;
    size_t defrag_cnt_{0};
    size_t lock_cnt_{0};
    size_t kv_load_cnt_{0};
    size_t ckpt_cnt_{0};
    size_t non_frag_cnt_{0};
    size_t total_cnt_{0};
    bool ccmp_key_defraged_{0};
    // count the executed times
    size_t run_count_{0};
};

struct HashPartitionDataSyncScanCc : public CcRequestBase
{
public:
    enum struct OpType : uint8_t
    {
        // For normal scan
        Normal = 0,
        // For release read intent on the paused key.
        Terminated
    };

    HashPartitionDataSyncScanCc() = delete;
    HashPartitionDataSyncScanCc(const HashPartitionDataSyncScanCc &) = delete;
    HashPartitionDataSyncScanCc &operator=(
        const HashPartitionDataSyncScanCc &) = delete;

    ~HashPartitionDataSyncScanCc() = default;

    /**
     * @brief A checkpoint scan of one core's share of a hash-partitioned table.
     * @param table_name The table.
     * @param data_sync_ts The checkpoint's timestamp.
     * @param node_group_id The node group that owns the data.
     * @param node_group_term Its term.
     * @param scan_batch_size The most keys a round exports.
     * @param round_size A round ends when the exported keys and values have
     * this many bytes. The last record may exceed it.
     * @param txn The data sync transaction.
     * @param include_persisted_data Whether to export saved entries too.
     * @param previous_ckpt_ts The timestamp of the last checkpoint. Pages
     * without a later change are skipped.
     * @param filter Tells by a key's hash whether to export it.
     * @param schema_version The table's schema version, or 0 for no check.
     */
    HashPartitionDataSyncScanCc(const TableName &table_name,
                                uint64_t data_sync_ts,
                                uint64_t node_group_id,
                                int64_t node_group_term,
                                size_t scan_batch_size,
                                uint64_t round_size,
                                uint64_t txn,
                                bool include_persisted_data,
                                uint64_t previous_ckpt_ts,
                                std::function<bool(size_t hash_code)> filter,
                                uint64_t schema_version = 0)
        : table_name_(&table_name),
          node_group_id_(node_group_id),
          node_group_term_(node_group_term),
          data_sync_ts_(data_sync_ts),
          scan_batch_size_(scan_batch_size),
          round_size_(round_size),
          err_(CcErrorCode::NO_ERROR),
          finished_(false),
          mux_(),
          cv_(),
          include_persisted_data_(include_persisted_data),
          previous_ckpt_ts_(previous_ckpt_ts),
          filter_lambda_(filter),
          schema_version_(schema_version)
    {
        tx_number_ = txn;
        assert(scan_batch_size_ >
               FLAGS_hash_partition_data_sync_scan_batch_size);
        data_sync_vec_.resize(scan_batch_size);

        archive_vec_.reserve(scan_batch_size);
        mv_base_idx_vec_.reserve(scan_batch_size);

        pause_pos_ = {nullptr, false};
        accumulated_scan_cnt_ = 0;
        accumulated_flush_data_size_ = 0;
    }

    bool ValidTermCheck()
    {
        // A recovering node flushes too (DataSyncStatus::during_recovery_).
        int64_t cc_ng_term =
            Sharder::Instance().LeaderOrCandidateTerm(node_group_id_);
        int64_t standby_node_term = Sharder::Instance().StandbyNodeTerm();
        int64_t current_term = std::max(cc_ng_term, standby_node_term);

        if (node_group_term_ < 0)
        {
            node_group_term_ = current_term;
        }

        return current_term >= 0 && current_term == node_group_term_;
    }

    // DataSyncScanCc is always stack object and won't be reused, worse, it
    // might be destructed before Execute returns, so always return false as
    // callershould never access this object after Execute returns
    bool Execute(CcShard &ccs) override
    {
        if (!ValidTermCheck())
        {
            SetError(CcErrorCode::REQUESTED_NODE_NOT_LEADER);
            return false;
        }
        scan_count_++;
        CcMap *ccm = ccs.GetCcm(*table_name_, node_group_id_);
        if (ccm == nullptr)
        {
            assert(!table_name_->IsMeta());
            InitCcmResult init_res = ccs.InitCcm(
                *table_name_, node_group_id_, node_group_term_, this);
            if (!init_res.success)
            {
                // InitCcm failure.
                // the catalog may need to be fetched from the
                // KV store, may not exist (payload status = Deleted),
                // or is currently being modified (write lock acquired).
                //
                // In the first case, the requester will be re-enqueued
                // after FetchCatalog() completes fetching the catalog
                // from the data store. In the latter cases, the request
                // is marked as errored.
                if (init_res.error != CcErrorCode::NO_ERROR)
                {
                    SetError(init_res.error);
                }
                // The req is SetErrored or will be re-enqueued.
                return false;
            }

            assert(init_res.schema != nullptr);
            ccm = ccs.GetCcm(*table_name_, node_group_id_);
        }
        assert(ccm != nullptr);
        ccm->Execute(*this);
        // return false since DataSyncScanCc is not re-used and does not need to
        // call CcRequestBase::Free
        return false;
    }

    bool IsDrained() const
    {
        return pause_pos_.second;
    }

    std::pair<KeyGapLockAndExtraData *, bool> &PausePos()
    {
        return pause_pos_;
    }

    void Wait()
    {
        std::unique_lock<std::mutex> lk(mux_);
        cv_.wait(lk, [this] { return finished_; });
    }

    void Reset(OpType op_type = OpType::Normal)
    {
        std::lock_guard<std::mutex> lk(mux_);
        finished_ = false;
        archive_vec_.clear();
        archive_vec_.reserve(scan_batch_size_);
        mv_base_idx_vec_.clear();
        mv_base_idx_vec_.reserve(scan_batch_size_);

        accumulated_scan_cnt_ = 0;
        accumulated_flush_data_size_ = 0;

        err_ = CcErrorCode::NO_ERROR;
        op_type_ = op_type;
    }

    void SetError(CcErrorCode err)
    {
        std::lock_guard<std::mutex> lk(mux_);
        err_ = err;
        finished_ = true;
        cv_.notify_one();
    }

    void AbortCcRequest(CcErrorCode err_code) override
    {
        assert(err_code != CcErrorCode::NO_ERROR);
        std::lock_guard<std::mutex> lk(mux_);
        err_ = err_code;
        finished_ = true;
        cv_.notify_one();
    }

    bool IsError()
    {
        std::lock_guard<std::mutex> lk(mux_);
        return err_ != CcErrorCode::NO_ERROR;
    }

    CcErrorCode ErrorCode()
    {
        std::lock_guard<std::mutex> lk(mux_);
        return err_;
    }

    void SetFinish()
    {
        std::unique_lock<std::mutex> lk(mux_);
        finished_ = true;
        cv_.notify_one();
    }

    uint32_t NodeGroupId()
    {
        return node_group_id_;
    }

    std::vector<FlushRecord> &DataSyncVec()
    {
        return data_sync_vec_;
    }

    std::vector<FlushRecord> &ArchiveVec()
    {
        return archive_vec_;
    }

    std::vector<size_t> &MoveBaseIdxVec()
    {
        return mv_base_idx_vec_;
    }

    int64_t NodeGroupTerm() const
    {
        return node_group_term_;
    }

    void SetNotTruncateLog()
    {
        std::lock_guard<std::mutex> lk(mux_);
        err_ = CcErrorCode::LOG_NOT_TRUNCATABLE;
    }

    bool IsTerminated() const
    {
        return op_type_ == OpType::Terminated;
    }

    /** @return Whether the round has exported all it may. */
    bool IsRoundFull() const
    {
        return accumulated_scan_cnt_ >= scan_batch_size_ ||
               accumulated_flush_data_size_ >= round_size_;
    }

    /** @return The memory of the round's records in bytes. */
    uint64_t ExportedMemory() const
    {
        return accumulated_flush_data_size_ +
               (accumulated_scan_cnt_ + archive_vec_.size()) *
                   sizeof(FlushRecord) +
               mv_base_idx_vec_.size() * sizeof(std::pair<TxKey, int32_t>);
    }

    uint64_t SchemaVersion() const override
    {
        return schema_version_;
    }

    size_t accumulated_scan_cnt_;
    uint64_t accumulated_flush_data_size_{0};
    OpType op_type_{OpType::Normal};

    size_t scan_count_{0};

private:
    const TableName *table_name_{nullptr};
    uint32_t node_group_id_;
    int64_t node_group_term_;
    // Target ts. Collect all data changes committed before this ts into data
    // sync vec.
    uint64_t data_sync_ts_;
    std::vector<FlushRecord> data_sync_vec_;
    std::vector<FlushRecord> archive_vec_;
    // Cache the entries to move record from "base" table to "archive" table
    std::vector<size_t> mv_base_idx_vec_;

    // Position that we left off during last round of ckpt scan.
    // pause_pos_.first is the key that we stopped at (has not been scanned
    // though), bool is if this core has finished scanning all keys already.
    std::pair<KeyGapLockAndExtraData *, bool> pause_pos_;
    size_t scan_batch_size_;
    uint64_t round_size_;  ///< Bytes that end a round (IsRoundFull()).

    CcErrorCode err_{CcErrorCode::NO_ERROR};
    bool finished_{false};
    std::mutex mux_{};
    std::condition_variable cv_{};

    // True means If no larger version exists, we need to export the data which
    // commit_ts same as ckpt_ts.
    bool include_persisted_data_;
    // Used during regular data sync scan. It is used as a hint to decide if a
    // page has dirty data since last round of checkpoint. It is guaranteed that
    // all entries committed before this ts are synced into data store.
    uint64_t previous_ckpt_ts_;
    std::function<bool(size_t hash_code)> filter_lambda_;
    // keep schema vesion after acquire read lock on catalog, to prevent the
    // concurrency issue with Truncate Table, detail ref to tx issue #1130
    // If schema_version_ is 0, the check will be bypassed, since this data sync
    // scan is part of range split which block the schema change
    // TODO(xxx) general solution for #1130
    const uint64_t schema_version_{0};

    template <typename KeyT,
              typename ValueT,
              bool VersionedRecord,
              bool RangePartitioned>
    friend class TemplateCcMap;

    friend std::ostream &operator<<(std::ostream &outs,
                                    txservice::HashPartitionDataSyncScanCc *r);
};

struct RangePartitionDataSyncScanCc : public CcRequestBase
{
public:
    // how many pages to scan one time
    static constexpr size_t DataSyncScanBatchSize = 32;

    enum struct OpType : uint8_t
    {
        // For normal scan
        Normal = 0,
        // For release read intent on the paused key.
        Terminated
    };

    RangePartitionDataSyncScanCc() = delete;
    RangePartitionDataSyncScanCc(const RangePartitionDataSyncScanCc &) = delete;
    RangePartitionDataSyncScanCc &operator=(
        const RangePartitionDataSyncScanCc &) = delete;

    ~RangePartitionDataSyncScanCc() = default;

    RangePartitionDataSyncScanCc(
        const TableName &table_name,
        uint64_t data_sync_ts,
        uint64_t node_group_id,
        int64_t node_group_term,
        size_t scan_batch_size,
        uint64_t txn,
        const TxKey *target_start_key,
        const TxKey *target_end_key,
        uint64_t last_data_sync_ts = 0,
        bool export_base_table_item = false,
        bool export_base_table_item_only = false,
        StoreRange *store_range = nullptr,
        const std::map<TxKey, int64_t> *old_slices_delta_size = nullptr,
        uint64_t schema_version = 0,
        uint64_t flush_data_size_limit = 0)
        : scan_heap_is_full_(false),
          table_name_(&table_name),
          node_group_id_(node_group_id),
          node_group_term_(node_group_term),
          last_data_sync_ts_(last_data_sync_ts),
          data_sync_ts_(data_sync_ts),
          start_key_(target_start_key),
          end_key_(target_end_key),
          scan_batch_size_(scan_batch_size),
          err_(CcErrorCode::NO_ERROR),
          finished_(false),
          mux_(),
          cv_(),
          export_base_table_item_(export_base_table_item),
          slice_coordinator_(export_base_table_item_, &slices_to_scan_),
          export_base_table_item_only_(export_base_table_item_only),
          store_range_(store_range),
          schema_version_(schema_version),
          flush_data_size_limit_(flush_data_size_limit)
    {
        tx_number_ = txn;
        assert(scan_batch_size_ > DataSyncScanBatchSize);
        if (!export_base_table_item_)
        {
            slices_to_scan_.reserve(old_slices_delta_size->size());
            std::for_each(old_slices_delta_size->begin(),
                          old_slices_delta_size->end(),
                          [&](decltype(*old_slices_delta_size->begin()) &elem)
                          {
                              slices_to_scan_.emplace_back(
                                  std::move(elem.first.GetShallowCopy()),
                                  false);
                          });
        }
        data_sync_vec_.resize(scan_batch_size);
        if (!export_base_table_item_only_)
        {
            archive_vec_.reserve(scan_batch_size);
            mv_base_idx_vec_.reserve(scan_batch_size);
        }

        pause_pos_.first = std::move(TxKey());
        pause_pos_.second = false;
        curr_slice_index_ = 0;
        accumulated_scan_cnt_ = 0;
        accumulated_flush_data_size_ = 0;
        scan_heap_is_full_ = 0;
    }

    bool ValidTermCheck()
    {
        int64_t cc_ng_term = Sharder::Instance().LeaderTerm(node_group_id_);
        int64_t standby_node_term = Sharder::Instance().StandbyNodeTerm();
        int64_t current_term = std::max(cc_ng_term, standby_node_term);

        if (node_group_term_ < 0)
        {
            node_group_term_ = current_term;
        }

        if (current_term < 0 || current_term != node_group_term_)
        {
            return false;
        }
        else
        {
            return true;
        }
    }

    // DataSyncScanCc is always stack object and won't be reused, worse, it
    // might be destructed before Execute returns, so always return false as
    // callershould never access this object after Execute returns
    bool Execute(CcShard &ccs) override
    {
        if (!ValidTermCheck())
        {
            SetError(CcErrorCode::REQUESTED_NODE_NOT_LEADER);
            return false;
        }
        CcMap *ccm = ccs.GetCcm(*table_name_, node_group_id_);
        if (ccm == nullptr)
        {
            assert(!table_name_->IsMeta());
            InitCcmResult init_res = ccs.InitCcm(
                *table_name_, node_group_id_, node_group_term_, this);
            if (!init_res.success)
            {
                // InitCcm failure.
                // the catalog may need to be fetched from the
                // KV store, may not exist (payload status = Deleted),
                // or is currently being modified (write lock acquired).
                //
                // In the first case, the requester will be re-enqueued
                // after FetchCatalog() completes fetching the catalog
                // from the data store. In the latter cases, the request
                // is marked as errored.
                if (init_res.error != CcErrorCode::NO_ERROR)
                {
                    SetError(init_res.error);
                }
                // The req is SetErrored or will be re-enqueued.
                return false;
            }

            assert(init_res.schema != nullptr);
            ccm = ccs.GetCcm(*table_name_, node_group_id_);
        }
        assert(ccm != nullptr);
        ccm->Execute(*this);
        // return false since DataSyncScanCc is not re-used and does not need to
        // call CcRequestBase::Free
        return false;
    }

    bool IsDrained() const
    {
        return pause_pos_.second;
    }

    std::pair<TxKey, bool> &PausePos()
    {
        return pause_pos_;
    }

    void Wait()
    {
        std::unique_lock<std::mutex> lk(mux_);
        cv_.wait(lk, [this] { return finished_; });
    }

    void Reset(OpType op_type = OpType::Normal)
    {
        std::lock_guard<std::mutex> lk(mux_);
        finished_ = false;
        if (!export_base_table_item_only_)
        {
            archive_vec_.clear();
            mv_base_idx_vec_.clear();
        }

        accumulated_scan_cnt_ = 0;
        accumulated_flush_data_size_ = 0;
        // Consumers may release a completed batch before waiting for downstream
        // capacity even when the scan heap was not full. ExportForCkpt writes
        // existing elements with operator[], so reconstruct those slots after
        // release. Keeping capacity alone is insufficient. Reset still does not
        // release live records; consumers must do that on the source shard.
        data_sync_vec_.resize(scan_batch_size_);
        scan_heap_is_full_ = 0;
        if (export_base_table_item_)
        {
            curr_slice_index_ = 0;
        }

        err_ = CcErrorCode::NO_ERROR;
        op_type_ = op_type;
        slice_coordinator_.Reset();
    }

    void SetError(CcErrorCode err)
    {
        std::lock_guard<std::mutex> lk(mux_);
        err_ = err;
        finished_ = true;
        UnpinSlices();
        cv_.notify_one();
    }

    void AbortCcRequest(CcErrorCode err_code) override
    {
        assert(err_code != CcErrorCode::NO_ERROR);
        SetError(err_code);
    }

    bool IsError()
    {
        std::lock_guard<std::mutex> lk(mux_);
        return err_ != CcErrorCode::NO_ERROR;
    }

    CcErrorCode ErrorCode()
    {
        std::lock_guard<std::mutex> lk(mux_);
        return err_;
    }

    void SetFinish()
    {
        std::unique_lock<std::mutex> lk(mux_);
        finished_ = true;
        if (export_base_table_item_ && !pause_pos_.second)
        {
            // Only not drained on this core, should set the paused key.
            UpdateMinPausedSlice(&pause_pos_.first);
        }
        else if (!export_base_table_item_)
        {
            UpdateMinPausedSlice(curr_slice_index_);
        }
        // Unpin the slices
        UnpinSlices();
        cv_.notify_one();
    }

    uint32_t NodeGroupId()
    {
        return node_group_id_;
    }

    std::vector<FlushRecord> &DataSyncVec()
    {
        return data_sync_vec_;
    }

    std::vector<FlushRecord> &ArchiveVec()
    {
        return archive_vec_;
    }

    std::vector<size_t> &MoveBaseIdxVec()
    {
        return mv_base_idx_vec_;
    }

    int64_t NodeGroupTerm() const
    {
        return node_group_term_;
    }

    void SetNotTruncateLog()
    {
        std::lock_guard<std::mutex> lk(mux_);
        err_ = CcErrorCode::LOG_NOT_TRUNCATABLE;
    }

    bool IsTerminated() const
    {
        return op_type_ == OpType::Terminated;
    }

    StoreRange *StoreRangePtr() const
    {
        return store_range_;
    }

    StoreSlice *CurrentSlice() const
    {
        if (export_base_table_item_)
        {
            assert(curr_slice_index_ <
                   slice_coordinator_.pinned_slices_.size());
            return slice_coordinator_.pinned_slices_.at(curr_slice_index_);
        }
        assert(curr_slice_index_ < slices_to_scan_.size());
        const TxKey &curr_slice_key =
            slices_to_scan_.at(curr_slice_index_).first;
        return store_range_->FindSlice(curr_slice_key);
    }

    const TxKey &CurrentSliceKey() const
    {
        assert(!export_base_table_item_);
        assert(curr_slice_index_ < slices_to_scan_.size());
        return slices_to_scan_[curr_slice_index_].first;
    }

    void MoveToNextSlice()
    {
        curr_slice_index_++;
    }

    bool TheBatchEnd() const
    {
        return curr_slice_index_ >=
               (export_base_table_item_
                    ? slice_coordinator_.pinned_slices_.size()
                    : slice_coordinator_.batch_end_slice_index_);
    }

    bool IsSlicePinned() const
    {
        assert(export_base_table_item_ ||
               curr_slice_index_ < slices_to_scan_.size());
        return export_base_table_item_
                   ? true
                   : slices_to_scan_[curr_slice_index_].second;
    }

    uint64_t SchemaVersion() const override
    {
        return schema_version_;
    }

    void UnpinSlices()
    {
        if (slice_coordinator_.first_slice_id_.Range() != nullptr)
        {
            assert(slice_coordinator_.pinned_slices_.size() > 0);
            StoreRange *range_ptr = slice_coordinator_.first_slice_id_.Range();
            for (StoreSlice *slice : slice_coordinator_.pinned_slices_)
            {
                range_ptr->UnpinSlice(slice, true);
            }
            slice_coordinator_.pinned_slices_.clear();
            slice_coordinator_.first_slice_id_.Reset();
        }
    }

    void UpdateMinPausedSlice(const TxKey *key)
    {
        assert(key->KeyPtr() != nullptr);
        assert(export_base_table_item_);
        if (*key < slice_coordinator_.min_paused_key_)
        {
            slice_coordinator_.min_paused_key_ =
                std::move(key->GetShallowCopy());
        }
    }
    void UpdateMinPausedSlice(size_t slice_index)
    {
        assert(!export_base_table_item_);
        if (slice_index < slice_coordinator_.min_paused_slice_index_)
        {
            slice_coordinator_.min_paused_slice_index_ = slice_index;
        }
    }
    bool IsLastBatch() const
    {
        return slice_coordinator_.IsEndSlice();
    }

    uint64_t LastDataSyncTs() const
    {
        return last_data_sync_ts_;
    }

    size_t accumulated_scan_cnt_;
    uint64_t accumulated_flush_data_size_;

    uint32_t scan_heap_is_full_{0};

private:
    bool HasReachedFlushDataSizeLimit() const
    {
        return flush_data_size_limit_ > 0 &&
               accumulated_flush_data_size_ >= flush_data_size_limit_;
    }

    struct SliceCoordinator
    {
        static constexpr uint16_t MaxBatchSliceCount = 128;

        SliceCoordinator(bool is_continuous,
                         std::vector<std::pair<TxKey, bool>> *slices_keys)
            : is_continuous_(is_continuous), slices_keys_ptr_(slices_keys)
        {
            pinned_slices_.reserve(MaxBatchSliceCount);
            min_paused_key_ = TxKey();
            min_paused_slice_index_ = 0;
            batch_end_slice_index_ = 0;
        }

        void SetReadyForScan()
        {
            ready_for_scan_.store(true, std::memory_order_release);
        }
        bool IsReadyForScan() const
        {
            return ready_for_scan_.load(std::memory_order_acquire);
        }
        void UpdatePreparedSliceCnt(uint16_t prepared_slice_cnt)
        {
            prepared_slice_cnt_ = prepared_slice_cnt;
        }
        uint16_t PreparedSliceCnt() const
        {
            return prepared_slice_cnt_;
        }
        void StorePinnedSlice(RangeSliceId slice_id)
        {
            if (first_slice_id_.Range() == nullptr)
            {
                first_slice_id_ = slice_id;
            }
            pinned_slices_.emplace_back(slice_id.Slice());
        }
        void Reset()
        {
            first_slice_id_.Reset();
            pinned_slices_.clear();
            prepared_slice_cnt_ = 0;
            ready_for_scan_.store(false, std::memory_order_relaxed);
            batch_end_slice_index_ = 0;
            is_end_slice_ = false;
        }
        bool IsEndSlice() const
        {
            return is_end_slice_;
        }
        template <typename KeyT>
        const KeyT *StartKey() const
        {
            if (is_continuous_)
            {
                return min_paused_key_.KeyPtr() == nullptr
                           ? nullptr
                           : min_paused_key_.template GetKey<KeyT>();
            }
            else
            {
                assert(min_paused_slice_index_ < slices_keys_ptr_->size());
                assert(slices_keys_ptr_->at(min_paused_slice_index_)
                           .first.KeyPtr() != nullptr);
                return slices_keys_ptr_->at(min_paused_slice_index_)
                    .first.template GetKey<KeyT>();
            }
        }
        template <typename KeyT>
        void MoveNextSlice(const KeyT *curr_end_key = nullptr,
                           const KeyT *req_end_key = nullptr)
        {
            if (is_continuous_)
            {
                assert(curr_end_key != nullptr && req_end_key != nullptr);
                is_end_slice_ = !(*curr_end_key < *req_end_key);
                min_paused_key_ = std::move(TxKey(curr_end_key));
            }
            else
            {
                ++min_paused_slice_index_;
                is_end_slice_ =
                    min_paused_slice_index_ >= slices_keys_ptr_->size();
            }
        }
        void UpdateBatchEnd()
        {
            if (!is_continuous_)
            {
                batch_end_slice_index_ = min_paused_slice_index_;
            }
        }
        void SlicePinned()
        {
            assert(!is_continuous_);
            assert(min_paused_slice_index_ < slices_keys_ptr_->size());
            slices_keys_ptr_->at(min_paused_slice_index_).second = true;
        }

        bool is_continuous_{false};
        // Used for unpin slices
        RangeSliceId first_slice_id_;
        std::vector<StoreSlice *> pinned_slices_;
        TxKey min_paused_key_{};
        size_t min_paused_slice_index_{0};
        std::vector<std::pair<TxKey, bool>> *slices_keys_ptr_{nullptr};
        uint16_t prepared_slice_cnt_{0};
        std::atomic<bool> ready_for_scan_{false};
        // The index of the batch end slice. Only used in non-continuous mode.
        size_t batch_end_slice_index_{0};
        bool is_end_slice_{false};
    };

    const TableName *table_name_{nullptr};
    uint32_t node_group_id_;
    int64_t node_group_term_;
    // It is used as a hint to decide if a page has dirty data since last round
    // of checkpoint. It is guaranteed that all entries committed before this ts
    // are synced into data store.
    uint64_t last_data_sync_ts_;
    // Target ts. Collect all data changes committed before this ts into data
    // sync vec.
    uint64_t data_sync_ts_;
    std::vector<FlushRecord> data_sync_vec_;
    std::vector<FlushRecord> archive_vec_;
    // Cache the entries to move record from "base" table to "archive" table
    std::vector<size_t> mv_base_idx_vec_;

    // Start/end key of target range if the scan is on a range only, nullptr if
    // it's on entire table.
    const TxKey *start_key_{nullptr};
    const TxKey *end_key_{nullptr};
    // Position that we left off during last round of ckpt scan.
    // pause_pos_.first is the key that we stopped at (has not been scanned
    // though), bool is if this core has finished scanning all keys already.
    std::pair<TxKey, bool> pause_pos_;
    size_t scan_batch_size_;

    CcErrorCode err_{CcErrorCode::NO_ERROR};
    bool finished_{false};
    std::mutex mux_;
    std::condition_variable cv_;

    // True means we need to export the data in memory and in kv to ckpt vec.
    // Note: This is only used in range partition.
    bool export_base_table_item_{false};
    SliceCoordinator slice_coordinator_;

    // This is used for scan during add index txm.
    bool export_base_table_item_only_{false};
    StoreRange *store_range_{nullptr};
    // The start txkey of the slices containing the items to be ckpted.
    // The bool is used to mark if the slice need to be split.
    std::vector<std::pair<TxKey, bool>> slices_to_scan_;
    // The index of the current slice to be scanned. If export_base_table_item_
    // is true, it is the index of the SliceCoordinator::pinned_slices_ vector,
    // and if false, it is the index of the slices_to_scan_ vector.
    size_t curr_slice_index_;
    // keep schema vesion after acquire read lock on catalog, to prevent the
    // concurrency issue with Truncate Table, detail ref to tx issue #1130
    // If schema_version_ is 0, the check will be bypassed, since this data sync
    // scan is part of range split which block the schema change
    // TODO(xxx) general solution for #1130
    const uint64_t schema_version_{0};
    // Maximum payload bytes exported in one flush batch. Zero disables the
    // limit for callers, such as secondary-index generation, that do not
    // produce flush batches.
    const uint64_t flush_data_size_limit_{0};

    OpType op_type_{OpType::Normal};

    template <typename KeyT,
              typename ValueT,
              bool VersionedRecord,
              bool RangePartitioned>
    friend class TemplateCcMap;

    friend std::ostream &operator<<(std::ostream &outs,
                                    txservice::RangePartitionDataSyncScanCc *r);
};

struct NegotiateCc : public CcRequestBase
{
public:
    NegotiateCc() : txid_(nullptr), tx_ts_(0), res_(nullptr)
    {
    }

    bool Execute(CcShard &ccs) override
    {
        TEntry *conflict_tx = ccs.LocateTx(*txid_);
        if (conflict_tx == nullptr)
        {
            // The conflicting tx has finished and the tx entry has been
            // recycled. The status of the conflicting tx is unknown and
            // negotiation is impossible.
            res_->SetError(CcErrorCode::NEGOTIATED_TX_UNKNOWN);
            return true;
        }

        if (conflict_tx->commit_ts_ == 0)
        {
            conflict_tx->lower_bound_ =
                std::max(conflict_tx->lower_bound_, tx_ts_);

            // The conflicting tx has not set its commit ts. Negotiation
            // succeeds. Returns the maximal ts, as if the conflicting tx will
            // commit in infinity and does not conflict with the read tx.
            res_->SetValue(UINT64_MAX);
            res_->SetFinished();
        }
        else if (conflict_tx->commit_ts_ > tx_ts_)
        {
            // The conflicting tx has set the commit ts, which is larger than
            // the read tx. Read stability is satisfied.
            res_->SetValue(std::move(conflict_tx->commit_ts_));
            res_->SetFinished();
        }
        else
        {
            res_->SetError(CcErrorCode::NEGOTIATE_TX_ERR);
        }

        return true;
    }

    void Reset(const TxId *txid, uint64_t tx_ts, CcHandlerResult<uint64_t> *res)
    {
        txid_ = txid;
        tx_ts_ = tx_ts;
        res_ = res;
    }

    CcHandlerResult<uint64_t> *Result()
    {
        return res_;
    }

private:
    const TxId *txid_;
    uint64_t tx_ts_;
    CcHandlerResult<uint64_t> *res_;
    friend std::ostream &operator<<(std::ostream &outs,
                                    txservice::NegotiateCc *r);
};

struct CheckTxStatusCc : public CcRequestBase
{
public:
    CheckTxStatusCc(const TxNumber &tx_number)
        : tx_status_(TxnStatus::Ongoing),
          exists_(false),
          finish_(false),
          mux_(),
          cv_()
    {
        tx_number_ = tx_number;
    }

    bool Execute(CcShard &ccs) override
    {
        std::unique_lock lk(mux_);
        TEntry *tx_entry = ccs.LocateTx(tx_number_);
        if (tx_entry == nullptr)
        {
            exists_ = false;
        }
        else
        {
            exists_ = true;
            tx_status_ = tx_entry->status_;
        }

        finish_ = true;
        // This notify_one() must be within the lock scope, because the owner of
        // this cc request is the RPC thread, which blocks on the finish flag
        // and will exit and return immediately after the flag is set to true,
        // de-allocating the cc request.
        cv_.notify_one();

        // This request is a stack object of the calling RPC thread. Returns
        // false to prevent the tx processor from invoking Free() to recycle.
        return false;
    }

    void Wait()
    {
        std::unique_lock lk(mux_);
        while (!finish_)
        {
            cv_.wait(lk);
        }
    }

    TxnStatus TxStatus() const
    {
        return tx_status_;
    }

    bool Exists() const
    {
        return exists_;
    }

private:
    TxnStatus tx_status_;
    bool exists_;
    bool finish_;
    bthread::Mutex mux_;
    bthread::ConditionVariable cv_;

    friend std::ostream &operator<<(std::ostream &outs,
                                    txservice::CheckTxStatusCc *r);
};

struct RetryFailedStandbyMsgCc : CcRequestBase
{
public:
    RetryFailedStandbyMsgCc()
    {
    }

    bool Execute(CcShard &ccs) override
    {
        if (ccs.ResendFailedForwardMessages())
        {
            return true;
        }
        else
        {
            // Retry in the next run one round
            ccs.Enqueue(this);
        }
        return false;
    }
};

struct ClearTxCc : public CcRequestBase
{
public:
    ClearTxCc(uint32_t core_cnt) : finish_cnt_(0), core_cnt_(core_cnt)
    {
    }

    ~ClearTxCc() = default;

    void Set(uint64_t tx_number)
    {
        tx_number_ = tx_number;
        finish_cnt_.store(0, std::memory_order_relaxed);
    }

    bool Execute(CcShard &ccs) override
    {
        ccs.ClearTx(tx_number_);

        finish_cnt_.fetch_add(1, std::memory_order_acq_rel);

        // return false since ClearTxCc is not reused and does not need to call
        // CcRequestBase::Free
        return false;
    }

    void Wait();

private:
    std::atomic<uint32_t> finish_cnt_;
    const uint32_t core_cnt_;
};

struct ParseDataLogCc;
struct ReplayLogCc : public TemplatedCcRequest<ReplayLogCc, Void>
{
public:
    ReplayLogCc() = default;

    void Reset(
        uint32_t ng_id,
        int64_t ng_term,
        std::string_view table_name_view,
        TableType table_type,
        TableEngine table_engine,
        std::string_view blob,
        uint64_t commit_ts,
        uint64_t txn,
        bthread::Mutex &mux,
        std::atomic<fault::RecoveryService::WaitingStatus> &status,
        std::atomic<size_t> &on_fly_cnt,
        bool &recovery_error,
        const bool is_lock_recovery = false,
        std::shared_ptr<std::atomic_uint32_t> range_split_started = nullptr,
        std::unordered_set<TableName> *range_splitting = nullptr,
        uint16_t first_core = 0,
        ParseDataLogCc *parse_cc = nullptr,
        const std::unordered_map<TableName,
                                 std::unordered_map<int32_t, uint64_t>>
            *split_range_info = nullptr)
    {
        table_name_holder_ =
            TableName(table_name_view, table_type, table_engine);
        TemplatedCcRequest<ReplayLogCc, Void>::Reset(
            &table_name_holder_,
            &result_,
            ng_id,
            txn,
            -1,
            CcProtocol::OCC,
            IsolationLevel::ReadCommitted,
            ng_term);
        log_blob_sv_ = blob;
        // A previous use that waited for memory leaves its position here.
        offset_ = 0;
        commit_ts_ = commit_ts;
        result_.Reset();
        external_mux_ = &mux;
        external_status_ = &status;
        external_on_fly_cnt_ = &on_fly_cnt;
        recovery_error_ = &recovery_error;
        next_core_ = UINT16_MAX;
        first_core_ = first_core;
        range_split_started_ = range_split_started;
        range_splitting_ = range_splitting;
        local_on_fly_cnt_ = nullptr;
        is_lock_recovery_ = is_lock_recovery;
        is_cluster_gate_ = false;
        upsert_kv_err_code_ = {true, CcErrorCode::NO_ERROR};
        parse_cc_ = parse_cc;
        split_ranges_ = nullptr;
        if (split_range_info != nullptr)
        {
            auto table_it = split_range_info->find(table_name_holder_);
            if (table_it != split_range_info->end())
            {
                split_ranges_ = &table_it->second;
            }
        }
    }

    ReplayLogCc(const ReplayLogCc &rhs) = delete;
    ReplayLogCc(ReplayLogCc &&rhs) = delete;

    // ReplayLogCc is always stack object and won't be reused, worse, it might
    // be destructed before Execute returns, so always return false as caller
    // should never access this object after Execute returns
    bool Execute(CcShard &ccs) override
    {
        int64_t cur_term =
            Sharder::Instance().CandidateLeaderTerm(node_group_id_);
        if (cur_term < 0)
        {
            cur_term = Sharder::Instance().LeaderTerm(node_group_id_);
        }
        if (cur_term < 0 || ng_term_ != cur_term)
        {
            SetFinish();
            return true;
        }

        if (ccm_ == nullptr)
        {
            assert(table_name_ != nullptr);
            ccm_ = ccs.GetCcm(*table_name_, node_group_id_);

            if (ccm_ == nullptr)
            {
                if (table_name_->Type() == TableType::RangePartition)
                {
                    const txservice::TableName base_table_name{
                        table_name_->GetBaseTableNameSV(),
                        TableType::Primary,
                        table_name_->Engine()};
                    const CatalogEntry *catalog_entry =
                        ccs.GetCatalog(base_table_name, node_group_id_);
                    if (catalog_entry == nullptr)
                    {
                        ccs.FetchCatalog(
                            base_table_name, node_group_id_, ng_term_, this);
                        return false;
                    }

                    // If FetchCatalogCc failure due to storage fault,
                    // FetchCatalogCc::Execute() abort the ReplayLogCc
                    assert(catalog_entry->schema_version_ > 0);
                    if (catalog_entry->schema_ == nullptr)
                    {
                        // table has been dropped
                        SetFinish();
                        return true;
                    }

                    table_schema_ = catalog_entry->schema_.get();
                    TableType table_type =
                        TableName::Type(table_name_->StringView());
                    if ((table_type == TableType::Secondary ||
                         table_type == TableType::UniqueSecondary) &&
                        catalog_entry->dirty_schema_)
                    {
                        // If the range table corresponds to a dirty table (such
                        // as dirty index), should use the dirty table schema.
                        TableName index_name(table_name_->StringView(),
                                             table_type,
                                             table_name_->Engine());
                        if (!table_schema_->IndexKeySchema(index_name))
                        {
                            table_schema_ = catalog_entry->dirty_schema_.get();
                            assert(table_schema_->IndexKeySchema(index_name));
                        }
                    }

                    // The request is toward a special cc map that contains a
                    // tabmode's ranges.
                    auto ranges = ccs.GetTableRangesForATable(*table_name_,
                                                              node_group_id_);
                    if (ranges != nullptr)
                    {
                        ccs.CreateOrUpdateRangeCcMap(*table_name_,
                                                     table_schema_,
                                                     node_group_id_,
                                                     table_schema_->Version());
                        ccm_ = ccs.GetCcm(*table_name_, node_group_id_);
                    }
                    else
                    {
                        // The local node does not contain the table's ranges.
                        // The FetchTableRanges() method will send an async
                        // request toward the data store to fetch the table's
                        // ranges and initializes the table's range cc map.
                        // After fetching is finished, this cc request is
                        // re-enqueued for re-execution.
                        ccs.FetchTableRanges(
                            *table_name_, this, node_group_id_, ng_term_);
                        return false;
                    }
                }
                else
                {
                    InitCcmResult init_res = ccs.InitCcm(
                        *table_name_, node_group_id_, ng_term_, this);
                    if (!init_res.success)
                    {
                        // InitCcm failure.
                        // the catalog may need to be fetched from the
                        // KV store, may not exist (payload status = Deleted),
                        // or is currently being modified (write lock acquired).
                        //
                        // In the first case, the requester will be re-enqueued
                        // after FetchCatalog() completes fetching the catalog
                        // from the data store. In the latter cases, the request
                        // is marked as errored.
                        if (init_res.error != CcErrorCode::NO_ERROR)
                        {
                            LOG(ERROR) << "InitCcm err in ReplayLogCc: "
                                       << CcErrorMessage(init_res.error);
                            SetFinish();
                            return true;
                        }
                        // The req will be re-enqueued.
                        return false;
                    }

                    assert(init_res.schema != nullptr);
                    ccm_ = ccs.GetCcm(*table_name_, node_group_id_);
                    if (ccm_ == nullptr)
                    {
                        // The base table schema exists but the index table
                        // is dropped. Skips replaying the log for this cc
                        // map.
                        assert(table_name_->Type() == TableType::Secondary ||
                               table_name_->Type() ==
                                   TableType::UniqueSecondary);
                        SetFinish();
                        return true;
                    }
                }
            }
            else
            {
                table_schema_ = ccm_->GetTableSchema();
            }
        }
        return ccm_->Execute(*this);
    }

    void SetFinish();

    void AbortCcRequest(CcErrorCode err_code) override;

    /**
     * @brief A log replay request is never rejected for staying parked for
     * memory.
     *
     * Rejecting one marks the replay errored, which closes the node group's
     * replay streams for the term, and the log groups that had not finished
     * replay again: the same records are applied again under the same memory
     * pressure. Recovery's own checkpoints flush what the replay installs in
     * object tables, so that it can be evicted. Where that frees nothing for
     * several cycles, the records of an object table are applied above the
     * memory limit.
     * A released replay request checks its node group term first (Execute())
     * and finishes without applying anything if the term changed.
     * @return MemoryWait::kOverLimit for the log replay of an object table,
     * else MemoryWait::kUnbounded.
     */
    MemoryWait MemoryWaitPolicy() const override
    {
        return table_name_ != nullptr && table_name_->IsObjectTable()
                   ? MemoryWait::kOverLimit
                   : MemoryWait::kUnbounded;
    }

    const std::string_view LogContentView() const
    {
        return log_blob_sv_;
    }

    uint64_t CommitTs() const
    {
        return commit_ts_;
    }

    uint64_t Txn() const
    {
        return tx_number_;
    }

    void ResetTxn(uint64_t txn)
    {
        tx_number_ = txn;
    }

    void ResetCcm()
    {
        ccm_ = nullptr;
        offset_ = 0;
    }

    const TableSchema *GetTableSchema()
    {
        return table_schema_;
    }

    std::shared_ptr<std::atomic_uint32_t> RangeSplitStarted()
    {
        return range_split_started_;
    }

    /**
     * @brief Whether a split of the table that the recovering node group
     * coordinates is in flight: it holds the table's catalog read lock on this
     * node group, so no schema op holds the table's write lock here.
     *
     * @param table_name The base table.
     * @return true if such a split is in flight.
     */
    bool RangeSplitting(const TableName &table_name) const
    {
        return range_splitting_ &&
               range_splitting_->find(table_name) != range_splitting_->end();
    }

    uint16_t FirstCore() const
    {
        return first_core_;
    }

    uint64_t RangeSplitCommitTs(int32_t range_id) const
    {
        if (split_ranges_ == nullptr)
        {
            return 0;
        }
        auto it = split_ranges_->find(range_id);
        return it == split_ranges_->end() ? 0 : it->second;
    }

    void SetOffset(size_t offset)
    {
        offset_ = offset;
    }
    size_t Offset() const
    {
        return offset_;
    }

    void SetNextCore(uint16_t next_core)
    {
        next_core_ = next_core;
    }

    uint16_t NextCore() const
    {
        return next_core_;
    }

    void SetLocalOnFlyCnt(std::atomic_uint32_t *local_on_fly_cnt)
    {
        local_on_fly_cnt_ = local_on_fly_cnt;
    }

    bool IsLockRecovery() const
    {
        return is_lock_recovery_;
    }

    /**
     * @brief Marks the request as the replay of a cluster gate slot, whose
     * blob is a ClusterGateLogMessage, rather than of a cluster scale log.
     *
     * Call after Reset(), which clears the mark.
     */
    void SetClusterGate()
    {
        is_cluster_gate_ = true;
    }

    /**
     * @brief Whether the request replays a cluster gate slot.
     *
     * @return true for a cluster gate slot, false for any other log.
     */
    bool IsClusterGate() const
    {
        return is_cluster_gate_;
    }

    std::pair<bool, CcErrorCode> &UpsertKvErrCode()
    {
        return upsert_kv_err_code_;
    }

private:
    TableName table_name_holder_{
        "",
        0,
        TableType::Primary,
        TableEngine::None};  //  not string owner, sv -> protobuf message.
    std::string_view log_blob_sv_;
    // Temporarily store the currently parsed offset when fetch record from
    // kvstore asynchronously.
    size_t offset_{0};
    uint64_t commit_ts_;
    CcHandlerResult<Void> result_{nullptr};
    bthread::Mutex *external_mux_;
    std::atomic<fault::RecoveryService::WaitingStatus> *external_status_;
    std::atomic<uint64_t> *external_on_fly_cnt_;
    // Reduces race condition by operating on ParseDataLogCc's local
    // on_fly_cnt. Only last ReplayLogCc decreases global on_fly_cnt.
    std::atomic_uint32_t *local_on_fly_cnt_{nullptr};
    bool *recovery_error_;
    bool is_lock_recovery_;
    bool is_cluster_gate_{false};  ///< See SetClusterGate().
    uint16_t first_core_;
    uint16_t next_core_{UINT16_MAX};
    const struct TableSchema *table_schema_{nullptr};
    // Reserved for range split log replay
    std::shared_ptr<std::atomic_uint32_t> range_split_started_{nullptr};

    // Reserved for schema op log replay
    const std::unordered_set<TableName> *range_splitting_;

    std::pair<bool, CcErrorCode> upsert_kv_err_code_{true,
                                                     CcErrorCode::NO_ERROR};
    ParseDataLogCc *parse_cc_{nullptr};

    // Range split commit ts per range for the current table, if available.
    const std::unordered_map<int32_t, uint64_t> *split_ranges_{nullptr};

    friend std::ostream &operator<<(std::ostream &outs,
                                    txservice::ReplayLogCc *r);
};

struct ParseDataLogCc : public CcRequestBase
{
public:
    ParseDataLogCc() = default;

    void Reset(const std::string &log_records,
               uint32_t cc_ng_id,
               int64_t cc_ng_term,
               bthread::Mutex &mux,
               std::atomic<fault::RecoveryService::WaitingStatus> &status,
               std::atomic<uint64_t> &on_fly_cnt,
               bool &recovery_error,
               const bool is_lock_recovery = false,
               const std::unordered_map<TableName,
                                        std::unordered_map<int32_t, uint64_t>>
                   *split_range_info = nullptr)
    {
        log_records_sv_ =
            std::string_view(log_records.data(), log_records.size());
        cc_ng_id_ = cc_ng_id;
        cc_ng_term_ = cc_ng_term;
        assert(cc_ng_term_ >= 0);
        mux_ = &mux;
        status_ = &status;
        on_fly_cnt_ = &on_fly_cnt;
        recovery_error_ = &recovery_error;
        is_lock_recovery_ = is_lock_recovery;
        split_range_info_ = split_range_info;
    }

    void Reset(::txlog::ReplayMessage &&replay_message,
               uint32_t cc_ng_id,
               int64_t cc_ng_term,
               bthread::Mutex &mux,
               std::atomic<fault::RecoveryService::WaitingStatus> &status,
               std::atomic<uint64_t> &on_fly_cnt,
               bool &recovery_error,
               const bool is_lock_recovery = false,
               const std::unordered_map<TableName,
                                        std::unordered_map<int32_t, uint64_t>>
                   *split_range_info = nullptr)
    {
        replay_message_ =
            std::make_unique<::txlog::ReplayMessage>(std::move(replay_message));
        log_records_sv_ =
            std::string_view(replay_message_->binary_log_records().data(),
                             replay_message_->binary_log_records().size());
        cc_ng_id_ = cc_ng_id;
        cc_ng_term_ = cc_ng_term;
        assert(cc_ng_term_ >= 0);
        mux_ = &mux;
        status_ = &status;
        on_fly_cnt_ = &on_fly_cnt;
        recovery_error_ = &recovery_error;
        is_lock_recovery_ = is_lock_recovery;
        split_range_info_ = split_range_info;
    }

    bool Execute(CcShard &ccs) override
    {
        size_t offset = 0;
        // core of first key in log
        uint32_t core_rand = butil::fast_rand();
        uint16_t dest_core = static_cast<uint16_t>(core_rand % ccs.core_cnt_);
        std::vector<ReplayLogCc *> replay_cc_list;
        replay_cc_list.reserve(160);
        while (offset < log_records_sv_.size())
        {
            // 8-byte for commit_ts
            uint64_t commit_ts = *reinterpret_cast<const uint64_t *>(
                log_records_sv_.data() + offset);
            offset += sizeof(uint64_t);
            uint64_t tx_number = 0;
            if (is_lock_recovery_)
            {
                // 8-byte for tx_number
                tx_number = *reinterpret_cast<const uint64_t *>(
                    log_records_sv_.data() + offset);
                offset += sizeof(uint64_t);
            }
            // 4-byte for log_blob length
            uint32_t blob_length = *reinterpret_cast<const uint32_t *>(
                log_records_sv_.data() + offset);
            offset += sizeof(uint32_t);

            std::string_view blob(log_records_sv_.data() + offset, blob_length);
            offset += blob_length;

            // parse log_blob
            size_t blob_offset = 0;
            while (blob_offset < blob.size())
            {
                // 1-byte integer for the length of the table name
                uint8_t table_name_len = *reinterpret_cast<const uint8_t *>(
                    blob.data() + blob_offset);
                blob_offset += sizeof(uint8_t);

                // Table name string
                std::string_view table_name_view(blob.data() + blob_offset,
                                                 table_name_len);
                blob_offset += table_name_len;
                TableEngine table_engine =
                    static_cast<TableEngine>(blob.data()[blob_offset]);
                blob_offset += sizeof(uint8_t);
                // 1-byte integer for the type of table
                uint8_t table_type_number = *reinterpret_cast<const uint8_t *>(
                    blob.data() + blob_offset);
                TableType table_type;
                switch (table_type_number)
                {
                case 0:
                    table_type = TableType::Primary;
                    break;
                case 1:
                    table_type = TableType::Secondary;
                    break;
                case 2:
                    table_type = TableType::UniqueSecondary;
                    break;
                default:
                    // Should not have meta table in data log.
                    table_type = TableType::Primary;
                    LOG(FATAL) << "Invalid table type in data log: "
                               << table_type_number;
                    assert(false);
                    break;
                }
                blob_offset += sizeof(uint8_t);

                // 4-byte integer for the length of the serialized
                // records from the table
                uint32_t kv_len = *reinterpret_cast<const uint32_t *>(
                    blob.data() + blob_offset);
                blob_offset += sizeof(uint32_t);
                if (table_engine == TableEngine::EloqSql ||
                    table_engine == TableEngine::EloqDoc)
                {
                    dest_core = (dest_core + 1) % ccs.core_cnt_;
                }
                else
                {
                    size_t hash =
                        ccs.GetCatalogFactory(table_engine)
                            ->KeyHash(blob.data(), blob_offset, nullptr);
                    dest_core = hash ? Sharder::MapKeyHashToBucketId(hash) %
                                           ccs.core_cnt_
                                     : (dest_core + 1) % ccs.core_cnt_;
                }
                ReplayLogCc *cc_req = replay_cc_pool_.NextRequest();
                replay_cc_list.push_back(cc_req);
                assert(cc_ng_term_ >= 0);
                cc_req->Reset(
                    cc_ng_id_,
                    cc_ng_term_,
                    table_name_view,
                    table_type,
                    table_engine,
                    std::string_view(blob.data() + blob_offset, kv_len),
                    commit_ts,
                    tx_number,
                    *mux_,
                    *status_,
                    *on_fly_cnt_,
                    *recovery_error_,
                    is_lock_recovery_,
                    nullptr,
                    nullptr,
                    dest_core,
                    this,
                    split_range_info_);

                blob_offset += kv_len;
            }
        }
        if (replay_cc_list.empty())
        {
            on_fly_cnt_->fetch_sub(1, std::memory_order_relaxed);
            replay_message_.reset(nullptr);
            return true;
        }
        std::atomic_uint32_t *local_on_fly_cnt =
            new std::atomic_uint32_t(replay_cc_list.size());

        for (auto cc_req : replay_cc_list)
        {
            cc_req->SetLocalOnFlyCnt(local_on_fly_cnt);
            ccs.Enqueue(ccs.core_id_, cc_req->FirstCore(), cc_req);
        }
        return false;
    }

    void OnFinish()
    {
        replay_message_.reset(nullptr);
        Free();
    }

private:
    std::unique_ptr<::txlog::ReplayMessage> replay_message_{nullptr};
    std::string_view log_records_sv_;
    uint32_t cc_ng_id_;
    int64_t cc_ng_term_{-1};
    bthread::Mutex *mux_;
    std::atomic<fault::RecoveryService::WaitingStatus> *status_;
    std::atomic<uint64_t> *on_fly_cnt_;
    bool *recovery_error_;
    bool is_lock_recovery_;
    const std::unordered_map<TableName, std::unordered_map<int32_t, uint64_t>>
        *split_range_info_{nullptr};
};

struct BroadcastStatisticsCc
    : public TemplatedCcRequest<BroadcastStatisticsCc, Void>
{
public:
    BroadcastStatisticsCc() = default;

    void Reset(uint32_t ng_id,
               const TableName *table_name,
               uint64_t schema_version,
               const remote::NodeGroupSamplePool &remote_sample_pool,
               TxNumber tx_number,
               int64_t tx_term,
               CcHandlerResult<Void> *res)
    {
        TemplatedCcRequest<BroadcastStatisticsCc, Void>::Reset(
            &catalog_ccm_name, res, ng_id, tx_number, tx_term);

        sampling_table_name_ = table_name;
        schema_version_ = schema_version;
        remote_sample_pool_ = &remote_sample_pool;
    }

    const TableName *SamplingTableName() const
    {
        return sampling_table_name_;
    }

    uint64_t SchemaVersion() const override
    {
        return schema_version_;
    }

    const remote::NodeGroupSamplePool *SamplePool() const
    {
        return remote_sample_pool_;
    }

protected:
    const TableName *sampling_table_name_{nullptr};
    uint64_t schema_version_{UINT64_MAX};
    const remote::NodeGroupSamplePool *remote_sample_pool_{nullptr};
};

struct AnalyzeTableAllCc : public TemplatedCcRequest<AnalyzeTableAllCc, Void>
{
public:
    struct SamplePoolBase
    {
        virtual ~SamplePoolBase() = default;
        virtual uint32_t Size() const = 0;
    };

    template <typename KeyT, typename CopyKey>
    struct SamplePool : public SamplePoolBase
    {
    public:
        explicit SamplePool(uint32_t capacity) : random_pairing_(capacity)
        {
        }

        // Template method is not allowd to be virtual.
        void Insert(const KeyT &key)
        {
            random_pairing_.Insert(key, ++counter_);
        }

        // Template method is not allowd to be virtual.
        const std::vector<KeyT> &SampleKeys() const
        {
            return random_pairing_.SampleKeys();
        }

        uint32_t Size() const override
        {
            return random_pairing_.Size();
        }

    public:
        RandomPairing<KeyT, CopyKey> random_pairing_;
        size_t counter_{0};
    };

public:
    AnalyzeTableAllCc() = default;

    void Reset(const TableName *table_name,
               uint32_t node_group_id,
               TxNumber tx_number,
               int64_t tx_term,
               CcHandlerResult<Void> *res)
    {
        TemplatedCcRequest<AnalyzeTableAllCc, Void>::Reset(
            table_name, res, node_group_id, tx_number, tx_term);

        Clear();
    }

    void ResetCcm()
    {
        ccm_ = nullptr;
    }

    bool PinStoreRanges(CcShard *shard)
    {
        bool all_pinned = true;

        TableName range_table_name(table_name_->StringView(),
                                   TableType::RangePartition,
                                   table_name_->Engine());
        std::map<TxKey, TableRangeEntry::uptr> *range_map =
            shard->GetTableRangesForATable(range_table_name, node_group_id_);

        for (auto &[range_key, range_entry] : *range_map)
        {
            uint32_t partition_id = range_entry->GetRangeInfo()->PartitionId();
            uint32_t bucket_owner =
                shard->GetRangeOwner(partition_id, node_group_id_)
                    ->BucketOwner();
            if (bucket_owner == node_group_id_)
            {
                bool pinned = pinned_store_ranges_.count(range_entry.get()) > 0;
                if (!pinned)
                {
                    // Pin store range so that it cannot be kicked out
                    // during analyze.
                    const StoreRange *store_range =
                        range_entry->PinStoreRange();
                    if (store_range)
                    {
                        pinned_store_ranges_.insert(range_entry.get());
                    }
                    else
                    {
                        range_entry->FetchRangeSlices(range_table_name,
                                                      this,
                                                      node_group_id_,
                                                      ng_term_,
                                                      shard);
                        all_pinned = false;
                        break;
                    }
                }
            }
        }

        return all_pinned;
    }

    void UnPinStoreRanges()
    {
        for (TableRangeEntry *range_entry : pinned_store_ranges_)
        {
            range_entry->UnPinStoreRange();
        }
    }

    const std::unordered_set<TableRangeEntry *> PinnedStoreRanges() const
    {
        return pinned_store_ranges_;
    }

private:
    void Clear()
    {
        key_sample_pool_.reset(nullptr);
        store_slice_sample_pool_.reset(nullptr);
        built_slice_sample_pool_ = false;
        pinned_store_ranges_.clear();
        pin_slice_idx_ = 0;
        pinned_slice_id_.Reset();
        continue_key_ = TxKey();
        visit_keys_ = 0;
        visit_slices_ = 0;
    }

public:
    constexpr static uint32_t sample_pool_capacity_{1024};
    std::unique_ptr<SamplePoolBase> key_sample_pool_{nullptr};
    std::unique_ptr<SamplePoolBase> store_slice_sample_pool_{nullptr};

    bool built_slice_sample_pool_{false};
    std::unordered_set<TableRangeEntry *> pinned_store_ranges_;

    size_t pin_slice_idx_{0};
    RangeSliceId pinned_slice_id_;

    TxKey continue_key_;

    uint32_t visit_keys_{0};
    uint32_t visit_slices_{0};
};

// Execute cache reloading callback implemented by computing layer.
struct ReloadCacheCc : public TemplatedCcRequest<ReloadCacheCc, Void>
{
    ReloadCacheCc() = default;
    virtual ~ReloadCacheCc() = default;

    ReloadCacheCc(const ReloadCacheCc &) = delete;
    ReloadCacheCc(ReloadCacheCc &&) = delete;

    bool Execute(CcShard &ccs) override
    {
        if (!done_)
        {
            if (SystemHandler *sys_handler = ccs.GetSystemHandler();
                sys_handler)
            {
                sys_handler->ReloadCache(
                    [&ccs, this](bool ok)
                    {
                        done_ = true;
                        ok_ = ok;
                        ccs.Enqueue(this);
                    });
                return false;
            }
            else
            {
                done_ = true;
                ok_ = true;
            }
        }

        if (ok_)
        {
            res_->SetFinished();
        }
        else
        {
            res_->SetError(CcErrorCode::SYSTEM_HANDLER_ERR);
        }
        return true;
    }

    void Reset(CcHandlerResult<Void> *res)
    {
        res_ = res;
        done_ = false;
        ok_ = false;
    }

private:
    bool done_{false};
    bool ok_{false};
};

// Invalidate table cache and table meta cache in TxService for given table.
// Mainly used after Physical importing.
struct InvalidateTableCacheCc
    : public TemplatedCcRequest<InvalidateTableCacheCc, Void>
{
    InvalidateTableCacheCc() = default;

    void Reset(const TableName *table_name,
               uint32_t node_group_id,
               TxNumber tx_number,
               int64_t tx_term,
               CcHandlerResult<Void> *res)
    {
        TemplatedCcRequest<InvalidateTableCacheCc, Void>::Reset(
            &catalog_ccm_name, res, node_group_id, tx_number, tx_term);

        invalidate_table_name_ = table_name;
    }

    void ResetCcm()
    {
        ccm_ = nullptr;
    }

    const TableName *invalidate_table_name_{nullptr};
};

struct FaultInjectCC : public TemplatedCcRequest<FaultInjectCC, bool>
{
public:
    FaultInjectCC() : fault_name_(nullptr), fault_paras_(nullptr)
    {
    }

    virtual ~FaultInjectCC() = default;

    FaultInjectCC(const FaultInjectCC &rhs) = delete;
    FaultInjectCC(FaultInjectCC &&rhs) = delete;

    bool Execute(CcShard &ccs) override
    {
        txservice::FaultInject::Instance().InjectFault(*fault_name_,
                                                       *fault_paras_);
        res_->SetFinished();
        return true;
    }

    void Reset(const std::string *fault_name,
               const std::string *fault_paras,
               CcHandlerResult<bool> *res)
    {
        fault_name_ = fault_name;
        fault_paras_ = fault_paras;
        res_ = res;
    }

    const std::string *FaultName() const
    {
        return fault_name_;
    }

    const std::string *FaultParas() const
    {
        return fault_paras_;
    }

private:
    const std::string *fault_name_;
    const std::string *fault_paras_;
};

struct CleanCcEntryForTestCc
    : public TemplatedCcRequest<CleanCcEntryForTestCc, bool>
{
public:
    CleanCcEntryForTestCc()
        : key_(nullptr),
          key_str_(nullptr),
          key_shard_code_(0U),
          only_archives_(false)
    {
    }

    CleanCcEntryForTestCc(const CleanCcEntryForTestCc &rhs) = delete;
    CleanCcEntryForTestCc(CleanCcEntryForTestCc &&rhs) = delete;

    void Reset(const TableName *tn,
               const TxKey *key,
               bool only_archives,
               bool flush,
               uint32_t key_shard_code,
               uint64_t tx_number,
               int64_t tx_term,
               CcHandlerResult<bool> *res)
    {
        uint32_t ng_id = Sharder::Instance().ShardToCcNodeGroup(key_shard_code);
        TemplatedCcRequest<CleanCcEntryForTestCc, bool>::Reset(
            tn, res, ng_id, tx_number, tx_term);
        key_ = key;
        key_str_ = nullptr;
        key_shard_code_ = key_shard_code;
        only_archives_ = only_archives;
        flush_ = flush;
        res_ = res;
    }

    void Reset(const TableName *tn,
               const std::string *key_str,
               bool only_archives,
               bool flush,
               uint32_t key_shard_code,
               uint64_t tx_number,
               int64_t tx_term,
               CcHandlerResult<bool> *res)
    {
        uint32_t ng_id = Sharder::Instance().ShardToCcNodeGroup(key_shard_code);
        TemplatedCcRequest<CleanCcEntryForTestCc, bool>::Reset(
            tn, res, ng_id, tx_number, tx_term);
        key_ = nullptr;
        key_str_ = key_str;
        key_shard_code_ = key_shard_code;
        only_archives_ = only_archives;
        flush_ = flush;
        res_ = res;
    }

    const TxKey *Key() const
    {
        return key_;
    }

    bool OnlyCleanArchives() const
    {
        return only_archives_;
    }

    bool WithFlush() const
    {
        return flush_;
    }

private:
    const TxKey *key_;
    const std::string *key_str_;
    uint32_t key_shard_code_;
    bool only_archives_;
    bool flush_;
};

struct CheckDeadLockResult
{
    /**
     * Record the transactions which are holding or waiting lock on this
     * ccentry.
     */
    struct EntryLockInfo
    {
        // The txids that has acquired the lock on the ccentry
        std::unordered_set<uint64_t> lock_txids;
        // The txids that is waiting the lock on the ccentry
        std::unordered_set<uint64_t> wait_txids;
    };

    CheckDeadLockResult() : unfinish_count_(0)
    {
    }

    void Reset()
    {
        entry_lock_info_vec_.resize(
            Sharder::Instance().GetLocalCcShardsCount());
        for (size_t i = 0; i < entry_lock_info_vec_.size(); i++)
        {
            entry_lock_info_vec_[i].clear();
        }

        txid_ety_lock_count_.resize(
            Sharder::Instance().GetLocalCcShardsCount());
        for (size_t i = 0; i < txid_ety_lock_count_.size(); i++)
        {
            txid_ety_lock_count_[i].clear();
        }

        unfinish_count_.store((int16_t) entry_lock_info_vec_.size(),
                              std::memory_order_relaxed);
    }

    // Every vector element corresponding to a core, the element is the map
    // between the ccentry's address and its locked and waited txids.
    std::vector<std::unordered_map<uint64_t, EntryLockInfo>>
        entry_lock_info_vec_;
    // Every vector element corresponding to a core, the element is the map
    // between txid and its locked entrys
    std::vector<std::unordered_map<uint64_t, uint32_t>> txid_ety_lock_count_;
    std::atomic_int16_t unfinish_count_;
};

struct CheckDeadLockCc : public CcRequestBase
{
public:
    CheckDeadLockCc()
    {
    }

    virtual ~CheckDeadLockCc() = default;
    CheckDeadLockCc(const CheckDeadLockCc &rhs) = delete;
    CheckDeadLockCc(CheckDeadLockCc &&rhs) = delete;

    bool Execute(CcShard &ccs) override
    {
        ccs.CollectLockWaitingInfo(dead_lock_result_);

        int16_t count = dead_lock_result_.unfinish_count_.fetch_sub(
            1, std::memory_order_acq_rel);
        if (count == 1)
        {
            DeadLockCheck::MergeLocalWaitingLockInfo(dead_lock_result_);
        }
        return true;
    }

    void Reset()
    {
        dead_lock_result_.Reset();
    }

    void Free() override
    {
        if (dead_lock_result_.unfinish_count_.load(std::memory_order_relaxed) ==
            0)
        {
            CcRequestBase::Free();
        }
    }

    CheckDeadLockResult &GetDeadLockResult()
    {
        return dead_lock_result_;
    }

protected:
    CheckDeadLockResult dead_lock_result_;
};

struct AbortTransactionCc : public CcRequestBase
{
public:
    AbortTransactionCc() : entry_addr_(0), tx_id_wait_(0)
    {
    }

    virtual ~AbortTransactionCc() = default;
    AbortTransactionCc(const AbortTransactionCc &rhs) = delete;
    AbortTransactionCc(AbortTransactionCc &&rhs) = delete;

    bool Execute(CcShard &ccs) override
    {
        // Can not sure the entry is in memory, so here verify by
        // ccs.GetLockHoldingTxs
        LruEntry *lru_entry = reinterpret_cast<LruEntry *>(entry_addr_);
        const std::unordered_map<
            NodeGroupId,
            absl::flat_hash_map<TxNumber, TxLockInfo::uptr>> &ltxs =
            ccs.GetLockHoldingTxs();

        auto it_ng = ltxs.find(node_id_);
        // Maybe the ng leader has transfer to other node.
        if (it_ng != ltxs.end())
        {
            auto it_info = it_ng->second.find(tx_id_lock_);
            // Maybe the tx has taken part in more than dead lock cycles, and
            // it has been release in other cycle.
            if (it_info != it_ng->second.end() &&
                it_info->second->cce_list_.find(lru_entry) !=
                    it_info->second->cce_list_.end())
            {
                NonBlockingLock *key_lock = lru_entry->GetKeyLock();
                if (key_lock != nullptr)
                {
                    key_lock->AbortQueueRequest(tx_id_wait_);
                }
            }
        }

        return true;
    }

    void Reset(uint64_t entry_addr,
               TxNumber tx_id_lock,
               TxNumber tx_id_wait,
               uint32_t node_id)
    {
        entry_addr_ = entry_addr;
        tx_id_lock_ = tx_id_lock;
        tx_id_wait_ = tx_id_wait;
        node_id_ = node_id;
    }

    uint64_t GetEntryAddr()
    {
        return entry_addr_;
    }
    TxNumber GetWaitTxId()
    {
        return tx_id_wait_;
    }
    TxNumber GetTxIdLock()
    {
        return tx_id_lock_;
    }
    uint32_t GetNodeId()
    {
        return node_id_;
    }

protected:
    uint64_t entry_addr_;
    TxNumber tx_id_lock_;
    TxNumber tx_id_wait_;
    uint32_t node_id_;
};

/**
 * @brief Kickout the cc entries whose commit_ts less than @ckpt_ts.
 *
 * NOTE: Should ensure that all entries already be flushed into data store
 * before kickout them.
 *
 */
struct KickoutCcEntryCc : public TemplatedCcRequest<KickoutCcEntryCc, Void>
{
public:
    static constexpr size_t KickoutPageBatchSize = 32;

    enum struct KickoutStatus
    {
        Ongoing,
        Finished,
        Error
    };

    KickoutCcEntryCc() = default;

    KickoutCcEntryCc(const TableName &table_name,
                     const uint32_t ng_id,
                     uint16_t core_cnt,
                     CcHandlerResult<Void> *res,
                     CleanType clean_type,
                     const TxKey *start_key = nullptr,
                     const TxKey *end_key = nullptr,
                     std::vector<uint16_t> *bucket_ids = nullptr,
                     uint64_t clean_ts = 0,
                     int32_t range_id = INT32_MAX,
                     uint64_t range_version = UINT64_MAX)
        : clean_type_(clean_type),
          bucket_ids_(bucket_ids),
          clean_ts_(clean_ts),
          range_id_(range_id),
          range_version_(range_version),
          start_key_(start_key),
          end_key_(end_key),
          unfinished_cnt_(core_cnt),
          err_code_(CcErrorCode::NO_ERROR)
    {
        table_name_ = &table_name;
        node_group_id_ = ng_id;
        res_ = res;
        for (uint16_t i = 0; i < core_cnt; ++i)
        {
            resume_key_.emplace_back(TxKey());
        }

        if (clean_type == CleanType::CleanCcm)
        {
            upsert_kv_err_code_ = {false, CcErrorCode::NO_ERROR};
        }
    }

    KickoutCcEntryCc(const KickoutCcEntryCc &rhs) = delete;
    KickoutCcEntryCc(KickoutCcEntryCc &&rhs) = delete;

    void Reset(const TableName &table_name,
               const uint32_t ng_id,
               CcHandlerResult<Void> *res,
               uint16_t core_cnt,
               CleanType clean_type,
               const TxKey *start_key = nullptr,
               const TxKey *end_key = nullptr,
               std::vector<uint16_t> *bucket_ids = nullptr,
               uint64_t clean_ts = 0,
               int32_t range_id = INT32_MAX,
               uint64_t range_version = UINT64_MAX)
    {
        // Reset struct members with passed in args
        table_name_ = &table_name;
        node_group_id_ = ng_id;
        res_ = res;
        unfinished_cnt_.store(core_cnt, std::memory_order_release);
        err_code_ = CcErrorCode::NO_ERROR;
        bucket_ids_ = bucket_ids;
        clean_type_ = clean_type;
        clean_ts_ = clean_ts;
        range_id_ = range_id;
        range_version_ = range_version;
        resume_key_.clear();
        start_key_ = start_key ? start_key->KeyPtr() : nullptr;
        end_key_ = end_key ? end_key->KeyPtr() : nullptr;
        start_key_str_ = nullptr;
        end_key_str_ = nullptr;
        resume_key_.resize(core_cnt);

        if (clean_type == CleanType::CleanCcm)
        {
            upsert_kv_err_code_ = {false, CcErrorCode::NO_ERROR};
        }
    }

    void Reset(const TableName &table_name,
               const uint32_t ng_id,
               uint16_t core_cnt,
               CcHandlerResult<Void> *res,
               CleanType clean_type,
               const std::string *start_key = nullptr,
               const std::string *end_key = nullptr,
               std::vector<uint16_t> *bucket_ids = nullptr,
               uint64_t clean_ts = 0,
               int32_t range_id = INT32_MAX,
               uint64_t range_version = UINT64_MAX)
    {
        start_key_str_ = start_key;
        end_key_str_ = end_key;
        start_key_ = nullptr;
        end_key_ = nullptr;
        table_name_ = &table_name;
        node_group_id_ = ng_id;
        res_ = res;
        unfinished_cnt_.store(core_cnt, std::memory_order_release);
        err_code_ = CcErrorCode::NO_ERROR;
        bucket_ids_ = bucket_ids;
        clean_type_ = clean_type;
        clean_ts_ = clean_ts;
        range_id_ = range_id;
        range_version_ = range_version;
        resume_key_.clear();
        resume_key_.resize(core_cnt);
        if (clean_type == CleanType::CleanCcm)
        {
            upsert_kv_err_code_ = {false, CcErrorCode::NO_ERROR};
        }
    }

    bool Execute(CcShard &ccs) override
    {
        int64_t ng_term = Sharder::Instance().LeaderTerm(node_group_id_);
        if (ng_term < 0 && clean_type_ == CleanType::CleanDeletedData)
        {
            // Purge deleted data is the only type of kickout cc that will
            // be executed on standby node.
            int64_t standby_term = Sharder::Instance().StandbyNodeTerm();
            int64_t candidate_standby_term =
                Sharder::Instance().CandidateStandbyNodeTerm();
            ng_term = std::max(standby_term, candidate_standby_term);
        }

        if (ng_term < 0)
        {
            return SetError(CcErrorCode::TX_NODE_NOT_LEADER);
        }

        if (clean_type_ == CleanType::CleanCcm)
        {
            // only the first core can safely access `ddl_err_code`
            // the value of `upsert_kv_err_code_.first` will be updated to
            // true before calling `UpsertTable` function.
            bool resume_from_upsert_kv =
                ccs.core_id_ == 0 && upsert_kv_err_code_.first == true;

            if (!resume_from_upsert_kv)
            {
                const TableName base_table_name{
                    table_name_->GetBaseTableNameSV(),
                    TableType::Primary,
                    table_name_->Engine()};
                const CatalogEntry *catalog_entry =
                    ccs.GetCatalog(base_table_name, node_group_id_);

                if (catalog_entry == nullptr)
                {
                    //  Fetch catalog
                    ccs.FetchCatalog(
                        base_table_name, node_group_id_, ng_term, this);
                    return false;
                }

                if (catalog_entry->schema_version_ >= clean_ts_)
                {
                    // This is an out-dated request. The table has already been
                    // cleaned and updated.
                    return SetFinish();
                }

                if (!CleanCcMap(ccs))
                {
                    // Current ccmap has more page
                    // Yield
                    ccs.Enqueue(ccs.LocalCoreId(), this);
                    return false;
                }

                if (ccs.core_id_ == 0 && !txservice_skip_kv &&
                    !Sharder::Instance()
                         .GetDataStoreHandler()
                         ->IsSharedStorage())
                {
                    if (catalog_entry == nullptr)
                    {
                        //  Fetch catalog
                        ccs.FetchCatalog(
                            base_table_name, node_group_id_, ng_term, this);
                        return false;
                    }

                    if (catalog_entry->schema_ != nullptr &&
                        catalog_entry->dirty_schema_ != nullptr)
                    {
                        assert(ccs.core_id_ == 0);
                        // Enter ddl phase, update the value of
                        // `ddl_err_code.first` to true
                        upsert_kv_err_code_ = {true, CcErrorCode::NO_ERROR};
                        Sharder::Instance().GetDataStoreHandler()->UpsertTable(
                            catalog_entry->schema_.get(),
                            catalog_entry->dirty_schema_.get(),
                            OperationType::TruncateTable,
                            clean_ts_,
                            node_group_id_,
                            ng_term,
                            nullptr,
                            nullptr,
                            this,
                            &ccs,
                            &upsert_kv_err_code_.second);
                        return false;
                    }
                }

                return SetFinish();
            }
            else
            {
                assert(ccs.core_id_ == 0);
                if (upsert_kv_err_code_.second != CcErrorCode::NO_ERROR)
                {
                    return SetError(upsert_kv_err_code_.second);
                }
                else
                {
                    return SetFinish();
                }
            }
        }

        CcMap *ccm = ccs.GetCcm(*table_name_, node_group_id_);

        if (ccm != nullptr)
        {
            // DataMigration adds a bucket write lock, so we can ensure that
            // range splits will not occur. There is no read lock on the
            // catalog, and there is a situation where a table is deleted and
            // then created. So the key range may be changed.
            if (clean_type_ == CleanType::CleanRangeDataForMigration)
            {
                // The version of the range has changed, which means that the
                // key range of the range has changed. `start_key_` and
                // `end_key_` no longer represent the correct key range.
                if (!ccs.CheckRangeVersion(*table_name_,
                                           node_group_id_,
                                           range_id_,
                                           range_version_))
                {
                    return SetFinish();
                }
            }

            return ccm->Execute(*this);
        }
        else
        {
            // If no ccmap for this table, nothing to kickout, notify finish
            // directly.
            return SetFinish();
        }
    }

    void SetUnfinishedCoreCnt(size_t core_cnt)
    {
        unfinished_cnt_ = core_cnt;
        size_t resume_key_vec_size = resume_key_.size();
        if (resume_key_vec_size < core_cnt)
        {
            for (size_t idx = resume_key_vec_size; idx < core_cnt; ++idx)
            {
                resume_key_.emplace_back(TxKey());
            }
        }
    }

    const TxKey *ResumeKey(uint16_t core_id) const
    {
        return &resume_key_.at(core_id);
    }

    void SetResumeKey(TxKey key, uint16_t core_id)
    {
        assert(key.IsOwner());
        resume_key_.at(core_id) = std::move(key);
    }

    const void *StartKey() const
    {
        return start_key_;
    }

    const void *EndKey() const
    {
        return end_key_;
    }

    void SetDecodedStartKey(TxKey key)
    {
        assert(key.IsOwner());
        decoded_start_key_ = std::move(key);
        start_key_ = decoded_start_key_.KeyPtr();
    }

    void SetDecodedEndKey(TxKey key)
    {
        assert(key.IsOwner());
        decoded_end_key_ = std::move(key);
        end_key_ = decoded_end_key_.KeyPtr();
    }

    const std::string *StartKeyStr() const
    {
        return start_key_str_;
    }

    const std::string *EndKeyStr() const
    {
        return end_key_str_;
    }

    void SetStartKey(const void *key)
    {
        start_key_ = key;
    }

    void SetEndKey(const void *key)
    {
        end_key_ = key;
    }

    bool SetFinish()
    {
        if (unfinished_cnt_.fetch_sub(1, std::memory_order_acq_rel) == 1)
        {
            if (res_)
            {
                CcErrorCode err_code =
                    err_code_.load(std::memory_order_relaxed);
                if (err_code == CcErrorCode::NO_ERROR)
                {
                    res_->SetFinished();
                }
                else
                {
                    res_->SetError(err_code);
                }
            }
            return true;
        }
        return false;
    }

    bool SetError(CcErrorCode err_code)
    {
        assert(err_code != CcErrorCode::NO_ERROR);
        err_code_.store(err_code, std::memory_order_release);
        return SetFinish();
    }

    template <typename KeyT,
              typename ValueT,
              bool VersionedRecord,
              bool RangePartitioned>
    bool IsCleanTarget(
        const KeyT &key,
        const CcEntry<KeyT, ValueT, VersionedRecord, RangePartitioned> *entry,
        CcShard *ccs) const
    {
        switch (clean_type_)
        {
        case CleanType::CleanRangeData:
        case CleanType::CleanRangeDataForMigration:
        {
            const KeyT *start = static_cast<const KeyT *>(start_key_);
            const KeyT *end = static_cast<const KeyT *>(end_key_);
            if (start == nullptr || *start < key || *start == key)
            {
                if (end == nullptr)
                {
                    return true;
                }
                return key < *end;
            }

            return false;
        }
        case CleanType::CleanBucketData:
        {
            assert(bucket_ids_ && !bucket_ids_->empty());
            uint16_t bucket_id = Sharder::MapKeyHashToBucketId(key.Hash());
            for (uint16_t id : *bucket_ids_)
            {
                if (bucket_id == id)
                {
                    return true;
                }
            }
            return false;
        }
        case CleanType::CleanForAlterTable:
        {
            return entry->CommitTs() <= clean_ts_ && entry->CommitTs() > 1;
        }
        case CleanType::CleanDeletedData:
        {
            if (entry->PayloadStatus() == RecordStatus::Deleted)
            {
                return true;
            }
            // Expired object is also treated as deleted object.
            if (entry->payload_.cur_payload_ &&
                entry->payload_.cur_payload_->HasTTL())
            {
                if (entry->payload_.cur_payload_->GetTTL() <
                    ccs->NowInMilliseconds())
                {
                    return true;
                }
            }
            return false;
        }
        default:
            assert(false);
            return false;
        }
    }

    bool CanBeCleaned(const LruEntry *entry,
                      bool versioned_cce,
                      bool range_partitioned) const
    {
        switch (clean_type_)
        {
        case CleanType::CleanRangeData:
        case CleanType::CleanRangeDataForMigration:
        case CleanType::CleanBucketData:
        {
            // Cannot clean entries being checkpointed — the checkpoint
            // callback still owns the cce pointer and normally decrements the
            // dirty count, so cleaning here could cause a double-decrement.
            //
            // An alternative approach would be to have
            // DataSyncForHashPartition acquire bucket read locks (as
            // DataSyncForRangePartition already does), which would
            // serialize checkpoint with migration and prevent this race
            // entirely. However, that has significant downsides for hash
            // partitions: checkpoint is dispatched per-core, and each
            // core owns its share of all buckets (128 of 1024 on an 8-core
            // node), so locking all of them via ReadTxRequest adds
            // overhead to every checkpoint cycle even when no migration
            // is in progress.
            //
            // Instead, we skip entries with BeingCkpt=true here and
            // rely on the KickoutCcEntryCc retry loop
            // (template_cc_map.h, Execute(KickoutCcEntryCc&)) to
            // re-enqueue the request. Once the checkpoint callback
            // clears BeingCkpt, the entry is cleaned on the next retry.
            // This only delays migration when there is an active
            // checkpoint on the same bucket — a rare overlap in
            // practice.
            if (versioned_cce)
            {
                if (range_partitioned)
                {
                    return !static_cast<const VersionedLruEntry<true, true> *>(
                                entry)
                                ->GetBeingCkpt();
                }
                else
                {
                    return !static_cast<const VersionedLruEntry<true, false> *>(
                                entry)
                                ->GetBeingCkpt();
                }
            }
            else
            {
                if (range_partitioned)
                {
                    return !static_cast<const VersionedLruEntry<false, true> *>(
                                entry)
                                ->GetBeingCkpt();
                }
                else
                {
                    return !static_cast<
                                const VersionedLruEntry<false, false> *>(entry)
                                ->GetBeingCkpt();
                }
            }
        }
        case CleanType::CleanForAlterTable:
        {
            if (versioned_cce)
            {
                if (range_partitioned)
                {
                    const VersionedLruEntry<true, true> *versioned_entry =
                        static_cast<const VersionedLruEntry<true, true> *>(
                            entry);
                    return versioned_entry->IsFree() &&
                           !versioned_entry->GetBeingCkpt();
                }
                else
                {
                    const VersionedLruEntry<true, false> *versioned_entry =
                        static_cast<const VersionedLruEntry<true, false> *>(
                            entry);
                    return versioned_entry->IsFree() &&
                           !versioned_entry->GetBeingCkpt();
                }
            }
            else
            {
                if (range_partitioned)
                {
                    const VersionedLruEntry<false, true> *versioned_entry =
                        static_cast<const VersionedLruEntry<false, true> *>(
                            entry);
                    return versioned_entry->IsFree() &&
                           !versioned_entry->GetBeingCkpt();
                }
                else
                {
                    const VersionedLruEntry<false, false> *versioned_entry =
                        static_cast<const VersionedLruEntry<false, false> *>(
                            entry);
                    return versioned_entry->IsFree() &&
                           !versioned_entry->GetBeingCkpt();
                }
            }
        }
        case CleanType::CleanDeletedData:
        {
            if (txservice_skip_kv)
            {
                // If no kv is attached, we can evict this entry as long as
                // there's no one trying to access it.
                if (versioned_cce)
                {
                    if (range_partitioned)
                    {
                        const VersionedLruEntry<true, true> *versioned_entry =
                            static_cast<const VersionedLruEntry<true, true> *>(
                                entry);
                        return versioned_entry->GetKeyLock() == nullptr;
                    }
                    else
                    {
                        const VersionedLruEntry<true, false> *versioned_entry =
                            static_cast<const VersionedLruEntry<true, false> *>(
                                entry);
                        return versioned_entry->GetKeyLock() == nullptr;
                    }
                }
                else
                {
                    if (range_partitioned)
                    {
                        const VersionedLruEntry<false, true> *versioned_entry =
                            static_cast<const VersionedLruEntry<false, true> *>(
                                entry);
                        return versioned_entry->GetKeyLock() == nullptr;
                    }
                    else
                    {
                        const VersionedLruEntry<false, false> *versioned_entry =
                            static_cast<
                                const VersionedLruEntry<false, false> *>(entry);
                        return versioned_entry->GetKeyLock() == nullptr;
                    }
                }
            }
            else
            {
                if (versioned_cce)
                {
                    if (range_partitioned)
                    {
                        const VersionedLruEntry<true, true> *versioned_entry =
                            static_cast<const VersionedLruEntry<true, true> *>(
                                entry);
                        return versioned_entry->IsFree() &&
                               !versioned_entry->GetBeingCkpt();
                    }
                    else
                    {
                        const VersionedLruEntry<true, false> *versioned_entry =
                            static_cast<const VersionedLruEntry<true, false> *>(
                                entry);
                        return versioned_entry->IsFree() &&
                               !versioned_entry->GetBeingCkpt();
                    }
                }
                else
                {
                    if (range_partitioned)
                    {
                        const VersionedLruEntry<false, true> *versioned_entry =
                            static_cast<const VersionedLruEntry<false, true> *>(
                                entry);
                        return versioned_entry->IsFree() &&
                               !versioned_entry->GetBeingCkpt();
                    }
                    else
                    {
                        const VersionedLruEntry<false, false> *versioned_entry =
                            static_cast<
                                const VersionedLruEntry<false, false> *>(entry);
                        return versioned_entry->IsFree() &&
                               !versioned_entry->GetBeingCkpt();
                    }
                }
            }
        }
        default:
            assert(false && "Unknown type");
            return false;
        }
    }

    bool CleanCcMap(CcShard &ccs)
    {
        assert(clean_type_ == CleanType::CleanCcm);

        return ccs.CleanCcmPages(*table_name_, node_group_id_, clean_ts_, true);
    }

    CleanType GetCleanType() const
    {
        return clean_type_;
    }

    int32_t GetPartitionId() const
    {
        return range_id_;
    }

private:
    CleanType clean_type_;
    // Target buckets to be cleaned if clean type is CleanBucketData.
    std::vector<uint16_t> *bucket_ids_{nullptr};

    /**
     * @brief The timestamp that bounds a clean.
     *
     * CleanForAlterTable: kicks out every cc entry committed at or below it.
     * CleanCcm (DROP and TRUNCATE TABLE, DROP INDEX): the schema op's commit
     * ts, which for a table op is its commit-stage timestamp P, not the dirty
     * schema's version D. A node group whose catalog entry's schema version is
     * at or above it, or a cc map whose schema ts is, treats the request as
     * outdated and skips it.
     */
    uint64_t clean_ts_{0};
    // Only used by migration
    int32_t range_id_{INT32_MAX};
    uint64_t range_version_{UINT64_MAX};
    const std::string *start_key_str_{nullptr};
    const std::string *end_key_str_{nullptr};
    const void *start_key_{nullptr};
    const void *end_key_{nullptr};
    TxKey decoded_start_key_{};
    TxKey decoded_end_key_{};
    std::vector<TxKey> resume_key_;
    std::atomic_uint16_t unfinished_cnt_{0};
    std::atomic<CcErrorCode> err_code_{CcErrorCode::NO_ERROR};

    // Only first core can access `upsert_kv_err_code_`
    std::pair<bool, CcErrorCode> upsert_kv_err_code_;
};

struct ReleaseDataSyncScanHeapCc : public CcRequestBase
{
public:
    static constexpr size_t VEC_ERASE_BATCH_SIZE = 1000;

    ReleaseDataSyncScanHeapCc(std::vector<FlushRecord> *data_sync_vec,
                              std::vector<FlushRecord> *archive_vec)
        : data_sync_vec_(data_sync_vec), archive_vec_(archive_vec)
    {
    }

    ReleaseDataSyncScanHeapCc(const ReleaseDataSyncScanHeapCc &) = delete;
    ReleaseDataSyncScanHeapCc(ReleaseDataSyncScanHeapCc &&) = delete;

    bool Execute(CcShard &ccs) override
    {
        // Release the data sync vec in same thread that allocated it, the
        // memory freed can be directly refelct to the mi stats allocated and
        // committed, otherwise the the stats updates will delayed to next
        // allocation
        if (data_sync_vec_ != nullptr)
        {
            // to avoid large jitter when releasing big memory chunck,
            // we release memory incremently in batch
            size_t vec_size = data_sync_vec_->size();
            if (vec_size > 0)
            {
                CcShardHeap *scan_heap = ccs.GetShardDataSyncScanHeap();
                mi_heap_t *prev_heap = scan_heap->SetAsDefaultHeap();

#if defined(WITH_JEMALLOC)
                auto prev_arena = scan_heap->SetAsDefaultArena();
#endif

                size_t cnt = 0;
                while (cnt < VEC_ERASE_BATCH_SIZE && data_sync_vec_->size() > 0)
                {
                    data_sync_vec_->pop_back();
                    cnt++;
                }

                int64_t allocated, committed;
                if (data_sync_vec_->size() == 0 &&
                    scan_heap->Full(&allocated, &committed))
                {
                    LOG(ERROR)
                        << "Shared scan heap is still full after release "
                        << vec_size << " allocated: " << allocated
                        << " committed: " << committed
                        << " heap size: " << scan_heap->Threshold();
                }

                mi_heap_set_default(prev_heap);
#if defined(WITH_JEMALLOC)
                JemallocArenaSwitcher::SwitchToArena(prev_arena);
#endif

                if (data_sync_vec_->size() > 0)
                {
                    ccs.Enqueue(this);
                    return false;
                }
            }
        }

        if (archive_vec_ != nullptr)
        {
            size_t vec_size = archive_vec_->size();
            if (vec_size > 0)
            {
                CcShardHeap *scan_heap = ccs.GetShardDataSyncScanHeap();
                mi_heap_t *prev_heap = scan_heap->SetAsDefaultHeap();
#if defined(WITH_JEMALLOC)
                auto prev_arena = scan_heap->SetAsDefaultArena();
#endif

                size_t cnt = 0;
                while (cnt < VEC_ERASE_BATCH_SIZE && archive_vec_->size() > 0)
                {
                    archive_vec_->pop_back();
                    cnt++;
                }

                int64_t allocated, committed;
                if (archive_vec_->size() == 0 &&
                    scan_heap->Full(&allocated, &committed))
                {
                    LOG(ERROR)
                        << "Shared scan heap is still full after release "
                        << vec_size << " allocated: " << allocated
                        << " committed: " << committed
                        << " heap size: " << scan_heap->Threshold();
                }

                mi_heap_set_default(prev_heap);

#if defined(WITH_JEMALLOC)
                JemallocArenaSwitcher::SwitchToArena(prev_arena);
#endif

                if (archive_vec_->size() > 0)
                {
                    ccs.Enqueue(this);
                    return false;
                }
            }
        }

        {
            std::lock_guard<std::mutex> lk(mux_);
            is_finished_ = true;
            cv_.notify_one();
        }

        return false;
    }

    void Wait()
    {
        std::unique_lock<std::mutex> lk(mux_);
        cv_.wait(lk, [this] { return is_finished_ == true; });
    }

    std::mutex mux_;
    std::condition_variable cv_;
    bool is_finished_{false};
    std::vector<FlushRecord> *const data_sync_vec_{nullptr};
    std::vector<FlushRecord> *const archive_vec_{nullptr};
};

struct UpdateKeyCacheCc : public CcRequestBase
{
    static constexpr size_t BatchSize = 256;

    UpdateKeyCacheCc() = default;

    UpdateKeyCacheCc(const UpdateKeyCacheCc &) = delete;
    UpdateKeyCacheCc(UpdateKeyCacheCc &&) = delete;

    void Reset(const TableName &tbl_name,
               uint32_t ng_id,
               int64_t ng_term,
               const TxKey &start_key,
               const TxKey &end_key,
               StoreRange *range,
               CcHandlerResult<Void> *res)

    {
        assert(tbl_name.Type() == TableType::Primary);
        table_name_ = &tbl_name;
        ng_term_ = ng_term;
        node_group_id_ = ng_id;
        start_key_ = &start_key;
        end_key_ = &end_key;
        store_range_ = range;
        hd_res_ = res;
        paused_pos_ = TxKey();
    }

    bool Execute(CcShard &ccs) override
    {
        int64_t ng_term = Sharder::Instance().LeaderTerm(node_group_id_);
        if (ng_term < 0 || ng_term != ng_term_)
        {
            SetFinish();
            return true;
        }

        CcMap *ccm = ccs.GetCcm(*table_name_, node_group_id_);
        assert(ccm != nullptr);

        return ccm->Execute(*this);
    }

    void SetFinish()
    {
        hd_res_->SetFinished();
    }

    const TableName *table_name_{nullptr};
    int64_t ng_term_;
    uint32_t node_group_id_;
    const TxKey *start_key_{nullptr};
    const TxKey *end_key_{nullptr};
    StoreRange *store_range_{nullptr};
    TxKey paused_pos_;
    CcHandlerResult<Void> *hd_res_{nullptr};
};

struct GetTableLastCommitTsCc : public CcRequestBase
{
    GetTableLastCommitTsCc() = delete;
    explicit GetTableLastCommitTsCc(const TableName &table_name,
                                    const uint32_t ng_id,
                                    uint16_t core_cnt)
        : table_name_(table_name),
          node_group_id_(ng_id),
          unfinished_cnt_(core_cnt),
          last_dirty_commit_ts_(0),
          mux_(),
          cv_()
    {
    }

    bool Execute(CcShard &ccs) override
    {
        CcMap *ccm = ccs.GetCcm(table_name_, node_group_id_);
        assert(!table_name_.IsMeta());
        uint64_t last_commit_ts = 0;

        if (ccm != nullptr)
        {
            last_commit_ts = ccm->last_dirty_commit_ts_;
        }

        std::unique_lock<std::mutex> lk(mux_);
        last_dirty_commit_ts_ = std::max(last_commit_ts, last_dirty_commit_ts_);
        if (--unfinished_cnt_ == 0)
        {
            cv_.notify_one();
        }
        return false;
    }

    // Should only be called when all cores finish.
    uint64_t LastCommitTs() const
    {
        assert(unfinished_cnt_ == 0);
        return last_dirty_commit_ts_;
    }

    void Wait()
    {
        std::unique_lock<std::mutex> lk(mux_);
        cv_.wait(lk, [this] { return unfinished_cnt_ == 0; });
    }

private:
    const TableName &table_name_;
    NodeGroupId node_group_id_;
    uint16_t unfinished_cnt_;
    uint64_t last_dirty_commit_ts_;
    std::mutex mux_;
    std::condition_variable cv_;
};

/**
 * Execute command to the object specified by key.
 */
struct ApplyCc : public TemplatedCcRequest<ApplyCc, ObjectCommandResult>
{
private:
    struct LocalTuple
    {
        const TxKey *key_{};
        TxCommand *cmd_{};
    };

    struct RemoteTuple
    {
        const std::string *key_str_{};
        const std::string *cmd_str_{};
        TxCommand *cmd_{nullptr};
        // To say if ApplyCC owner this command, if TRUE, it should release it
        // manually, if FALSE, does not need to release here.
        bool is_owner_{false};
    };

public:
    explicit ApplyCc(bool is_local = true)
    {
        is_local_ = is_local;
        if (is_local_)
        {
            local_input_.key_ = nullptr;
            local_input_.cmd_ = nullptr;
        }
        else
        {
            remote_input_.key_str_ = nullptr;
            remote_input_.cmd_str_ = nullptr;
            remote_input_.cmd_ = nullptr;
            remote_input_.is_owner_ = false;
        }
    }

    ~ApplyCc() override
    {
        if (!is_local_)
        {
            if (remote_input_.is_owner_)
            {
                delete remote_input_.cmd_;
            }
            remote_input_.cmd_ = nullptr;
        }
    };

    bool ValidTermCheck() override
    {
        bool is_standby_tx = IsStandbyTx(TxTerm());
        int64_t cc_ng_term = -1;
        if (is_standby_tx)
        {
            assert(node_group_id_ == Sharder::Instance().NativeNodeGroup());
            cc_ng_term = Sharder::Instance().StandbyNodeTerm();
        }
        else
        {
            cc_ng_term = Sharder::Instance().LeaderTerm(node_group_id_);
        }

        if (ng_term_ < 0)
        {
            ng_term_ = cc_ng_term;
        }

        if (cc_ng_term < 0 || cc_ng_term != ng_term_)
        {
            return false;
        }
        else
        {
            return true;
        }
    }

    void Free() override
    {
        if (!is_local_)
        {
            //  delete cmd_ after ApplyCc finish for reuse
            if (remote_input_.is_owner_)
            {
                delete remote_input_.cmd_;
            }
            remote_input_.cmd_ = nullptr;
            remote_input_.is_owner_ = false;
        }
        CcRequestBase::Free();
    }

    void Reset(const TableName *table_name,
               const uint64_t schema_version,
               const TxKey *key,
               const uint32_t key_shard_code,
               TxCommand *cmd,
               TxCommandResult *cmd_result,
               TxNumber txn,
               int64_t tx_term,
               uint64_t tx_ts,
               CcHandlerResult<ObjectCommandResult> *res,
               CcProtocol proto,
               IsolationLevel iso_level,
               bool commit,
               bool abort_if_oom)
    {
        TemplatedCcRequest<ApplyCc, ObjectCommandResult>::Reset(
            table_name,
            res,
            Sharder::Instance().ShardToCcNodeGroup(key_shard_code),
            txn,
            tx_term,
            proto,
            iso_level);

        if (!is_local_)
        {
            if (remote_input_.is_owner_)
            {
                delete remote_input_.cmd_;
            }
            remote_input_.cmd_ = nullptr;
        }

        is_local_ = true;
        local_input_.key_ = key;
        local_input_.cmd_ = cmd;

        key_shard_code_ = key_shard_code;
        tx_ts_ = tx_ts;
        schema_version_ = schema_version;
        cce_ptr_ = nullptr;
        apply_and_commit_ = commit;
        block_type_ = ApplyBlockType::NoBlocking;
        cache_hit_miss_collected_ = false;
        abort_if_oom_ = abort_if_oom;
    }

    // for remote
    void Reset(const TableName *table_name,
               const uint64_t schema_version,
               const std::string *key_str,
               const uint32_t key_shard_code,
               const std::string *cmd_str,
               TxNumber txn,
               int64_t tx_term,
               uint64_t tx_ts,
               CcHandlerResult<ObjectCommandResult> *res,
               CcProtocol proto,
               IsolationLevel iso_level,
               bool commit,
               bool abort_if_oom)
    {
        TemplatedCcRequest<ApplyCc, ObjectCommandResult>::Reset(
            table_name,
            res,
            Sharder::Instance().ShardToCcNodeGroup(key_shard_code),
            txn,
            tx_term,
            proto,
            iso_level);

        if (!is_local_)
        {
            if (remote_input_.is_owner_)
            {
                delete remote_input_.cmd_;
            }
            remote_input_.cmd_ = nullptr;
        }

        is_local_ = false;
        remote_input_.key_str_ = key_str;
        remote_input_.cmd_str_ = cmd_str;
        remote_input_.cmd_ = nullptr;
        remote_input_.is_owner_ = false;

        key_shard_code_ = key_shard_code;
        tx_ts_ = tx_ts;
        schema_version_ = schema_version;
        cce_ptr_ = nullptr;
        block_type_ = ApplyBlockType::NoBlocking;
        apply_and_commit_ = commit;
        cache_hit_miss_collected_ = false;
        abort_if_oom_ = abort_if_oom;
    }

    bool IsLocal() const
    {
        return is_local_;
    }

    bool IsRemote() const
    {
        return !is_local_;
    }

    bool IsDelete() const
    {
        if (is_local_)
        {
            assert(local_input_.cmd_ != nullptr);
            return local_input_.cmd_ == nullptr ||
                   local_input_.cmd_->IsDelete();
        }
        assert(remote_input_.cmd_ != nullptr);
        return remote_input_.cmd_ == nullptr || remote_input_.cmd_->IsDelete();
    }

    bool IsReadOnly() const
    {
        if (is_local_)
        {
            return local_input_.cmd_ == nullptr ||
                   local_input_.cmd_->IsReadOnly();
        }
        return remote_input_.cmd_ == nullptr ||
               remote_input_.cmd_->IsReadOnly();
    }

    const TxKey *Key() const
    {
        return is_local_ ? local_input_.key_ : nullptr;
    }

    const std::string *KeyImage() const
    {
        return is_local_ ? nullptr : remote_input_.key_str_;
    }

    TxCommand *CommandPtr() const
    {
        return is_local_ ? local_input_.cmd_ : nullptr;
    }

    const std::string *CommandImage() const
    {
        return is_local_ ? nullptr : remote_input_.cmd_str_;
    }

    bool HasCommand() const
    {
        return !is_local_ && remote_input_.cmd_ != nullptr;
    }

    void SetCommand(TxCommand *cmd)
    {
        assert(!is_local_ && remote_input_.cmd_ == nullptr);

        remote_input_.cmd_ = cmd;
        remote_input_.is_owner_ = true;
    }

    TxCommand *GetCommand()
    {
        return is_local_ ? local_input_.cmd_ : remote_input_.cmd_;
    }
    // For remote update command, if NOT apply_and_commit_, it will need move
    // the ownership into ccentry PendingCmd for executing in PostWriteCc.
    void RemoveOwnership()
    {
        remote_input_.is_owner_ = false;
    }

    LruEntry *CcePtr() const
    {
        return cce_ptr_;
    }

    void SetCcePtr(LruEntry *cce)
    {
        cce_ptr_ = cce;
    }

    uint64_t TxTs() const
    {
        return tx_ts_;
    }

    uint64_t SchemaVersion() const override
    {
        return schema_version_;
    }

    /** @return TxMemoryWaitPolicy() of the transaction's abort_if_oom_. */
    MemoryWait MemoryWaitPolicy() const override
    {
        return TxMemoryWaitPolicy(abort_if_oom_);
    }

    union
    {
        LocalTuple local_input_;
        RemoteTuple remote_input_;
    };

    bool is_local_{};
    uint32_t key_shard_code_{};
    uint64_t tx_ts_{1};

    /**
     * Check whether the schema version of the sender node matches the version
     * of the receiver node. Mismatch could happen if a participant node fails
     * after commit_log_op_operation, it may restart and finish its own DDL
     * job(PostWriteAllOp) before other nodes. If a request is then sent from
     * this node to read data in a remote node that has not yet finished its DDL
     * job(PostWriteAllOp), the request could be processed prematurely(because
     * we only check catalog lock in local node), leading to inconsistencies.
     */
    uint64_t schema_version_{0};

    // The pointer of the cc entry to which this request is directed. The
    // pointer is set, when the request locates the cc entry but is blocked
    // due to conflicts in 2PL. After the request is unblocked and acquires
    // the lock, the request's execution resumes without further lookup of
    // the cc entry.
    LruEntry *cce_ptr_{};

    /**
     * Whether the command is also committed on the object, in the same call and
     * without a log. The key's lock is then only taken if somebody else uses
     * the entry. If false, the command is just executed to get its result.
     */
    bool apply_and_commit_{};

    enum struct ApplyBlockType
    {
        NoBlocking = 0,
        BlockOnRead,  // this could be ReadLock or WriteIntent
        BlockOnWriteLock,
        BlockOnFetch,
        BlockOnCondition  // for blocking commands like blpop
    };
    ApplyBlockType block_type_{ApplyBlockType::NoBlocking};

    // Request will be executed more than once when FetchRecord.
    bool cache_hit_miss_collected_{false};
    bool abort_if_oom_{false};
};

struct UploadTxCommandsCc
    : public TemplatedCcRequest<UploadTxCommandsCc, PostProcessResult>
{
public:
    UploadTxCommandsCc()
        : cce_addr_(nullptr),
          object_version_(0),
          commit_ts_(0),
          cmd_str_list_(),
          has_overwrite_(false)
    //,is_remote_(false)
    {
    }

    UploadTxCommandsCc(const UploadTxCommandsCc &rhs) = delete;
    UploadTxCommandsCc(UploadTxCommandsCc &&rhs) = delete;

    bool ValidTermCheck() override
    {
        assert(cce_addr_ != nullptr && cce_addr_->CceLockPtr() != 0 &&
               cce_addr_->Term() > 0);

        int64_t cc_ng_term = Sharder::Instance().LeaderTerm(node_group_id_);
        if (cce_addr_->Term() != cc_ng_term)
        {
            return false;
        }

        assert(cce_addr_->CceLockPtr() != 0);
        KeyGapLockAndExtraData *lock =
            reinterpret_cast<KeyGapLockAndExtraData *>(cce_addr_->CceLockPtr());
        if (lock->GetCcMap() == nullptr)
        {
            assert(lock->GetCcEntry() == nullptr);
            assert(lock->GetCcPage() == nullptr);
            return false;
        }
        else
        {
            ccm_ = lock->GetCcMap();
        }

        assert(ccm_ != nullptr);
        return true;
    }

    void Reset(const CcEntryAddr *addr,
               uint64_t tx_number,
               int64_t tx_term,
               uint64_t object_version,
               uint64_t commit_ts,
               const std::vector<std::string> *cmd_list,
               bool has_overwrite,
               CcHandlerResult<PostProcessResult> *res)
    {
        TemplatedCcRequest<UploadTxCommandsCc, PostProcessResult>::Reset(
            nullptr, res, addr->NodeGroupId(), tx_number, tx_term);

        cce_addr_ = addr;
        object_version_ = object_version;
        commit_ts_ = commit_ts;
        cmd_str_list_ = cmd_list;
        has_overwrite_ = has_overwrite;

        // is_remote_ = false;
        ccm_ = nullptr;
    }

    const CcEntryAddr *CceAddr() const
    {
        return cce_addr_;
    }

    uint64_t ObjectVersion() const
    {
        return object_version_;
    }

    uint64_t CommitTs() const
    {
        return commit_ts_;
    }

    const std::vector<std::string> *CommandList()
    {
        return cmd_str_list_;
    }

    bool HasOverWrite()
    {
        return has_overwrite_;
    }

private:
    const CcEntryAddr *cce_addr_;
    // commit_ts of object before execute these tx commands
    uint64_t object_version_;
    // commit_ts of this transaction.
    uint64_t commit_ts_;
    const std::vector<std::string> *cmd_str_list_;
    bool has_overwrite_;

    // TODO(lzx): remote request, use std::vector<std::string_veiw>* cmds
    //  bool is_remote_{false};
};

struct KeyObjectStandbyForwardCc
    : public TemplatedCcRequest<KeyObjectStandbyForwardCc, Void>
{
public:
    enum DDLPhase
    {
        AcquirePhase,
        KvOpPhase,
        ReleasePhase
    };

    enum Status
    {
        Ongoing = 0,
        Finished = 1,
    };

    KeyObjectStandbyForwardCc()
        : remote_table_name_(empty_sv, TableType::Primary, TableEngine::None),
          key_str_(nullptr),
          object_version_(0),
          commit_ts_(0),
          has_overwrite_(false),
          status_(Status::Ongoing)
    {
    }

    KeyObjectStandbyForwardCc(const KeyObjectStandbyForwardCc &rhs) = delete;
    KeyObjectStandbyForwardCc(KeyObjectStandbyForwardCc &&rhs) = delete;

    bool ValidTermCheck() override
    {
        int64_t standby_node_term = Sharder::Instance().StandbyNodeTerm();
        if (standby_node_term < 0)
        {
            standby_node_term = Sharder::Instance().CandidateStandbyNodeTerm();
        }

        if (standby_node_term < 0)
        {
            return false;
        }
        int64_t primary_node_term =
            PrimaryTermFromStandbyTerm(standby_node_term);

        if (ng_term_ < 0)
        {
            ng_term_ = standby_node_term;
        }

        if (ng_term_ < 0 || standby_node_term != ng_term_ ||
            primary_node_term != primary_leader_term_)
        {
            return false;
        }

        return true;
    }

    void AbortCcRequest(CcErrorCode err_code) override
    {
        size_t shard_idx =
            forward_msg_grp_ % Sharder::Instance().GetLocalCcShardsCount();
        Sharder::Instance().GetCcShard(shard_idx)->Enqueue(this);
    }

    /**
     * @brief A forwarded write waits for shard memory without bound.
     *
     * A standby cannot drop a write its primary forwarded, so this request
     * cannot be rejected: AbortCcRequest() does not end it, it puts it back
     * on its shard's queue. With a bounded wait, the shard cleaner would
     * reject it at the end of every pass once it had waited out the
     * checkpoint-cycle bound, and each time it would run again, park again
     * and wake the cleaner again, with no pause between rounds.
     *
     * The wait ends in one of three ways: memory is freed, the write no
     * longer needs any (FinishesWithoutMemory()), or the shard's parked
     * writes reach their limit and the standby subscribes again
     * (CcShard::EnqueueWaitListIfMemoryFull()).
     * @return MemoryWait::kUnbounded.
     */
    MemoryWait MemoryWaitPolicy() const override
    {
        return MemoryWait::kUnbounded;
    }

    /**
     * @brief The memory held by this request and by the message it carries.
     * @return Bytes.
     */
    size_t ParkedBytes() const override
    {
        return sizeof(*this) +
               (input_msg_ == nullptr ? 0 : input_msg_->SpaceUsedLong());
    }

    /**
     * @brief Whether the data store this standby reads already holds the
     * write.
     *
     * True once the primary has checkpointed past the write and this node's
     * data store shows that checkpoint. The write then need not be applied to
     * a key that is not in memory: a later access loads the key from the
     * store.
     * @return true if the write is covered; always false on a node that is
     * not yet a full standby, or without a data store.
     */
    bool CoveredByCheckpoint() const
    {
        return !txservice_skip_kv &&
               Sharder::Instance().StandbyNodeTerm() >= 0 &&
               Sharder::Instance().GetDataStoreHandler()->IsSharedStorage() &&
               commit_ts_ < Sharder::Instance().NativeNodeGroupCkptTs();
    }

    /**
     * @brief Whether the write must run now instead of waiting for memory.
     *
     * A covered write frees memory rather than takes it
     * (CoveredByCheckpoint()). A standby that is becoming the leader waits
     * for its received writes to finish, and could not free memory for them
     * first: only a checkpoint makes its entries evictable. Applying a write
     * takes about as much memory as its message gives back.
     * @return true if the write must not be parked.
     */
    bool MustNotWaitForMemory() const
    {
        return CoveredByCheckpoint() ||
               Sharder::Instance().StandbyBecomingLeaderNodeTerm() >= 0;
    }

    /**
     * @brief Whether a parked write can finish without shard memory: it must
     * not wait for any (MustNotWaitForMemory()), or its subscription ended and
     * Execute() will discard it.
     */
    bool FinishesWithoutMemory() override
    {
        return !ValidTermCheck() || MustNotWaitForMemory();
    }

    bool Execute(CcShard &ccs) override
    {
        if (status_ == Finished)
        {
            Finish(ccs);
            return true;
        }

        if (!ValidTermCheck())
        {
            return SetFinish(ccs);
        }

        if (!updated_local_seq_id_)
        {
            if (!ccs.UpdateLastReceivedStandbySequenceId(*fwd_req_))
            {
                // No need to process msg
                return SetFinish(ccs);
            }
            updated_local_seq_id_ = true;
            if (table_name_->IsMeta())
            {
                // pin node group since it is unsafe to resubscribe/escalate
                // during ddl change.
                int64_t term = Sharder::Instance().TryPinStandbyNodeGroupData();
                if (term < 0)
                {
                    return SetFinish(ccs);
                }
            }
            uint16_t data_core_id = (key_shard_code_ & 0x3FF) % ccs.core_cnt_;
            if (data_core_id != ccs.core_id_)
            {
                // Move the request to where the data belongs to.
                ccs.Enqueue(ccs.core_id_, data_core_id, this);
                return false;
            }
        }

        assert(table_name_->StringView() != empty_sv);
        CcMap *ccm = ccs.GetCcm(*table_name_, node_group_id_);

        if (ccm == nullptr)
        {
            // Find base table name for index table.
            // Fetch/Get Catalog is based on base table name, but Get
            // ccmap is based on the real table name, for example, index
            // should get the corresponding sk_ccmap.
            assert(!table_name_->IsMeta());
            InitCcmResult init_res = ccs.InitCcm(
                *table_name_, node_group_id_, StandbyNodeTerm(), this);
            if (!init_res.success)
            {
                // InitCcm failure.
                // the catalog may need to be fetched from the
                // KV store, may not exist (payload status = Deleted),
                // or is currently being modified (write lock acquired).
                //
                // In the first case, the requester will be re-enqueued
                // after FetchCatalog() completes fetching the catalog
                // from the data store. In the latter cases, the request
                // is marked as errored.
                if (init_res.error ==
                    CcErrorCode::REQUESTED_TABLE_SCHEMA_MISMATCH)
                {
                    if (init_res.schema_ts > schema_version_)
                    {
                        // The table was truncated after the write.
                        return SetFinish(ccs);
                    }
                    return WaitForSchema(ccs);
                }
                if (init_res.error != CcErrorCode::NO_ERROR)
                {
                    ccs.OnStandbyWriteDropped(commit_ts_);
                    return SetFinish(ccs);
                }
                // The req will be re-enqueued.
                return false;
            }

            assert(init_res.schema != nullptr);
            ccm = ccs.GetCcm(*table_name_, node_group_id_);
        }
        assert(ccm != nullptr);
        assert(ccs.core_id_ == ccm->shard_->core_id_);
        return ccm->Execute(*this);
    }

    /**
     * @brief Parks a write whose table schema this node has yet to receive,
     * until the schema change is applied. The caller has made sure that the
     * node's schema is older.
     *
     * A standby that is becoming the leader finishes the write unapplied: the
     * primary that would forward the change is gone. Its memory is then not
     * consistent from the write on.
     * @param ccs The shard the write runs on.
     * @return What Execute() returns.
     */
    bool WaitForSchema(CcShard &ccs)
    {
        if (Sharder::Instance().StandbyBecomingLeaderNodeTerm() >= 0)
        {
            ccs.OnStandbyWriteDropped(commit_ts_);
            return SetFinish(ccs);
        }
        ccs.EnqueueWaitListIfSchemaMismatch(this);
        return false;
    }

    void Reset(std::unique_ptr<remote::CcMessage> msg)
    {
        fwd_req_ = &msg->key_obj_standby_forward_req();
        forward_msg_grp_ = fwd_req_->forward_seq_grp();
        primary_leader_term_ = fwd_req_->primary_leader_term();
        seq_grp_initial_id_ = UINT64_MAX;
        updated_local_seq_id_ = false;
        cce_ptr_ = nullptr;
        input_msg_ = std::move(msg);
        status_ = Status::Ongoing;
        temp_old_table_schema_owner_ = nullptr;
        if (hd_ == nullptr)
        {
            hd_ = Sharder::Instance().GetCcStreamSender();
        }
        if (fwd_req_->out_of_sync())
        {
            // No need to set other fields
            ng_term_ = -1;
            return;
        }
        TableType table_type =
            remote::ToLocalType::ConvertCcTableType(fwd_req_->table_type());
        TableEngine table_engine =
            remote::ToLocalType::ConvertTableEngine(fwd_req_->table_engine());
        remote_table_name_ =
            TableName(std::string_view(fwd_req_->table_name().data()),
                      table_type,
                      table_engine);
        uint32_t ng_id = fwd_req_->key_shard_code() >> 10;

        uint64_t txn = fwd_req_->tx_number();

        TemplatedCcRequest<KeyObjectStandbyForwardCc, Void>::Reset(
            &remote_table_name_, nullptr, ng_id, txn, 0);
        cmds_vec_.clear();
        cmds_vec_.reserve(fwd_req_->cmd_list_size());
        for (int idx = 0; idx < fwd_req_->cmd_list_size(); ++idx)
        {
            cmds_vec_.emplace_back(fwd_req_->cmd_list(idx).data());
        }
        key_str_ = &fwd_req_->key();
        object_version_ = fwd_req_->object_version();
        commit_ts_ = fwd_req_->commit_ts();
        schema_version_ = fwd_req_->schema_version();
        has_overwrite_ = fwd_req_->has_overwrite();
        key_shard_code_ = fwd_req_->key_shard_code();
        ddl_phase_ = DDLPhase::AcquirePhase;
        ddl_kv_op_err_code_ = CcErrorCode::NO_ERROR;
    }

    void Finish(CcShard &shard)
    {
        if (updated_local_seq_id_ && table_name_->IsMeta())
        {
            // Unpin ng after ddl op is done.
            Sharder::Instance().UnpinNodeGroupData(node_group_id_);
        }

        shard.DecrInflightStandbyReqCount(forward_msg_grp_);
        temp_old_table_schema_owner_ = nullptr;

        if (input_msg_)
        {
            hd_->RecycleCcMsg(std::move(input_msg_));
        }
    }

    bool SetFinish(CcShard &shard)
    {
        size_t shard_idx =
            forward_msg_grp_ % Sharder::Instance().GetLocalCcShardsCount();
        if (shard_idx != shard.core_id_)
        {
            status_ = Status::Finished;
            shard.Enqueue(shard.core_id_, shard_idx, this);
            return false;
        }
        else
        {
            Finish(shard);
            return true;
        }
    }

    const std::string *KeyImage() const
    {
        return key_str_;
    }

    uint64_t ObjectVersion() const
    {
        return object_version_;
    }

    uint64_t CommitTs() const
    {
        return commit_ts_;
    }

    uint64_t SchemaVersion() const override
    {
        return schema_version_;
    }

    const std::vector<std::string_view> *CommandList() const
    {
        return &cmds_vec_;
    }

    bool HasOverWrite() const
    {
        return has_overwrite_;
    }

    uint64_t KeyShardCode() const
    {
        return key_shard_code_;
    }

    uint64_t ForwardMessageGroup() const
    {
        return forward_msg_grp_;
    }

    int64_t PrimaryLeaderTerm() const
    {
        return primary_leader_term_;
    }

    int64_t StandbyNodeTerm() const
    {
        assert(ng_term_ >= 0);
        return ng_term_;
    }

    uint64_t InitialSequenceId() const
    {
        return seq_grp_initial_id_;
    }

    DDLPhase GetDDLPhase() const
    {
        return ddl_phase_;
    }

    void SetDDLPhase(DDLPhase phase)
    {
        ddl_phase_ = phase;
    }

    CcErrorCode &DDLKvOpErrorCode()
    {
        return ddl_kv_op_err_code_;
    }

    void SetCcePtr(LruEntry *ptr)
    {
        cce_ptr_ = ptr;
    }

    LruEntry *CcePtr() const
    {
        return cce_ptr_;
    }

    TableSchema *GetOldTableSchema() const
    {
        return temp_old_table_schema_owner_.get();
    }

    void SetOldTableSchema(std::unique_ptr<TableSchema> old_schema)
    {
        temp_old_table_schema_owner_ = std::move(old_schema);
    }

private:
    TableName remote_table_name_;
    const std::string *key_str_;
    uint64_t key_shard_code_;
    uint32_t forward_msg_grp_;
    int64_t primary_leader_term_;
    uint64_t seq_grp_initial_id_;
    // commit_ts of object before execute these tx commands
    uint64_t object_version_;
    // commit_ts of this transaction.
    uint64_t commit_ts_;
    uint64_t schema_version_;
    std::vector<std::string_view> cmds_vec_;
    bool has_overwrite_;
    std::unique_ptr<remote::CcMessage> input_msg_{nullptr};
    const remote::KeyObjectStandbyForwardRequest *fwd_req_{nullptr};
    remote::CcStreamSender *hd_{nullptr};
    bool updated_local_seq_id_{false};

    // Used by DDL msg.
    std::unique_ptr<TableSchema> temp_old_table_schema_owner_{nullptr};
    DDLPhase ddl_phase_{DDLPhase::AcquirePhase};
    CcErrorCode ddl_kv_op_err_code_{CcErrorCode::NO_ERROR};

    Status status_{Status::Ongoing};
    LruEntry *cce_ptr_{nullptr};
};

struct ParseCcMsgCc : public CcRequestBase
{
    ParseCcMsgCc()
    {
        is_standby_ = false;
        sender_ = Sharder::Instance().GetCcStreamSender();
        messages_.reserve(128);
    }

    void Reset(bool is_standby,
               butil::IOBuf *const messages[],
               size_t size,
               remote::CcStreamReceiver *receiver)
    {
        is_standby_ = is_standby;
        receiver_ = receiver;
        assert(messages_.empty());
        for (size_t i = 0; i < size; i++)
        {
            messages_.push_back(messages[i]->movable());
        }
    }

    bool Execute(CcShard &ccs) override
    {
        uint64_t not_standby_message_cnt = 0;
        for (auto &msg : messages_)
        {
            std::unique_ptr<remote::CcMessage> cc_msg = receiver_->GetCcMsg();
            butil::IOBufAsZeroCopyInputStream wrapper(msg);
            cc_msg->ParseFromZeroCopyStream(&wrapper);
            if (is_standby_ &&
                cc_msg->type() !=
                    remote::CcMessage::MessageType::
                        CcMessage_MessageType_KeyObjectStandbyForwardRequest)
            {
                not_standby_message_cnt++;
            }

            receiver_->OnReceiveCcMsg(std::move(cc_msg));
        }

        if (is_standby_ && not_standby_message_cnt > 0)
        {
            Sharder::Instance().DecrInflightStandbyReqCount(
                not_standby_message_cnt);
        }

        messages_.clear();
        return true;
    }

    bool is_standby_{false};
    remote::CcStreamReceiver *receiver_;
    remote::CcStreamSender *sender_;
    std::vector<butil::IOBuf> messages_;
};

/**
 * @brief On a standby, applies a batch of writes that the primary forwarded
 * (StandbyForwardBatch), on the shard that owns their sequence group.
 */
struct StandbyForwardBatchCc : public CcRequestBase
{
    /**
     * @brief Prepares the request for a batch.
     * @param batch The message as received.
     * @param receiver The receiver it came in on.
     */
    void Reset(butil::IOBuf &&batch, remote::CcStreamReceiver *receiver)
    {
        batch_ = std::move(batch);
        receiver_ = receiver;
    }

    bool Execute(CcShard &ccs) override
    {
        receiver_->ApplyStandbyBatch(ccs, batch_);
        batch_.clear();
        return true;
    }

private:
    butil::IOBuf batch_;                           ///< The message.
    remote::CcStreamReceiver *receiver_{nullptr};  ///< Applies the batch.
};

struct RequestAborterCc : public CcRequestBase
{
    explicit RequestAborterCc(std::vector<CcRequestBase *> &&reqs,
                              CcErrorCode err_code)
        : reqs_(std::move(reqs)), err_code_(err_code)
    {
    }

    ~RequestAborterCc() = default;

    bool Execute(CcShard &ccs) override
    {
        for (CcRequestBase *req : reqs_)
        {
            if (err_code_ == CcErrorCode::OUT_OF_MEMORY &&
                req->MemoryWaitPolicy() != MemoryWait::kFailFast)
            {
                // Re-enqueue this request to the shard.
                ccs.Enqueue(ccs.LocalCoreId(), req);
                continue;
            }
            req->AbortCcRequest(err_code_);
        }

        // This object ownership is owned by itself. We need to return true to
        // make sure Free() function will be called.
        return true;
    }

    void Free() override
    {
        // This object ownership is owned by itself. We need to delete this
        // object in CcShards::ProcessCcRequest(...)
        delete this;
    }

    std::vector<CcRequestBase *> reqs_;
    CcErrorCode err_code_;
};

struct CollectMemStatsCc : public CcRequestBase
{
    explicit CollectMemStatsCc(HeapMemStats *stats) : stats_(stats)
    {
    }

    ~CollectMemStatsCc() = default;

    bool Execute(CcShard &ccs) override
    {
#if !defined(WITH_JEMALLOC)
        // this cc will only execute in context of shard heap, so the stats
        // collected are shard heap stats
        //
        assert(mi_heap_get_default() == ccs.GetShardHeap()->Heap());
        mi_thread_stats(&stats_->allocated_, &stats_->committed_);
#else
        // estimate thread memory usage from total process memory
        // uint32_t prev_arena;
        // size_t sz = sizeof(uint32_t);
        // read prev arena id
        // mallctl("thread.arena", &prev_arena, &sz, NULL, 0);  // read only
        // assert(prev_arena == ccs.GetShardHeap()->ArenaId());

        size_t committed = 0;
        size_t allocated = 0;
        GetJemallocArenaStat(
            ccs.GetShardHeap()->ArenaId(), committed, allocated);

        stats_->allocated_ = allocated;
        stats_->committed_ = committed;

        DLOG(INFO) << "CollectMemStatsCc: ccs #" << ccs.core_id_
                   << ", commited " << committed
                   << ", allocated = " << allocated;
#endif

        stats_->wait_list_size_ = ccs.WaitListSizeForMemory();
        std::lock_guard<std::mutex> lk(mux_);
        finished_ = true;
        cv_.notify_one();
        return false;
    }

    void Wait()
    {
        std::unique_lock<std::mutex> lk(mux_);
        cv_.wait(lk, [this] { return finished_ == true; });
    }

private:
    HeapMemStats *stats_;
    std::mutex mux_;
    std::condition_variable cv_;
    bool finished_{false};
};

struct UploadBatchCc : public CcRequestBase
{
    // keys, records, commit_ts, rec_status, range_size_flags
    using WriteEntryTuple = std::tuple<const std::string &,
                                       const std::string &,
                                       const std::string &,
                                       const std::string &,
                                       const std::string &>;

    static constexpr size_t UploadBatchBatchSize = 128;

public:
    UploadBatchCc() = default;
    ~UploadBatchCc() = default;

    UploadBatchCc(const UploadBatchCc &rhs) = delete;
    UploadBatchCc(UploadBatchCc &&rhs) = delete;

    void Reset(const TableName &table_name,
               txservice::NodeGroupId ng_id,
               std::atomic<int64_t> &ng_term,
               int32_t partition_id,
               size_t batch_size,
               size_t start_key_idx,
               const std::vector<std::pair<uint8_t, WriteEntry *>> &entry_vec,
               std::atomic<size_t> &finished_req_cnt,
               std::atomic<CcErrorCode> &req_result,
               UploadBatchType data_type)
    {
        table_name_ = &table_name;
        node_group_id_ = ng_id;
        node_group_term_ = &ng_term;
        is_remote_ = false;
        partition_id_ = partition_id;
        batch_size_ = batch_size;
        start_key_idx_ = start_key_idx;
        entry_vector_ = &entry_vec;
        finished_req_cnt_ = &finished_req_cnt;
        req_result_ = &req_result;
        unfinished_cnt_.store(1, std::memory_order_relaxed);
        err_code_.store(CcErrorCode::NO_ERROR, std::memory_order_relaxed);
        paused_pos_.clear();
        paused_pos_.resize(1, {});
        data_type_ = data_type;
    }

    void Reset(const TableName &table_name,
               txservice::NodeGroupId ng_id,
               std::atomic<int64_t> &ng_term,
               int32_t partition_id,
               size_t core_cnt,
               uint32_t batch_size,
               const WriteEntryTuple &entry_tuple,
               std::atomic<size_t> &finished_req_cnt,
               UploadBatchType data_type)
    {
        table_name_ = &table_name;
        node_group_id_ = ng_id;
        node_group_term_ = &ng_term;
        is_remote_ = true;
        partition_id_ = partition_id;
        batch_size_ = batch_size;
        start_key_idx_ = 0;
        entry_tuples_ = &entry_tuple;
        finished_req_cnt_ = &finished_req_cnt;
        req_result_ = nullptr;
        unfinished_cnt_.store(core_cnt, std::memory_order_relaxed);
        err_code_.store(CcErrorCode::NO_ERROR, std::memory_order_relaxed);
        paused_pos_.clear();
        paused_pos_.resize(core_cnt, {});
        data_type_ = data_type;
    }

    bool ValidTermCheck()
    {
        // Lock-free term check. The owner of this request may be a bthread
        // and this method runs on tx processors (the brpc worker main
        // stack), so no bthread::Mutex may be shared between the two sides.
        int64_t cc_ng_term = Sharder::Instance().LeaderTerm(node_group_id_);
        int64_t expected_term =
            node_group_term_->load(std::memory_order_acquire);
        if (expected_term < 0)
        {
            if (node_group_term_->compare_exchange_strong(
                    expected_term, cc_ng_term, std::memory_order_acq_rel))
            {
                expected_term = cc_ng_term;
            }
            // On CAS failure, expected_term holds the term set by another
            // core.
        }

        return cc_ng_term >= 0 && cc_ng_term == expected_term;
    }

    bool Execute(CcShard &ccs) override
    {
        if (!ValidTermCheck())
        {
            return SetError(CcErrorCode::REQUESTED_NODE_NOT_LEADER);
        }

        CcMap *ccm = ccs.GetCcm(*table_name_, node_group_id_);
        if (ccm == nullptr)
        {
            assert(!table_name_->IsMeta());
            InitCcmResult init_res = ccs.InitCcm(
                *table_name_, node_group_id_, *node_group_term_, this);
            if (!init_res.success)
            {
                // InitCcm failure.
                // the catalog may need to be fetched from the
                // KV store, may not exist (payload status = Deleted),
                // or is currently being modified (write lock acquired).
                //
                // In the first case, the requester will be re-enqueued
                // after FetchCatalog() completes fetching the catalog
                // from the data store. In the latter cases, the request
                // is marked as errored.
                if (init_res.error != CcErrorCode::NO_ERROR)
                {
                    return SetError(init_res.error);
                }
                // The req will be re-enqueued.
                return false;
            }

            assert(init_res.schema != nullptr);
            ccm = ccs.GetCcm(*table_name_, node_group_id_);
        }

        assert(ccm != nullptr);
        return ccm->Execute(*this);
    }

    bool SetFinish()
    {
        if (unfinished_cnt_.fetch_sub(1, std::memory_order_acq_rel) == 1)
        {
            auto res = err_code_.load(std::memory_order_relaxed);
            if (req_result_ && res != CcErrorCode::NO_ERROR)
            {
                req_result_->store(res, std::memory_order_relaxed);
            }
            // The owner polls finished_req_cnt_; the release order makes the
            // result visible before the count is bumped.
            finished_req_cnt_->fetch_add(1, std::memory_order_acq_rel);

            return true;
        }
        return false;
    }

    bool SetError(CcErrorCode err_code)
    {
        CcErrorCode no_error = CcErrorCode::NO_ERROR;
        err_code_.compare_exchange_strong(
            no_error, err_code, std::memory_order_acq_rel);
        if (unfinished_cnt_.fetch_sub(1, std::memory_order_acq_rel) == 1)
        {
            if (req_result_)
            {
                req_result_->store(err_code_.load(std::memory_order_relaxed),
                                   std::memory_order_relaxed);
            }
            finished_req_cnt_->fetch_add(1, std::memory_order_acq_rel);

            return true;
        }
        return false;
    }

    void AbortCcRequest(CcErrorCode err_code) override
    {
        assert(err_code != CcErrorCode::NO_ERROR);
        DLOG(ERROR) << "Abort this uploadbatch request with error: "
                    << CcErrorMessage(err_code);
        if (SetError(err_code))
        {
            Free();
        }
    }

    int64_t CcNgTerm() const
    {
        return node_group_term_->load(std::memory_order_acquire);
    }

    uint32_t NodeGroupId() const
    {
        return node_group_id_;
    }

    CcErrorCode ErrorCode() const
    {
        return err_code_.load(std::memory_order_relaxed);
    }

    uint32_t BatchSize() const
    {
        return batch_size_;
    }

    int32_t PartitionId() const
    {
        return partition_id_;
    }

    const std::vector<std::pair<uint8_t, WriteEntry *>> *EntryVector() const
    {
        return is_remote_ ? nullptr : entry_vector_;
    }

    const WriteEntryTuple *EntryTuple() const
    {
        return is_remote_ ? entry_tuples_ : nullptr;
    }

    void SetPausedPosition(uint16_t core_id,
                           size_t key_index,
                           size_t key_off,
                           size_t rec_off,
                           size_t ts_off,
                           size_t status_off,
                           size_t flags_off)
    {
        core_id = partition_id_ >= 0 ? 0 : core_id;
        auto &key_pos = paused_pos_.at(core_id);
        std::get<0>(key_pos) = key_index;
        std::get<1>(key_pos) = key_off;
        std::get<2>(key_pos) = rec_off;
        std::get<3>(key_pos) = ts_off;
        std::get<4>(key_pos) = status_off;
        std::get<5>(key_pos) = flags_off;
    }

    const std::tuple<size_t, size_t, size_t, size_t, size_t, size_t> &
    GetPausedPosition(uint16_t core_id) const
    {
        core_id = partition_id_ >= 0 ? 0 : core_id;
        return paused_pos_.at(core_id);
    }

    size_t StartKeyIndex() const
    {
        return start_key_idx_;
    }

    UploadBatchType Kind()
    {
        return data_type_;
    }

    /**
     * @brief An upload batch always fails fast.
     *
     * Both senders can do without it. The index build's key generator
     * retries a batch that failed with OUT_OF_MEMORY (UploadIndexContext),
     * and the records a data sync operation sends to a bucket's new owner
     * during migration are a best-effort copy of its cache.
     * @return MemoryWait::kFailFast.
     */
    MemoryWait MemoryWaitPolicy() const override
    {
        return MemoryWait::kFailFast;
    }

private:
    const TableName *table_name_{nullptr};
    uint32_t node_group_id_{0};
    std::atomic<int64_t> *node_group_term_{nullptr};
    bool is_remote_{false};
    // -1 means broadcast to all shards(used by hash partition)
    int32_t partition_id_{-1};
    uint32_t batch_size_{0};
    size_t start_key_idx_{0};
    union
    {
        // for local request: (range_size_flags, WriteEntry*)
        const std::vector<std::pair<uint8_t, WriteEntry *>> *entry_vector_;
        // for remote request
        const WriteEntryTuple *entry_tuples_;
    };

    std::atomic<size_t> *finished_req_cnt_{nullptr};
    std::atomic<CcErrorCode> *req_result_{nullptr};
    // This two variables may be accessed by multi-cores.
    std::atomic<size_t> unfinished_cnt_{0};
    std::atomic<CcErrorCode> err_code_{CcErrorCode::NO_ERROR};
    // key index, key offset, record offset, ts offset, record status offset,
    // range_size_flags offset
    std::vector<std::tuple<size_t, size_t, size_t, size_t, size_t, size_t>>
        paused_pos_;

    UploadBatchType data_type_{UploadBatchType::SkIndexData};
};

struct UploadRangeSlicesCc : public CcRequestBase
{
    static constexpr uint16_t MaxParseBatchSize = 64;

public:
    UploadRangeSlicesCc() = default;
    ~UploadRangeSlicesCc() = default;

    UploadRangeSlicesCc(const UploadRangeSlicesCc &rhs) = delete;
    UploadRangeSlicesCc(UploadRangeSlicesCc &&rhs) = delete;
    void Reset(const TableName &table_name,
               NodeGroupId ng_id,
               int32_t partition_id,
               uint64_t version_ts,
               int32_t new_partition_id,
               bool has_dml_since_ddl,
               const std::string *new_slices_keys,
               const std::string *new_slices_sizes,
               const std::string *new_slices_status,
               uint32_t slices_num,
               int64_t ng_term = INIT_TERM)
    {
        table_name_ = &table_name;
        node_group_id_ = ng_id;
        partition_id_ = partition_id;
        version_ts_ = version_ts;
        new_partition_id_ = new_partition_id;
        new_slices_keys_ = new_slices_keys;
        new_slices_sizes_ = new_slices_sizes;
        new_slices_status_ = new_slices_status;
        slices_cnt_ = slices_num;
        ng_term_ = ng_term;

        parse_offset_ = {0, 0, 0};
        has_dml_since_ddl_ = has_dml_since_ddl;
    }

    bool ValidTermCheck()
    {
        std::unique_lock<bthread::Mutex> lk(mutex_);
        int64_t cc_ng_term = Sharder::Instance().LeaderTerm(node_group_id_);
        if (ng_term_ < 0)
        {
            ng_term_ = cc_ng_term;
        }

        if (cc_ng_term < 0 || cc_ng_term != ng_term_)
        {
            return false;
        }
        else
        {
            return true;
        }
    }

    bool Execute(CcShard &ccs) override
    {
        if (!ValidTermCheck())
        {
            SetError(CcErrorCode::REQUESTED_NODE_NOT_LEADER);
            return false;
        }

        CcMap *ccm = ccs.GetCcm(*table_name_, node_group_id_);
        if (ccm == nullptr)
        {
            assert(table_name_->Type() == TableType::RangePartition);

            // Get original table name for the range table name
            const TableName base_table_name{table_name_->GetBaseTableNameSV(),
                                            TableType::Primary,
                                            table_name_->Engine()};
            const CatalogEntry *catalog_entry =
                ccs.GetCatalog(base_table_name, node_group_id_);
            if (catalog_entry == nullptr || catalog_entry->schema_ == nullptr)
            {
                ccs.FetchCatalog(
                    base_table_name, node_group_id_, ng_term_, this);
                return false;
            }
            TableSchema *table_schema = catalog_entry->schema_.get();

            // The request is toward a special cc map that contains a
            // table's range meta data.
            std::map<TxKey, TableRangeEntry::uptr> *ranges =
                ccs.GetTableRangesForATable(*table_name_, node_group_id_);
            if (ranges != nullptr)
            {
                ccs.CreateOrUpdateRangeCcMap(*table_name_,
                                             table_schema,
                                             node_group_id_,
                                             table_schema->Version());
                ccm = ccs.GetCcm(*table_name_, node_group_id_);
            }
            else
            {
                // The local node does not contain the table's ranges.
                // The FetchTableRanges() method will send an async
                // request toward the data store to fetch the table's
                // ranges and initializes the table's range cc map.
                // After fetching is finished, this cc request is
                // re-enqueued for re-execution.
                ccs.FetchTableRanges(
                    *table_name_, this, node_group_id_, ng_term_);
                return false;
            }
        }

        assert(ccm != nullptr);
        return ccm->Execute(*this);
    }

    void SetError(CcErrorCode err_code)
    {
        std::unique_lock<bthread::Mutex> lk(mutex_);
        finish_ = true;
        err_code_ = err_code;
        cv_.notify_one();
    }

    void AbortCcRequest(CcErrorCode err_code) override
    {
        assert(err_code != CcErrorCode::NO_ERROR);
        DLOG(ERROR) << "Abort this upload range slices request with error: "
                    << CcErrorMessage(err_code);

        SetError(err_code);
    }

    void SetFinish()
    {
        std::unique_lock<bthread::Mutex> lk(mutex_);
        finish_ = true;
        cv_.notify_one();
    }

    void Wait()
    {
        std::unique_lock<bthread::Mutex> lk(mutex_);
        while (!finish_)
        {
            cv_.wait(lk);
        }
    }

    uint32_t NodeGroupId() const
    {
        return node_group_id_;
    }

    int64_t CcNgTerm() const
    {
        return ng_term_;
    }

    const TableName *GetTableName() const
    {
        return table_name_;
    }

    int32_t RangeId() const
    {
        return partition_id_;
    }

    int32_t NewRangeId() const
    {
        return new_partition_id_;
    }

    uint64_t VersionTs() const
    {
        return version_ts_;
    }

    const std::string &NewSlicesKeys() const
    {
        return *new_slices_keys_;
    }

    const std::string &NewSlicesSizes() const
    {
        return *new_slices_sizes_;
    }

    const std::string &NewSlicesStatus() const
    {
        return *new_slices_status_;
    }

    uint32_t NewSlicesCount() const
    {
        return slices_cnt_;
    }

    CcErrorCode ErrorCode() const
    {
        return err_code_;
    }

    void SetParseOffset(size_t keys_off, size_t sizes_off, size_t status_off)
    {
        std::get<0>(parse_offset_) = keys_off;
        std::get<1>(parse_offset_) = sizes_off;
        std::get<2>(parse_offset_) = status_off;
    }

    const std::tuple<size_t, size_t, size_t> &ParseOffsets() const
    {
        return parse_offset_;
    }

    std::vector<SliceInitInfo> &Slices()
    {
        return new_slices_;
    }

    bool HasDmlSinceDdl() const
    {
        return has_dml_since_ddl_;
    }

private:
    const TableName *table_name_{nullptr};
    uint32_t node_group_id_{0};
    int64_t ng_term_{INIT_TERM};

    int32_t partition_id_;
    uint64_t version_ts_;
    int32_t new_partition_id_;

    const std::string *new_slices_keys_{nullptr};
    // serialized type of size is uint32_t
    const std::string *new_slices_sizes_{nullptr};
    // serialized type of status is int8_t
    const std::string *new_slices_status_{nullptr};
    uint32_t slices_cnt_{0};

    std::tuple<size_t, size_t, size_t> parse_offset_{0, 0, 0};

    std::vector<SliceInitInfo> new_slices_{};

    bool has_dml_since_ddl_{true};

    bthread::Mutex mutex_;
    bthread::ConditionVariable cv_;
    bool finish_{false};
    CcErrorCode err_code_{CcErrorCode::NO_ERROR};
};

// upload multi slices data in one batch to future owner when splitting range.
struct UploadBatchSlicesCc : public CcRequestBase
{
    using WriteEntryTuple = std::tuple<const std::string &,
                                       const std::string &,
                                       const std::string &,
                                       const std::string &>;
    struct SliceUpdation
    {
        uint32_t range_{UINT32_MAX};
        uint32_t new_range_{UINT32_MAX};
        // Slices index in new range.
        std::vector<uint32_t> slice_idxs_{};
        uint64_t version_ts_{UINT64_MAX};
    };

    static constexpr size_t MaxParseBatchSize = 64;
    static constexpr size_t MaxEmplaceBatchSize = 64;

public:
    UploadBatchSlicesCc() = default;
    ~UploadBatchSlicesCc() = default;

    UploadBatchSlicesCc(const UploadBatchSlicesCc &rhs) = delete;
    UploadBatchSlicesCc(UploadBatchSlicesCc &&rhs) = delete;

    void Reset(const TableName &table_name,
               txservice::NodeGroupId ng_id,
               int64_t &ng_term,
               const WriteEntryTuple &entry_tuple,
               std::shared_ptr<SliceUpdation> slice_info)
    {
        table_name_ = &table_name;
        node_group_id_ = ng_id;
        node_group_term_ = &ng_term;
        slice_data_.clear();
        next_idx_ = 0;

        entry_tuples_ = &entry_tuple;
        slices_info_ = slice_info;

        finished_ = false;
        err_code_ = CcErrorCode::NO_ERROR;
    }

    bool ValidTermCheck()
    {
        std::lock_guard<bthread::Mutex> req_lk(req_mux_);
        int64_t cc_ng_term = Sharder::Instance().LeaderTerm(node_group_id_);
        if (*node_group_term_ < 0)
        {
            *node_group_term_ = cc_ng_term;
        }

        if (cc_ng_term < 0 || cc_ng_term != *node_group_term_)
        {
            return false;
        }
        else
        {
            return true;
        }
    }

    bool Execute(CcShard &ccs) override
    {
        if (!ValidTermCheck())
        {
            SetError(CcErrorCode::REQUESTED_NODE_NOT_LEADER);
            return false;
        }

        CcMap *ccm = ccs.GetCcm(*table_name_, node_group_id_);
        if (ccm == nullptr)
        {
            assert(!table_name_->IsMeta());
            InitCcmResult init_res = ccs.InitCcm(
                *table_name_, node_group_id_, *node_group_term_, this);
            if (!init_res.success)
            {
                // InitCcm failure.
                // the catalog may need to be fetched from the
                // KV store, may not exist (payload status = Deleted),
                // or is currently being modified (write lock acquired).
                //
                // In the first case, the requester will be re-enqueued
                // after FetchCatalog() completes fetching the catalog
                // from the data store. In the latter cases, the request
                // is marked as errored.
                if (init_res.error != CcErrorCode::NO_ERROR)
                {
                    SetError(init_res.error);
                    return false;
                }
                // The req will be re-enqueued.
                return false;
            }

            assert(init_res.schema != nullptr);
            ccm = ccs.GetCcm(*table_name_, node_group_id_);
        }

        assert(ccm != nullptr);
        return ccm->Execute(*this);
    }

    std::pair<bool, std::shared_ptr<SliceUpdation>> SetFinish()
    {
        std::unique_lock<bthread::Mutex> req_lk(req_mux_);
        finished_ = true;

        // Make a copy of slices_info_ to avoid race condition.
        std::shared_ptr<SliceUpdation> slices_info = slices_info_;
        req_cv_.notify_one();
        return {true, std::move(slices_info)};
    }

    bool SetError(CcErrorCode err_code)
    {
        std::unique_lock<bthread::Mutex> req_lk(req_mux_);
        if (err_code_ == CcErrorCode::NO_ERROR)
        {
            err_code_ = err_code;
        }
        finished_ = true;
        req_cv_.notify_one();
        return true;
    }

    void AbortCcRequest(CcErrorCode err_code) override
    {
        assert(err_code != CcErrorCode::NO_ERROR);
        DLOG(ERROR) << "Abort this uploadbatch request with error: "
                    << CcErrorMessage(err_code);
        SetError(err_code);
    }

    void Wait()
    {
        std::unique_lock<bthread::Mutex> lk(req_mux_);
        while (!finished_)
        {
            req_cv_.wait(lk);
        }
    }

    int64_t CcNgTerm() const
    {
        return *node_group_term_;
    }

    uint32_t NodeGroupId() const
    {
        return node_group_id_;
    }

    CcErrorCode ErrorCode() const
    {
        return err_code_;
    }

    const WriteEntryTuple *EntryTuple() const
    {
        return entry_tuples_;
    }

    void SetParseOffset(size_t key_off,
                        size_t rec_off,
                        size_t ts_off,
                        size_t status_off)
    {
        std::get<0>(parse_offset_) = key_off;
        std::get<1>(parse_offset_) = rec_off;
        std::get<2>(parse_offset_) = ts_off;
        std::get<3>(parse_offset_) = status_off;
    }

    const std::tuple<size_t, size_t, size_t, size_t> &ParsePosition() const
    {
        return parse_offset_;
    }

    uint64_t DirtyVersion()
    {
        return slices_info_->version_ts_;
    }

    uint32_t RangeId() const
    {
        return slices_info_->range_;
    }

    uint32_t NewRangeId() const
    {
        return slices_info_->new_range_;
    }

    bool Parsed() const
    {
        return parsed_;
    }
    void SetParsed()
    {
        parsed_ = true;
    }

    void AddDataItem(TxKey key,
                     std::unique_ptr<txservice::TxRecord> &&record,
                     uint64_t version_ts,
                     bool is_deleted)
    {
        slice_data_.emplace_back(
            std::move(key), std::move(record), version_ts, is_deleted);
    }

    size_t NextIndex() const
    {
        assert(next_idx_ <= slice_data_.size());
        return next_idx_;
    }

    void SetNextIndex(size_t index)
    {
        assert(index <= slice_data_.size());
        next_idx_ = index;
    }

    // Notice: these data items belong to multi slices.
    std::deque<SliceDataItem> &SliceData()
    {
        return slice_data_;
    }

    /**
     * @brief A slice upload always fails fast.
     *
     * It sends a range's cached slices to the range's future owner during a
     * range split, which only saves that owner loading them from the data
     * store; waiting for memory could block the split.
     * @return MemoryWait::kFailFast.
     */
    MemoryWait MemoryWaitPolicy() const override
    {
        return MemoryWait::kFailFast;
    }

private:
    const TableName *table_name_{nullptr};
    uint32_t node_group_id_{0};
    int64_t *node_group_term_{nullptr};

    // std::vector<uint32_t> slice_sizes_;
    const WriteEntryTuple *entry_tuples_{nullptr};

    std::shared_ptr<SliceUpdation> slices_info_{nullptr};

    // key offset, record offset, ts offset, record status offset
    // when parse items
    std::tuple<size_t, size_t, size_t, size_t> parse_offset_{0, 0, 0, 0};
    bool parsed_{false};

    std::deque<SliceDataItem> slice_data_;
    // pause position when emplace keys into ccmap in batches
    size_t next_idx_;

    bthread::Mutex req_mux_{};
    bthread::ConditionVariable req_cv_{};
    // This two variables may be accessed by multi-cores.
    bool finished_{false};
    CcErrorCode err_code_{CcErrorCode::NO_ERROR};
};

struct DbSizeCc : public CcRequestBase
{
public:
    DbSizeCc()
    {
    }

    void Reset(std::vector<TableName> *table_names,
               size_t local_ref_cnt,
               size_t remote_ref_cnt)
    {
        Clear();
        table_names_ = table_names;

        total_ref_cnt_.store(local_ref_cnt + remote_ref_cnt,
                             std::memory_order_relaxed);
        remote_ref_cnt_.store(remote_ref_cnt, std::memory_order_relaxed);
        // Value-initialized, i.e. all zeros. std::atomic is not movable, so
        // the vector is replaced instead of resized.
        total_obj_sizes_ =
            std::vector<std::atomic<int64_t>>(table_names_->size());
    }

    bool Execute(CcShard &ccs) override
    {
        assert(vct_ng_id_.size() >= 1);

        for (uint32_t ng_id : vct_ng_id_)
        {
            for (size_t idx = 0; idx < table_names_->size(); ++idx)
            {
                CcMap *map = ccs.GetCcm(table_names_->at(idx), ng_id);
                if (map != nullptr)
                {
                    TotalObjSizesFetchAdd(idx,
                                          map->NormalObjectSize(),
                                          std::memory_order_relaxed);
                }
            }
        }

        total_ref_cnt_.fetch_sub(1, std::memory_order_acq_rel);

        return false;
    }

    std::vector<int64_t> GetTotalObjSizes()
    {
        std::vector<int64_t> results;
        for (size_t idx = 0; idx < total_obj_sizes_.size(); ++idx)
        {
            results.push_back(
                TotalObjSizesLoad(idx, std::memory_order_relaxed));
        }

        return results;
    }

    void AddLocalNodeGroupId(uint32_t ng_id)
    {
        vct_ng_id_.push_back(ng_id);
    }

    void AddRemoteObjSize(int32_t term,
                          const std::vector<int64_t> &total_obj_sizes)
    {
        if (term != term_.load(std::memory_order_acquire))
        {
            return;
        }

        for (size_t idx = 0; idx < total_obj_sizes.size(); ++idx)
        {
            TotalObjSizesFetchAdd(
                idx, total_obj_sizes[idx], std::memory_order_relaxed);
        }

        // Decrement remote_ref_cnt_ first so that Wait() never observes
        // total_ref_cnt_ <= remote_ref_cnt_ (the give-up-on-remote condition)
        // while a local core is still pending.
        remote_ref_cnt_.fetch_sub(1, std::memory_order_relaxed);
        total_ref_cnt_.fetch_sub(1, std::memory_order_acq_rel);
    }

    int32_t GetTerm()
    {
        return term_.load(std::memory_order_acquire);
    }
    void IncTerm()
    {
        term_.fetch_add(1, std::memory_order_acq_rel);
    }

    void Clear()
    {
        total_obj_sizes_ = std::vector<std::atomic<int64_t>>();

        total_ref_cnt_.store(0, std::memory_order_relaxed);
        remote_ref_cnt_.store(0, std::memory_order_relaxed);
        table_names_ = nullptr;
        vct_ng_id_.clear();
    }

    void Wait();

    void TotalObjSizesFetchAdd(size_t idx,
                               int64_t size,
                               std::memory_order order)
    {
        total_obj_sizes_[idx].fetch_add(size, order);
    }

    int64_t TotalObjSizesLoad(size_t idx, std::memory_order order) const
    {
        return total_obj_sizes_[idx].load(order);
    }

    size_t TotalObjSizesCount() const
    {
        return total_obj_sizes_.size();
    }

private:
    std::vector<std::atomic<int64_t>> total_obj_sizes_;

protected:
    std::atomic<size_t> total_ref_cnt_{0};
    std::atomic<size_t> remote_ref_cnt_{0};
    std::atomic<int32_t> term_{0};
    std::vector<uint32_t> vct_ng_id_;
    std::vector<TableName> *table_names_{nullptr};
};

/**
 * @brief Turns the memory a standby keeps when it becomes the leader into the
 * leader's: decides, entry by entry, what the leader has yet to flush.
 */
struct EscalateStandbyCcmCc : CcRequestBase
{
    EscalateStandbyCcmCc() = delete;

    /**
     * @param core_cnt The number of shards; the request runs on each.
     * @param last_ckpt_ts The latest checkpoint the data store is known to
     * hold. Not used with the log off.
     */
    EscalateStandbyCcmCc(uint16_t core_cnt, uint64_t last_ckpt_ts)
        : primary_ckpt_ts_(last_ckpt_ts), unfinished_cnt_(core_cnt)
    {
    }
    bool Execute(CcShard &ccs) override
    {
        NodeGroupId ng = Sharder::Instance().NativeNodeGroup();
        auto table_names = ccs.GetCatalogTableNameSnapshot(ng);
        for (auto table_it : table_names)
        {
            CcMap *ccm = ccs.GetCcm(table_it.first, ng);
            if (ccm)
            {
                ccm->Execute(*this);
            }
        }

        SetFinish();

        return false;
    };

    uint64_t PrimaryCkptTs() const
    {
        return primary_ckpt_ts_;
    }
    void Wait();
    void SetFinish()
    {
        unfinished_cnt_.fetch_sub(1, std::memory_order_acq_rel);
    }

private:
    uint64_t primary_ckpt_ts_;
    std::atomic<uint16_t> unfinished_cnt_{0};
};

struct ScanSliceDeltaSizeCcForRangePartition : public CcRequestBase
{
    static constexpr size_t ScanBatchSize = 128;

    ScanSliceDeltaSizeCcForRangePartition(const TableName &table_name,
                                          uint64_t last_datasync_ts,
                                          uint64_t scan_ts,
                                          uint64_t ng_id,
                                          int64_t ng_term,
                                          uint64_t txn,
                                          const TxKey &target_start_key,
                                          const TxKey &target_end_key,
                                          StoreRange *store_range,
                                          bool is_dirty,
                                          uint64_t schema_version)
        : table_name_(table_name),
          node_group_id_(ng_id),
          node_group_term_(ng_term),
          last_datasync_ts_(last_datasync_ts),
          scan_ts_(scan_ts),
          start_key_(target_start_key),
          end_key_(target_end_key),
          store_range_(store_range),
          is_dirty_(is_dirty),
          has_dml_since_ddl_(false),
          finished_(false),
          schema_version_(schema_version)
    {
        tx_number_ = txn;
        pause_pos_.first = std::move(TxKey());
        pause_pos_.second = nullptr;
        size_t slice_cnt = store_range ? store_range->SlicesCount() : 0;
        slice_delta_size_.reserve(slice_cnt);
    }

    bool ValidTermCheck() const
    {
        int64_t cc_ng_term = Sharder::Instance().LeaderTerm(node_group_id_);
        assert(node_group_term_ > 0);

        return cc_ng_term >= 0 && cc_ng_term == node_group_term_;
    }

    bool Execute(CcShard &ccs) override
    {
        if (!ValidTermCheck())
        {
            SetError(CcErrorCode::REQUESTED_NODE_NOT_LEADER);
            return false;
        }

        CcMap *ccm = ccs.GetCcm(table_name_, node_group_id_);
        if (ccm == nullptr)
        {
            assert(!table_name_.IsMeta());
            InitCcmResult init_res = ccs.InitCcm(
                table_name_, node_group_id_, node_group_term_, this);
            if (!init_res.success)
            {
                if (init_res.error != CcErrorCode::NO_ERROR)
                {
                    SetError(init_res.error);
                }
                return false;
            }

            assert(init_res.schema != nullptr);
            ccm = ccs.GetCcm(table_name_, node_group_id_);
            assert(ccm != nullptr);
        }
        ccm->Execute(*this);

        // return false since ScanSliceDeltaSizeCc is not re-used and does not
        // need to call CcRequestBase::Free
        return false;
    }

    void Wait()
    {
        std::unique_lock<std::mutex> lk(mux_);
        cv_.wait(lk, [this] { return finished_; });
    }

    void SetFinish()
    {
        std::unique_lock<std::mutex> lk(mux_);
        finished_ = true;
        cv_.notify_one();
    }

    void SetError(CcErrorCode err)
    {
        std::unique_lock<std::mutex> lk(mux_);
        err_ = err;
        finished_ = true;
        cv_.notify_one();
    }

    bool IsError()
    {
        std::lock_guard<std::mutex> lk(mux_);
        return err_ != CcErrorCode::NO_ERROR;
    }

    CcErrorCode ErrorCode()
    {
        std::lock_guard<std::mutex> lk(mux_);
        return err_;
    }

    uint32_t NodeGroupId()
    {
        return node_group_id_;
    }

    int64_t NodeGroupTerm() const
    {
        return node_group_term_;
    }

    uint64_t LastDataSyncTs() const
    {
        return last_datasync_ts_;
    }

    uint64_t ScanTs() const
    {
        return scan_ts_;
    }

    void AbortCcRequest(CcErrorCode err_code) override
    {
        assert(err_code != CcErrorCode::NO_ERROR);
        SetError(err_code);
    }

    const TxKey &StartTxKey() const
    {
        return start_key_;
    }

    const TxKey &EndTxKey() const
    {
        return end_key_;
    }

    StoreRange *StoreRangePtr() const
    {
        return store_range_.load(std::memory_order_relaxed);
    }

    bool SetStoreRange(StoreRange *store_range)
    {
        StoreRange *expect = nullptr;
        assert(store_range);
        bool res = store_range_.compare_exchange_strong(
            expect, store_range, std::memory_order_acq_rel);
        slice_delta_size_.reserve(store_range->SlicesCount());
        return res;
    }

    std::pair<TxKey, StoreSlice *> &PausedPos()
    {
        return pause_pos_;
    }

    std::vector<std::pair<TxKey, int64_t>> &SliceDeltaSize()
    {
        return slice_delta_size_;
    }

    bool IsDirty() const
    {
        return is_dirty_;
    }

    void SetHasDmlSinceDdl()
    {
        bool expect = false;
        has_dml_since_ddl_.compare_exchange_strong(
            expect, true, std::memory_order_acq_rel);
    }

    bool HasDmlSinceDdl() const
    {
        return has_dml_since_ddl_.load(std::memory_order_relaxed);
    }

    uint64_t SchemaVersion() const override
    {
        return schema_version_;
    }

private:
    const TableName &table_name_;
    uint32_t node_group_id_;
    int64_t node_group_term_;
    // It is used as a hint to decide if a page has dirty data since last round
    // of checkpoint. It is guaranteed that all entries committed before this ts
    // are synced into data store.
    uint64_t last_datasync_ts_;
    // Target ts. Collect all data changes committed before this ts into data
    // sync vec.
    uint64_t scan_ts_;
    // Start/end key of target range.
    const TxKey &start_key_;
    const TxKey &end_key_;
    std::atomic<StoreRange *> store_range_{nullptr};
    // Position that we left off during last round of scan.
    // pause_pos_.first is the key that we stopped at (has not been scanned
    // though), .second is the slice that we stopped in (has not been scanned
    // completed yet).
    std::pair<TxKey, StoreSlice *> pause_pos_;
    // The delta size of the slices. First is the TxKey of the slice, second is
    // the delta size. The TxKey is not the owner of the key.
    std::vector<std::pair<TxKey, int64_t>> slice_delta_size_;

    // Generally, if the size of a key in the data store is unknown (the
    // data_store_size_ is INT32_MAX), we need to read the storage (via
    // LoadSlice) to determine the value. However, in some cases, we know
    // whether the key may exist in the storage. For example, when the value of
    // this variable is true (during index creation), if there are no concurrent
    // write transactions, there is no need to check the size of this key in the
    // storage and can be set to 0 directly.
    bool is_dirty_{false};
    // During the index creation, the version of the sk generated by the pk is
    // smaller than the version of the key schema, while the version of the key
    // generated by the write transaction is larger than the version of the key
    // schema. Therefore, based on this fact, it can be determined whether there
    // are concurrent write transactions during the index creation.
    std::atomic<bool> has_dml_since_ddl_{false};

    CcErrorCode err_{CcErrorCode::NO_ERROR};
    bool finished_{false};
    uint64_t schema_version_;
    std::mutex mux_;
    std::condition_variable cv_;

    template <typename KeyT,
              typename ValueT,
              bool VersionedRecord,
              bool RangePartitioned>
    friend class TemplateCcMap;
};

struct ScanDeltaSizeCcForHashPartition : public CcRequestBase
{
    ScanDeltaSizeCcForHashPartition(const TableName &table_name,
                                    uint64_t ng_id,
                                    int64_t ng_term,
                                    uint64_t txn,
                                    uint64_t schema_version)
        : table_name_(table_name),
          node_group_id_(ng_id),
          node_group_term_(ng_term),
          schema_version_(schema_version)
    {
        tx_number_ = txn;
    }

    bool ValidTermCheck()
    {
        // A recovering node flushes too (DataSyncStatus::during_recovery_).
        int64_t cc_ng_term =
            Sharder::Instance().LeaderOrCandidateTerm(node_group_id_);
        int64_t standby_node_term = Sharder::Instance().StandbyNodeTerm();
        int64_t current_term = std::max(cc_ng_term, standby_node_term);

        if (node_group_term_ < 0)
        {
            node_group_term_ = current_term;
        }

        return current_term >= 0 && current_term == node_group_term_;
    }

    bool Execute(CcShard &ccs) override
    {
        if (!ValidTermCheck())
        {
            SetError(CcErrorCode::REQUESTED_NODE_NOT_LEADER);
            return false;
        }

        CcMap *ccm = ccs.GetCcm(table_name_, node_group_id_);
        if (ccm == nullptr)
        {
            assert(!table_name_.IsMeta());
            InitCcmResult init_res = ccs.InitCcm(
                table_name_, node_group_id_, node_group_term_, this);
            if (!init_res.success)
            {
                if (init_res.error != CcErrorCode::NO_ERROR)
                {
                    SetError(init_res.error);
                }
                return false;
            }

            assert(init_res.schema != nullptr);
            ccm = ccs.GetCcm(table_name_, node_group_id_);
            assert(ccm != nullptr);
        }
        ccm->Execute(*this);

        // return false since ScanDeltaSizeCcForHashPartition is not
        // re-used and does not need to call CcRequestBase::Free
        return false;
    }

    void Wait()
    {
        std::unique_lock<std::mutex> lk(mux_);
        cv_.wait(lk, [this] { return finished_; });
    }

    void SetFinish()
    {
        std::unique_lock<std::mutex> lk(mux_);
        finished_ = true;
        cv_.notify_one();
    }

    void SetError(CcErrorCode err)
    {
        std::unique_lock<std::mutex> lk(mux_);
        err_ = err;
        finished_ = true;
        cv_.notify_one();
    }

    bool IsError()
    {
        std::lock_guard<std::mutex> lk(mux_);
        return err_ != CcErrorCode::NO_ERROR;
    }

    CcErrorCode ErrorCode()
    {
        std::lock_guard<std::mutex> lk(mux_);
        return err_;
    }

    uint32_t NodeGroupId()
    {
        return node_group_id_;
    }

    int64_t NodeGroupTerm() const
    {
        return node_group_term_;
    }

    void AbortCcRequest(CcErrorCode err_code) override
    {
        assert(err_code != CcErrorCode::NO_ERROR);
        SetError(err_code);
    }

    void SetKeyCounts(const size_t data_key_count, const size_t dirty_key_count)
    {
        data_key_count_ = data_key_count;
        dirty_key_count_ = dirty_key_count;
    }

    size_t UpdatedMemory() const
    {
        if (data_key_count_ == 0)
            return 0;
        // Use cc map's data_key_count_ and dirty_key_count_ for estimation.
        // integer math with rounding up to avoid systematic underestimation
        return static_cast<size_t>(
            (dirty_key_count_ * memory_usage_ + data_key_count_ - 1) /
            data_key_count_);
    }

    void SetMemoryUsage(const uint64_t memory)
    {
        memory_usage_ = memory;
    }

    uint64_t SchemaVersion() const override
    {
        return schema_version_;
    }

private:
    const TableName &table_name_;
    uint32_t node_group_id_;
    int64_t node_group_term_;
    uint64_t schema_version_;

    // From cc map: total data keys and dirty keys needing checkpoint.
    size_t data_key_count_{0};
    size_t dirty_key_count_{0};
    uint64_t memory_usage_{0};

    CcErrorCode err_{CcErrorCode::NO_ERROR};
    bool finished_{false};
    std::mutex mux_;
    std::condition_variable cv_;

    template <typename KeyT,
              typename ValueT,
              bool VersionedRecord,
              bool RangePartitioned>
    friend class TemplateCcMap;
};

struct SampleSubRangeKeysCc : public CcRequestBase
{
public:
    static constexpr uint32_t ScanBatchSize = 128;
    static constexpr uint32_t SamplePoolSize = 1024;

    struct SamplePoolBase
    {
        virtual ~SamplePoolBase() = default;
    };

    template <typename KeyT, typename CopyKey>
    struct SamplePool : public SamplePoolBase
    {
    public:
        explicit SamplePool(uint32_t capacity = SamplePoolSize)
            : random_pairing_(capacity)
        {
        }

        void Insert(const KeyT &key)
        {
            random_pairing_.Insert(key, ++counter_);
        }

        const std::vector<KeyT> &SampleKeys() const
        {
            return random_pairing_.SampleKeys();
        }

    public:
        RandomPairing<KeyT, CopyKey> random_pairing_;
        size_t counter_{0};
    };

public:
    SampleSubRangeKeysCc(const TableName &table_name,
                         NodeGroupId ng_id,
                         int64_t ng_term,
                         uint64_t data_sync_ts,
                         const TxKey *start_key,
                         const TxKey *end_key,
                         size_t target_key_cnt)
        : table_name_(table_name),
          node_group_id_(ng_id),
          node_group_term_(ng_term),
          data_sync_ts_(data_sync_ts),
          start_key_(start_key),
          end_key_(end_key),
          target_key_cnt_(target_key_cnt),
          sample_pool_capacity_(std::max(SamplePoolSize, target_key_cnt_ * 10))
    {
    }

    ~SampleSubRangeKeysCc() = default;

    SampleSubRangeKeysCc(const SampleSubRangeKeysCc &rhs) = delete;
    SampleSubRangeKeysCc &operator=(const SampleSubRangeKeysCc &rhs) = delete;

    bool ValidTermCheck()
    {
        int64_t cc_ng_term = Sharder::Instance().LeaderTerm(node_group_id_);
        assert(node_group_term_ > 0);

        if (cc_ng_term < 0 || cc_ng_term != node_group_term_)
        {
            return false;
        }
        else
        {
            return true;
        }
    }

    bool Execute(CcShard &ccs) override
    {
        if (!ValidTermCheck())
        {
            SetError(CcErrorCode::REQUESTED_NODE_NOT_LEADER);
            return false;
        }

        CcMap *ccm = ccs.GetCcm(table_name_, node_group_id_);
        if (ccm == nullptr)
        {
            assert(!table_name_.IsMeta());
            InitCcmResult init_res = ccs.InitCcm(
                table_name_, node_group_id_, node_group_term_, this);
            if (!init_res.success)
            {
                if (init_res.error != CcErrorCode::NO_ERROR)
                {
                    SetError(init_res.error);
                }
                return false;
            }

            assert(init_res.schema != nullptr);
            ccm = ccs.GetCcm(table_name_, node_group_id_);
            assert(ccm != nullptr);
        }
        ccm->Execute(*this);
        // return false since SampleSubRangeKeysCc is not re-used and does not
        // need to call CcRequestBase::Free
        return false;
    }

    void Wait()
    {
        std::unique_lock<std::mutex> lk(mux_);
        cv_.wait(lk, [this]() { return finished_; });
    }

    void SetFinish()
    {
        std::unique_lock<std::mutex> lk(mux_);
        finished_ = true;
        cv_.notify_one();
    }

    void SetError(CcErrorCode err)
    {
        std::unique_lock<std::mutex> lk(mux_);
        err_code_ = err;
        finished_ = true;
        cv_.notify_one();
    }

    CcErrorCode ErrorCode()
    {
        std::unique_lock<std::mutex> lk(mux_);
        return err_code_;
    }

    uint64_t DataSyncTs() const
    {
        return data_sync_ts_;
    }

    const TxKey *StartTxKey() const
    {
        return start_key_;
    }

    const TxKey *EndTxKey() const
    {
        return end_key_;
    }

    uint32_t TargetKeyCount() const
    {
        return target_key_cnt_;
    }

    uint32_t SamplePoolCapacity() const
    {
        return sample_pool_capacity_;
    }

    TxKey &PausePos()
    {
        return paused_pos_;
    }

    SamplePoolBase *SamplePoolPtr() const
    {
        return sample_pool_.get();
    }

    void SetSamplePool(std::unique_ptr<SamplePoolBase> &&sample_pool)
    {
        sample_pool_ = std::move(sample_pool);
    }

    std::vector<TxKey> &TargetTxKeys()
    {
        return subrange_keys_;
    }

private:
    const TableName &table_name_;
    NodeGroupId node_group_id_;
    int64_t node_group_term_;
    uint64_t data_sync_ts_;
    const TxKey *start_key_;
    const TxKey *end_key_;
    const uint32_t target_key_cnt_{0};
    const uint32_t sample_pool_capacity_{0};
    std::vector<TxKey> subrange_keys_;
    TxKey paused_pos_;

    std::unique_ptr<SamplePoolBase> sample_pool_{nullptr};

    std::mutex mux_;
    std::condition_variable cv_;
    bool finished_{false};
    CcErrorCode err_code_{CcErrorCode::NO_ERROR};
};

}  // namespace txservice
