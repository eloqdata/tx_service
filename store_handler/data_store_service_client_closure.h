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

#include <brpc/channel.h>
#include <bthread/condition_variable.h>
#include <bthread/mutex.h>

#include <atomic>
#include <deque>
#include <functional>
#include <memory>
#include <optional>
#include <queue>
#include <string>
#include <utility>
#include <vector>

#include "batch_write_line.h"
#include "data_store_service_client.h"
#include "eloq_data_store_service/data_store_service.h"
#include "eloq_data_store_service/object_pool.h"

// Forward declarations
namespace EloqDS
{
class DataStoreServiceClient;
struct SyncPutAllData;
}  // namespace EloqDS

namespace EloqDS
{
/**
 * Callback type invoked on completion of a datastore operation.
 *
 * Parameters:
 *  - data: user-provided context pointer passed through the async call.
 *  - closure: protobuf closure associated with the RPC (may be nullptr for
 * local paths).
 *  - client: reference to the DataStoreServiceClient that executed the
 * operation.
 *  - result: operation result detail (error code/message and any
 * operation-specific fields).
 */
typedef void (*DataStoreCallback)(void *data,
                                  ::google::protobuf::Closure *closure,
                                  DataStoreServiceClient &client,
                                  const remote::CommonResult &result);

/**
 * Synchronization helper used to wait for an asynchronous datastore operation
 * to complete.
 *
 * Provides a mutex/condition variable pair and a CommonResult to store the
 * outcome. Typical usage: Reset() before issuing the async operation, Notify()
 * from the async completion callback, and Wait() from the waiting thread.
 * HasError() reports whether the stored result represents an error other than
 * NO_ERROR or KEY_NOT_FOUND.
 */
struct SyncCallbackData : public Poolable
{
    SyncCallbackData() : mtx_(), cv_(), finished_(false)
    {
    }

    virtual ~SyncCallbackData() = default;

    void Reset()
    {
        finished_ = false;
        result_.Clear();
        waiting_.store(false);
        yield_fn_ = nullptr;
        resume_fn_ = nullptr;
    }

    virtual void Clear() override
    {
        finished_ = false;
        result_.Clear();
        waiting_.store(false);
        yield_fn_ = nullptr;
        resume_fn_ = nullptr;
    }

    void SetCoroCallbacks(const std::function<void()> *yield_fn,
                          const std::function<void()> *resume_fn)
    {
        yield_fn_ = yield_fn;
        resume_fn_ = resume_fn;
    }

    virtual void Notify()
    {
        std::unique_lock<bthread::Mutex> lk(mtx_);
        finished_ = true;
        if (resume_fn_ != nullptr && waiting_.load(std::memory_order_acquire))
        {
            waiting_.store(false, std::memory_order_release);
            auto *fn = resume_fn_;
            lk.unlock();
            (*fn)();
        }
        else if (resume_fn_ == nullptr)
        {
            cv_.notify_one();
        }
    }

    virtual void Wait()
    {
        std::unique_lock<bthread::Mutex> lk(mtx_);
        while (!finished_)
        {
            cv_.wait(lk);
        }
    }

    void Wait(const std::function<void()> *yield_fn,
              const std::function<void()> *resume_fn)
    {
        if (yield_fn == nullptr || resume_fn == nullptr)
        {
            Wait();
            return;
        }
        std::unique_lock<bthread::Mutex> lk(mtx_);
        while (!finished_)
        {
            waiting_.store(true, std::memory_order_release);
            lk.unlock();
            (*yield_fn)();
            lk.lock();
            waiting_.store(false, std::memory_order_release);
        }
    }

    remote::CommonResult &Result()
    {
        return result_;
    }

    bool HasError()
    {
        return result_.error_code() != remote::DataStoreError::NO_ERROR &&
               result_.error_code() != remote::DataStoreError::KEY_NOT_FOUND;
    }

private:
    bthread::Mutex mtx_;
    bthread::ConditionVariable cv_;
    bool finished_;

    remote::CommonResult result_;

    // Coroutine yield/resume support
    const std::function<void()> *yield_fn_{nullptr};
    const std::function<void()> *resume_fn_{nullptr};
    std::atomic<bool> waiting_{false};
};

/**
 * @brief Represents a single batch request for a partition
 */
struct PartitionBatchRequest
{
    std::vector<std::string_view> key_parts;
    std::vector<std::string_view> record_parts;
    std::vector<uint64_t> records_ts;
    std::vector<uint64_t> records_ttl;
    std::vector<size_t> record_tmp_mem_area;
    std::vector<WriteOpType> op_types;
    uint16_t parts_cnt_per_key;
    uint16_t parts_cnt_per_record;

    PartitionBatchRequest() = default;

    PartitionBatchRequest(std::vector<std::string_view> &&keys,
                          std::vector<std::string_view> &&records,
                          std::vector<uint64_t> &&ts,
                          std::vector<uint64_t> &&ttl,
                          std::vector<size_t> &&record_tmp_mem_area,
                          std::vector<WriteOpType> &&ops,
                          uint16_t key_parts_count,
                          uint16_t record_parts_count)
        : key_parts(std::move(keys)),
          record_parts(std::move(records)),
          records_ts(std::move(ts)),
          records_ttl(std::move(ttl)),
          record_tmp_mem_area(std::move(record_tmp_mem_area)),
          op_types(std::move(ops)),
          parts_cnt_per_key(key_parts_count),
          parts_cnt_per_record(record_parts_count)
    {
    }

    void Clear()
    {
        key_parts.clear();
        key_parts.shrink_to_fit();
        record_parts.clear();
        record_parts.shrink_to_fit();
        records_ts.clear();
        records_ts.shrink_to_fit();
        records_ttl.clear();
        records_ttl.shrink_to_fit();
        record_tmp_mem_area.clear();
        record_tmp_mem_area.shrink_to_fit();
        op_types.clear();
        op_types.shrink_to_fit();
        parts_cnt_per_key = 1;
        parts_cnt_per_record = 1;
    }

    void Reset(uint16_t key_parts_count,
               uint16_t record_parts_count,
               size_t record_cnt)
    {
        Clear();
        parts_cnt_per_key = key_parts_count;
        parts_cnt_per_record = record_parts_count;
        key_parts.reserve(key_parts_count * record_cnt);
        record_parts.reserve(record_parts_count * record_cnt);
        records_ts.reserve(record_cnt);
        records_ttl.reserve(record_cnt);
        record_tmp_mem_area.reserve(record_cnt * 2);
        op_types.reserve(record_cnt);
    }
};

/**
 * @brief The records of one write batch: what to free, and which cc entries to
 * mark as saved, once the batch is durable.
 *
 * Only this batch refers to the keys and payloads of its records. It has none
 * if the flush frees its records at its end.
 */
struct BatchRecords
{
    /**
     * @brief Frees the key and payload memory of all records, also of those
     * that their cores would free. In a bthread it frees in slices and yields
     * the worker in between.
     *
     * @return The charged bytes that are free now; 0 if they were before.
     */
    uint64_t ReleaseMemory();

    /** @brief Like ReleaseMemory(), but only for records_. */
    void ReleaseOwnRecords();

    /** @return How many records ReleaseMemory() goes through. */
    size_t RecordCount() const;

    /** Records that the batch frees itself. */
    std::vector<txservice::FlushRecord *> records_;
    /**
     * What the batch's records were charged against the flush memory
     * (FlushRecord::FlushSize()).
     */
    uint64_t charged_mem_bytes_{0};
    /**
     * The cc entries of the records, by the cc shard that owns them. The shard
     * frees the records that they name.
     */
    absl::flat_hash_map<size_t,
                        std::vector<txservice::UpdateCceCkptTsCc::CkptTsEntry>>
        ckpt_ts_entries_;
    /**
     * Marks ckpt_ts_entries_ as saved. Declared after them, so that it is
     * destroyed first: it refers to them for its entire lifetime.
     */
    std::optional<txservice::UpdateCceCkptTsCc> ckpt_ts_update_;
};

/**
 * @brief What one flush writes to one partition: batches that are sent one
 * after another.
 */
struct PartitionFlushState : public Poolable
{
    bool is_range_partitioned{false};
    int32_t partition_id;
    std::queue<PartitionBatchRequest> pending_batches;
    bool failed = false;
    remote::CommonResult result;
    mutable bthread::Mutex mux;

    /**
     * The records of each batch, in the order the batches are sent; empty if
     * the flush frees its records and marks its cc entries at its end. A deque,
     * because a batch's records are still in use while later batches are sent.
     */
    std::deque<BatchRecords> batch_records_;
    /** How many batches have been written. Only one is in flight. */
    size_t written_batches_{0};

    // PutAll discards lower-term tasks per node group before partition
    // grouping. All entries retained in one kv partition therefore share one
    // node-group term, which is the term of all its batches.
    const txservice::DataSyncTask *ckpt_ts_task_{nullptr};

    PartitionFlushState() : partition_id(0)
    {
        result.Clear();
    }

    void Reset(int32_t pid, bool is_range_partitioned)
    {
        Clear();
        partition_id = pid;
        this->is_range_partitioned = is_range_partitioned;
        failed = false;
        result.Clear();
    }

    void Clear() override
    {
        partition_id = 0;
        while (!pending_batches.empty())
        {
            pending_batches.pop();
        }
        batch_records_.clear();
        written_batches_ = 0;
        ckpt_ts_task_ = nullptr;
    }

    /**
     * @brief Starts the records of the next batch. Called before the first
     * record of every batch if the batches free their records.
     */
    void BeginBatchRecords()
    {
        batch_records_.emplace_back();
    }

    /**
     * @brief Hands a record's key and payload memory to the current batch,
     * which frees it once it is written.
     *
     * @param rec The record. It outlives the partition's flush.
     */
    void AddFlushRecord(txservice::FlushRecord *rec)
    {
        BatchRecords &batch = batch_records_.back();
        batch.records_.push_back(rec);
        batch.charged_mem_bytes_ += rec->FlushSize();
    }

    /**
     * @brief Records a cc entry that the current batch makes durable.
     *
     * @param task The newest-term data-sync task selected for the partition.
     * @param core_idx The cc shard that owns the entry.
     * @param cce The entry.
     * @param commit_ts The version that the batch writes.
     * @param post_flush_size The size of the entry in the store.
     * @param record If not null, the entry's record, whose key and payload the
     * core frees when it marks the entry. AddFlushRecord() is not called for it
     * then. For records in the core's checkpoint heap: the core has to take
     * back what other threads free there, all of it in one allocation.
     */
    void AddCkptTsEntry(const txservice::DataSyncTask *task,
                        size_t core_idx,
                        txservice::LruEntry *cce,
                        uint64_t commit_ts,
                        size_t post_flush_size,
                        txservice::FlushRecord *record = nullptr);

    /**
     * @brief Prepares the requests that mark the cc entries of the batches as
     * saved. Called once all batches are complete.
     *
     * @param sync_putall Where each batch is reported once its cc entries are
     * marked.
     */
    void ArmCkptTsUpdates(SyncPutAllData *sync_putall);

    /** @return The charged bytes of all batches' records. */
    uint64_t ChargedBytes() const;

    bool IsFailed() const
    {
        std::unique_lock<bthread::Mutex> lk(mux);
        return failed;
    }

    void MarkFailed(const remote::CommonResult &error)
    {
        std::unique_lock<bthread::Mutex> lk(mux);
        failed = true;
        result.set_error_code(error.error_code());
        result.set_error_msg(error.error_msg());
    }

    bool GetNextBatch(PartitionBatchRequest &batch);

    /** @return How many batches have not been sent yet. */
    size_t PendingBatchCount() const
    {
        std::unique_lock<bthread::Mutex> lk(mux);
        return pending_batches.size();
    }

    void AddBatch(PartitionBatchRequest &&batch)
    {
        std::unique_lock<bthread::Mutex> lk(mux);
        pending_batches.push(std::move(batch));
    }
};

/**
 * @brief Coordinates the batches of one PutAll.
 *
 * Partitions are written independently of each other, the batches of one
 * partition one after another. Every batch is reported here exactly once,
 * written or not, and PutAll waits until all have been. If any partition
 * failed, the whole operation has.
 */
struct SyncPutAllData : public Poolable
{
    void Reset()
    {
        partition_states_.clear();
        completed_batches_ = 0;
        total_batches_ = 0;
        completed_bytes_ = 0;
        total_bytes_ = 0;
        waiting_.store(false);
        yield_fn_ = nullptr;
        resume_fn_ = nullptr;
        progress_fn_ = nullptr;
    }

    virtual void Clear() override
    {
        for (auto *partition_state : partition_states_)
        {
            partition_state->Clear();
            partition_state->Free();
        }
        Reset();
    }

    void SetCoroCallbacks(const std::function<void()> *yield_fn,
                          const std::function<void()> *resume_fn)
    {
        yield_fn_ = yield_fn;
        resume_fn_ = resume_fn;
    }

    /**
     * @brief Installs the flush-progress consumer, invoked directly from
     * OnBatchesCompleted() on whichever thread completes a batch, with the
     * cumulative charged flush-memory bytes whose buffers the finished batches
     * have actually freed, and the flush's total charge. The caller returns
     * exactly that much flush memory quota: release equals what has been
     * freed.
     *
     * The callback must be safe to run from any completion context (a
     * storage callback thread, the flush coroutine, or a cc shard via the
     * ckpt-ts continuation): it may take only short, leaf-level locks. Calls
     * are serialized by mux_.
     */
    void SetProgressCallback(
        const std::function<void(uint64_t, uint64_t)> *progress_fn)
    {
        progress_fn_ = progress_fn;
    }

    void Wait();

    void Wait(const std::function<void()> *yield_fn,
              const std::function<void()> *resume_fn);

    /**
     * @brief The single completion call for a batch (written or not): adds its
     * bytes to the flush's progress, hands the corresponding memory quota back
     * through the progress callback, and wakes the PutAll waiter after the
     * last batch.
     *
     * The quota is released here, on the completing thread, rather than by
     * waking the waiter to do it: mux_ serializes concurrent completions
     * (which also protects the release watermark inside the callback), and
     * the release itself only takes the data-sync memory controller's
     * short-lived lock, whose sleepers are pthreads -- safe from any
     * completion context. The waiter therefore sleeps exactly once. The
     * final progress call precedes the final wake, so the callback's state,
     * which lives on the waiter's frame, is still alive whenever the
     * callback runs.
     *
     * @param batches How many batches are complete: more than one if a
     * partition gives up those it has not sent.
     * @param freed_bytes The charged bytes that they have freed.
     */
    void OnBatchesCompleted(size_t batches, uint64_t freed_bytes)
    {
        std::unique_lock<bthread::Mutex> lk(mux_);
        completed_batches_ += batches;
        completed_bytes_ += freed_bytes;
        if (progress_fn_ != nullptr)
        {
            (*progress_fn_)(completed_bytes_, total_bytes_);
        }
        if (completed_batches_ >= total_batches_)
        {
            if (resume_fn_ && waiting_.load(std::memory_order_acquire))
            {
                waiting_.store(false, std::memory_order_release);
                auto *fn = resume_fn_;
                lk.unlock();
                (*fn)();
                // Do not re-lock: resume_fn may acquire flush_worker_mux;
                // coroutine will need mux_ when it resumes. Unlock before
                // resume_fn avoids deadlock.
            }
            else if (!resume_fn_)
            {
                cv_.notify_one();
            }
        }
    }

    mutable bthread::Mutex mux_;
    bthread::ConditionVariable cv_;

    std::vector<PartitionFlushState *> partition_states_;
    /** Batches reported so far. Guarded by mux_. */
    size_t completed_batches_{0};
    /** Batches of all partitions. Set before the first one is sent. */
    size_t total_batches_{0};
    // Progress in charged bytes, passed to progress_fn_ for the proportional
    // release of the quota. completed_bytes_ is guarded by mux_; total_bytes_
    // is written once before the sends start and is immutable while anyone
    // waits.
    uint64_t completed_bytes_{0};
    uint64_t total_bytes_{0};

    // Coroutine yield/resume support
    const std::function<void()> *yield_fn_{nullptr};
    const std::function<void()> *resume_fn_{nullptr};
    const std::function<void(uint64_t, uint64_t)> *progress_fn_{nullptr};
    std::atomic<bool> waiting_{false};
};

/**
 * Coordination helper for sequential batch operations with global concurrency
 * control.
 *
 * This structure manages the coordination of sequential batch operations (like
 * PutArchivesAll) where batches are processed one after another within each
 * partition, but with global concurrency control to limit the total number of
 * in-flight requests across all partitions.
 *
 * Key features:
 * - Global concurrency control with max_flying_write_count limit (32)
 * - Sequential processing within each partition
 * - Flow control to prevent overwhelming the system
 * - Error aggregation from all batches
 *
 * This is used by operations that need to maintain sequential ordering within
 * partitions while still allowing some concurrency across the system.
 */
struct SyncConcurrentRequest : public Poolable
{
    static constexpr int32_t max_flying_write_count = 32;

    void Reset()
    {
        unfinished_request_cnt_ = 0;
        all_request_started_ = false;
        result_.Clear();
        waiting_.store(false);
        yield_fn_ = nullptr;
        resume_fn_ = nullptr;
    }

    virtual void Clear() override
    {
        unfinished_request_cnt_ = 0;
        all_request_started_ = false;
        result_.Clear();
        waiting_.store(false);
        yield_fn_ = nullptr;
        resume_fn_ = nullptr;
    }

    void SetCoroCallbacks(const std::function<void()> *yield_fn,
                          const std::function<void()> *resume_fn)
    {
        yield_fn_ = yield_fn;
        resume_fn_ = resume_fn;
    }

    void WaitForCapacityAndIncrement();

    void WaitForAll();

    void Finish(const remote::CommonResult &res)
    {
        std::unique_lock<bthread::Mutex> lk(mux_);
        if (result_.error_code() == remote::DataStoreError::NO_ERROR)
        {
            result_.set_error_code(res.error_code());
            result_.set_error_msg(res.error_msg());
        }

        --unfinished_request_cnt_;
        if ((all_request_started_ && unfinished_request_cnt_ == 0) ||
            unfinished_request_cnt_ == max_flying_write_count - 1)
        {
            if (resume_fn_ && waiting_.load(std::memory_order_acquire))
            {
                waiting_.store(false, std::memory_order_release);
                auto *fn = resume_fn_;
                lk.unlock();
                (*fn)();
                // Do not re-lock: resume_fn may acquire flush_worker_mux
            }
            else if (!resume_fn_)
            {
                cv_.notify_one();
            }
        }
    }

    // NOTICE: "unfinished_request_cnt_" must use signed integer.
    int32_t unfinished_request_cnt_{0};
    bool all_request_started_{false};
    remote::CommonResult result_;

    // Coroutine yield/resume support
    const std::function<void()> *yield_fn_{nullptr};
    const std::function<void()> *resume_fn_{nullptr};
    std::atomic<bool> waiting_{false};
    mutable bthread::Mutex mux_;
    bthread::ConditionVariable cv_;
};

/**
 * @brief What the completion of a partition's batch needs to know. One per
 * partition and flush; it serves the batches in turn.
 */
struct PartitionCallbackData : public Poolable
{
    PartitionFlushState *partition_state;
    SyncPutAllData *global_coordinator;
    std::string_view table_name;
    PartitionBatchRequest inflight_batch;
    /** The data shard that holds the partition. */
    uint32_t data_shard_id_{UINT32_MAX};
    /**
     * Where the partition waits for its turn before each batch; null if it
     * sends the next batch as soon as the one before is written.
     */
    BatchWriteLine *write_line_{nullptr};

    PartitionCallbackData()
        : partition_state(nullptr), global_coordinator(nullptr), table_name("")
    {
    }

    void Reset(PartitionFlushState *ps,
               SyncPutAllData *gc,
               const std::string_view tn)
    {
        partition_state = ps;
        global_coordinator = gc;
        table_name = tn;
        data_shard_id_ = UINT32_MAX;
        write_line_ = nullptr;
    }

    void Clear() override
    {
        Reset(nullptr, nullptr, "");
    }
};

/**
 * Generic synchronous callback adapter invoked by closures to signal
 * completion.
 *
 * Parameters:
 *  - data: user-provided context pointer passed through the async call.
 *  - closure: protobuf closure associated with the RPC (may be nullptr for
 * local paths).
 *  - client: reference to the DataStoreServiceClient that executed the
 * operation.
 *  - result: operation result detail (error code/message and any
 * operation-specific fields).
 */

void SyncCallback(void *data,
                  ::google::protobuf::Closure *closure,
                  DataStoreServiceClient &client,
                  const remote::CommonResult &result);

/**
 * Callback data structure for concurrent archive record reading operations.
 *
 * Manages synchronization and flow control for reading base records that will
 * be copied to archive storage. Tracks flying read count and provides mutex
 * synchronization for concurrent access.
 *
 * Holds references to external synchronization primitives and counters:
 *  - mtx_, cv_: external mutex and condition variable used to guard
 * flying_read_cnt_.
 *  - flying_read_cnt_: reference to the shared in-flight read counter.
 *  - error_code_: reference to an integer used to capture the first observed
 * error.
 *
 * Also stores the most recent read result (partition_id_, key_str_, value_str_,
 * ts_, ttl_). Thread-safe: methods that mutate or read shared resources acquire
 * the provided mutex.
 */

struct ReadBaseForArchiveCallbackData
{
    ReadBaseForArchiveCallbackData(
        bthread::Mutex &mtx,
        bthread::ConditionVariable &cv,
        size_t &flying_read_cnt,
        int &error_code,
        std::atomic<bool> &waiting,
        const std::function<void()> *resume_fn = nullptr)
        : mtx_(mtx),
          cv_(cv),
          flying_read_cnt_(flying_read_cnt),
          error_code_(error_code),
          waiting_(waiting),
          resume_fn_(resume_fn),
          partition_id_(0),
          key_str_(),
          value_str_(),
          ts_(0),
          ttl_(0)
    {
    }

    void SetCoroCallbacks(const std::function<void()> *resume_fn)
    {
        resume_fn_ = resume_fn;
    }

    void ResetResult()
    {
        partition_id_ = 0;
        key_str_ = "";
        value_str_ = "";
        ts_ = 0;
        ttl_ = 0;
    }

    void Wait()
    {
        std::unique_lock<bthread::Mutex> lk(mtx_);
        while (flying_read_cnt_ > 0)
        {
            cv_.wait(lk);
        }
    }

    void Wait(const std::function<void()> *yield_fn,
              const std::function<void()> *resume_fn)
    {
        if (!yield_fn || !resume_fn)
        {
            Wait();
            return;
        }
        std::unique_lock<bthread::Mutex> lk(mtx_);
        resume_fn_ = resume_fn;
        while (flying_read_cnt_ > 0)
        {
            waiting_.store(true, std::memory_order_release);
            lk.unlock();
            (*yield_fn)();
            lk.lock();
            waiting_.store(false, std::memory_order_release);
            // If flying_read_cnt_ still > 0 after resume, loop and yield again.
            // Do not use cv_.wait(): resume_fn path never notifies cv_.
        }
    }

    size_t AddFlyingReadCount()
    {
        std::unique_lock<bthread::Mutex> lk(mtx_);
        flying_read_cnt_++;
        return flying_read_cnt_;
    }

    size_t DecreaseFlyingReadCount()
    {
        std::unique_lock<bthread::Mutex> lk(mtx_);
        flying_read_cnt_--;
        if (flying_read_cnt_ == 0)
        {
            if (resume_fn_ && waiting_.load(std::memory_order_acquire))
            {
                waiting_.store(false, std::memory_order_release);
                auto *fn = resume_fn_;
                lk.unlock();
                (*fn)();
                // Do not re-lock: resume_fn may acquire flush_worker_mux.
                // Do not access members after fn(): object may be destroyed.
                return 0;
            }
            else if (!resume_fn_)
            {
                cv_.notify_one();
            }
        }
        return flying_read_cnt_;
    }

    size_t GetFlyingReadCount()
    {
        std::unique_lock<bthread::Mutex> lk(mtx_);
        return flying_read_cnt_;
    }

    void AddResult(int32_t partition_id,
                   const std::string_view key,
                   std::string &&value,
                   uint64_t ts,
                   uint64_t ttl)
    {
        partition_id_ = partition_id;
        key_str_ = key;
        value_str_ = std::move(value);
        ts_ = ts;
        ttl_ = ttl;
    }

    void SetErrorCode(int error_code)
    {
        std::unique_lock<bthread::Mutex> lk(mtx_);
        // only set the first error code
        if (error_code_ == 0)
        {
            error_code_ = error_code;
        }
    }

    int GetErrorCode()
    {
        std::unique_lock<bthread::Mutex> lk(mtx_);
        return error_code_;
    }

    bthread::Mutex &mtx_;
    bthread::ConditionVariable &cv_;
    size_t &flying_read_cnt_;
    int &error_code_;
    std::atomic<bool>
        &waiting_;  // shared: any callback's DecreaseFlyingReadCount can notify
    const std::function<void()> *resume_fn_{nullptr};
    int32_t partition_id_;
    std::string_view key_str_;
    std::string value_str_;
    uint64_t ts_;
    uint64_t ttl_;
};
/**
 * Callback invoked for batch archive reads to aggregate or forward results.
 *
 * Parameters:
 *  - data: user-provided context pointer passed through the async call.
 *  - closure: protobuf closure associated with the RPC (may be nullptr for
 * local paths).
 *  - client: reference to the DataStoreServiceClient that executed the
 * operation.
 *  - result: operation result detail (error code/message and any
 * operation-specific fields).
 */
void SyncBatchReadForArchiveCallback(void *data,
                                     ::google::protobuf::Closure *closure,
                                     DataStoreServiceClient &client,
                                     const remote::CommonResult &result);

/**
 * Callback invoked to load a range slice (archive or otherwise).
 *
 * Parameters:
 *  - data: user-provided context pointer passed through the async call.
 *  - closure: protobuf closure associated with the RPC (may be nullptr for
 * local paths).
 *  - client: reference to the DataStoreServiceClient that executed the
 * operation.
 *  - result: operation result detail (error code/message and any
 * operation-specific fields).
 */
void LoadRangeSliceCallback(void *data,
                            ::google::protobuf::Closure *closure,
                            DataStoreServiceClient &client,
                            const remote::CommonResult &result);
/**
 * Closure implementing a datastore Read operation supporting both local and
 * remote paths.
 *
 * Use Reset(...) to configure a read (table, partition, key, client, and
 * callback), then:
 *  - PrepareRequest(is_local): prepare an RPC request if remote, or clear local
 * result for local reads.
 *  - Run(): executed when an RPC completes (or when local processing is
 * finished). Run() handles RPC failures with retry logic, translates NOT_OWNER
 * into sharding handling and potential retry, and finally invokes the user
 * callback with the CommonResult.
 *
 * Accessors provide access to the brpc::Controller, request/response objects,
 * table/partition/key, and local-result fields (value, ts, ttl, result). Value
 * accessors return either the local in-memory values or the response's values
 * depending on the request mode.
 *
 * Note: retry behavior is governed by the associated DataStoreServiceClient
 * retry_limit_.
 */
class ReadClosure : public ::google::protobuf::Closure, public Poolable
{
public:
    ReadClosure() = default;

    ReadClosure(const ReadClosure &rhs) = delete;
    ReadClosure(ReadClosure &&rhs) = delete;

    void Reset(DataStoreServiceClient *client,
               const std::string_view table_name,
               const int32_t partition_id,
               const uint32_t shard_id,
               std::string_view key,
               bool reopen,
               void *callback_data,
               DataStoreCallback callback)
    {
        is_local_request_ = true;
        rpc_request_prepare_ = false;
        retry_count_ = 0;
        table_name_ = table_name;
        partition_id_ = partition_id;
        shard_id_ = shard_id;
        key_ = key;
        ds_service_client_ = client;
        reopen_ = reopen;
        callback_data_ = callback_data;
        callback_ = callback;
        remote_node_index_ = UINT32_MAX;
    }

    void Clear() override
    {
        is_local_request_ = false;
        rpc_request_prepare_ = false;
        retry_count_ = 0;
        ds_service_client_ = nullptr;
        cntl_.Reset();
        request_.Clear();
        // The Clear of the brpc request/response only clear the content of the
        // request/response, but donot release the memory of the
        // request/response. So we need to swap with an empty request/response
        // to release the memory of the request/response.
        EloqDS::remote::ReadRequest empty_request;
        request_.Swap(&empty_request);
        response_.Clear();
        EloqDS::remote::ReadResponse empty_response;
        response_.Swap(&empty_response);
        table_name_ = "";
        partition_id_ = INT32_MAX;
        shard_id_ = UINT32_MAX;
        key_ = "";
        result_.Clear();
        // A callback may discard an expired value or copy it instead of taking
        // ownership. Do not retain that buffer while this closure is idle.
        std::string{}.swap(value_);
        ts_ = 0;
        callback_ = nullptr;
        callback_data_ = nullptr;
        reopen_ = false;
    }

    void PrepareRequest(const bool is_local_request)
    {
        if (is_local_request)
        {
            is_local_request_ = true;
            result_.Clear();
            remote_node_index_ = UINT32_MAX;
        }
        else
        {
            is_local_request_ = false;
            response_.Clear();
            cntl_.Reset();
            if (rpc_request_prepare_)
            {
                return;
            }
            request_.Clear();
            request_.set_kv_table_name(table_name_.data(), table_name_.size());
            request_.set_shard_id(shard_id_);
            request_.set_partition_id(partition_id_);
            request_.set_key_str(key_.data(), key_.size());
            request_.set_reopen(reopen_);
            rpc_request_prepare_ = true;
        }
    }

    // Run() will be called when rpc request is processed by cc node
    // service.
    void Run() override
    {
        PoolableGuard self_guard = PoolableGuard(this);

        const ::EloqDS::remote::CommonResult *result;
        if (!is_local_request_)
        {
            if (cntl_.Failed())
            {
                // RPC failed.
                LOG(ERROR) << "Failed for Read RPC request "
                           << ", with Error code: " << cntl_.ErrorCode()
                           << ". Error Msg: " << cntl_.ErrorText();
                if (cntl_.ErrorCode() != brpc::EOVERCROWDED &&
                    cntl_.ErrorCode() != EAGAIN &&
                    cntl_.ErrorCode() != brpc::ERPCTIMEDOUT)
                {
                    uint32_t new_node_index;
                    ds_service_client_->UpdateOwnerNodeIndexOfShard(
                        shard_id_, remote_node_index_, new_node_index);

                    // Retry at once only if that can reach the shard
                    // (CanRetryShardNow); otherwise the caller gets the
                    // network error and retries on its own schedule.
                    if (retry_count_ < ds_service_client_->retry_limit_ &&
                        ds_service_client_->CanRetryShardNow(shard_id_))
                    {
                        self_guard.Release();
                        retry_count_++;
                        ds_service_client_->ReadInternal(this);
                        return;
                    }
                }

                ::EloqDS::remote::CommonResult result;
                result.set_error_code(
                    EloqDS::remote::DataStoreError::NETWORK_ERROR);
                result.set_error_msg(cntl_.ErrorText());
                (*callback_)(callback_data_, this, *ds_service_client_, result);
                return;
            }
            result = &response_.result();
        }
        else
        {
            // local request
            result = &result_;
        }

        auto err_code =
            static_cast<::EloqDS::remote::DataStoreError>(result->error_code());

        if (err_code ==
            ::EloqDS::remote::DataStoreError::REQUESTED_NODE_NOT_OWNER)
        {
            ds_service_client_->HandleShardingError(*result);
            // Retry
            if (retry_count_ < ds_service_client_->retry_limit_)
            {
                self_guard.Release();
                response_.Clear();
                cntl_.Reset();
                retry_count_++;
                ds_service_client_->ReadInternal(this);
                return;
            }
        }

        (*callback_)(callback_data_, this, *ds_service_client_, *result);
    }

    brpc::Controller *Controller()
    {
        return &cntl_;
    }

    EloqDS::remote::ReadResponse *ReadResponse()
    {
        return &response_;
    }

    EloqDS::remote::ReadRequest *ReadRequest()
    {
        return &request_;
    }

    const std::string_view TableName()
    {
        return table_name_;
    }

    int32_t PartitionId()
    {
        return partition_id_;
    }

    uint32_t ShardId()
    {
        return shard_id_;
    }

    const std::string_view Key()
    {
        return key_;
    }

    bool Reopen() const
    {
        return reopen_;
    }

    std::string &LocalValueRef()
    {
        return value_;
    }

    uint64_t &LocalTsRef()
    {
        return ts_;
    }

    uint64_t &LocalTtlRef()
    {
        return ttl_;
    }

    ::EloqDS::remote::CommonResult &LocalResultRef()
    {
        return result_;
    }

    const std::string_view Value() const
    {
        if (is_local_request_)
        {
            return value_;
        }
        else
        {
            return response_.value();
        }
    }

    const std::string &ValueString() const
    {
        if (is_local_request_)
        {
            return value_;
        }
        else
        {
            return response_.value();
        }
    }

    std::string &ValueStringRef()
    {
        if (is_local_request_)
        {
            return value_;
        }
        else
        {
            return *response_.mutable_value();
        }
    }

    // Transfers the completed read buffer to its consumer. ReadClosure is
    // returned to its pool after the callback, so retaining a second copy here
    // only adds allocation and memcpy cost on the cold-read path.
    std::string TakeValue()
    {
        if (is_local_request_)
        {
            return std::move(value_);
        }
        return std::move(*response_.mutable_value());
    }

    uint64_t Ts() const
    {
        if (is_local_request_)
        {
            return ts_;
        }
        else
        {
            return response_.ts();
        }
    }

    uint64_t Ttl() const
    {
        if (is_local_request_)
        {
            return ttl_;
        }
        else
        {
            return response_.ttl();
        }
    }

    ::EloqDS::remote::CommonResult &Result()
    {
        if (is_local_request_)
        {
            return result_;
        }
        else
        {
            return *response_.mutable_result();
        }
    }

    bool IsLocalRequest() const
    {
        return is_local_request_;
    }

    void SetRemoteNodeIndex(uint32_t remote_node_index)
    {
        remote_node_index_ = remote_node_index;
    }

private:
    bool is_local_request_{false};
    bool rpc_request_prepare_{false};
    uint16_t retry_count_{0};
    DataStoreServiceClient *ds_service_client_;

    // serve rpc call
    brpc::Controller cntl_;
    EloqDS::remote::ReadRequest request_;
    EloqDS::remote::ReadResponse response_;
    uint32_t remote_node_index_{UINT32_MAX};

    // serve local call
    std::string_view table_name_;
    int32_t partition_id_;
    uint32_t shard_id_;
    std::string_view key_;
    ::EloqDS::remote::CommonResult result_;
    std::string value_;
    uint64_t ts_;
    uint64_t ttl_;

    // callback function
    DataStoreCallback callback_;
    void *callback_data_;
    bool reopen_{false};
};

/**
 * Closure for asynchronous data flushing operations to KV storage.
 *
 * Manages the lifecycle of flush operations, including RPC communication,
 * retry logic, and callback invocation. Supports both local and remote
 * flush operations with configurable retry behavior.
 */
class FlushDataClosure : public ::google::protobuf::Closure, public Poolable
{
public:
    FlushDataClosure() = default;
    FlushDataClosure(const FlushDataClosure &rhs) = delete;
    FlushDataClosure(FlushDataClosure &&rhs) = delete;

    void Clear() override
    {
        cntl_.Reset();
        request_.Clear();
        response_.Clear();
        remote_node_index_ = UINT32_MAX;
        cntl_.Reset();
        ds_service_client_ = nullptr;
        retry_count_ = 0;
        is_local_request_ = false;
        rpc_request_prepare_ = false;
        result_.Clear();

        // callback function
        callback_ = nullptr;
        callback_data_ = nullptr;
    }

    void Reset(DataStoreServiceClient &store_hd,
               const std::vector<std::string> *kv_table_names,
               std::vector<uint32_t> &&shard_ids,
               void *callback_data,
               DataStoreCallback callback)
    {
        is_local_request_ = true;
        rpc_request_prepare_ = false;
        remote_node_index_ = UINT32_MAX;
        retry_count_ = 0;
        ds_service_client_ = &store_hd;
        kv_table_names_ = kv_table_names;
        shard_ids_ = std::move(shard_ids);
        callback_data_ = callback_data;
        callback_ = callback;
    }

    void PrepareRequest(const bool is_local_request)
    {
        if (is_local_request)
        {
            is_local_request_ = true;
            result_.Clear();
            remote_node_index_ = UINT32_MAX;
        }
        else
        {
            is_local_request_ = false;
            response_.Clear();
            cntl_.Reset();
            if (rpc_request_prepare_)
            {
                return;
            }
            request_.Clear();
            for (const std::string &kv_table_name : *kv_table_names_)
            {
                request_.add_kv_table_name(kv_table_name.data(),
                                           kv_table_name.size());
            }

            request_.set_shard_id(shard_ids_.back());
            rpc_request_prepare_ = true;
        }
    }

    // Run() will be called when rpc request is processed by cc node
    // service.
    void Run() override
    {
        PoolableGuard self_guard = PoolableGuard(this);
        const ::EloqDS::remote::CommonResult *result;
        if (!is_local_request_)
        {
            if (cntl_.Failed())
            {
                // RPC failed.
                LOG(ERROR) << "Failed for FlushData RPC request "
                           << ", with Error code: " << cntl_.ErrorCode()
                           << ". Error Msg: " << cntl_.ErrorText();
                if (cntl_.ErrorCode() != brpc::EOVERCROWDED &&
                    cntl_.ErrorCode() != EAGAIN &&
                    cntl_.ErrorCode() != brpc::ERPCTIMEDOUT)
                {
                    uint32_t new_node_index;
                    ds_service_client_->UpdateOwnerNodeIndexOfShard(
                        shard_ids_.back(), remote_node_index_, new_node_index);

                    // Retry at once only if that can reach the shard
                    // (CanRetryShardNow); otherwise the caller gets the
                    // network error and retries on its own schedule.
                    if (retry_count_ < ds_service_client_->retry_limit_ &&
                        ds_service_client_->CanRetryShardNow(shard_ids_.back()))
                    {
                        self_guard.Release();
                        retry_count_++;
                        ds_service_client_->FlushDataInternal(this);
                        return;
                    }
                }

                result_.set_error_code(
                    EloqDS::remote::DataStoreError::NETWORK_ERROR);
                result_.set_error_msg(cntl_.ErrorText());
                (*callback_)(
                    callback_data_, this, *ds_service_client_, result_);
                return;
            }
            result = &response_.result();
        }
        else
        {
            result = &result_;
        }

        auto err_code =
            static_cast<::EloqDS::remote::DataStoreError>(result->error_code());

        if (err_code ==
            ::EloqDS::remote::DataStoreError::REQUESTED_NODE_NOT_OWNER)
        {
            ds_service_client_->HandleShardingError(*result);
            // Retry
            if (retry_count_ < ds_service_client_->retry_limit_)
            {
                self_guard.Release();
                response_.Clear();
                cntl_.Reset();
                retry_count_++;
                ds_service_client_->FlushDataInternal(this);
                return;
            }
        }

        if (err_code == ::EloqDS::remote::DataStoreError::NO_ERROR)
        {
            // flush data to next shard
            assert(shard_ids_.size() > 0);
            shard_ids_.pop_back();

            if (!shard_ids_.empty())
            {
                self_guard.Release();
                retry_count_ = 0;
                rpc_request_prepare_ = false;
                ds_service_client_->FlushDataInternal(this);
                return;
            }
        }

        (*callback_)(callback_data_, this, *ds_service_client_, *result);
    }

    brpc::Controller *Controller()
    {
        return &cntl_;
    }

    ::EloqDS::remote::FlushDataRequest *FlushDataRequest()
    {
        return &request_;
    }

    ::EloqDS::remote::FlushDataResponse *FlushDataResponse()
    {
        return &response_;
    }

    const std::vector<std::string> &KvTableNames()
    {
        return *kv_table_names_;
    }

    ::EloqDS::remote::CommonResult &LocalResultRef()
    {
        return result_;
    }

    ::EloqDS::remote::CommonResult &Result()
    {
        if (is_local_request_)
        {
            return result_;
        }
        else
        {
            return *response_.mutable_result();
        }
    }

    std::vector<uint32_t> &UnfinishedShards()
    {
        return shard_ids_;
    }

    void SetRemoteNodeIndex(uint32_t remote_node_index)
    {
        remote_node_index_ = remote_node_index;
    }

private:
    brpc::Controller cntl_;
    ::EloqDS::remote::FlushDataRequest request_;
    ::EloqDS::remote::FlushDataResponse response_;
    uint32_t remote_node_index_{UINT32_MAX};
    DataStoreServiceClient *ds_service_client_;
    uint16_t retry_count_{0};

    // call parameters
    bool is_local_request_{false};
    bool rpc_request_prepare_{false};
    const std::vector<std::string> *kv_table_names_{nullptr};
    ::EloqDS::remote::CommonResult result_;
    std::vector<uint32_t> shard_ids_;

    // callback function
    DataStoreCallback callback_;
    void *callback_data_;
};

class DeleteRangeClosure : public ::google::protobuf::Closure, public Poolable
{
public:
    DeleteRangeClosure() = default;
    DeleteRangeClosure(const DeleteRangeClosure &rhs) = delete;
    DeleteRangeClosure(DeleteRangeClosure &&rhs) = delete;

    void Clear() override
    {
        cntl_.Reset();
        request_.Clear();
        response_.Clear();
        cntl_.Reset();
        remote_node_index_ = UINT32_MAX;
        ds_service_client_ = nullptr;
        retry_count_ = 0;
        is_local_request_ = false;
        rpc_request_prepare_ = false;

        // callback function
        callback_ = nullptr;
        callback_data_ = nullptr;
    }

    void Reset(DataStoreServiceClient &store_hd,
               const std::string_view table_name,
               const int32_t partition_id,
               const uint32_t shard_id,
               const std::string &start_key,
               const std::string &end_key,
               const bool skip_wal,
               void *callback_data,
               DataStoreCallback callback)
    {
        is_local_request_ = true;
        rpc_request_prepare_ = false;
        remote_node_index_ = UINT32_MAX;
        retry_count_ = 0;
        ds_service_client_ = &store_hd;
        table_name_ = table_name;
        partition_id_ = partition_id;
        shard_id_ = shard_id;
        start_key_ = start_key;
        end_key_ = end_key;
        skip_wal_ = skip_wal;
        callback_data_ = callback_data;
        callback_ = callback;
    }

    void PrepareRequest(const bool is_local_request)
    {
        if (is_local_request)
        {
            is_local_request_ = true;
            result_.Clear();
            remote_node_index_ = UINT32_MAX;
        }
        else
        {
            is_local_request_ = false;
            response_.Clear();
            cntl_.Reset();
            if (rpc_request_prepare_)
            {
                return;
            }
            // prepare rpc request parameters
            request_.Clear();
            request_.set_kv_table_name(table_name_.data(), table_name_.size());
            request_.set_partition_id(partition_id_);
            request_.set_shard_id(shard_id_);
            request_.set_start_key(start_key_.data(), start_key_.size());
            request_.set_end_key(end_key_.data(), end_key_.size());
            request_.set_skip_wal(skip_wal_);
            rpc_request_prepare_ = true;
        }
    }

    // Run() will be called when rpc request is processed by cc node
    // service.
    void Run() override
    {
        PoolableGuard self_guard = PoolableGuard(this);
        const ::EloqDS::remote::CommonResult *result;
        if (!is_local_request_)
        {
            if (cntl_.Failed())
            {
                // RPC failed.
                LOG(ERROR) << "Failed for DeleteRange RPC request "
                           << ", with Error code: " << cntl_.ErrorCode()
                           << ". Error Msg: " << cntl_.ErrorText();
                if (cntl_.ErrorCode() != brpc::EOVERCROWDED &&
                    cntl_.ErrorCode() != EAGAIN &&
                    cntl_.ErrorCode() != brpc::ERPCTIMEDOUT)
                {
                    uint32_t new_node_index;
                    ds_service_client_->UpdateOwnerNodeIndexOfShard(
                        shard_id_, remote_node_index_, new_node_index);

                    // Retry at once only if that can reach the shard
                    // (CanRetryShardNow); otherwise the caller gets the
                    // network error and retries on its own schedule.
                    if (retry_count_ < ds_service_client_->retry_limit_ &&
                        ds_service_client_->CanRetryShardNow(shard_id_))
                    {
                        self_guard.Release();
                        retry_count_++;
                        ds_service_client_->DeleteRangeInternal(this);
                        return;
                    }
                }

                result_.set_error_code(
                    EloqDS::remote::DataStoreError::NETWORK_ERROR);
                result_.set_error_msg(cntl_.ErrorText());
                (*callback_)(
                    callback_data_, this, *ds_service_client_, result_);
                return;
            }
            result = &response_.result();
        }
        else
        {
            result = &result_;
        }

        auto err_code =
            static_cast<::EloqDS::remote::DataStoreError>(result->error_code());

        if (err_code ==
            ::EloqDS::remote::DataStoreError::REQUESTED_NODE_NOT_OWNER)
        {
            ds_service_client_->HandleShardingError(*result);
            // Retry
            if (retry_count_ < ds_service_client_->retry_limit_)
            {
                self_guard.Release();
                response_.Clear();
                cntl_.Reset();
                retry_count_++;
                ds_service_client_->DeleteRangeInternal(this);
                return;
            }
        }

        (*callback_)(callback_data_, this, *ds_service_client_, *result);
    }

    brpc::Controller *Controller()
    {
        return &cntl_;
    }

    ::EloqDS::remote::DeleteRangeRequest *DeleteRangeRequest()
    {
        return &request_;
    }

    ::EloqDS::remote::DeleteRangeResponse *DeleteRangeResponse()
    {
        return &response_;
    }

    const std::string_view TableName()
    {
        return table_name_;
    }

    int32_t PartitionId()
    {
        return partition_id_;
    }

    uint32_t ShardId()
    {
        return shard_id_;
    }

    std::string_view StartKey()
    {
        return start_key_;
    }

    std::string_view EndKey()
    {
        return end_key_;
    }

    bool SkipWal() const
    {
        return skip_wal_;
    }

    ::EloqDS::remote::CommonResult &LocalResultRef()
    {
        return result_;
    }

    ::EloqDS::remote::CommonResult &Result()
    {
        if (is_local_request_)
        {
            return result_;
        }
        else
        {
            return *response_.mutable_result();
        }
    }

    void SetRemoteNodeIndex(uint32_t remote_node_index)
    {
        remote_node_index_ = remote_node_index;
    }

private:
    brpc::Controller cntl_;
    ::EloqDS::remote::DeleteRangeRequest request_;
    ::EloqDS::remote::DeleteRangeResponse response_;
    // remote node index in dss_nodes_
    uint32_t remote_node_index_{UINT32_MAX};
    DataStoreServiceClient *ds_service_client_;
    uint16_t retry_count_{0};

    // call parameters
    bool is_local_request_{false};
    bool rpc_request_prepare_{false};
    std::string_view table_name_;
    int32_t partition_id_;
    uint32_t shard_id_;
    std::string_view start_key_;
    std::string_view end_key_;
    bool skip_wal_{false};
    ::EloqDS::remote::CommonResult result_;

    // callback function
    DataStoreCallback callback_;
    void *callback_data_;
};

class DropTableClosure : public ::google::protobuf::Closure, public Poolable
{
public:
    DropTableClosure() = default;
    DropTableClosure(const DropTableClosure &rhs) = delete;
    DropTableClosure(DropTableClosure &&rhs) = delete;

    void Clear() override
    {
        cntl_.Reset();
        request_.Clear();
        response_.Clear();
        remote_node_index_ = UINT32_MAX;
        cntl_.Reset();
        ds_service_client_ = nullptr;
        retry_count_ = 0;
        is_local_request_ = false;
        rpc_request_prepare_ = false;
        result_.Clear();

        // callback function
        callback_ = nullptr;
        callback_data_ = nullptr;
    }

    void Reset(DataStoreServiceClient &store_hd,
               std::string_view table_name,
               std::vector<uint32_t> &&shard_ids,
               void *callback_data,
               DataStoreCallback callback)
    {
        is_local_request_ = true;
        rpc_request_prepare_ = false;
        remote_node_index_ = UINT32_MAX;
        retry_count_ = 0;
        ds_service_client_ = &store_hd;
        table_name_ = table_name;
        shard_ids_ = std::move(shard_ids);
        callback_data_ = callback_data;
        callback_ = callback;
    }

    void PrepareRequest(const bool is_local_request)
    {
        if (is_local_request)
        {
            is_local_request_ = true;
            result_.Clear();
            remote_node_index_ = UINT32_MAX;
        }
        else
        {
            is_local_request_ = false;
            response_.Clear();
            cntl_.Reset();
            if (rpc_request_prepare_)
            {
                return;
            }
            request_.Clear();
            request_.set_kv_table_name(table_name_.data(), table_name_.size());
            request_.set_shard_id(shard_ids_.back());
            rpc_request_prepare_ = true;
        }
    }

    // Run() will be called when rpc request is processed by cc node
    // service.
    void Run() override
    {
        PoolableGuard self_guard = PoolableGuard(this);
        const ::EloqDS::remote::CommonResult *result;
        if (!is_local_request_)
        {
            if (cntl_.Failed())
            {
                // RPC failed.
                LOG(ERROR) << "Failed for DropTable RPC request "
                           << ", with Error code: " << cntl_.ErrorCode()
                           << ". Error Msg: " << cntl_.ErrorText();
                if (cntl_.ErrorCode() != brpc::EOVERCROWDED &&
                    cntl_.ErrorCode() != EAGAIN &&
                    cntl_.ErrorCode() != brpc::ERPCTIMEDOUT)
                {
                    uint32_t new_node_index;
                    ds_service_client_->UpdateOwnerNodeIndexOfShard(
                        shard_ids_.back(), remote_node_index_, new_node_index);

                    // Retry at once only if that can reach the shard
                    // (CanRetryShardNow); otherwise the caller gets the
                    // network error and retries on its own schedule.
                    if (retry_count_ < ds_service_client_->retry_limit_ &&
                        ds_service_client_->CanRetryShardNow(shard_ids_.back()))
                    {
                        self_guard.Release();
                        retry_count_++;
                        ds_service_client_->DropTableInternal(this);
                        return;
                    }
                }

                result_.set_error_code(
                    EloqDS::remote::DataStoreError::NETWORK_ERROR);
                result_.set_error_msg(cntl_.ErrorText());
                (*callback_)(
                    callback_data_, this, *ds_service_client_, result_);
                return;
            }
            result = &response_.result();
        }
        else
        {
            result = &result_;
        }

        auto err_code =
            static_cast<::EloqDS::remote::DataStoreError>(result->error_code());

        if (err_code ==
            ::EloqDS::remote::DataStoreError::REQUESTED_NODE_NOT_OWNER)
        {
            ds_service_client_->HandleShardingError(*result);
            // Retry
            if (retry_count_ < ds_service_client_->retry_limit_)
            {
                self_guard.Release();
                response_.Clear();
                cntl_.Reset();
                retry_count_++;
                ds_service_client_->DropTableInternal(this);
                return;
            }
        }

        if (err_code == ::EloqDS::remote::DataStoreError::NO_ERROR)
        {
            assert(shard_ids_.size() > 0);
            shard_ids_.pop_back();

            // flush data to next shard
            if (!shard_ids_.empty())
            {
                self_guard.Release();
                retry_count_ = 0;
                rpc_request_prepare_ = false;
                ds_service_client_->DropTableInternal(this);
                return;
            }
        }

        (*callback_)(callback_data_, this, *ds_service_client_, *result);
    }

    brpc::Controller *Controller()
    {
        return &cntl_;
    }

    ::EloqDS::remote::DropTableRequest *DropTableRequest()
    {
        return &request_;
    }

    ::EloqDS::remote::DropTableResponse *DropTableResponse()
    {
        return &response_;
    }

    const std::string_view TableName()
    {
        return table_name_;
    }

    ::EloqDS::remote::CommonResult &LocalResultRef()
    {
        return result_;
    }

    ::EloqDS::remote::CommonResult &Result()
    {
        if (is_local_request_)
        {
            return result_;
        }
        else
        {
            return *response_.mutable_result();
        }
    }

    std::vector<uint32_t> &UnfinishedShards()
    {
        return shard_ids_;
    }

    void SetRemoteNodeIndex(uint32_t remote_node_index)
    {
        remote_node_index_ = remote_node_index;
    }

private:
    brpc::Controller cntl_;
    ::EloqDS::remote::DropTableRequest request_;
    ::EloqDS::remote::DropTableResponse response_;
    uint32_t remote_node_index_{UINT32_MAX};
    DataStoreServiceClient *ds_service_client_;
    uint16_t retry_count_{0};

    // call parameters
    bool is_local_request_{false};
    bool rpc_request_prepare_{false};
    std::string_view table_name_;
    ::EloqDS::remote::CommonResult result_;
    std::vector<uint32_t> shard_ids_;

    // callback function
    DataStoreCallback callback_;
    void *callback_data_;
};

class BatchWriteRecordsClosure : public ::google::protobuf::Closure,
                                 public Poolable
{
public:
    BatchWriteRecordsClosure() = default;
    BatchWriteRecordsClosure(const BatchWriteRecordsClosure &rhs) = delete;
    BatchWriteRecordsClosure(BatchWriteRecordsClosure &&rhs) = delete;

    void Clear() override
    {
        Reset();
    }

    void Reset()
    {
        ds_service_client_ = nullptr;
        retry_count_ = 0;
        is_local_request_ = false;

        kv_table_name_ = "";
        partition_id_ = INT32_MAX;
        shard_id_ = UINT32_MAX;
        key_parts_.clear();
        record_parts_.clear();
        record_ts_.clear();
        record_ttl_.clear();
        op_types_.clear();
        skip_wal_ = false;
        expiry_clock_ = 0;

        callback_data_ = nullptr;
        callback_ = nullptr;

        request_.Clear();
        EloqDS::remote::BatchWriteRecordsRequest empty_request;
        request_.Swap(&empty_request);
        response_.Clear();
        EloqDS::remote::BatchWriteRecordsResponse empty_response;
        response_.Swap(&empty_response);
        cntl_.Reset();
        remote_node_index_ = UINT32_MAX;
        parts_cnt_per_key_ = 1;
        parts_cnt_per_record_ = 1;
        result_.Clear();
    }

    // for writing single record
    void Reset(DataStoreServiceClient &store_hd,
               std::string_view kv_table_name,
               int32_t partition_id,
               uint32_t shard_id,
               std::string_view key,
               std::string_view record,
               uint64_t record_ts,
               uint64_t record_ttl,
               WriteOpType op_type,
               bool skip_wal,
               void *callback_data,
               DataStoreCallback callback,
               uint16_t key_parts_size,
               uint16_t record_parts_size)
    {
        Reset();

        ds_service_client_ = &store_hd;
        kv_table_name_ = kv_table_name;
        partition_id_ = partition_id;
        shard_id_ = shard_id;
        key_parts_.emplace_back(key);
        record_parts_.emplace_back(record);
        record_ts_.emplace_back(record_ts);
        record_ttl_.emplace_back(record_ttl);
        op_types_.emplace_back(op_type);
        skip_wal_ = skip_wal;
        callback_data_ = callback_data;
        callback_ = callback;
        parts_cnt_per_key_ = key_parts_size;
        parts_cnt_per_record_ = record_parts_size;
    }

    void Reset(DataStoreServiceClient &store_hd,
               std::string_view kv_table_name,
               int32_t partition_id,
               uint32_t shard_id,
               std::vector<std::string_view> &&key_parts,
               std::vector<std::string_view> &&record_parts,
               std::vector<uint64_t> &&record_ts,
               std::vector<uint64_t> &&record_ttl,
               std::vector<WriteOpType> &&op_types,
               bool skip_wal,
               void *callback_data,
               DataStoreCallback callback,
               uint16_t parts_cnt_per_key,
               uint16_t parts_cnt_per_record)
    {
        Reset();

        ds_service_client_ = &store_hd;
        kv_table_name_ = kv_table_name;
        partition_id_ = partition_id;
        shard_id_ = shard_id;

        key_parts_ = std::move(key_parts);
        record_parts_ = std::move(record_parts);
        record_ts_ = std::move(record_ts);
        record_ttl_ = std::move(record_ttl);
        op_types_ = std::move(op_types);
        skip_wal_ = skip_wal;

        callback_data_ = callback_data;
        callback_ = callback;

        parts_cnt_per_key_ = parts_cnt_per_key;
        parts_cnt_per_record_ = parts_cnt_per_record;
    }

    void Run() override
    {
        PoolableGuard self_guard = PoolableGuard(this);

        bool need_retry = false;
        if (!is_local_request_)
        {
            if (cntl_.Failed())
            {
                // RPC failed.
                LOG(ERROR) << "Failed for BatchWriteRecords RPC request "
                           << ", with Error code: " << cntl_.ErrorCode()
                           << ". Error Msg: " << cntl_.ErrorText();
                if (cntl_.ErrorCode() != brpc::EOVERCROWDED &&
                    cntl_.ErrorCode() != EAGAIN &&
                    cntl_.ErrorCode() != brpc::ERPCTIMEDOUT)
                {
                    uint32_t new_node_index;
                    ds_service_client_->UpdateOwnerNodeIndexOfShard(
                        shard_id_, remote_node_index_, new_node_index);

                    // Retry at once only if that can reach the shard
                    // (CanRetryShardNow); otherwise the caller gets the
                    // network error and retries on its own schedule.
                    need_retry =
                        ds_service_client_->CanRetryShardNow(shard_id_);
                }
                // The error stands unless a retry replaces it: without it, a
                // write that is not retried, or runs out of retries, would
                // report the NO_ERROR that Reset() left in result_.
                result_.set_error_code(
                    EloqDS::remote::DataStoreError::NETWORK_ERROR);
                result_.set_error_msg(cntl_.ErrorText());
            }
            else
            {
                // TODO(lzx): handle error.
                result_ = response_.result();
            }
        }
        else
        {
            auto err_code = static_cast<::EloqDS::remote::DataStoreError>(
                result_.error_code());

            if (err_code ==
                ::EloqDS::remote::DataStoreError::REQUESTED_NODE_NOT_OWNER)
            {
                ds_service_client_->HandleShardingError(result_);
                need_retry = true;
            }
        }

        if (need_retry && retry_count_ < ds_service_client_->retry_limit_)
        {
            self_guard.Release();
            retry_count_++;
            ds_service_client_->BatchWriteRecordsInternal(this);
            return;
        }

        (*callback_)(callback_data_, this, *ds_service_client_, result_);
    }

    void PrepareRequest(bool is_local_request)
    {
        if (is_local_request)
        {
            is_local_request_ = true;
            result_.Clear();
            remote_node_index_ = UINT32_MAX;
            return;
        }

        // clear
        cntl_.Reset();
        cntl_.set_timeout_ms(5000);
        request_.Clear();
        response_.Clear();
        is_local_request_ = false;

        // make request
        request_.set_kv_table_name(kv_table_name_.data(),
                                   kv_table_name_.size());
        request_.set_partition_id(partition_id_);
        request_.set_shard_id(shard_id_);
        request_.set_skip_wal(skip_wal_);
        request_.set_expiry_clock(expiry_clock_);
        assert(record_ts_.size() * parts_cnt_per_key_ == key_parts_.size());
        assert(record_ts_.size() * parts_cnt_per_record_ ==
               record_parts_.size());
        // record_ts_.size() is the count of records.
        for (size_t i = 0; i < record_ts_.size(); ++i)
        {
            auto *item = request_.add_items();

            // set key
            std::string *mutable_key = item->mutable_key();
            for (uint16_t j = 0; j < parts_cnt_per_key_; j++)
            {
                size_t key_part_idx = i * parts_cnt_per_key_ + j;
                mutable_key->append(key_parts_[key_part_idx].data(),
                                    key_parts_[key_part_idx].size());
            }

            // set value
            std::string *mutable_value = item->mutable_value();
            for (uint16_t j = 0; j < parts_cnt_per_record_; j++)
            {
                size_t record_part_idx = j + i * parts_cnt_per_record_;
                mutable_value->append(record_parts_[record_part_idx].data(),
                                      record_parts_[record_part_idx].size());
            }

            item->set_ts(record_ts_[i]);
            item->set_ttl(record_ttl_[i]);
            EloqDS::remote::WriteOpType op_type =
                op_types_[i] == WriteOpType::PUT
                    ? EloqDS::remote::WriteOpType::Put
                    : EloqDS::remote::WriteOpType::Delete;
            item->set_op_type(op_type);
        }
    }

    brpc::Controller *Controller()
    {
        return &cntl_;
    }

    EloqDS::remote::BatchWriteRecordsRequest *RemoteRequest()
    {
        return &request_;
    }

    EloqDS::remote::BatchWriteRecordsResponse *RemoteResponse()
    {
        return &response_;
    }

    remote::CommonResult &Result()
    {
        return result_;
    }

    uint16_t PartsCountPerKey()
    {
        return parts_cnt_per_key_;
    }

    uint16_t PartsCountPerRecord()
    {
        return parts_cnt_per_record_;
    }

    void SetRemoteNodeIndex(uint32_t remote_node_index)
    {
        remote_node_index_ = remote_node_index;
    }

    int32_t PartitionId() const
    {
        return partition_id_;
    }

    uint32_t ShardId() const
    {
        return shard_id_;
    }

private:
    brpc::Controller cntl_;
    EloqDS::remote::BatchWriteRecordsRequest request_;
    EloqDS::remote::BatchWriteRecordsResponse response_;
    uint32_t remote_node_index_{UINT32_MAX};
    DataStoreServiceClient *ds_service_client_{nullptr};
    uint16_t retry_count_{0};

    std::string_view kv_table_name_;
    int32_t partition_id_;
    uint32_t shard_id_;
    std::vector<std::string_view> key_parts_;
    std::vector<std::string_view> record_parts_;
    std::vector<uint64_t> record_ts_;
    std::vector<uint64_t> record_ttl_;
    std::vector<WriteOpType> op_types_;

    bool skip_wal_{false};
    /**
     * The latest expiration time, in milliseconds, of the records that the
     * store may drop (Sharder::NodeGroupExpiryClock). Set for each attempt.
     */
    uint64_t expiry_clock_{0};
    remote::CommonResult result_;

    // TODO(lzx): check if "onflying_req_count_" is needed?
    // std::atomic<uint64_t> &onflying_req_count_;
    bool is_local_request_{false};

    // callback function
    DataStoreCallback callback_;
    void *callback_data_;

    uint16_t parts_cnt_per_key_;
    uint16_t parts_cnt_per_record_;

    friend class DataStoreServiceClient;
};

class ScanNextClosure : public ::google::protobuf::Closure, public Poolable
{
public:
    ScanNextClosure() = default;
    ScanNextClosure(const ScanNextClosure &rhs) = delete;
    ScanNextClosure(ScanNextClosure &&rhs) = delete;

    void Clear() override
    {
        cntl_.Reset();
        request_.Clear();
        EloqDS::remote::ScanRequest empty_request;
        request_.Swap(&empty_request);
        response_.Clear();
        EloqDS::remote::ScanResponse empty_response;
        response_.Swap(&empty_response);
        remote_node_index_ = UINT32_MAX;
        cntl_.Reset();
        ds_service_client_ = nullptr;
        retry_count_ = 0;
        is_local_request_ = false;
        rpc_request_prepare_ = false;
        table_name_ = "";
        partition_id_ = INT32_MAX;
        shard_id_ = UINT32_MAX;
        start_key_ = "";
        end_key_ = "";
        inclusive_start_ = false;
        inclusive_end_ = false;
        scan_forward_ = true;
        session_id_ = "";
        generate_session_id_ = true;
        batch_size_ = 0;
        // search_conditions_ = nullptr;
        search_conditions_.clear();
        result_.Clear();
        items_.clear();

        // callback function
        callback_ = nullptr;
        callback_data_ = nullptr;
    }

    void Reset(
        DataStoreServiceClient &store_hd,
        const std::string_view table_name,
        int32_t partition_id,
        uint32_t shard_id,
        const std::string_view start_key,
        const std::string_view end_key,
        bool inclusive_start,
        bool inclusive_end,
        bool scan_forward,
        const std::string_view session_id,
        bool generate_session_id,
        const uint32_t batch_size,
        const std::vector<txservice::DataStoreSearchCond> *pushdown_conditions,
        void *callback_data,
        DataStoreCallback callback)
    {
        is_local_request_ = true;
        rpc_request_prepare_ = false;
        remote_node_index_ = UINT32_MAX;
        retry_count_ = 0;
        ds_service_client_ = &store_hd;
        table_name_ = table_name;
        partition_id_ = partition_id;
        shard_id_ = shard_id;
        start_key_ = start_key;
        end_key_ = end_key;
        inclusive_start_ = inclusive_start;
        inclusive_end_ = inclusive_end;
        scan_forward_ = scan_forward;
        session_id_ = session_id;
        generate_session_id_ = generate_session_id;
        batch_size_ = batch_size;
        if (pushdown_conditions)
        {
            // convert pushdown conditions to search conditions
            for (const auto &cond : *pushdown_conditions)
            {
                remote::SearchCondition search_cond;
                search_cond.set_field_name(cond.field_name_);
                search_cond.set_op(cond.op_);
                search_cond.set_value(cond.val_str_);
                search_conditions_.emplace_back(std::move(search_cond));
            }
        }
        // search_conditions_ = search_conditions;
        callback_data_ = callback_data;
        callback_ = callback;
        assert(callback_ != nullptr);
    }

    void PrepareRequest(const bool is_local_request)
    {
        if (is_local_request)
        {
            is_local_request_ = true;
            result_.Clear();
            remote_node_index_ = UINT32_MAX;
        }
        else
        {
            is_local_request_ = false;
            // session id is volatile, so we need to set it every time
            request_.set_session_id(session_id_);
            response_.Clear();
            cntl_.Reset();
            if (rpc_request_prepare_)
            {
                return;
            }
            // prepare rpc request parameters
            request_.Clear();
            request_.set_kv_table_name_str(table_name_.data(),
                                           table_name_.size());
            request_.set_partition_id(partition_id_);
            request_.set_shard_id(shard_id_);
            request_.set_start_key(start_key_.data(), start_key_.size());
            request_.set_inclusive_start(inclusive_start_);
            request_.set_inclusive_end(inclusive_end_);
            request_.set_end_key(end_key_.data(), end_key_.size());
            request_.set_scan_forward(scan_forward_);
            request_.set_session_id(session_id_);
            request_.set_generate_session_id(generate_session_id_);
            request_.set_batch_size(batch_size_);
            if (!search_conditions_.empty())
            {
                for (auto &cond : search_conditions_)
                {
                    remote::SearchCondition *rcond =
                        request_.add_search_conditions();
                    rcond->set_field_name(
                        std::move(*cond.mutable_field_name()));
                    rcond->set_op(std::move(*cond.mutable_op()));
                    rcond->set_value(std::move(*cond.mutable_value()));
                }
                assert(static_cast<size_t>(request_.search_conditions_size()) ==
                       search_conditions_.size());
            }
            rpc_request_prepare_ = true;
        }
    }

    // Run() will be called when rpc request is processed by cc node
    // service.
    void Run() override
    {
        PoolableGuard self_guard(this);
        const ::EloqDS::remote::CommonResult *result;
        if (!is_local_request_)
        {
            if (cntl_.Failed())
            {
                // RPC failed.
                LOG(ERROR) << "Failed for ScanNext RPC request "
                           << ", with Error code: " << cntl_.ErrorCode()
                           << ". Error Msg: " << cntl_.ErrorText();
                if (cntl_.ErrorCode() != brpc::EOVERCROWDED &&
                    cntl_.ErrorCode() != EAGAIN &&
                    cntl_.ErrorCode() != brpc::ERPCTIMEDOUT)
                {
                    uint32_t new_node_index;
                    ds_service_client_->UpdateOwnerNodeIndexOfShard(
                        shard_id_, remote_node_index_, new_node_index);

                    // Retry at once only if that can reach the shard
                    // (CanRetryShardNow); otherwise the caller gets the
                    // network error and retries on its own schedule.
                    if (retry_count_ < ds_service_client_->retry_limit_ &&
                        ds_service_client_->CanRetryShardNow(shard_id_))
                    {
                        self_guard.Release();
                        retry_count_++;
                        ds_service_client_->ScanNextInternal(this);
                        return;
                    }
                }

                result_.set_error_code(
                    EloqDS::remote::DataStoreError::NETWORK_ERROR);
                result_.set_error_msg(cntl_.ErrorText());
                (*callback_)(
                    callback_data_, this, *ds_service_client_, result_);
                return;
            }
            result = &response_.result();
        }
        else
        {
            result = &result_;
        }

        auto err_code =
            static_cast<::EloqDS::remote::DataStoreError>(result->error_code());

        if (err_code ==
            ::EloqDS::remote::DataStoreError::REQUESTED_NODE_NOT_OWNER)
        {
            ds_service_client_->HandleShardingError(*result);
            // Retry
            if (retry_count_ < ds_service_client_->retry_limit_)
            {
                self_guard.Release();
                response_.Clear();
                cntl_.Reset();
                retry_count_++;
                ds_service_client_->ScanNextInternal(this);
                return;
            }
        }

        (*callback_)(callback_data_, this, *ds_service_client_, *result);
    }

    brpc::Controller *Controller()
    {
        return &cntl_;
    }

    ::EloqDS::remote::ScanRequest *ScanNextRequest()
    {
        return &request_;
    }

    ::EloqDS::remote::ScanResponse *ScanNextResponse()
    {
        return &response_;
    }

    const std::string_view TableName()
    {
        return table_name_;
    }

    int32_t PartitionId()
    {
        return partition_id_;
    }

    uint32_t ShardId()
    {
        return shard_id_;
    }

    const std::string_view StartKey()
    {
        return start_key_;
    }

    const std::string_view EndKey()
    {
        return end_key_;
    }

    bool InclusiveStart()
    {
        return inclusive_start_;
    }

    bool InclusiveEnd()
    {
        return inclusive_end_;
    }

    bool ScanForward()
    {
        return scan_forward_;
    }

    uint32_t BatchSize()
    {
        return batch_size_;
    }

    std::string &LocalSessionIdRef()
    {
        return session_id_;
    }

    bool GenerateSessionId() const
    {
        return generate_session_id_;
    }

    const std::string &SessionId() const
    {
        if (is_local_request_)
        {
            return session_id_;
        }
        else
        {
            return response_.session_id();
        }
    }

    ::EloqDS::remote::CommonResult &LocalResultRef()
    {
        return result_;
    }

    ::EloqDS::remote::CommonResult &Result()
    {
        if (is_local_request_)
        {
            return result_;
        }
        else
        {
            return *response_.mutable_result();
        }
    }

    uint32_t ItemsSize()
    {
        if (is_local_request_)
        {
            return items_.size();
        }
        else
        {
            return response_.items_size();
        }
    }

    void GetItem(uint32_t idx,
                 std::string &key,
                 std::string &value,
                 uint64_t &ts,
                 uint64_t &ttl)
    {
        if (is_local_request_)
        {
            key = std::move(items_[idx].key_);
            value = std::move(items_[idx].value_);
            ts = items_[idx].ts_;
            ttl = items_[idx].ttl_;
        }
        else
        {
            key = response_.items(idx).key();
            value = response_.items(idx).value();
            ts = response_.items(idx).ts();
            ttl = response_.items(idx).ttl();
        }
    }

    std::vector<ScanTuple> &LocalItemsRef()
    {
        return items_;
    }

    const std::string_view GetSessionId() const
    {
        if (is_local_request_)
        {
            return session_id_;
        }
        else
        {
            return response_.session_id();
        }
    }

    const std::vector<remote::SearchCondition> *LocalSearchConditionsPtr()
    {
        return &search_conditions_;
    }

    void SetRemoteNodeIndex(uint32_t remote_node_index)
    {
        remote_node_index_ = remote_node_index;
    }

private:
    brpc::Controller cntl_;
    ::EloqDS::remote::ScanRequest request_;
    ::EloqDS::remote::ScanResponse response_;
    uint32_t remote_node_index_{UINT32_MAX};
    DataStoreServiceClient *ds_service_client_;
    uint16_t retry_count_{0};

    // call parameters
    bool is_local_request_{false};
    bool rpc_request_prepare_{false};
    std::string_view table_name_;
    int32_t partition_id_;
    uint32_t shard_id_;
    std::string_view start_key_;
    std::string_view end_key_;
    bool inclusive_start_{false};
    bool inclusive_end_{false};
    bool scan_forward_{true};
    std::string session_id_;
    bool generate_session_id_{true};
    uint32_t batch_size_;
    std::vector<remote::SearchCondition> search_conditions_;

    // reuslt
    ::EloqDS::remote::CommonResult result_;
    std::vector<ScanTuple> items_;

    // callback function
    DataStoreCallback callback_;
    void *callback_data_;
};

class CreateSnapshotForBackupClosure : public ::google::protobuf::Closure,
                                       public Poolable
{
public:
    CreateSnapshotForBackupClosure() = default;
    CreateSnapshotForBackupClosure(const CreateSnapshotForBackupClosure &rhs) =
        delete;
    CreateSnapshotForBackupClosure(CreateSnapshotForBackupClosure &&rhs) =
        delete;

    void Clear() override
    {
        cntl_.Reset();
        request_.Clear();
        response_.Clear();
        remote_node_index_ = UINT32_MAX;
        ds_service_client_ = nullptr;
        retry_count_ = 0;
        is_local_request_ = false;
        rpc_request_prepare_ = false;
        result_.Clear();

        shard_ids_.clear();
        backup_name_ = "";
        backup_ts_ = 0;
        backup_files_ = nullptr;

        // callback function
        callback_ = nullptr;
        callback_data_ = nullptr;
    }

    void Reset(DataStoreServiceClient &store_hd,
               std::vector<uint32_t> &&shard_ids,
               std::string_view backup_name,
               uint64_t backup_ts,
               std::vector<std::string> *backup_files,
               void *callback_data,
               DataStoreCallback callback)
    {
        is_local_request_ = true;
        rpc_request_prepare_ = false;
        remote_node_index_ = UINT32_MAX;
        retry_count_ = 0;
        ds_service_client_ = &store_hd;
        shard_ids_ = std::move(shard_ids);
        backup_name_ = backup_name;
        backup_ts_ = backup_ts;
        backup_files_ = backup_files;
        callback_data_ = callback_data;
        callback_ = callback;
    }

    void PrepareRequest(const bool is_local_request)
    {
        if (is_local_request)
        {
            is_local_request_ = true;
            result_.Clear();
            remote_node_index_ = UINT32_MAX;
        }
        else
        {
            is_local_request_ = false;
            response_.Clear();
            cntl_.Reset();
            if (rpc_request_prepare_)
            {
                return;
            }
            request_.Clear();
            // prepare rpc request parameters

            request_.set_shard_id(shard_ids_.back());
            request_.set_backup_name(backup_name_.data(), backup_name_.size());
            request_.set_backup_ts(backup_ts_);
            rpc_request_prepare_ = true;
        }
    }

    bool IsLocalRequest() const
    {
        return is_local_request_;
    }

    // Run() will be called when rpc request is processed by cc node
    // service.
    void Run() override
    {
        PoolableGuard self_guard = PoolableGuard(this);
        const ::EloqDS::remote::CommonResult *result;
        if (!is_local_request_)
        {
            if (cntl_.Failed())
            {
                // RPC failed.
                LOG(ERROR) << "Failed for CreateSnapshotForBackup RPC request "
                           << ", with Error code: " << cntl_.ErrorCode()
                           << ". Error Msg: " << cntl_.ErrorText();
                if (cntl_.ErrorCode() != brpc::EOVERCROWDED &&
                    cntl_.ErrorCode() != EAGAIN &&
                    cntl_.ErrorCode() != brpc::ERPCTIMEDOUT)
                {
                    uint32_t shard_id = shard_ids_.back();
                    uint32_t new_node_index;
                    ds_service_client_->UpdateOwnerNodeIndexOfShard(
                        shard_id, remote_node_index_, new_node_index);

                    // Retry at once only if that can reach the shard
                    // (CanRetryShardNow); otherwise the caller gets the
                    // network error and retries on its own schedule.
                    if (retry_count_ < ds_service_client_->retry_limit_ &&
                        ds_service_client_->CanRetryShardNow(shard_id))
                    {
                        self_guard.Release();
                        retry_count_++;
                        ds_service_client_->CreateSnapshotForBackupInternal(
                            this);
                        return;
                    }
                }
                result_.set_error_code(
                    EloqDS::remote::DataStoreError::NETWORK_ERROR);
                result_.set_error_msg(cntl_.ErrorText());
                (*callback_)(
                    callback_data_, this, *ds_service_client_, result_);
                return;
            }
            result = &response_.result();
        }
        else
        {
            result = &result_;
        }
        auto err_code =
            static_cast<::EloqDS::remote::DataStoreError>(result->error_code());
        if (err_code ==
            ::EloqDS::remote::DataStoreError::REQUESTED_NODE_NOT_OWNER)
        {
            ds_service_client_->HandleShardingError(*result);
            // Retry
            if (retry_count_ < ds_service_client_->retry_limit_)
            {
                self_guard.Release();
                response_.Clear();
                cntl_.Reset();
                retry_count_++;
                ds_service_client_->CreateSnapshotForBackupInternal(this);
                return;
            }
        }

        (*callback_)(callback_data_, this, *ds_service_client_, *result);
    }

    brpc::Controller *Controller()
    {
        return &cntl_;
    }

    const std::string_view GetBackupName()
    {
        return backup_name_;
    }

    uint64_t GetBackupTs()
    {
        return backup_ts_;
    }

    std::vector<uint32_t> &UnfinishedShards()
    {
        return shard_ids_;
    }

    std::vector<std::string> *LocalBackupFilesPtr()
    {
        return backup_files_;
    }

    ::EloqDS::remote::CommonResult &LocalResultRef()
    {
        return result_;
    }

    std::vector<std::string> *BackupFiles()
    {
        if (is_local_request_)
        {
            return backup_files_;
        }
        else
        {
            backup_files_->clear();
            for (int i = 0; i < response_.backup_files_size(); i++)
            {
                backup_files_->emplace_back(response_.backup_files(i));
            }
            return backup_files_;
        }
    }

    ::EloqDS::remote::CommonResult &Result()
    {
        if (is_local_request_)
        {
            return result_;
        }
        else
        {
            return *response_.mutable_result();
        }
    }

    ::EloqDS::remote::CreateSnapshotForBackupRequest *RemoteRequest()
    {
        return &request_;
    }

    ::EloqDS::remote::CreateSnapshotForBackupResponse *RemoteResponse()
    {
        return &response_;
    }

    void SetRemoteNodeIndex(uint32_t remote_node_index)
    {
        remote_node_index_ = remote_node_index;
    }

private:
    brpc::Controller cntl_;
    ::EloqDS::remote::CreateSnapshotForBackupRequest request_;
    ::EloqDS::remote::CreateSnapshotForBackupResponse response_;
    uint32_t remote_node_index_{UINT32_MAX};
    DataStoreServiceClient *ds_service_client_;
    uint16_t retry_count_{0};

    // call parameters
    bool is_local_request_{false};
    bool rpc_request_prepare_{false};
    std::string_view backup_name_;
    uint64_t backup_ts_;
    std::vector<std::string> *backup_files_{nullptr};
    std::vector<uint32_t> shard_ids_;
    ::EloqDS::remote::CommonResult result_;

    // callback function
    DataStoreCallback callback_;
    void *callback_data_;
};

/**
 * Callback for fetching individual records from the data store.
 *
 * Handles the completion of record fetch operations and processes the result.
 */
void FetchRecordCallback(void *data,
                         ::google::protobuf::Closure *closure,
                         DataStoreServiceClient &client,
                         const remote::CommonResult &result);

/**
 * Callback for fetching snapshot data from the data store.
 *
 * Handles the completion of snapshot fetch operations and processes the result.
 */
void FetchSnapshotCallback(void *data,
                           ::google::protobuf::Closure *closure,
                           DataStoreServiceClient &client,
                           const remote::CommonResult &result);

/**
 * Callback data for asynchronous table drop operations.
 *
 * Contains the KV table name that is being dropped.
 */
struct AsyncDropTableCallbackData
{
    std::string kv_table_name_;
};

/**
 * Callback for asynchronous table drop operations.
 *
 * Handles the completion of table drop operations and processes the result.
 */
void AsyncDropTableCallback(void *data,
                            ::google::protobuf::Closure *closure,
                            DataStoreServiceClient &client,
                            const remote::CommonResult &result);

/**
 * Callback for fetching table catalog information.
 *
 * Handles the completion of table catalog fetch operations and processes the
 * result.
 */
void FetchTableCatalogCallback(void *data,
                               ::google::protobuf::Closure *closure,
                               DataStoreServiceClient &client,
                               const remote::CommonResult &result);

/**
 * Callback data for fetching table information.
 *
 * Extends SyncCallbackData to include table-specific information like
 * schema image, version timestamp, and found status.
 */
struct FetchTableCallbackData : public SyncCallbackData
{
    FetchTableCallbackData() = default;
    ~FetchTableCallbackData() = default;

    void Reset(std::string &schema_image,
               bool &found,
               uint64_t &version_ts,
               const std::function<void()> *yield_fptr = nullptr,
               const std::function<void()> *resume_fptr = nullptr)
    {
        SyncCallbackData::Reset();
        key_str_.clear();
        schema_image_ = &schema_image;
        found_ = &found;
        version_ts_ = &version_ts;
        yield_fptr_ = yield_fptr;
        resume_fptr_ = resume_fptr;
    }

    void Clear() override
    {
        SyncCallbackData::Clear();
        key_str_.clear();
        schema_image_ = nullptr;
        found_ = nullptr;
        version_ts_ = nullptr;
        yield_fptr_ = nullptr;
        resume_fptr_ = nullptr;
    }

    void Wait() override
    {
        if (yield_fptr_ != nullptr)
        {
            (*yield_fptr_)();
        }
        else
        {
            SyncCallbackData::Wait();
        }
    }

    void Notify() override
    {
        if (resume_fptr_ != nullptr)
        {
            (*resume_fptr_)();
        }
        else
        {
            SyncCallbackData::Notify();
        }
    }

    // Table name with engine prefix.
    std::string key_str_;

    std::string *schema_image_;
    bool *found_;
    uint64_t *version_ts_;
    const std::function<void()> *yield_fptr_;
    const std::function<void()> *resume_fptr_;
};

void FetchTableCallback(void *data,
                        ::google::protobuf::Closure *closure,
                        DataStoreServiceClient &client,
                        const remote::CommonResult &result);

/**
 * Callback for synchronous concurrent request operations.
 *
 * Handles the completion of concurrent request operations and updates the
 * SyncConcurrentRequest structure with the result.
 */
void SyncConcurrentRequestCallback(void *data,
                                   ::google::protobuf::Closure *closure,
                                   DataStoreServiceClient &client,
                                   const remote::CommonResult &result);

/**
 * Callback for per-partition batch operations in concurrent PutAll.
 *
 * Handles the completion of a single batch of a partition: lets the next batch
 * go out, then frees the records of this one and marks their cc entries as
 * saved. After a failure the partition sends nothing more.
 */
void PartitionBatchCallback(void *data,
                            ::google::protobuf::Closure *closure,
                            DataStoreServiceClient &client,
                            const remote::CommonResult &result);

/**
 * Callback data for fetching database information.
 *
 * Extends SyncCallbackData to include database-specific information like
 * database definition, found status, and yield/resume function pointers
 * for cooperative scheduling.
 */
struct FetchDatabaseCallbackData : public SyncCallbackData
{
    FetchDatabaseCallbackData() = default;
    ~FetchDatabaseCallbackData() = default;

    void Reset(std::string &definition,
               bool &found,
               const std::function<void()> *yield_fptr,
               const std::function<void()> *resume_fptr)
    {
        SyncCallbackData::Reset();
        db_definition_ = &definition;
        found_ = &found;
        yield_fptr_ = yield_fptr;
        resume_fptr_ = resume_fptr;
    }

    void Clear() override
    {
        db_definition_ = nullptr;
        found_ = nullptr;
        yield_fptr_ = nullptr;
        resume_fptr_ = nullptr;
        key_str_.clear();
        SyncCallbackData::Clear();
    }

    void Wait() override
    {
        if (yield_fptr_ != nullptr)
        {
            (*yield_fptr_)();
        }
        else
        {
            SyncCallbackData::Wait();
        }
    }

    void Notify() override
    {
        if (resume_fptr_ != nullptr)
        {
            (*resume_fptr_)();
        }
        else
        {
            SyncCallbackData::Notify();
        }
    }

    std::string *db_definition_;
    bool *found_;
    const std::function<void()> *yield_fptr_;
    const std::function<void()> *resume_fptr_;

    // db name with engine prefix.
    std::string key_str_;
};

/**
 * Callback for fetching database information.
 *
 * Handles the completion of database fetch operations and processes the result.
 */
void FetchDatabaseCallback(void *data,
                           ::google::protobuf::Closure *closure,
                           DataStoreServiceClient &client,
                           const remote::CommonResult &result);

/**
 * Callback data for fetching all database names.
 *
 * Extends SyncCallbackData to include database names list and yield/resume
 * function pointers for cooperative scheduling during pagination.
 */
struct FetchAllDatabaseCallbackData : public SyncCallbackData
{
    FetchAllDatabaseCallbackData() = default;
    ~FetchAllDatabaseCallbackData() = default;

    void Reset(uint32_t engine_prefix_len,
               std::vector<std::string> &dbnames,
               const std::function<void()> *yield_fptr,
               const std::function<void()> *resume_fptr)
    {
        SyncCallbackData::Reset();
        dbnames_ = &dbnames;
        engine_prefix_len_ = engine_prefix_len;
        yield_fptr_ = yield_fptr;
        resume_fptr_ = resume_fptr;
        session_id_.clear();
        start_key_.clear();
        end_key_.clear();
    }

    void Clear() override
    {
        SyncCallbackData::Clear();
        dbnames_ = nullptr;
        engine_prefix_len_ = 0;
        yield_fptr_ = nullptr;
        resume_fptr_ = nullptr;
        session_id_.clear();
        start_key_.clear();
        end_key_.clear();
    }

    void Wait() override
    {
        if (yield_fptr_ != nullptr)
        {
            (*yield_fptr_)();
        }
        else
        {
            SyncCallbackData::Wait();
        }
    }

    void Notify() override
    {
        if (resume_fptr_ != nullptr)
        {
            (*resume_fptr_)();
        }
        else
        {
            SyncCallbackData::Notify();
        }
    }

    std::vector<std::string> *dbnames_;
    const std::function<void()> *yield_fptr_;
    const std::function<void()> *resume_fptr_;

    std::string session_id_;
    std::string start_key_;
    std::string end_key_;

    uint32_t engine_prefix_len_;
};

/**
 * Callback for fetching all database names.
 *
 * Handles the completion of all database names fetch operations and processes
 * the result.
 */
void FetchAllDatabaseCallback(void *data,
                              ::google::protobuf::Closure *closure,
                              DataStoreServiceClient &client,
                              const remote::CommonResult &result);

/**
 * Callback data for upserting database information.
 *
 * Extends SyncCallbackData to include yield/resume function pointers
 * for cooperative scheduling.
 */
struct UpsertDatabaseCallbackData : public SyncCallbackData
{
    UpsertDatabaseCallbackData() = default;
    ~UpsertDatabaseCallbackData() = default;

    void Reset(const std::function<void()> *yield_fptr = nullptr,
               const std::function<void()> *resume_fptr = nullptr)
    {
        SyncCallbackData::Reset();
        yield_fptr_ = yield_fptr;
        resume_fptr_ = resume_fptr;
    }

    void Clear() override
    {
        SyncCallbackData::Clear();
        yield_fptr_ = nullptr;
        resume_fptr_ = nullptr;
        key_str_.clear();
    }

    void Wait() override
    {
        if (yield_fptr_ != nullptr)
        {
            (*yield_fptr_)();
        }
        else
        {
            SyncCallbackData::Wait();
        }
    }

    void Notify() override
    {
        if (resume_fptr_ != nullptr)
        {
            (*resume_fptr_)();
        }
        else
        {
            SyncCallbackData::Notify();
        }
    }

    const std::function<void()> *yield_fptr_;
    const std::function<void()> *resume_fptr_;

    // db name with engine prefix.
    std::string key_str_;
};

/**
 * Callback data for dropping database information.
 *
 * Extends SyncCallbackData to include yield/resume function pointers
 * for cooperative scheduling.
 */
struct DropDatabaseCallbackData : public SyncCallbackData
{
    DropDatabaseCallbackData() = default;
    ~DropDatabaseCallbackData() = default;

    void Reset(const std::function<void()> *yield_fptr = nullptr,
               const std::function<void()> *resume_fptr = nullptr)
    {
        SyncCallbackData::Reset();
        yield_fptr_ = yield_fptr;
        resume_fptr_ = resume_fptr;
    }

    void Clear() override
    {
        SyncCallbackData::Clear();
        yield_fptr_ = nullptr;
        resume_fptr_ = nullptr;
        key_str_.clear();
    }

    void Wait() override
    {
        if (yield_fptr_ != nullptr)
        {
            (*yield_fptr_)();
        }
        else
        {
            SyncCallbackData::Wait();
        }
    }

    void Notify() override
    {
        if (resume_fptr_ != nullptr)
        {
            (*resume_fptr_)();
        }
        else
        {
            SyncCallbackData::Notify();
        }
    }

    const std::function<void()> *yield_fptr_;
    const std::function<void()> *resume_fptr_;

    // db name with engine prefix.
    std::string key_str_;
};

/**
 * Callback for upserting database information.
 *
 * Handles the completion of database upsert operations and processes the
 * result.
 */
void UpsertDatabaseCallback(void *data,
                            ::google::protobuf::Closure *closure,
                            DataStoreServiceClient &client,
                            const remote::CommonResult &result);

/**
 * Callback for dropping database information.
 *
 * Handles the completion of database drop operations and processes the result.
 */
void DropDatabaseCallback(void *data,
                          ::google::protobuf::Closure *closure,
                          DataStoreServiceClient &client,
                          const remote::CommonResult &result);

/**
 * Callback data for discovering all table names.
 *
 * Extends SyncCallbackData to include table names list and yield/resume
 * function pointers for cooperative scheduling during pagination.
 */
struct DiscoverAllTableNamesCallbackData : public SyncCallbackData
{
    DiscoverAllTableNamesCallbackData() = default;
    ~DiscoverAllTableNamesCallbackData() = default;

    void Reset(uint32_t engine_prefix_len,
               std::vector<std::string> &table_names,
               const std::function<void()> *yield_fptr,
               const std::function<void()> *resume_fptr)
    {
        SyncCallbackData::Reset();
        table_names_ = &table_names;
        engine_prefix_len_ = engine_prefix_len;
        yield_fptr_ = yield_fptr;
        resume_fptr_ = resume_fptr;
        session_id_.clear();
    }

    void Clear() override
    {
        SyncCallbackData::Clear();
        table_names_ = nullptr;
        engine_prefix_len_ = 0;
        yield_fptr_ = nullptr;
        resume_fptr_ = nullptr;
        session_id_.clear();
    }

    void Wait() override
    {
        if (yield_fptr_ != nullptr)
        {
            (*yield_fptr_)();
        }
        else
        {
            SyncCallbackData::Wait();
        }
    }

    void Notify() override
    {
        if (resume_fptr_ != nullptr)
        {
            (*resume_fptr_)();
        }
        else
        {
            SyncCallbackData::Notify();
        }
    }

    std::vector<std::string> *table_names_;
    const std::function<void()> *yield_fptr_;
    const std::function<void()> *resume_fptr_;

    std::string session_id_;
    std::string start_key_;
    std::string end_key_;
    uint32_t engine_prefix_len_;
};

/**
 * Callback for discovering all table names.
 *
 * Handles the completion of table name discovery operations and processes the
 * result.
 */
void DiscoverAllTableNamesCallback(void *data,
                                   ::google::protobuf::Closure *closure,
                                   DataStoreServiceClient &client,
                                   const remote::CommonResult &result);

/**
 * Callback for fetching table ranges.
 *
 * Handles the completion of table range fetch operations and processes the
 * result.
 */
void FetchTableRangesCallback(void *data,
                              ::google::protobuf::Closure *closure,
                              DataStoreServiceClient &client,
                              const remote::CommonResult &result);

/**
 * Callback for fetching range size from table_ranges.
 */
void FetchRangeSizeCallback(void *data,
                            ::google::protobuf::Closure *closure,
                            DataStoreServiceClient &client,
                            const remote::CommonResult &result);

/**
 * Callback for fetching range slices.
 *
 * Handles the completion of range slice fetch operations and processes the
 * result.
 */
void FetchRangeSlicesCallback(void *data,
                              ::google::protobuf::Closure *closure,
                              DataStoreServiceClient &client,
                              const remote::CommonResult &result);
/**
 * Callback for fetching current table statistics.
 *
 * Handles the completion of current table statistics fetch operations and
 * processes the result.
 */
void FetchCurrentTableStatsCallback(void *data,
                                    ::google::protobuf::Closure *closure,
                                    DataStoreServiceClient &client,
                                    const remote::CommonResult &result);

/**
 * Callback for fetching table statistics.
 *
 * Handles the completion of table statistics fetch operations and processes the
 * result.
 */
void FetchTableStatsCallback(void *data,
                             ::google::protobuf::Closure *closure,
                             DataStoreServiceClient &client,
                             const remote::CommonResult &result);

/**
 * Callback data for fetching archive records.
 *
 * Extends SyncCallbackData to include archive-specific information like
 * table name, partition ID, key ranges, batch size, and scan direction.
 */
struct FetchArchivesCallbackData : public SyncCallbackData
{
    FetchArchivesCallbackData(const std::string_view kv_table_name,
                              int32_t partition_id,
                              std::string &start_key,
                              const std::string &end_key,
                              const size_t batch_size,
                              const size_t limit,
                              const bool scan_forward)
        : kv_table_name_(kv_table_name),
          partition_id_(partition_id),
          start_key_(start_key),
          end_key_(end_key),
          batch_size_(batch_size),
          limit_(limit),
          scan_forward_(scan_forward),
          session_id_("")
    {
    }

    const std::string_view kv_table_name_;
    const int32_t partition_id_;
    std::string &start_key_;
    const std::string &end_key_;
    const size_t batch_size_;
    const size_t limit_;
    const bool scan_forward_;
    std::string session_id_;
    std::vector<std::string> archive_values_;
    std::vector<uint64_t> archive_commit_ts_;
};

void FetchBucketDataCallback(void *data,
                             ::google::protobuf::Closure *closure,
                             DataStoreServiceClient &client,
                             const remote::CommonResult &result);

void FetchArchivesCallback(void *data,
                           ::google::protobuf::Closure *closure,
                           DataStoreServiceClient &client,
                           const remote::CommonResult &result);

/**
 * Callback for fetching record archives.
 *
 * Handles the completion of record archive fetch operations and processes the
 * result.
 */
void FetchRecordArchivesCallback(void *data,
                                 ::google::protobuf::Closure *closure,
                                 DataStoreServiceClient &client,
                                 const remote::CommonResult &result);

/**
 * Callback for fetching snapshot archives.
 *
 * Handles the completion of snapshot archive fetch operations and processes the
 * result.
 */
void FetchSnapshotArchiveCallback(void *data,
                                  ::google::protobuf::Closure *closure,
                                  DataStoreServiceClient &client,
                                  const remote::CommonResult &result);

/**
 * Callback data for creating snapshots for backup operations.
 *
 * Extends SyncCallbackData to include backup-specific information like
 * backup name, timestamp, and backup files list.
 */
struct CreateSnapshotForBackupCallbackData : public SyncCallbackData
{
    CreateSnapshotForBackupCallbackData() = default;

    void Reset(std::string_view backup_name,
               uint64_t backup_ts,
               std::vector<std::string> *backup_files)
    {
        SyncCallbackData::Reset();
        backup_name_ = backup_name;
        backup_ts_ = backup_ts;
        backup_files_ = backup_files;
    }

    void Clear() override
    {
        backup_name_ = "";
        backup_ts_ = 0;
        backup_files_ = nullptr;
    }

    std::string_view backup_name_;
    uint64_t backup_ts_;
    std::vector<std::string> *backup_files_;
};

/**
 * Callback for creating snapshots for backup operations.
 *
 * Handles the completion of snapshot creation for backup operations and
 * processes the result.
 */
void CreateSnapshotForBackupCallback(void *data,
                                     ::google::protobuf::Closure *closure,
                                     DataStoreServiceClient &client,
                                     const remote::CommonResult &result);

}  // namespace EloqDS
