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

#include <bthread/mutex.h>

#include <cstdint>
#include <deque>
#include <functional>
#include <mutex>
#include <utility>
#include <vector>

namespace EloqDS
{
struct PartitionCallbackData;

/**
 * @brief The partitions that wait for one core of the data store to write a
 * batch to one of its disks.
 *
 * The core has a fixed share of the disk. If all partitions of a flush wrote at
 * the same time, they would share it and all end at about the same time, and
 * the flush would free its memory only then. In a line only a few of them write
 * at a time (ckpt_batch_writes_per_core), so memory becomes free steadily. Each
 * disk has a line of its own, so that none has nothing to write because all
 * those few partitions are on another one.
 *
 * Partitions of the flush that came first go first, and those of one flush take
 * turns. The store writes only one batch of a partition at a time, and none
 * while it compacts the partition, which can take many seconds. So a partition
 * that is being written is passed over: it takes up one of the line's writes at
 * most, and the others go on.
 */
class BatchWriteLine
{
public:
    /** Sends a partition's next batch. */
    using SendFn = std::function<void(PartitionCallbackData *)>;

    /**
     * @param send Sends the next batch of a partition whose turn has come.
     * Finish() is called once for each call, possibly from within it.
     */
    explicit BatchWriteLine(SendFn send) : send_(std::move(send))
    {
    }

    /**
     * @brief Sends the partition's next batch, now or when its turn comes.
     *
     * @param partition The partition. It has a batch to send.
     */
    void Submit(PartitionCallbackData *partition);

    /**
     * @brief Ends the write of a batch, whether it succeeded or not, and lets
     * the next partition have its turn, which may be the same one again.
     *
     * To be called before the batch is reported to its flush, which may end and
     * take the partition with it. Without @p has_more the partition is not used
     * any more after the call.
     *
     * @param partition The partition of the batch.
     * @param has_more Whether the partition has another batch to send.
     */
    void Finish(PartitionCallbackData *partition, bool has_more);

private:
    /**
     * @brief Whether a batch of the same partition is being written, for this
     * flush or another one. The caller holds mux_.
     */
    bool IsWriting(const PartitionCallbackData &partition) const;
    /**
     * @brief Sends batches until as many are being written as may be.
     *
     * @param lk Holds mux_, and holds it again on return.
     */
    void SendWaiting(std::unique_lock<bthread::Mutex> &lk);

    const SendFn send_;
    bthread::Mutex mux_;
    /** The line, the next one first. */
    std::deque<PartitionCallbackData *> waiting_;
    /** The partitions of the batches that are being written. */
    std::vector<PartitionCallbackData *> writing_;
    /**
     * Whether a thread is in SendWaiting(). It also sends what other threads
     * add meanwhile. A write that fails at once calls Finish() from within the
     * send, and would otherwise recurse through the whole line.
     */
    bool sending_{false};
};
}  // namespace EloqDS
