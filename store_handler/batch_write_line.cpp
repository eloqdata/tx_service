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
#include "batch_write_line.h"

#include <gflags/gflags.h>

#include <algorithm>
#include <cassert>

#include "data_store_service_client_closure.h"

namespace EloqDS
{
DEFINE_uint32(
    ckpt_batch_writes_per_core,
    2,
    "How many batches of checkpoint data are sent to one core of "
    "the data store at a time for each of its disks, if the store makes "
    "each batch durable by itself (EloqStore). The others wait, so that "
    "batches end, and free their memory, one after another. With 1, the "
    "core has nothing to write while the next batch is on its way. 0: no "
    "limit");

void BatchWriteLine::Submit(PartitionCallbackData *partition)
{
    std::unique_lock<bthread::Mutex> lk(mux_);
    waiting_.push_back(partition);
    SendWaiting(lk);
}

void BatchWriteLine::Finish(PartitionCallbackData *partition, bool has_more)
{
    std::unique_lock<bthread::Mutex> lk(mux_);
    auto written = std::find(writing_.begin(), writing_.end(), partition);
    assert(written != writing_.end());
    writing_.erase(written);
    if (has_more)
    {
        // Behind the last partition of the same flush. If none waits, the
        // flush is the first of those that have something to send.
        auto last =
            std::find_if(waiting_.rbegin(),
                         waiting_.rend(),
                         [partition](const PartitionCallbackData *other) {
                             return other->global_coordinator ==
                                    partition->global_coordinator;
                         });
        waiting_.insert(last.base(), partition);
    }
    SendWaiting(lk);
}

bool BatchWriteLine::IsWriting(const PartitionCallbackData &partition) const
{
    return std::any_of(writing_.begin(),
                       writing_.end(),
                       [&partition](const PartitionCallbackData *other)
                       {
                           return other->partition_state->partition_id ==
                                      partition.partition_state->partition_id &&
                                  other->table_name == partition.table_name;
                       });
}

void BatchWriteLine::SendWaiting(std::unique_lock<bthread::Mutex> &lk)
{
    if (sending_)
    {
        return;
    }
    sending_ = true;
    // 0 lets a flush that starts now write without a line. Those that are in
    // the line already go on one at a time.
    const uint32_t limit =
        std::max<uint32_t>(FLAGS_ckpt_batch_writes_per_core, 1);
    while (writing_.size() < limit)
    {
        auto it = std::find_if(waiting_.begin(),
                               waiting_.end(),
                               [this](const PartitionCallbackData *partition)
                               { return !IsWriting(*partition); });
        if (it == waiting_.end())
        {
            break;
        }
        PartitionCallbackData *next = *it;
        waiting_.erase(it);
        writing_.push_back(next);
        lk.unlock();
        send_(next);
        lk.lock();
    }
    sending_ = false;
}
}  // namespace EloqDS
