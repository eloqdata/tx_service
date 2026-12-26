/**
 *    Copyright (C) 2026 EloqData Inc.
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
/**
 * @file
 * Working on the many records of a write without holding a worker for long.
 *
 * A checkpoint writes tens of thousands of a partition's records at once, and
 * copying or freeing them takes milliseconds. EloqStore runs on the bthread
 * workers, which serve requests too, and reports the end of a write there; the
 * partition's next write is sent from that report. So on a worker this is done
 * in slices, and the worker does its other work in between. A thread that
 * serves no requests does everything at once.
 */
#pragma once

#include <bthread/bthread.h>
#include <butil/thread_local.h>

#include <cstddef>
#include <memory>
#include <type_traits>
#include <utility>

namespace bthread
{
class TaskGroup;
extern BAIDU_THREAD_LOCAL TaskGroup *tls_task_group;
}  // namespace bthread

namespace EloqDS
{
/** @brief Records freed in one slice, which takes about 10 us. */
inline constexpr size_t kRecordsPerFreeSlice = 32;

/**
 * @brief Ends a slice: lets the worker do its other work first. Does nothing
 * outside a bthread.
 *
 * @warning The bthread may go on on another worker, so the caller must not keep
 * references to thread-local data across the call.
 */
inline void EndSlice()
{
    if (bthread_self() != 0)
    {
        bthread_yield();
    }
}

/**
 * @brief Ends a slice, as EndSlice() does, after every kRecordsPerFreeSlice
 * freed records.
 *
 * @param freed How many records the caller has freed so far.
 */
inline void EndFreeSlice(size_t freed)
{
    if (freed % kRecordsPerFreeSlice == 0)
    {
        EndSlice();
    }
}

/**
 * @brief Runs a function that works on many records: in a bthread of its own if
 * the caller is a worker, where EndSlice() works, and in place otherwise.
 *
 * @param record_cnt How many records the function works on. A single slice is
 * always done in place.
 * @param work_fn The function. It may run after this call has returned, so it
 * must own what it uses or know that it lives on.
 */
template <typename WorkFn>
void RunInSlices(size_t record_cnt, WorkFn &&work_fn)
{
    using Fn = std::decay_t<WorkFn>;
    if (record_cnt <= kRecordsPerFreeSlice ||
        bthread::tls_task_group == nullptr)
    {
        std::forward<WorkFn>(work_fn)();
        return;
    }

    auto fn = std::make_unique<Fn>(std::forward<WorkFn>(work_fn));
    bthread_t tid;
    if (bthread_start_background(
            &tid,
            nullptr,
            [](void *arg) -> void *
            {
                std::unique_ptr<Fn> owned(static_cast<Fn *>(arg));
                (*owned)();
                return nullptr;
            },
            fn.get()) == 0)
    {
        // The bthread owns it now.
        fn.release();
        return;
    }
    (*fn)();
}
}  // namespace EloqDS
