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
 * Freeing the records of a finished write without holding a worker for long.
 *
 * A checkpoint writes tens of thousands of a partition's records at once, and
 * freeing them takes milliseconds. EloqStore runs on the bthread workers, which
 * serve requests too, and reports the end of a write there. So the freeing is
 * done in slices on a worker, and the worker does its other work in between. A
 * thread that serves no requests frees everything at once.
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
 * @brief Ends a slice after every kRecordsPerFreeSlice records: lets the worker
 * do its other work first. Does nothing outside a bthread.
 *
 * @param freed How many records the caller has freed so far.
 * @warning The bthread may go on on another worker, so the caller must not keep
 * references to thread-local data across the call.
 */
inline void EndFreeSlice(size_t freed)
{
    if (freed % kRecordsPerFreeSlice == 0 && bthread_self() != 0)
    {
        bthread_yield();
    }
}

/**
 * @brief Runs a function that frees many records: in a bthread of its own if
 * the caller is a worker, where EndFreeSlice() works, and in place otherwise.
 *
 * @param record_cnt How many records the function frees. A single slice is
 * always freed in place.
 * @param free_fn The function. It may run after this call has returned, so it
 * must own what it uses or know that it lives on.
 */
template <typename FreeFn>
void FreeRecords(size_t record_cnt, FreeFn &&free_fn)
{
    using Fn = std::decay_t<FreeFn>;
    if (record_cnt <= kRecordsPerFreeSlice ||
        bthread::tls_task_group == nullptr)
    {
        std::forward<FreeFn>(free_fn)();
        return;
    }

    auto fn = std::make_unique<Fn>(std::forward<FreeFn>(free_fn));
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
