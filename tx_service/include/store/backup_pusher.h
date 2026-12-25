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
/**
 * @file Keeps the data stores of the backup nodes up to date when each node
 * has its data on its own disks: the primary copies every checkpoint to them
 * before it counts as done.
 */
#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "store/backup_node.h"

namespace txservice
{
namespace store
{
class DataStoreHandler;

/** @brief A checkpoint that the primary's own data store holds. */
struct FlushedCheckpoint
{
    uint32_t ng_id_{0};    ///< The node group.
    int64_t term_{-1};     ///< The leader term it was taken in.
    uint64_t ckpt_ts_{0};  ///< Every write up to this timestamp is stored.
};

/** @brief How a backup answered a request about what is pushed to it. */
enum class InstallResult
{
    Installed,     ///< It has done what was asked.
    Failed,        ///< Or it is unknown whether it did.
    NotFollowing,  ///< See FollowState.
};

/** @brief Whether a backup still receives this node's writes. */
enum class FollowState
{
    Following,
    NotFollowing,  ///< It is no backup in that standby term any more.
    Unreachable,
};

/** @brief What BackupPusher needs from the rest of the node. */
class BackupPusherIo
{
public:
    virtual ~BackupPusherIo() = default;

    /**
     * @brief The nodes that could lead a node group instead of this one.
     * @param ng_id The node group.
     * @return Their node ids.
     */
    virtual std::vector<uint32_t> OtherCandidates(uint32_t ng_id) = 0;

    /**
     * @brief Deletes what pushes of earlier terms, by this node or to it, have
     * left in its data store. Called once when a term begins, before any push.
     * @param ng_id The node group.
     */
    virtual void DropOldPushes(uint32_t ng_id) = 0;

    /**
     * @brief Asks a backup to make room for a copy of all data. What it has
     * stays usable until the copy replaces it.
     * @param ng_id The node group.
     * @param backup_node_id The backup.
     * @param standby_term The standby term it is expected to have.
     * @param copy_name The copy's name.
     * @return Its answer.
     */
    virtual InstallResult BeginCopy(uint32_t ng_id,
                                    uint32_t backup_node_id,
                                    int64_t standby_term,
                                    const std::string &copy_name) = 0;

    /**
     * @brief Copies files to a backup; see DataStoreHandler::PushToBackup().
     * @param ng_id The node group.
     * @param backup The backup.
     * @param copy_name Sends all data, as the copy that BeginCopy() has made
     * room for; empty to send what changed.
     * @param keep_going Ends the push early when it returns false.
     * @param[out] pushed What Install() passes on.
     * @return Whether the backup has the files.
     */
    virtual bool Push(uint32_t ng_id,
                      const BackupNode &backup,
                      const std::string &copy_name,
                      const std::function<bool()> &keep_going,
                      std::string &pushed) = 0;

    /**
     * @brief Asks a backup to use the files that the last push has sent.
     * @param ng_id The node group.
     * @param backup_node_id The backup.
     * @param standby_term The standby term it is expected to have.
     * @param pushed The result of Push().
     * @return Its answer.
     */
    virtual InstallResult Install(uint32_t ng_id,
                                  uint32_t backup_node_id,
                                  int64_t standby_term,
                                  const std::string &pushed) = 0;

    /**
     * @brief Asks a node whether it still follows this one.
     * @param ng_id The node group.
     * @param node_id The node.
     * @param standby_term The standby term it is expected to have.
     * @return Its answer.
     */
    virtual FollowState Ask(uint32_t ng_id,
                            uint32_t node_id,
                            int64_t standby_term) = 0;

    /**
     * @brief Records a checkpoint as done: in the log, which then forgets the
     * writes up to it, and on the backups.
     * @param checkpoint The checkpoint.
     */
    virtual void Declare(const FlushedCheckpoint &checkpoint) = 0;
};

/** @brief The time limits of BackupPusher. */
struct BackupPusherLimits
{
    /** Nothing is pushed to a backup that has not answered for this long. */
    std::chrono::milliseconds unreachable_{5'000};
    /** The pause after a failed push. */
    std::chrono::milliseconds retry_{5'000};
    /** How often the backups are asked whether they still follow. */
    std::chrono::milliseconds check_{1'000};
    /** How often the log says what waits for which node. */
    std::chrono::milliseconds report_{10'000};
};

/**
 * @brief Pushes the primary's data store to the backup nodes.
 *
 * Every node that could lead the node group instead of this one is a backup,
 * whether it is up or not. A checkpoint is declared, so that the log may forget
 * the writes before it, only when all of them have it in their data stores. So
 * whichever of them leads next needs only its own data store and the log. While
 * one is down no checkpoint is declared, and the log keeps what it lacks.
 *
 * Schema changes and range splits change the data store outside of
 * checkpoints, and the log does not repeat them once they have ended.
 * RunOnceOnBackups() holds the operation back until every backup has the
 * change, however long that takes.
 *
 * A node that starts to follow this one gets a copy of all data first
 * (AddBackup()), then only what changes. All copying is done by one thread,
 * which takes no lock of the transaction service: an operation that waits here
 * holds locks, and must not keep the copy from being made.
 *
 * Serves one node group at a time: a data store on local disks holds one.
 */
class BackupPusher
{
public:
    using Clock = std::chrono::steady_clock;

    /**
     * @brief Starts the thread that pushes.
     * @param io What it works with.
     * @param limits The time limits.
     */
    explicit BackupPusher(std::unique_ptr<BackupPusherIo> io,
                          BackupPusherLimits limits = {});

    ~BackupPusher();

    BackupPusher(const BackupPusher &) = delete;
    BackupPusher &operator=(const BackupPusher &) = delete;

    /**
     * @brief This node starts to lead a node group. Call it before anything is
     * written to the data store in that term.
     * @param ng_id The node group.
     * @param term The leader term.
     */
    void OnLeaderStart(uint32_t ng_id, int64_t term);

    /**
     * @brief This node stops leading. Waits until no push is running, so that
     * the data store can be closed; a bthread that waits yields its worker.
     * @param ng_id The node group.
     */
    void OnLeaderStop(uint32_t ng_id);

    /** @brief Ends all pushes, for good. */
    void Shutdown();

    /**
     * @brief A checkpoint is in this node's data store. It is declared once
     * the backups have it; returns at once.
     * @param checkpoint The checkpoint. Ignored if not of the current term.
     */
    void OnFlushed(const FlushedCheckpoint &checkpoint);

    /**
     * @brief Waits until the last checkpoint is declared, unless a backup is
     * down.
     * @param timeout How long to wait at most.
     * @return Whether it is, or there is none.
     */
    bool WaitUntilDeclared(std::chrono::milliseconds timeout);

    /**
     * @brief A node has started to follow this one: copies all data to it, and
     * every later change. Returns at once; StoredCkptTs() shows the progress.
     * @param ng_id The node group.
     * @param term The leader term. Ignored if not the current one.
     * @param node The node.
     * @param standby_term Its standby term.
     */
    void AddBackup(uint32_t ng_id,
                   int64_t term,
                   const BackupNode &node,
                   int64_t standby_term);

    /**
     * @brief The last checkpoint of this term that a backup's data store has.
     * @param node_id The backup.
     * @param standby_term Its standby term.
     * @return Its timestamp, 0 for none; unset until the backup has a copy of
     * all data.
     */
    std::optional<uint64_t> StoredCkptTs(uint32_t node_id,
                                         int64_t standby_term);

    /**
     * @brief Calls a function once every backup has what this node's data store
     * holds now. Waits for a backup that is down until it is back.
     * @param ng_id The node group.
     * @param done The function. Called exactly once, on another thread, or
     * before this returns if this node does not lead. Its argument is false if
     * this node leads no more, and it is unknown which backups have it.
     */
    void RunOnceOnBackups(uint32_t ng_id, std::function<void(bool)> done);

private:
    /** @brief A node that follows this one. */
    struct Backup
    {
        BackupNode node_;
        int64_t standby_term_{-1};
        bool has_copy_{false};  ///< Whether it has received all data once.
        uint64_t ckpt_ts_{0};   ///< See StoredCkptTs().
        uint64_t changes_{0};   ///< The part of changes_ below that it has.
        Clock::time_point last_answer_;  ///< When it last answered.
        Clock::time_point next_try_;     ///< No push before this time.
    };

    /** @brief A function that RunOnceOnBackups() has not called yet. */
    struct Waiting
    {
        uint64_t change_{0};  ///< Its number in changes_.
        std::function<void(bool)> done_;
    };

    /** @brief What every backup has. */
    struct OnAll
    {
        uint64_t ckpt_ts_{0};  ///< The last checkpoint.
        uint64_t changes_{0};  ///< The part of changes_ below.
    };

    /** @brief The worker thread. */
    void Run();

    /**
     * @brief Calls BackupPusherIo::DropOldPushes().
     * @param lk Holds mux_; released meanwhile.
     */
    void DropOldPushes(std::unique_lock<std::mutex> &lk);

    /**
     * @brief Pushes once to a backup that lacks something.
     * @param lk Holds mux_; released during the push.
     * @param node_id The backup.
     */
    void PushTo(std::unique_lock<std::mutex> &lk, uint32_t node_id);

    /**
     * @brief Does what is due while a push is running.
     * @param term The leader term the push began in.
     * @param node_id The backup.
     * @param standby_term Its standby term when the push began.
     * @return Whether this node still leads, and the backup still follows.
     */
    bool KeepGoing(int64_t term, uint32_t node_id, int64_t standby_term);

    /**
     * @brief Looks up who the backups are and asks them whether they still
     * follow, if it is time to. Forgets those that do not.
     * @param lk Holds mux_; released meanwhile.
     */
    void Refresh(std::unique_lock<std::mutex> &lk);

    /**
     * @brief Declares the checkpoint and calls the functions that need not
     * wait any more.
     * @param lk Holds mux_; released meanwhile.
     */
    void Settle(std::unique_lock<std::mutex> &lk);

    /**
     * @brief Whether a backup lacks something. The caller holds mux_.
     * @param backup The backup.
     * @return Whether it does.
     */
    bool IsBehind(const Backup &backup) const;

    /** @brief What every backup has. The caller holds mux_. */
    OnAll StoredOnAll() const;

    /**
     * @brief Whether every backup follows this node and answers. The caller
     * holds mux_.
     * @return Whether they do.
     */
    bool AllBackupsAnswer() const;

    /**
     * @brief Logs which nodes hold something back, now and then. The caller
     * holds mux_.
     */
    void ReportWaiting();

    /**
     * @brief Forgets the term and its backups. The caller holds mux_.
     * @return The functions that waited, to be called without mux_.
     */
    std::deque<Waiting> ResetLocked();

    const std::unique_ptr<BackupPusherIo> io_;
    const BackupPusherLimits limits_;

    std::mutex mux_;  ///< Guards the members below.
    /** Signaled on every change of them. */
    std::condition_variable cv_;
    bool stopped_{false};
    uint32_t ng_id_{0};
    int64_t term_{-1};  ///< The leader term; -1 if this node leads nothing.
    /** Whether DropOldPushes() has been called in this term. */
    bool old_pushes_dropped_{false};
    /** Whether the thread is using the data store. */
    bool uses_store_{false};
    uint64_t copies_{0};  ///< The number of copies begun, for their names.
    /** The nodes that must have everything, whether they follow or not. */
    std::vector<uint32_t> candidates_;
    std::unordered_map<uint32_t, Backup> backups_;  ///< By node id.
    /** The latest checkpoint in this node's data store. */
    uint64_t flushed_ts_{0};
    uint64_t declared_ts_{0};  ///< The latest one that is declared.
    /** The number of calls of RunOnceOnBackups() in this term. */
    uint64_t changes_{0};
    std::deque<Waiting> waiting_;    ///< In the order of the calls.
    Clock::time_point next_check_;   ///< When to run Refresh() again.
    Clock::time_point next_report_;  ///< When to run ReportWaiting() again.

    std::thread thd_;
};

/**
 * @brief Makes the BackupPusherIo of a running node.
 * @param store_hd The data store.
 * @return The object.
 */
std::unique_ptr<BackupPusherIo> MakeBackupPusherIo(DataStoreHandler *store_hd);

}  // namespace store
}  // namespace txservice
