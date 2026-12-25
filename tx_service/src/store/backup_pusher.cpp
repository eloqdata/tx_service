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
#include "store/backup_pusher.h"

#include <brpc/channel.h>
#include <brpc/controller.h>
#include <bthread/bthread.h>
#include <glog/logging.h>

#include <algorithm>
#include <utility>

#include "cc_request.pb.h"
#include "checkpointer.h"
#include "local_cc_shards.h"
#include "sharder.h"
#include "store/data_store_handler.h"

namespace txservice
{
DECLARE_bool(report_ckpt);

namespace store
{
BackupPusher::BackupPusher(std::unique_ptr<BackupPusherIo> io,
                           BackupPusherLimits limits)
    : io_(std::move(io)), limits_(limits)
{
    thd_ = std::thread([this] { Run(); });
    pthread_setname_np(thd_.native_handle(), "backup_pusher");
}

BackupPusher::~BackupPusher()
{
    Shutdown();
}

void BackupPusher::Shutdown()
{
    std::deque<Waiting> waiting;
    {
        std::lock_guard<std::mutex> lk(mux_);
        stopped_ = true;
        waiting = ResetLocked();
        cv_.notify_all();
    }
    for (const Waiting &request : waiting)
    {
        request.done_(false);
    }
    if (thd_.joinable())
    {
        thd_.join();
    }
}

std::deque<BackupPusher::Waiting> BackupPusher::ResetLocked()
{
    term_ = -1;
    old_pushes_dropped_ = false;
    candidates_.clear();
    backups_.clear();
    flushed_ts_ = 0;
    declared_ts_ = 0;
    changes_ = 0;
    return std::exchange(waiting_, {});
}

void BackupPusher::OnLeaderStart(uint32_t ng_id, int64_t term)
{
    std::vector<uint32_t> candidates = io_->OtherCandidates(ng_id);
    std::deque<Waiting> waiting;
    {
        std::lock_guard<std::mutex> lk(mux_);
        waiting = ResetLocked();
        if (!stopped_)
        {
            ng_id_ = ng_id;
            term_ = term;
            candidates_ = std::move(candidates);
            next_check_ = Clock::now() + limits_.check_;
            next_report_ = Clock::now() + limits_.report_;
        }
        cv_.notify_all();
    }
    for (const Waiting &request : waiting)
    {
        request.done_(false);
    }
}

void BackupPusher::OnLeaderStop(uint32_t ng_id)
{
    std::deque<Waiting> waiting;
    {
        std::lock_guard<std::mutex> lk(mux_);
        if (ng_id_ != ng_id)
        {
            return;
        }
        if (term_ >= 0)
        {
            waiting = ResetLocked();
            cv_.notify_all();
        }
    }
    for (const Waiting &request : waiting)
    {
        request.done_(false);
    }
    // Called on a brpc worker. The workers also run the data store, which a
    // push needs to end, so none of them may be blocked meanwhile.
    while (true)
    {
        {
            std::lock_guard<std::mutex> lk(mux_);
            if (!uses_store_)
            {
                return;
            }
        }
        bthread_usleep(1000);
    }
}

void BackupPusher::OnFlushed(const FlushedCheckpoint &checkpoint)
{
    std::lock_guard<std::mutex> lk(mux_);
    if (term_ != checkpoint.term_ || ng_id_ != checkpoint.ng_id_ ||
        checkpoint.ckpt_ts_ <= flushed_ts_)
    {
        return;
    }
    flushed_ts_ = checkpoint.ckpt_ts_;
    cv_.notify_all();
}

bool BackupPusher::WaitUntilDeclared(std::chrono::milliseconds timeout)
{
    std::unique_lock<std::mutex> lk(mux_);
    auto declared = [this] { return term_ < 0 || declared_ts_ >= flushed_ts_; };
    const Clock::time_point deadline = Clock::now() + timeout;
    while (!declared() && AllBackupsAnswer() && Clock::now() < deadline)
    {
        cv_.wait_until(lk, std::min(deadline, Clock::now() + limits_.check_));
    }
    return declared();
}

void BackupPusher::AddBackup(uint32_t ng_id,
                             int64_t term,
                             const BackupNode &node,
                             int64_t standby_term)
{
    std::lock_guard<std::mutex> lk(mux_);
    if (term_ != term || ng_id_ != ng_id)
    {
        return;
    }
    Backup &backup = backups_.try_emplace(node.node_id_).first->second;
    if (backup.standby_term_ >= standby_term)
    {
        // It has asked again, or an older request has arrived late.
        return;
    }
    backup = Backup();
    backup.node_ = node;
    backup.standby_term_ = standby_term;
    backup.last_answer_ = Clock::now();
    cv_.notify_all();
}

std::optional<uint64_t> BackupPusher::StoredCkptTs(uint32_t node_id,
                                                   int64_t standby_term)
{
    std::lock_guard<std::mutex> lk(mux_);
    const auto it = backups_.find(node_id);
    if (it == backups_.end() || it->second.standby_term_ != standby_term ||
        !it->second.has_copy_)
    {
        return std::nullopt;
    }
    return it->second.ckpt_ts_;
}

void BackupPusher::RunOnceOnBackups(uint32_t ng_id,
                                    std::function<void(bool)> done)
{
    {
        std::lock_guard<std::mutex> lk(mux_);
        if (term_ >= 0 && ng_id_ == ng_id)
        {
            waiting_.push_back(Waiting{++changes_, std::move(done)});
            cv_.notify_all();
            return;
        }
    }
    done(false);
}

bool BackupPusher::IsBehind(const Backup &backup) const
{
    return !backup.has_copy_ || backup.ckpt_ts_ < flushed_ts_ ||
           backup.changes_ < changes_;
}

BackupPusher::OnAll BackupPusher::StoredOnAll() const
{
    OnAll on_all{flushed_ts_, changes_};
    for (const uint32_t node_id : candidates_)
    {
        const auto it = backups_.find(node_id);
        if (it == backups_.end() || !it->second.has_copy_)
        {
            return OnAll();
        }
        on_all.ckpt_ts_ = std::min(on_all.ckpt_ts_, it->second.ckpt_ts_);
        on_all.changes_ = std::min(on_all.changes_, it->second.changes_);
    }
    return on_all;
}

bool BackupPusher::AllBackupsAnswer() const
{
    const Clock::time_point now = Clock::now();
    return std::all_of(candidates_.begin(),
                       candidates_.end(),
                       [&](uint32_t node_id)
                       {
                           const auto it = backups_.find(node_id);
                           return it != backups_.end() &&
                                  now - it->second.last_answer_ <
                                      limits_.unreachable_;
                       });
}

void BackupPusher::DropOldPushes(std::unique_lock<std::mutex> &lk)
{
    const uint32_t ng_id = ng_id_;
    old_pushes_dropped_ = true;
    uses_store_ = true;
    lk.unlock();
    io_->DropOldPushes(ng_id);
    lk.lock();
    uses_store_ = false;
    cv_.notify_all();
}

void BackupPusher::Run()
{
    std::unique_lock<std::mutex> lk(mux_);
    while (!stopped_)
    {
        if (term_ >= 0 && !old_pushes_dropped_)
        {
            DropOldPushes(lk);
            continue;
        }
        Refresh(lk);
        Settle(lk);

        // The one that has waited longest first.
        const Clock::time_point now = Clock::now();
        const Backup *next = nullptr;
        for (const auto &[node_id, backup] : backups_)
        {
            // Files can reach a node whose server is down, but nothing there
            // can take them over.
            if (IsBehind(backup) &&
                now - backup.last_answer_ < limits_.unreachable_ &&
                backup.next_try_ <= now &&
                (next == nullptr || backup.next_try_ < next->next_try_))
            {
                next = &backup;
            }
        }
        if (next != nullptr)
        {
            PushTo(lk, next->node_.node_id_);
        }
        else if (term_ < 0)
        {
            cv_.wait(lk, [this] { return stopped_ || term_ >= 0; });
        }
        else
        {
            cv_.wait_for(lk, limits_.check_);
        }
    }
}

void BackupPusher::PushTo(std::unique_lock<std::mutex> &lk, uint32_t node_id)
{
    const Backup &backup = backups_.at(node_id);
    const BackupNode node = backup.node_;
    const int64_t standby_term = backup.standby_term_;
    const bool everything = !backup.has_copy_;
    // A process of an earlier copy may still write to that one's files.
    const std::string copy_name =
        everything
            ? std::to_string(standby_term) + "_" + std::to_string(++copies_)
            : "";
    const uint32_t ng_id = ng_id_;
    const int64_t term = term_;
    // Before the push looks at the data store, so that it sends all of this.
    const uint64_t ckpt_ts = flushed_ts_;
    const uint64_t changes = changes_;
    uses_store_ = true;
    lk.unlock();

    InstallResult result =
        everything ? io_->BeginCopy(ng_id, node_id, standby_term, copy_name)
                   : InstallResult::Installed;
    if (result == InstallResult::Installed)
    {
        std::string pushed;
        result = io_->Push(
                     ng_id,
                     node,
                     copy_name,
                     [this, term, node_id, standby_term]
                     { return KeepGoing(term, node_id, standby_term); },
                     pushed)
                     ? io_->Install(ng_id, node_id, standby_term, pushed)
                     : InstallResult::Failed;
    }

    lk.lock();
    uses_store_ = false;
    cv_.notify_all();
    const auto it = backups_.find(node_id);
    if (term_ != term || it == backups_.end() ||
        it->second.standby_term_ != standby_term)
    {
        return;
    }
    Backup &pushed_to = it->second;
    const Clock::time_point now = Clock::now();
    switch (result)
    {
    case InstallResult::Installed:
        LOG_IF(INFO, everything)
            << "Backup node " << node_id << " of ng#" << ng_id
            << " has a copy of all data at standby term " << standby_term;
        pushed_to.has_copy_ = true;
        pushed_to.ckpt_ts_ = ckpt_ts;
        pushed_to.changes_ = changes;
        pushed_to.last_answer_ = now;
        pushed_to.next_try_ = now;
        break;
    case InstallResult::Failed:
        LOG(WARNING) << "Backup node " << node_id << " of ng#" << ng_id
                     << " did not get " << (everything ? "all data" : "a push")
                     << " at standby term " << standby_term;
        pushed_to.next_try_ = now + limits_.retry_;
        break;
    case InstallResult::NotFollowing:
        LOG(INFO) << "Backup node " << node_id << " of ng#" << ng_id
                  << " left standby term " << standby_term;
        backups_.erase(it);
        break;
    }
}

bool BackupPusher::KeepGoing(int64_t term,
                             uint32_t node_id,
                             int64_t standby_term)
{
    std::unique_lock<std::mutex> lk(mux_);
    if (term_ == term)
    {
        Refresh(lk);
    }
    if (term_ == term)
    {
        Settle(lk);
    }
    const auto it = backups_.find(node_id);
    return term_ == term && it != backups_.end() &&
           it->second.standby_term_ == standby_term;
}

void BackupPusher::Refresh(std::unique_lock<std::mutex> &lk)
{
    if (term_ < 0 || Clock::now() < next_check_)
    {
        return;
    }
    const uint32_t ng_id = ng_id_;
    const int64_t term = term_;
    std::vector<std::pair<uint32_t, int64_t>> to_ask;
    for (const auto &[node_id, backup] : backups_)
    {
        to_ask.emplace_back(node_id, backup.standby_term_);
    }

    lk.unlock();
    std::vector<uint32_t> candidates = io_->OtherCandidates(ng_id);
    std::vector<FollowState> states;
    for (const auto &[node_id, standby_term] : to_ask)
    {
        states.push_back(io_->Ask(ng_id, node_id, standby_term));
    }
    lk.lock();

    if (term_ != term)
    {
        return;
    }
    const Clock::time_point now = Clock::now();
    next_check_ = now + limits_.check_;
    candidates_ = std::move(candidates);
    for (size_t idx = 0; idx < to_ask.size(); ++idx)
    {
        const auto &[node_id, standby_term] = to_ask[idx];
        const auto it = backups_.find(node_id);
        if (it == backups_.end() || it->second.standby_term_ != standby_term)
        {
            continue;
        }
        if (states[idx] == FollowState::Following)
        {
            it->second.last_answer_ = now;
        }
        else if (states[idx] == FollowState::NotFollowing)
        {
            LOG(INFO) << "Backup node " << node_id << " of ng#" << ng_id
                      << " left standby term " << standby_term;
            backups_.erase(it);
        }
    }
    ReportWaiting();
}

void BackupPusher::Settle(std::unique_lock<std::mutex> &lk)
{
    // Again after each step: more may have become due while mux_ was released.
    while (term_ >= 0)
    {
        const OnAll on_all = StoredOnAll();
        if (on_all.ckpt_ts_ > declared_ts_)
        {
            const int64_t term = term_;
            const FlushedCheckpoint checkpoint{ng_id_, term, on_all.ckpt_ts_};
            lk.unlock();
            io_->Declare(checkpoint);
            lk.lock();
            if (term_ == term)
            {
                declared_ts_ = checkpoint.ckpt_ts_;
                cv_.notify_all();
            }
            continue;
        }

        std::deque<Waiting> ready;
        while (!waiting_.empty() && waiting_.front().change_ <= on_all.changes_)
        {
            ready.push_back(std::move(waiting_.front()));
            waiting_.pop_front();
        }
        if (ready.empty())
        {
            return;
        }
        lk.unlock();
        for (const Waiting &request : ready)
        {
            request.done_(true);
        }
        lk.lock();
    }
}

void BackupPusher::ReportWaiting()
{
    const Clock::time_point now = Clock::now();
    if (now < next_report_)
    {
        return;
    }
    next_report_ = now + limits_.report_;
    if (declared_ts_ >= flushed_ts_ && waiting_.empty())
    {
        return;
    }
    for (const uint32_t node_id : candidates_)
    {
        const auto it = backups_.find(node_id);
        if (it != backups_.end() && !IsBehind(it->second))
        {
            continue;
        }
        const char *state = "does not follow this node";
        if (it != backups_.end())
        {
            state = now - it->second.last_answer_ >= limits_.unreachable_
                        ? "does not answer"
                    : it->second.has_copy_ ? "lacks the last changes"
                                           : "has no copy of all data yet";
        }
        LOG(WARNING) << "Node " << node_id << " of ng#" << ng_id_ << " "
                     << state << ". Waiting for it: "
                     << (declared_ts_ < flushed_ts_ ? "a checkpoint, " : "")
                     << waiting_.size() << " schema changes or range splits";
    }
}

namespace
{
/** @brief The BackupPusherIo of a running node. */
class NodeBackupPusherIo : public BackupPusherIo
{
public:
    /** @param store_hd The data store. */
    explicit NodeBackupPusherIo(DataStoreHandler *store_hd)
        : store_hd_(store_hd)
    {
    }

    std::vector<uint32_t> OtherCandidates(uint32_t ng_id) override
    {
        return Sharder::Instance().OtherCandidates(ng_id);
    }

    void DropOldPushes(uint32_t ng_id) override
    {
        // A copy to this node that was still under way when it became the
        // leader.
        store_hd_->PrepareCopy("");
        // The names of the pushes contain the time.
        store_hd_->DeleteStandbySnapshotsBefore(ng_id,
                                                LocalCcShards::ClockTs());
    }

    bool Push(uint32_t ng_id,
              const BackupNode &backup,
              const std::string &copy_name,
              const std::function<bool()> &keep_going,
              std::string &pushed) override
    {
        return store_hd_->PushToBackup(
            ng_id, backup, copy_name, keep_going, pushed);
    }

    InstallResult BeginCopy(uint32_t ng_id,
                            uint32_t backup_node_id,
                            int64_t standby_term,
                            const std::string &copy_name) override
    {
        remote::InstallCheckpointRequest req;
        req.set_ng_id(ng_id);
        req.set_standby_node_term(standby_term);
        req.set_copy_name(copy_name);
        return Request(backup_node_id, req);
    }

    InstallResult Install(uint32_t ng_id,
                          uint32_t backup_node_id,
                          int64_t standby_term,
                          const std::string &pushed) override
    {
        remote::InstallCheckpointRequest req;
        req.set_ng_id(ng_id);
        req.set_standby_node_term(standby_term);
        req.set_pushed(pushed);
        const InstallResult result = Request(backup_node_id, req);
        if (result == InstallResult::Installed)
        {
            store_hd_->OnBackupInstalled(ng_id, backup_node_id);
        }
        return result;
    }

    FollowState Ask(uint32_t ng_id,
                    uint32_t node_id,
                    int64_t standby_term) override
    {
        constexpr int32_t kTimeoutMs = 1'000;
        remote::InstallCheckpointRequest req;
        req.set_ng_id(ng_id);
        req.set_standby_node_term(standby_term);
        req.set_only_ask(true);
        remote::InstallCheckpointResponse resp;
        if (!Call(node_id, kTimeoutMs, req, resp))
        {
            return FollowState::Unreachable;
        }
        return resp.not_following() ? FollowState::NotFollowing
                                    : FollowState::Following;
    }

    void Declare(const FlushedCheckpoint &checkpoint) override
    {
        LOG_IF(INFO, FLAGS_report_ckpt)
            << "Every backup node of ng#" << checkpoint.ng_id_
            << " has the checkpoint " << checkpoint.ckpt_ts_;
        Sharder::Instance().GetCheckpointer()->DeclareCheckpoint(
            checkpoint.ng_id_, checkpoint.term_, checkpoint.ckpt_ts_, true);
    }

private:
    /**
     * @brief Asks a backup to do something with its files.
     * @param node_id The backup.
     * @param req The request.
     * @return Its answer.
     */
    static InstallResult Request(uint32_t node_id,
                                 const remote::InstallCheckpointRequest &req)
    {
        // The backup writes all files to disk first.
        constexpr int32_t kTimeoutMs = 60'000;
        remote::InstallCheckpointResponse resp;
        if (!Call(node_id, kTimeoutMs, req, resp))
        {
            return InstallResult::Failed;
        }
        if (resp.not_following())
        {
            return InstallResult::NotFollowing;
        }
        return resp.error() ? InstallResult::Failed : InstallResult::Installed;
    }

    /**
     * @brief Sends a request to a backup and waits for the answer.
     * @param node_id The backup.
     * @param timeout_ms How long to wait at most.
     * @param req The request.
     * @param[out] resp The answer.
     * @return Whether there is one.
     */
    static bool Call(uint32_t node_id,
                     int32_t timeout_ms,
                     const remote::InstallCheckpointRequest &req,
                     remote::InstallCheckpointResponse &resp)
    {
        const std::shared_ptr<brpc::Channel> channel =
            Sharder::Instance().GetCcNodeServiceChannel(node_id);
        if (channel == nullptr)
        {
            return false;
        }
        brpc::Controller cntl;
        cntl.set_timeout_ms(timeout_ms);
        cntl.set_max_retry(0);
        remote::CcRpcService_Stub stub(channel.get());
        stub.InstallCheckpoint(&cntl, &req, &resp, nullptr);
        if (cntl.Failed())
        {
            LOG_IF(WARNING, !req.only_ask())
                << "InstallCheckpoint to backup node " << node_id
                << " failed: " << cntl.ErrorText();
            if (cntl.ErrorCode() != brpc::ERPCTIMEDOUT)
            {
                Sharder::Instance().UpdateCcNodeServiceChannel(node_id,
                                                               channel);
            }
            return false;
        }
        return true;
    }

    DataStoreHandler *const store_hd_;
};
}  // namespace

std::unique_ptr<BackupPusherIo> MakeBackupPusherIo(DataStoreHandler *store_hd)
{
    return std::make_unique<NodeBackupPusherIo>(store_hd);
}
}  // namespace store
}  // namespace txservice
