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
 * @file When a checkpoint of a primary counts as done if each node has a data
 * store of its own: store::BackupPusher with backups that the test controls.
 */
#include <bthread/bthread.h>

#include <algorithm>
#include <atomic>
#include <catch2/catch_all.hpp>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "store/backup_pusher.h"

namespace txservice::store
{
namespace
{
using namespace std::chrono_literals;

constexpr uint32_t kNodeGroup = 3;
constexpr int64_t kTerm = 7;
constexpr uint32_t kBackup = 1;
constexpr uint32_t kOther = 2;  ///< A second backup.
constexpr int64_t kStandbyTerm = 71;
constexpr auto kWhile = 150ms;  ///< Shows that something does not happen.

/** Short limits, so that a test sees them pass. */
constexpr BackupPusherLimits kLimits{
    .unreachable_ = 100ms, .retry_ = 20ms, .check_ = 10ms, .report_ = 50ms};

/** The backups and the log as the test sees and controls them. */
struct Cluster
{
    /** One backup node. */
    struct Node
    {
        std::function<void()> at_end_;  ///< Called when a push ends.
        std::string copy_name_;         ///< Of the last BeginCopy().
        int begun_{0};                  ///< The calls of BeginCopy().
        int copies_{0};                 ///< The pushes of all data.
        int changes_{0};                ///< The other pushes.
        int installs_{0};               ///< The pushes that it installed.
        bool hold_{false};              ///< Whether pushes to it hang.
        bool push_ok_{true};            ///< Whether they succeed.
        FollowState state_{FollowState::Following};
    };

    /**
     * @brief Waits until something is true.
     * @param condition Called with mux_ held.
     * @param timeout How long to wait at most.
     * @return Whether it is.
     */
    bool Until(const std::function<bool()> &condition,
               std::chrono::milliseconds timeout = 5s)
    {
        std::unique_lock<std::mutex> lk(mux_);
        return cv_.wait_for(lk, timeout, condition);
    }

    /**
     * @brief Changes something.
     * @param change Called with mux_ held.
     */
    void Do(const std::function<void()> &change)
    {
        std::lock_guard<std::mutex> lk(mux_);
        change();
        cv_.notify_all();
    }

    std::mutex mux_;              ///< Guards the members below.
    std::condition_variable cv_;  ///< Signaled when one changes.
    std::map<uint32_t, Node> nodes_{{kBackup, {}}, {kOther, {}}};
    std::vector<uint32_t> candidates_;  ///< The nodes that could lead.
    std::vector<uint64_t> declared_;    ///< The declared checkpoints.
    int running_{0};                    ///< The pushes that are running.
    int old_pushes_dropped_{0};         ///< The calls of DropOldPushes().
};

/** Connects a BackupPusher to a Cluster. */
class TestIo : public BackupPusherIo
{
public:
    /** @param cluster The cluster; outlives this. */
    explicit TestIo(Cluster &cluster) : cluster_(cluster)
    {
    }

    std::vector<uint32_t> OtherCandidates(uint32_t ng_id) override
    {
        CHECK(ng_id == kNodeGroup);
        std::lock_guard<std::mutex> lk(cluster_.mux_);
        return cluster_.candidates_;
    }

    void DropOldPushes(uint32_t ng_id) override
    {
        CHECK(ng_id == kNodeGroup);
        cluster_.Do(
            [this]
            {
                for (const auto &[_, node] : cluster_.nodes_)
                {
                    CHECK(node.begun_ == 0);
                }
                ++cluster_.old_pushes_dropped_;
            });
    }

    InstallResult BeginCopy(uint32_t,
                            uint32_t backup_node_id,
                            int64_t standby_term,
                            const std::string &copy_name) override
    {
        CHECK(standby_term == kStandbyTerm);
        std::lock_guard<std::mutex> lk(cluster_.mux_);
        Cluster::Node &node = cluster_.nodes_.at(backup_node_id);
        CHECK_FALSE(copy_name.empty());
        CHECK(node.copy_name_ != copy_name);
        node.copy_name_ = copy_name;
        ++node.begun_;
        return Answer(node);
    }

    bool Push(uint32_t,
              const BackupNode &backup,
              const std::string &copy_name,
              const std::function<bool()> &keep_going,
              std::string &pushed) override
    {
        Cluster::Node &node = cluster_.nodes_.at(backup.node_id_);
        cluster_.Do(
            [&]
            {
                CHECK((copy_name.empty() || copy_name == node.copy_name_));
                ++(copy_name.empty() ? node.changes_ : node.copies_);
                ++cluster_.running_;
            });
        bool ok = true;
        while (ok && !cluster_.Until([&node] { return !node.hold_; }, 1ms))
        {
            ok = keep_going();
        }
        if (node.at_end_)
        {
            node.at_end_();
        }
        cluster_.Do(
            [&]
            {
                ok = ok && node.push_ok_;
                --cluster_.running_;
            });
        pushed = "files";
        return ok;
    }

    InstallResult Install(uint32_t,
                          uint32_t backup_node_id,
                          int64_t standby_term,
                          const std::string &pushed) override
    {
        CHECK(standby_term == kStandbyTerm);
        CHECK(pushed == "files");
        InstallResult result = InstallResult::Failed;
        cluster_.Do(
            [&]
            {
                Cluster::Node &node = cluster_.nodes_.at(backup_node_id);
                result = Answer(node);
                node.installs_ += result == InstallResult::Installed ? 1 : 0;
            });
        return result;
    }

    FollowState Ask(uint32_t, uint32_t node_id, int64_t) override
    {
        std::lock_guard<std::mutex> lk(cluster_.mux_);
        return cluster_.nodes_.at(node_id).state_;
    }

    void Declare(const FlushedCheckpoint &checkpoint) override
    {
        CHECK(checkpoint.ng_id_ == kNodeGroup);
        CHECK(checkpoint.term_ == kTerm);
        cluster_.Do([&] { cluster_.declared_.push_back(checkpoint.ckpt_ts_); });
    }

private:
    /** @brief How a node answers a request. @param node It. @return That. */
    static InstallResult Answer(const Cluster::Node &node)
    {
        switch (node.state_)
        {
        case FollowState::Following:
            return InstallResult::Installed;
        case FollowState::NotFollowing:
            return InstallResult::NotFollowing;
        case FollowState::Unreachable:
            break;
        }
        return InstallResult::Failed;
    }

    Cluster &cluster_;
};

/** A primary with a cluster. */
struct Primary
{
    /** @param candidates The other nodes that could lead. */
    explicit Primary(std::vector<uint32_t> candidates = {kBackup})
    {
        cluster_.candidates_ = std::move(candidates);
        pusher_.OnLeaderStart(kNodeGroup, kTerm);
    }

    ~Primary()
    {
        // No push may hang when the pusher ends.
        cluster_.Do(
            [this]
            {
                for (auto &[_, node] : cluster_.nodes_)
                {
                    node.hold_ = false;
                }
            });
    }

    /** @brief A node starts to follow. @param node_id The node. */
    void Add(uint32_t node_id = kBackup)
    {
        BackupNode node;
        node.node_id_ = node_id;
        pusher_.AddBackup(kNodeGroup, kTerm, node, kStandbyTerm);
    }

    /** @brief The primary's data store has a checkpoint. @param ts It. */
    void Flush(uint64_t ts)
    {
        pusher_.OnFlushed({kNodeGroup, kTerm, ts});
    }

    /** @brief A schema change waits for the backups. */
    void Change()
    {
        pusher_.RunOnceOnBackups(
            kNodeGroup,
            [this](bool on_backups)
            { cluster_.Do([&] { ++(on_backups ? done_ : failed_); }); });
    }

    /**
     * @brief Whether a checkpoint is the last declared one.
     * @param ts The checkpoint.
     * @param timeout How long to wait for it.
     * @return Whether it is.
     */
    bool Declared(uint64_t ts, std::chrono::milliseconds timeout = 5s)
    {
        return cluster_.Until(
            [this, ts] {
                return !cluster_.declared_.empty() &&
                       cluster_.declared_.back() == ts;
            },
            timeout);
    }

    /**
     * @brief Whether a number of schema changes have ended.
     * @param number The number.
     * @param timeout How long to wait for them.
     * @return Whether they have.
     */
    bool Done(int number, std::chrono::milliseconds timeout = 5s)
    {
        return cluster_.Until([&] { return done_ == number; }, timeout);
    }

    /** @brief A backup of the test. @param id Its id. @return The node. */
    Cluster::Node &Node(uint32_t id = kBackup)
    {
        return cluster_.nodes_.at(id);
    }

    int done_{0};    ///< The schema changes that every backup has.
    int failed_{0};  ///< Those that ended without that.
    Cluster cluster_;
    BackupPusher pusher_{std::make_unique<TestIo>(cluster_), kLimits};
};
}  // namespace

TEST_CASE("a checkpoint is declared when every backup has it",
          "[backup-pusher]")
{
    Primary primary({kBackup, kOther});
    Cluster &cluster = primary.cluster_;

    // Neither has started yet.
    primary.Flush(100);
    CHECK_FALSE(primary.Declared(100, kWhile));
    CHECK_FALSE(primary.pusher_.WaitUntilDeclared(5s));
    CHECK(cluster.old_pushes_dropped_ == 1);

    primary.Add(kBackup);
    REQUIRE(cluster.Until([&] { return primary.Node().installs_ == 1; }));
    CHECK_FALSE(primary.Declared(100, kWhile));
    CHECK(primary.pusher_.StoredCkptTs(kBackup, kStandbyTerm) == 100);
    CHECK_FALSE(primary.pusher_.StoredCkptTs(kBackup, kStandbyTerm + 1));
    CHECK_FALSE(primary.pusher_.StoredCkptTs(kOther, kStandbyTerm));
    primary.Add(kOther);
    CHECK(primary.Declared(100));
    CHECK(primary.Node().copies_ == 1);
    CHECK(primary.Node(kOther).copies_ == 1);

    cluster.Do([&] { primary.Node(kOther).hold_ = true; });
    primary.Flush(200);
    REQUIRE(cluster.Until([&] { return cluster.running_ == 1; }));
    CHECK_FALSE(primary.Declared(200, kWhile));
    cluster.Do([&] { primary.Node(kOther).hold_ = false; });
    CHECK(primary.pusher_.WaitUntilDeclared(5s));
    CHECK(primary.Declared(200));
    // Only what changed.
    CHECK(primary.Node().copies_ == 1);
    CHECK(primary.Node().changes_ == 1);

    // An old or foreign checkpoint changes nothing.
    primary.Flush(150);
    primary.pusher_.OnFlushed({kNodeGroup, kTerm - 1, 300});
    primary.pusher_.OnFlushed({kNodeGroup + 1, kTerm, 300});
    CHECK(primary.pusher_.WaitUntilDeclared(0ms));
    CHECK(cluster.declared_ == std::vector<uint64_t>{100, 200});
}

TEST_CASE("without another node that could lead nothing waits",
          "[backup-pusher]")
{
    Primary primary({});
    for (uint64_t ts = 1; ts <= 50; ++ts)
    {
        primary.Change();
        primary.Flush(ts);
    }
    // At once, not at the next check.
    CHECK(primary.Declared(50, 1s));
    CHECK(primary.Done(50, 1s));

    // A node that joins the group counts from then on.
    primary.cluster_.Do([&] { primary.cluster_.candidates_ = {kBackup}; });
    std::this_thread::sleep_for(10 * kLimits.check_);
    primary.Flush(60);
    CHECK_FALSE(primary.Declared(60, kWhile));
    primary.Add();
    CHECK(primary.Declared(60));
}

TEST_CASE("everything waits for a backup that gets nothing", "[backup-pusher]")
{
    Primary primary;
    Cluster &cluster = primary.cluster_;
    primary.Add();
    REQUIRE(cluster.Until([&] { return primary.Node().installs_ == 1; }));
    primary.Flush(100);
    REQUIRE(primary.Declared(100));

    bool copies_again = false;
    SECTION("its pushes fail")
    {
        cluster.Do([&] { primary.Node().push_ok_ = false; });
    }
    SECTION("its push hangs")
    {
        cluster.Do([&] { primary.Node().hold_ = true; });
    }
    SECTION("it does not answer")
    {
        cluster.Do([&] { primary.Node().state_ = FollowState::Unreachable; });
        std::this_thread::sleep_for(2 * kLimits.unreachable_);
        // It is sent nothing until it does.
        const int pushes = primary.Node().changes_;
        primary.Flush(150);
        CHECK_FALSE(cluster.Until(
            [&] { return primary.Node().changes_ > pushes; }, kWhile));
    }
    SECTION("it follows no more")
    {
        cluster.Do([&] { primary.Node().state_ = FollowState::NotFollowing; });
        std::this_thread::sleep_for(10 * kLimits.check_);
        CHECK_FALSE(primary.pusher_.StoredCkptTs(kBackup, kStandbyTerm));
        copies_again = true;
    }
    primary.Flush(200);
    primary.Change();
    CHECK_FALSE(primary.Declared(200, 3 * kWhile));
    CHECK(primary.done_ == 0);

    cluster.Do(
        [&]
        {
            primary.Node().push_ok_ = true;
            primary.Node().hold_ = false;
            primary.Node().state_ = FollowState::Following;
        });
    if (copies_again)
    {
        primary.Add();
    }
    CHECK(primary.Declared(200));
    CHECK(primary.Done(1));
    CHECK(primary.Node().copies_ == (copies_again ? 2 : 1));
}

TEST_CASE("a copy of all data starts again until one is installed",
          "[backup-pusher]")
{
    Primary primary;
    Cluster &cluster = primary.cluster_;
    cluster.Do([&] { primary.Node().push_ok_ = false; });
    primary.Flush(100);
    primary.Add();
    // Each under another name: TestIo checks that.
    REQUIRE(cluster.Until([&] { return primary.Node().copies_ >= 3; }));
    CHECK_FALSE(primary.pusher_.StoredCkptTs(kBackup, kStandbyTerm));
    primary.Add();  // It asks again meanwhile.
    cluster.Do([&] { primary.Node().push_ok_ = true; });
    CHECK(primary.Declared(100));
    CHECK(primary.Node().changes_ == 0);
    CHECK(primary.Node().begun_ == primary.Node().copies_);

    // The copy has what was there when it began, not more.
    cluster.Do([&] { primary.Node().state_ = FollowState::NotFollowing; });
    std::this_thread::sleep_for(10 * kLimits.check_);
    cluster.Do(
        [&]
        {
            primary.Node().state_ = FollowState::Following;
            primary.Node().hold_ = true;
        });
    primary.Add();
    REQUIRE(cluster.Until([&] { return cluster.running_ == 1; }));
    primary.Flush(200);
    primary.Change();
    const int installs = primary.Node().installs_;
    cluster.Do([&] { primary.Node().hold_ = false; });
    CHECK(primary.Declared(200));
    CHECK(primary.Done(1));
    CHECK(primary.Node().installs_ == installs + 2);
}

TEST_CASE("a schema change ends when the backups have it", "[backup-pusher]")
{
    Primary primary;
    Cluster &cluster = primary.cluster_;
    // While there is no backup yet, and while it gets its first copy.
    primary.Change();
    CHECK_FALSE(primary.Done(1, kWhile));
    cluster.Do([&] { primary.Node().hold_ = true; });
    primary.Add();
    CHECK_FALSE(primary.Done(1, kWhile));
    cluster.Do([&] { primary.Node().hold_ = false; });
    REQUIRE(primary.Done(1));

    cluster.Do([&] { primary.Node().hold_ = true; });
    primary.Change();
    CHECK_FALSE(primary.Done(2, kWhile));

    SECTION("the backup gets it")
    {
        cluster.Do([&] { primary.Node().hold_ = false; });
        REQUIRE(primary.Done(2));
        CHECK(cluster.declared_.empty());
        CHECK(primary.failed_ == 0);
    }
    SECTION("the term ends: it is unknown whether the backup has it")
    {
        REQUIRE(cluster.Until([&] { return cluster.running_ == 1; }));
        primary.pusher_.OnLeaderStop(kNodeGroup);
        CHECK(primary.failed_ == 1);
        CHECK(cluster.running_ == 0);
        primary.Add();
        primary.Change();
        CHECK(primary.failed_ == 2);
        CHECK(primary.done_ == 1);
        CHECK_FALSE(primary.pusher_.StoredCkptTs(kBackup, kStandbyTerm));
    }
    SECTION("the node shuts down")
    {
        primary.pusher_.Shutdown();
        CHECK(primary.failed_ == 1);
        CHECK(cluster.running_ == 0);
        primary.Change();
        CHECK(primary.failed_ == 2);
        CHECK(primary.done_ == 1);
    }
}

TEST_CASE("the end of the term does not block the brpc workers",
          "[backup-pusher]")
{
    Primary primary;
    Cluster &cluster = primary.cluster_;
    // A push needs a worker to end, as the data store runs on them.
    std::atomic<bool> stopping{false};
    primary.Node().at_end_ = [&stopping]
    {
        while (!stopping)
        {
            std::this_thread::sleep_for(1ms);
        }
        std::this_thread::sleep_for(50ms);
        bthread_t id = 0;
        const auto nothing = [](void *) -> void * { return nullptr; };
        CHECK(bthread_start_background(&id, nullptr, nothing, nullptr) == 0);
        bthread_join(id, nullptr);
    };
    cluster.Do([&] { primary.Node().hold_ = true; });
    primary.Add();
    REQUIRE(cluster.Until([&] { return cluster.running_ == 1; }));

    std::vector<bthread_t> stops(4 * bthread_getconcurrency());
    const auto stop = [](void *pusher) -> void *
    {
        static_cast<BackupPusher *>(pusher)->OnLeaderStop(kNodeGroup);
        return nullptr;
    };
    for (bthread_t &id : stops)
    {
        REQUIRE(bthread_start_background(
                    &id, nullptr, stop, &primary.pusher_) == 0);
    }
    stopping = true;
    for (bthread_t id : stops)
    {
        bthread_join(id, nullptr);
    }
    CHECK(cluster.running_ == 0);
}
}  // namespace txservice::store
