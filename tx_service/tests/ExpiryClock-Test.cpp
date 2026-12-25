/**
 *    Copyright (C) 2026 EloqData Inc.
 *
 *    This program is free software: you can redistribute it and/or modify
 *    it under either of the following two licenses:
 *    1. GNU Affero General Public License, version 3, as published by the Free
 *    Software Foundation.
 *    2. GNU General Public License as published by the Free Software
 *    Foundation; version 2 of the License.
 *
 *    This program is distributed in the hope that it will be useful,
 *    but WITHOUT ANY WARRANTY; without even the implied warranty of
 *    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero
 *    General Public License or GNU General Public License for more details.
 *
 *    You should have received a copy of the GNU Affero General Public License
 *    and GNU General Public License V2 along with this program.  If not, see
 *    <http://www.gnu.org/licenses/>.
 *
 */

/**
 * @file The time by which the data store decides what has expired
 * (fault::CcNode::ExpiryClock): the last checkpoint that the log has recorded,
 * and never the machine's clock.
 */

// clang-format off
// log_agent.h first, through the mock: it includes braft and brpc in the order
// their logging setup needs. Catch2 last: brpc's headers use the CHECK of the
// logging library.
#include "include/mock/mock_log_agent.h"

#define private public
#define protected public
#include "checkpointer.h"
#include "sharder.h"
#undef protected
#undef private

#include "harness/test_node.h"
#include "tx_service_common.h"

#include <catch2/catch_all.hpp>
#include <cstdint>
#include <vector>
// clang-format on

namespace txservice
{
namespace
{
constexpr NodeGroupId kNodeGroup = 0;

/** A log that records checkpoint timestamps, or fails to. */
struct RecordingLog : public MockLogAgent
{
    RecordingLog() : MockLogAgent(/*lg_cnt=*/1, /*lg_rep_num=*/1)
    {
    }

    bool UpdateCheckpointTs(uint32_t, int64_t, uint64_t ckpt_ts) override
    {
        calls_.push_back(ckpt_ts);
        return records_;
    }

    bool records_{true};           ///< Whether every log group answers.
    std::vector<uint64_t> calls_;  ///< The timestamps it was given.
};

/** Reports a finished checkpoint, as the checkpointer does. */
void FinishCheckpoint(uint64_t ckpt_ts)
{
    Sharder &sharder = Sharder::Instance();
    sharder.UpdateNodeGroupCkptTs(kNodeGroup, ckpt_ts);
    sharder.GetCheckpointer()->NotifyLogOfCkptTs(
        kNodeGroup, sharder.LeaderTerm(kNodeGroup), ckpt_ts);
}
}  // namespace

TEST_CASE("The expiry clock is the last checkpoint that the log has recorded",
          "[expiry-clock]")
{
    test::TestNode node(test::TestNodeOptions{}.EnableMvcc(false));
    Sharder &sharder = Sharder::Instance();
    REQUIRE(sharder.LeaderTerm(kNodeGroup) >= 0);
    const auto clock = [&sharder]
    { return sharder.NodeGroupExpiryClock(kNodeGroup); };

    RecordingLog log;
    Checkpointer &checkpointer = *sharder.GetCheckpointer();
    TxLog *const saved_log = checkpointer.log_agent_;
    const bool saved_skip_wal = txservice_skip_wal;
    checkpointer.log_agent_ = &log;
    txservice_skip_wal = false;

    // Before the first checkpoint nothing expires.
    CHECK(clock() == 0);
    CHECK(sharder.LocalExpiryClock() == 0);

    // One log group has not recorded the checkpoint: the clock stands still.
    log.records_ = false;
    FinishCheckpoint(5'000'000);
    CHECK(log.calls_ == std::vector<uint64_t>{5'000'000});
    CHECK(sharder.GetNodeGroupCkptTs(kNodeGroup) == 5'000'000);
    CHECK(clock() == 0);

    // The next one is recorded. An object that expires in the millisecond of
    // the checkpoint may still be updated after it.
    log.records_ = true;
    FinishCheckpoint(6'000'999);
    CHECK(clock() == 5999);
    CHECK(sharder.LocalExpiryClock() == 5999);

    // A report that arrives late does not turn the clock back.
    sharder.UpdateNodeGroupLogCkptTs(kNodeGroup, 4'000'000);
    CHECK(clock() == 5999);

    // A recovering node may replay from before the checkpoint.
    const int64_t term = sharder.LeaderTerm(kNodeGroup);
    sharder.SetCandidateTerm(kNodeGroup, term + 1);
    sharder.SetLeaderTerm(kNodeGroup, -1);
    CHECK(clock() == 0);
    CHECK(sharder.LocalExpiryClock() == 0);

    // A standby with a data store of its own follows the log, but not beyond
    // its own checkpoints.
    sharder.SetCandidateTerm(kNodeGroup, -1);
    CHECK(clock() == 0);
    sharder.standby_node_term_cache_ = (term << 32) + 1;
    CHECK(clock() == 5999);
    sharder.UpdateNodeGroupLogCkptTs(kNodeGroup, 9'000'000);
    CHECK(clock() == 5999);
    CHECK(sharder.LocalExpiryClock() == 5999);
    sharder.cluster_config_.cc_nodes_.at(kNodeGroup)->last_ckpt_ts_ = 8'000'000;
    CHECK(clock() == 7999);
    sharder.standby_node_term_cache_ = -1;
    sharder.SetLeaderTerm(kNodeGroup, term);

    // With the log off, nothing is replayed: a finished checkpoint is enough.
    txservice_skip_wal = true;
    log.records_ = false;
    FinishCheckpoint(10'000'000);
    CHECK(log.calls_.size() == 2);
    CHECK(clock() == 9999);

    txservice_skip_wal = saved_skip_wal;
    checkpointer.log_agent_ = saved_log;

    // No node group of this node.
    CHECK(sharder.NodeGroupExpiryClock(77) == 0);
}
}  // namespace txservice
