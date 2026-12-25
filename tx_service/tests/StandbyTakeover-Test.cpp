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
 * @file What a standby knows of the writes its primary forwards, and what a
 * shard gives up when the standby becomes the leader and keeps its memory.
 */
#include <array>
#include <catch2/catch_all.hpp>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#define private public
#include "cc/cc_entry.h"
#include "cc/cc_shard.h"
#include "cc/local_cc_shards.h"
#include "include/mock/mock_catalog_factory.h"
#include "sharder.h"
#include "standby.h"
#undef private

namespace txservice
{
namespace
{
constexpr uint64_t kTimeout = StandbySequenceGroup::kLostMessageTimeoutUs;
constexpr NodeGroupId kNodeGroup = 0;

/** @brief Notes messages as received, in the given order. */
void Receive(StandbySequenceGroup &group,
             const std::vector<uint64_t> &seq_ids,
             uint64_t now_us = 1)
{
    for (const uint64_t seq_id : seq_ids)
    {
        group.OnReceived(seq_id, now_us);
    }
}

/** @brief A standby's shards; the tests use the first one. */
struct StandbyFixture
{
    StandbyFixture()
    {
        // It follows no primary, so it does not subscribe again.
        Sharder::Instance().standby_node_term_cache_ = -1;
        Sharder::Instance().candidate_standby_node_term_cache_ = -1;
    }

    CcShard &Shard()
    {
        return *shards_.GetCcShard(0);
    }

    MockCatalogFactory factory_;
    std::array<CatalogFactory *, NUM_EXTERNAL_ENGINES> factories_{
        &factory_, &factory_, &factory_};
    std::map<std::string, uint32_t> config_{
        {"node_memory_limit_mb", 128},
        {"range_slice_memory_limit_percent", 20},
        {"realtime_sampling", 0},
        {"range_split_worker_num", 1},
        {"core_num", 1},
        {"enable_key_cache", 0},
        {"enable_shard_heap_defragment", 0}};
    std::unordered_map<uint32_t, std::vector<NodeConfig>> nodes_{
        {0, {NodeConfig(0, "127.0.0.1", 8600)}}};
    LocalCcShards shards_{0,
                          kNodeGroup,
                          config_,
                          factories_.data(),
                          nullptr,
                          &nodes_,
                          1,
                          nullptr,
                          nullptr,
                          false};
};
}  // namespace

TEST_CASE("A consistent timestamp waits for every message before it",
          "[standby-takeover]")
{
    StandbySequenceGroup group;
    group.Subscribe(10);
    REQUIRE(group.last_standby_consistent_ts_ == 0);
    // Nothing was forwarded since the subscription.
    group.OnConsistentTs(9, 100, 1);
    REQUIRE(group.last_standby_consistent_ts_ == 100);

    // Message 11 is missing.
    Receive(group, {10, 12, 13});
    group.OnConsistentTs(10, 110, 1);
    REQUIRE(group.last_standby_consistent_ts_ == 110);
    group.OnConsistentTs(13, 130, 1);
    REQUIRE(group.last_standby_consistent_ts_ == 110);
    // The timestamp may also overtake the messages it needs.
    group.OnConsistentTs(14, 140, 1);

    Receive(group, {11});
    REQUIRE(group.last_consistent_standby_sequence_id_ == 13);
    REQUIRE(group.last_standby_consistent_ts_ == 130);
    Receive(group, {14});
    REQUIRE(group.last_standby_consistent_ts_ == 140);

    // The end of the subscription forgets nothing; a new one starts over.
    group.Unsubscribe();
    REQUIRE(group.last_standby_consistent_ts_ == 140);
    group.Subscribe(20);
    REQUIRE(group.last_standby_consistent_ts_ == 0);
}

TEST_CASE("Messages may arrive in any order and more than once",
          "[standby-takeover]")
{
    StandbySequenceGroup group;
    group.Subscribe(1);
    Receive(group, {8, 3, 5, 3, 8});
    REQUIRE(group.missing_standby_seqeunce_ids_ ==
            std::map<uint64_t, uint64_t>{{1, 2}, {4, 4}, {6, 7}});
    REQUIRE(group.last_consistent_standby_sequence_id_ == 0);
    Receive(group, {1, 7, 1, 4});
    REQUIRE(group.missing_standby_seqeunce_ids_ ==
            std::map<uint64_t, uint64_t>{{2, 2}, {6, 6}});
    REQUIRE(group.last_consistent_standby_sequence_id_ == 1);
    Receive(group, {2, 6});
    REQUIRE(group.missing_standby_seqeunce_ids_.empty());
    REQUIRE(group.last_consistent_standby_sequence_id_ == 8);

    // The middle of a range.
    Receive(group, {20, 14});
    REQUIRE(group.missing_standby_seqeunce_ids_ ==
            std::map<uint64_t, uint64_t>{{9, 13}, {15, 19}});
}

TEST_CASE("A lost message is reported once per timeout", "[standby-takeover]")
{
    StandbySequenceGroup group;
    group.Subscribe(1);
    Receive(group, {1}, 100);
    REQUIRE_FALSE(group.ReportLostMessage(100 + 10 * kTimeout));

    // Overdue since the first message after it, however many follow.
    Receive(group, {3}, 200);
    Receive(group, {4}, 200 + kTimeout);
    REQUIRE_FALSE(group.ReportLostMessage(200 + kTimeout));
    REQUIRE(group.ReportLostMessage(201 + kTimeout));
    REQUIRE_FALSE(group.ReportLostMessage(202 + kTimeout));
    REQUIRE(group.ReportLostMessage(202 + 2 * kTimeout));

    // It was only late.
    Receive(group, {2}, 300 + 2 * kTimeout);
    REQUIRE_FALSE(group.ReportLostMessage(300 + 9 * kTimeout));

    // The last message is missed by the timestamp that needs it.
    group.OnConsistentTs(5, 50, 1000 * kTimeout);
    REQUIRE_FALSE(group.ReportLostMessage(1001 * kTimeout));
    REQUIRE(group.ReportLostMessage(1001 * kTimeout + 1));
}

TEST_CASE("A dropped write bounds what the memory holds", "[standby-takeover]")
{
    StandbyFixture node;
    CcShard &shard = node.Shard();
    // Not subscribed.
    REQUIRE(shard.MinLastStandbyConsistentTs() == UINT64_MAX);

    shard.SubsribeToPrimaryNode(0, 1);
    shard.SubsribeToPrimaryNode(1, 1);
    shard.UpdateStandbyConsistentTs(0, 0, 100, 1);
    REQUIRE(shard.MinLastStandbyConsistentTs() == 0);
    shard.UpdateStandbyConsistentTs(1, 0, 90, 1);
    REQUIRE(shard.MinLastStandbyConsistentTs() == 90);

    shard.OnStandbyWriteDropped(80);
    shard.OnStandbyWriteDropped(85);
    REQUIRE(shard.MinLastStandbyConsistentTs() == 79);
    shard.UpdateStandbyConsistentTs(1, 0, 200, 1);
    REQUIRE(shard.MinLastStandbyConsistentTs() == 79);

    // A new subscription starts over.
    shard.ResetStandbySequence();
    REQUIRE(shard.MinLastStandbyConsistentTs() == UINT64_MAX);
}
}  // namespace txservice
