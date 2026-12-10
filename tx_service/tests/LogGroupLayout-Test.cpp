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
// Let Catch provide main():
// clang-format off
// log_agent.h first: it includes braft and brpc in the order their logging
// setup needs, and include sorting would move it after Catch2.
#include "log_agent.h"

#include <gflags/gflags.h>

#include <algorithm>
#include <catch2/catch_all.hpp>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

#include "log_group_layout.h"
#include "log_util.h"
// clang-format on

DECLARE_bool(txlog_group_by_node_group);

/**
 * @file
 * @brief Log group layouts: the group count and start nodes
 * (txlog::ComputeLogGroupLayout), designated leaders by zone, the flags that
 * LogUtil::GenerateLogRaftGroupConfig reads, and the topology-aligned
 * steering of --txlog_group_by_node_group
 * (LogAgent::DefaultLogGroupOfNodeGroup).
 *
 * No log server runs; the agent only computes its groups from the node list.
 */

namespace
{
/**
 * @brief The node ids of each group, keyed by group id, from the flags.
 *
 * @param nodes Number of log nodes, all on 127.0.0.1 with ports 1..nodes.
 * @param replicas Replicas per group.
 * @param start_log_group_id Id of the first group.
 * @return The layout, and the replica count GenerateLogRaftGroupConfig used.
 */
std::pair<std::unordered_map<uint32_t, std::vector<uint32_t>>, uint32_t> Layout(
    uint32_t nodes, uint32_t replicas, uint32_t start_log_group_id = 0)
{
    std::vector<std::string> ips(nodes, "127.0.0.1");
    std::vector<uint16_t> ports;
    for (uint32_t i = 0; i < nodes; ++i)
    {
        ports.push_back(static_cast<uint16_t>(i + 1));
    }
    auto config = txlog::LogUtil::GenerateLogRaftGroupConfig(
        ips, ports, start_log_group_id, replicas);
    std::unordered_map<uint32_t, std::vector<uint32_t>> layout;
    for (const auto &[group_id, group_config] : config.first)
    {
        layout.try_emplace(group_id, group_config.group_nodes_);
    }
    return {layout, config.second};
}

/**
 * @brief Computes a layout that must be valid.
 *
 * @param nodes Number of log nodes.
 * @param replicas Replicas per group.
 * @param count Number of groups; 0 for the default.
 * @param zones Each node's zone, or empty.
 * @param leader_zone The leader zone, or empty.
 * @return The groups in order.
 */
std::vector<txlog::LogGroupPlacement> Placements(
    uint32_t nodes,
    uint32_t replicas,
    uint32_t count,
    const std::vector<std::string> &zones = {},
    const std::string &leader_zone = "")
{
    std::vector<txlog::LogGroupPlacement> groups;
    const std::string err = txlog::ComputeLogGroupLayout(
        nodes, replicas, count, zones, leader_zone, &groups);
    REQUIRE(err.empty());
    return groups;
}

/**
 * @brief How many groups list each node.
 *
 * @param groups The layout.
 * @param nodes Number of log nodes.
 * @return The number of groups with a replica on each node.
 */
std::vector<size_t> Hosted(const std::vector<txlog::LogGroupPlacement> &groups,
                           uint32_t nodes)
{
    std::vector<size_t> hosted(nodes, 0);
    for (const txlog::LogGroupPlacement &group : groups)
    {
        for (uint32_t n : group.nodes)
        {
            ++hosted[n];
        }
    }
    return hosted;
}

/**
 * @brief Smallest possible largest number of groups one leader-zone node
 * leads, by trying every choice for the groups rule 2 places.
 *
 * @param groups The layout; only start nodes and membership are used.
 * @param zones Each node's zone.
 * @param leader_zone The leader zone.
 * @return The optimum, counting the start nodes rule 1 fixes.
 */
size_t BruteForceMaxLoad(const std::vector<txlog::LogGroupPlacement> &groups,
                         const std::vector<std::string> &zones,
                         const std::string &leader_zone)
{
    std::vector<size_t> load(zones.size(), 0);
    std::vector<std::vector<uint32_t>> choices;
    for (const txlog::LogGroupPlacement &group : groups)
    {
        if (zones[group.start_node] == leader_zone)
        {
            ++load[group.start_node];
            continue;
        }
        std::vector<uint32_t> in_zone;
        for (uint32_t n : group.nodes)
        {
            if (zones[n] == leader_zone)
            {
                in_zone.push_back(n);
            }
        }
        if (!in_zone.empty())
        {
            choices.push_back(in_zone);
        }
    }
    size_t best = SIZE_MAX;
    std::vector<size_t> pick(choices.size(), 0);
    while (true)
    {
        std::vector<size_t> trial = load;
        for (size_t i = 0; i < choices.size(); ++i)
        {
            ++trial[choices[i][pick[i]]];
        }
        best = std::min(best, *std::max_element(trial.begin(), trial.end()));
        size_t i = 0;
        while (i < choices.size() && ++pick[i] == choices[i].size())
        {
            pick[i++] = 0;
        }
        if (i == choices.size())
        {
            break;
        }
    }
    return best;
}
}  // namespace

TEST_CASE("The default count keeps the layout clusters have always had",
          "[LogGroupLayout]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;

    auto [three, three_replicas] = Layout(3, 3);
    CHECK(three_replicas == 3);
    REQUIRE(three.size() == 1);
    CHECK(three.at(0) == std::vector<uint32_t>{0, 1, 2});

    // Four nodes: (n0,n1,n2) and (n3,n0,n1), so n0 and n1 host both groups.
    auto [four, four_replicas] = Layout(4, 3);
    REQUIRE(four.size() == 2);
    CHECK(four.at(0) == std::vector<uint32_t>{0, 1, 2});
    CHECK(four.at(1) == std::vector<uint32_t>{3, 0, 1});

    // Naming the default count, or a smaller one, changes nothing.
    FLAGS_txlog_group_count = 2;
    auto [four_named, four_named_replicas] = Layout(4, 3);
    CHECK(four_named == four);
    FLAGS_txlog_group_count = 1;
    auto [four_fewer, four_fewer_replicas] = Layout(4, 3);
    CHECK(four_fewer == four);
}

TEST_CASE("A group count equal to the node count is the ring layout",
          "[LogGroupLayout]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;

    // Three nodes, three replicas: three groups, each node leads (is listed
    // first in) one group and follows the other two.
    FLAGS_txlog_group_count = 3;
    auto [three, three_replicas] = Layout(3, 3);
    CHECK(three_replicas == 3);
    REQUIRE(three.size() == 3);
    CHECK(three.at(0) == std::vector<uint32_t>{0, 1, 2});
    CHECK(three.at(1) == std::vector<uint32_t>{1, 2, 0});
    CHECK(three.at(2) == std::vector<uint32_t>{2, 0, 1});

    // Six nodes: group i = (i, i+1, i+2) modulo 6, every node in three groups.
    FLAGS_txlog_group_count = 6;
    auto [six, six_replicas] = Layout(6, 3, 10);
    REQUIRE(six.size() == 6);
    for (uint32_t i = 0; i < 6; ++i)
    {
        CHECK(six.at(10 + i) ==
              std::vector<uint32_t>{i, (i + 1) % 6, (i + 2) % 6});
    }

    // The replica count is capped at the node count.
    FLAGS_txlog_group_count = 2;
    auto [two, two_replicas] = Layout(2, 3);
    CHECK(two_replicas == 2);
    REQUIRE(two.size() == 2);
    CHECK(two.at(0) == std::vector<uint32_t>{0, 1});
    CHECK(two.at(1) == std::vector<uint32_t>{1, 0});
}

TEST_CASE("Other group counts", "[LogGroupLayout]")
{
    // Between the default and the node count the starts spread evenly:
    // eight nodes, five groups start at floor(g * 8 / 5).
    auto spread = Placements(8, 3, 5);
    REQUIRE(spread.size() == 5);
    std::vector<uint32_t> starts;
    for (const auto &group : spread)
    {
        starts.push_back(group.start_node);
        CHECK(group.nodes.front() == group.start_node);
    }
    CHECK(starts == std::vector<uint32_t>{0, 1, 3, 4, 6});
    CHECK(spread[4].nodes == std::vector<uint32_t>{6, 7, 0});
    CHECK(Hosted(spread, 8) == std::vector<size_t>{2, 2, 2, 2, 2, 2, 2, 1});

    // Fewer than the default means the default, so that no node is left
    // without a group: one group on six nodes with three replicas is two.
    auto one = Placements(6, 3, 1);
    REQUIRE(one.size() == 2);
    CHECK(one[0].nodes == std::vector<uint32_t>{0, 1, 2});
    CHECK(one[1].nodes == std::vector<uint32_t>{3, 4, 5});
}

TEST_CASE("Every count gives distinct starts and an even spread",
          "[LogGroupLayout]")
{
    for (uint32_t nodes = 1; nodes <= 12; ++nodes)
    {
        for (uint32_t replicas = 1; replicas <= std::min(nodes, 5u); ++replicas)
        {
            const uint32_t default_count = (nodes + replicas - 1) / replicas;
            for (uint32_t count = 1; count <= nodes; ++count)
            {
                CAPTURE(nodes, replicas, count);
                auto groups = Placements(nodes, replicas, count);
                const uint32_t in_effect = std::max(count, default_count);
                REQUIRE(groups.size() == in_effect);
                std::vector<bool> started(nodes, false);
                for (uint32_t g = 0; g < in_effect; ++g)
                {
                    const auto &group = groups[g];
                    if (in_effect == default_count)
                    {
                        CHECK(group.start_node == g * replicas);
                    }
                    CHECK_FALSE(started[group.start_node]);
                    started[group.start_node] = true;
                    // Without zones the start node leads, then the run.
                    REQUIRE(group.nodes.size() == replicas);
                    for (uint32_t i = 0; i < replicas; ++i)
                    {
                        CHECK(group.nodes[i] == (group.start_node + i) % nodes);
                    }
                }
                auto hosted = Hosted(groups, nodes);
                CHECK(*std::min_element(hosted.begin(), hosted.end()) >= 1);
                CHECK(*std::max_element(hosted.begin(), hosted.end()) -
                          *std::min_element(hosted.begin(), hosted.end()) <=
                      1);
            }
        }
    }
}

TEST_CASE("Invalid layouts are refused", "[LogGroupLayout]")
{
    std::vector<txlog::LogGroupPlacement> groups;
    CHECK_FALSE(txlog::ComputeLogGroupLayout(4, 3, 5, {}, "", &groups).empty());
    CHECK_FALSE(txlog::ComputeLogGroupLayout(4, 0, 0, {}, "", &groups).empty());
    CHECK_FALSE(txlog::ComputeLogGroupLayout(4, 5, 0, {}, "", &groups).empty());
    // A zone per node, no empty entry, and a leader zone some node is in.
    CHECK_FALSE(txlog::ComputeLogGroupLayout(3, 3, 0, {"a", "b"}, "a", &groups)
                    .empty());
    CHECK_FALSE(
        txlog::ComputeLogGroupLayout(2, 2, 0, {"a", ""}, "a", &groups).empty());
    CHECK_FALSE(
        txlog::ComputeLogGroupLayout(2, 2, 0, {}, "a", &groups).empty());
    CHECK_FALSE(txlog::ComputeLogGroupLayout(2, 2, 0, {"a", "b"}, "c", &groups)
                    .empty());
    // No nodes: no groups.
    CHECK(txlog::ComputeLogGroupLayout(0, 0, 0, {}, "", &groups).empty());
    CHECK(groups.empty());

    CHECK(txlog::SplitLogNodeZones("") == std::vector<std::string>{});
    CHECK(txlog::SplitLogNodeZones("  ") == std::vector<std::string>{});
    CHECK(txlog::SplitLogNodeZones("az1, az2 ,az3") ==
          std::vector<std::string>{"az1", "az2", "az3"});
    CHECK(txlog::SplitLogNodeZones("a,,b") ==
          std::vector<std::string>{"a", "", "b"});
}

TEST_CASE("Leaders move into the leader zone", "[LogGroupLayout]")
{
    // Zones alternate a,b,c: the ring's six groups each have one node in
    // zone a. Groups 0 and 3 start there; groups 1,2 can only use node 3 and
    // groups 4,5 only node 0, so each of the two leads three.
    const std::vector<std::string> abc{"a", "b", "c", "a", "b", "c"};
    auto ring = Placements(6, 3, 6, abc, "a");
    CHECK(ring[0].nodes == std::vector<uint32_t>{0, 1, 2});
    CHECK(ring[1].nodes == std::vector<uint32_t>{3, 1, 2});
    CHECK(ring[2].nodes == std::vector<uint32_t>{3, 2, 4});
    CHECK(ring[3].nodes == std::vector<uint32_t>{3, 4, 5});
    CHECK(ring[4].nodes == std::vector<uint32_t>{0, 4, 5});
    CHECK(ring[5].nodes == std::vector<uint32_t>{0, 5, 1});

    // A zone with enough nodes gets one leader per node: in the default
    // layout of six nodes, no start node is in zone a, but each group has
    // other nodes there.
    auto spread = Placements(6, 3, 0, {"b", "a", "a", "b", "a", "a"}, "a");
    REQUIRE(spread.size() == 2);
    CHECK(spread[0].nodes == std::vector<uint32_t>{1, 0, 2});
    CHECK(spread[1].nodes == std::vector<uint32_t>{4, 3, 5});

    // A group without a node in the zone keeps its start node.
    auto partial = Placements(6, 3, 0, {"a", "a", "a", "b", "b", "b"}, "a");
    CHECK(partial[0].nodes == std::vector<uint32_t>{0, 1, 2});
    CHECK(partial[1].nodes == std::vector<uint32_t>{3, 4, 5});

    // Zones without a leader zone change nothing.
    auto unused = Placements(6, 3, 6, abc, "");
    for (uint32_t g = 0; g < 6; ++g)
    {
        CHECK(unused[g].nodes.front() == g);
    }
}

TEST_CASE("Zone leaders follow the rules and spread optimally",
          "[LogGroupLayout]")
{
    for (uint32_t nodes = 2; nodes <= 6; ++nodes)
    {
        for (uint32_t replicas = 1; replicas <= std::min(nodes, 3u); ++replicas)
        {
            for (uint32_t count = 1; count <= nodes; ++count)
            {
                for (uint32_t mask = 1; mask < (1u << nodes); ++mask)
                {
                    std::vector<std::string> zones;
                    for (uint32_t n = 0; n < nodes; ++n)
                    {
                        zones.push_back((mask >> n) & 1 ? "a" : "b");
                    }
                    CAPTURE(nodes, replicas, count, mask);
                    auto groups =
                        Placements(nodes, replicas, count, zones, "a");
                    std::vector<size_t> led(nodes, 0);
                    for (const auto &group : groups)
                    {
                        const uint32_t leader = group.nodes.front();
                        // The members are the run, reordered.
                        std::vector<uint32_t> run;
                        for (uint32_t i = 0; i < replicas; ++i)
                        {
                            run.push_back((group.start_node + i) % nodes);
                        }
                        std::vector<uint32_t> members = group.nodes;
                        std::sort(run.begin(), run.end());
                        std::sort(members.begin(), members.end());
                        CHECK(members == run);
                        bool has_zone_node = false;
                        for (uint32_t n : group.nodes)
                        {
                            has_zone_node = has_zone_node || zones[n] == "a";
                        }
                        if (zones[group.start_node] == "a" || !has_zone_node)
                        {
                            CHECK(leader == group.start_node);
                        }
                        else
                        {
                            CHECK(zones[leader] == "a");
                        }
                        if (zones[leader] == "a")
                        {
                            ++led[leader];
                        }
                    }
                    CHECK(*std::max_element(led.begin(), led.end()) ==
                          BruteForceMaxLoad(groups, zones, "a"));
                }
            }
        }
    }
}

TEST_CASE("The flags reach the generated group configs", "[LogGroupLayout]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    FLAGS_txlog_group_count = 6;
    FLAGS_txlog_node_zones = "a, b, c, a, b, c";
    FLAGS_txlog_leader_zone = "a";

    std::vector<std::string> ips(6, "127.0.0.1");
    std::vector<uint16_t> ports = {1, 2, 3, 4, 5, 6};
    auto config = txlog::LogUtil::GenerateLogRaftGroupConfig(ips, ports, 0, 3);
    REQUIRE(config.first.size() == 6);
    // The braft configuration lists the designated leader first.
    CHECK(config.first.at(1).group_conf_ ==
          "127.0.0.1:4:0,127.0.0.1:2:0,127.0.0.1:3:0");
    CHECK(config.first.at(1).group_nodes_ == std::vector<uint32_t>{3, 1, 2});
}

TEST_CASE("The log agent sees the same groups as the layout",
          "[LogGroupLayout]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    FLAGS_txlog_group_count = 3;

    std::vector<std::string> ips(3, "127.0.0.1");
    std::vector<uint16_t> ports = {1, 2, 3};
    txlog::LogAgent agent;
    agent.Init(ips, ports, 5, 3);
    REQUIRE(agent.LogGroupCount() == 3);
    std::vector<uint32_t> ids;
    for (uint32_t idx = 0; idx < agent.LogGroupCount(); ++idx)
    {
        ids.push_back(agent.LogGroupId(idx));
    }
    std::sort(ids.begin(), ids.end());
    CHECK(ids == std::vector<uint32_t>{5, 6, 7});
}

TEST_CASE("Steering sends a node group to the group its node leads",
          "[LogGroupLayout]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;

    SECTION("Ring layout: node i leads group i")
    {
        FLAGS_txlog_group_count = 3;
        std::vector<std::string> ips(3, "127.0.0.1");
        std::vector<uint16_t> ports = {1, 2, 3};
        txlog::LogAgent agent;
        agent.Init(ips, ports, 5, 3);

        // Off by default: transactions are not steered.
        FLAGS_txlog_group_by_node_group = false;
        CHECK(agent.DefaultLogGroupOfNodeGroup(0) == UINT32_MAX);

        FLAGS_txlog_group_by_node_group = true;
        CHECK(agent.DefaultLogGroupOfNodeGroup(0) == 5);
        CHECK(agent.DefaultLogGroupOfNodeGroup(1) == 6);
        CHECK(agent.DefaultLogGroupOfNodeGroup(2) == 7);
        // More node groups than log nodes wrap around.
        CHECK(agent.DefaultLogGroupOfNodeGroup(3) == 5);
    }

    SECTION(
        "Default layout: a node that leads nothing uses a group it "
        "replicates")
    {
        // Four nodes: lg5 = (0,1,2), lg6 = (3,0,1).
        std::vector<std::string> ips(4, "127.0.0.1");
        std::vector<uint16_t> ports = {1, 2, 3, 4};
        txlog::LogAgent agent;
        agent.Init(ips, ports, 5, 3);
        FLAGS_txlog_group_by_node_group = true;
        CHECK(agent.DefaultLogGroupOfNodeGroup(0) == 5);
        CHECK(agent.DefaultLogGroupOfNodeGroup(1) == 5);
        CHECK(agent.DefaultLogGroupOfNodeGroup(2) == 5);
        CHECK(agent.DefaultLogGroupOfNodeGroup(3) == 6);
    }

    SECTION("Zone leaders: the designated leader's node group")
    {
        // Ring of six in zones a,b,c,a,b,c with leader zone a: node 0 leads
        // groups 0, 4 and 5, node 3 groups 1, 2 and 3.
        FLAGS_txlog_group_count = 6;
        FLAGS_txlog_node_zones = "a,b,c,a,b,c";
        FLAGS_txlog_leader_zone = "a";
        std::vector<std::string> ips(6, "127.0.0.1");
        std::vector<uint16_t> ports = {1, 2, 3, 4, 5, 6};
        txlog::LogAgent agent;
        agent.Init(ips, ports, 0, 3);
        FLAGS_txlog_group_by_node_group = true;
        CHECK(agent.DefaultLogGroupOfNodeGroup(0) == 0);
        CHECK(agent.DefaultLogGroupOfNodeGroup(3) == 1);
        // Node 1 leads nothing; its lowest-id group is group 0.
        CHECK(agent.DefaultLogGroupOfNodeGroup(1) == 0);
    }
}
