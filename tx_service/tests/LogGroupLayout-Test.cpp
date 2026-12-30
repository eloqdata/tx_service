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
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "log_group_layout.h"
#include "log_util.h"
#include "tx_number.h"
// clang-format on

/**
 * @file
 * @brief Log group layouts: the group count and start nodes
 * (txlog::ComputeLogGroupLayout), designated leaders by zone and tx node, the
 * inputs LogUtil::GenerateLogRaftGroupConfig reads, and how the log agent maps
 * a transaction number to its log group (LogAgent::LogGroupIdOfTx).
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
 * @param tx_log_nodes Per node group, the log node in its tx process.
 * @param route_by_node_group Whether group g serves node group g.
 * @return The groups in order.
 */
std::vector<txlog::LogGroupPlacement> Placements(
    uint32_t nodes,
    uint32_t replicas,
    uint32_t count,
    const std::vector<std::string> &zones = {},
    const std::string &leader_zone = "",
    const std::vector<uint32_t> &tx_log_nodes = {},
    bool route_by_node_group = false)
{
    std::vector<txlog::LogGroupPlacement> groups;
    const std::string err = txlog::ComputeLogGroupLayout(nodes,
                                                         replicas,
                                                         count,
                                                         zones,
                                                         leader_zone,
                                                         tx_log_nodes,
                                                         route_by_node_group,
                                                         &groups);
    REQUIRE(err.empty());
    return groups;
}

/**
 * @brief The error a layout gives, empty if it is valid.
 *
 * @param nodes Number of log nodes.
 * @param zones Each node's zone, or empty.
 * @param leader_zone The leader zone, or empty.
 * @param tx_log_nodes Per node group, the log node in its tx process.
 * @return The error message.
 */
std::string LayoutError(uint32_t nodes,
                        const std::vector<std::string> &zones,
                        const std::string &leader_zone,
                        const std::vector<uint32_t> &tx_log_nodes)
{
    std::vector<txlog::LogGroupPlacement> groups;
    return txlog::ComputeLogGroupLayout(
        nodes, nodes, 0, zones, leader_zone, tx_log_nodes, false, &groups);
}

/**
 * @brief Sets the node group log addresses for one test and clears them
 * afterwards, as they are process-wide.
 */
struct NodeGroupLogAddresses
{
    /**
     * @brief Records the addresses.
     * @param ports Per node group, the log port of its tx node on 127.0.0.1;
     * 0 for a node group without one.
     */
    explicit NodeGroupLogAddresses(const std::vector<uint16_t> &ports)
    {
        std::vector<std::pair<std::string, uint16_t>> addresses;
        for (uint16_t port : ports)
        {
            addresses.emplace_back(port == 0 ? "" : "127.0.0.1", port);
        }
        txlog::LogUtil::SetNodeGroupLogAddresses(std::move(addresses));
    }

    ~NodeGroupLogAddresses()
    {
        txlog::LogUtil::SetNodeGroupLogAddresses({});
    }
};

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
 * @brief Smallest possible largest number of groups one candidate node leads,
 * by trying every choice for the groups step 4 places.
 *
 * Steps 1-3 are applied here independently of ComputeLogGroupLayout.
 *
 * @param groups The layout; only start nodes and membership are used.
 * @param zones Each node's zone.
 * @param leader_zone The leader zone.
 * @param tx_log_nodes Per node group, the log node in its tx process.
 * @return The optimum, counting the leaders steps 2 and 3 fix.
 */
size_t BruteForceMaxLoad(const std::vector<txlog::LogGroupPlacement> &groups,
                         const std::vector<std::string> &zones,
                         const std::string &leader_zone,
                         const std::vector<uint32_t> &tx_log_nodes)
{
    std::vector<size_t> load(zones.size(), 0);
    std::vector<std::vector<uint32_t>> in_zone(groups.size());
    std::vector<bool> fixed(groups.size(), false);
    for (size_t g = 0; g < groups.size(); ++g)
    {
        for (uint32_t n : groups[g].nodes)
        {
            if (zones[n] == leader_zone)
            {
                in_zone[g].push_back(n);
            }
        }
        const uint32_t tx_node =
            g < tx_log_nodes.size() ? tx_log_nodes[g] : UINT32_MAX;
        if (in_zone[g].empty())
        {
            fixed[g] = true;  // step 1
        }
        else if (std::find(in_zone[g].begin(), in_zone[g].end(), tx_node) !=
                 in_zone[g].end())
        {
            ++load[tx_node];  // step 2
            fixed[g] = true;
        }
    }
    std::vector<std::vector<uint32_t>> choices;
    for (size_t g = 0; g < groups.size(); ++g)
    {
        if (fixed[g])
        {
            continue;
        }
        const uint32_t start = groups[g].start_node;
        if (load[start] == 0 && zones[start] == leader_zone)
        {
            ++load[start];  // step 3
            continue;
        }
        choices.push_back(in_zone[g]);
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
    CHECK_FALSE(
        txlog::ComputeLogGroupLayout(4, 3, 5, {}, "", {}, false, &groups)
            .empty());
    CHECK_FALSE(
        txlog::ComputeLogGroupLayout(4, 0, 0, {}, "", {}, false, &groups)
            .empty());
    CHECK_FALSE(
        txlog::ComputeLogGroupLayout(4, 5, 0, {}, "", {}, false, &groups)
            .empty());
    // A zone per node, no empty entry, and a leader zone some node is in.
    CHECK_FALSE(txlog::ComputeLogGroupLayout(
                    3, 3, 0, {"a", "b"}, "a", {}, false, &groups)
                    .empty());
    CHECK_FALSE(txlog::ComputeLogGroupLayout(
                    2, 2, 0, {"a", ""}, "a", {}, false, &groups)
                    .empty());
    CHECK_FALSE(
        txlog::ComputeLogGroupLayout(2, 2, 0, {}, "a", {}, false, &groups)
            .empty());
    CHECK_FALSE(txlog::ComputeLogGroupLayout(
                    2, 2, 0, {"a", "b"}, "c", {}, false, &groups)
                    .empty());
    // A tx node's log node must be in the list.
    CHECK_FALSE(LayoutError(2, {}, "", {0, 2}).empty());
    // No nodes: no groups.
    CHECK(txlog::ComputeLogGroupLayout(0, 0, 0, {}, "", {}, false, &groups)
              .empty());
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
    CHECK(ring[1].leader_zone_nodes == std::vector<uint32_t>{3});

    // A zone with enough nodes gets one leader per node: in the default
    // layout of six nodes, no start node is in zone a, but each group has
    // other nodes there.
    auto spread = Placements(6, 3, 0, {"b", "a", "a", "b", "a", "a"}, "a");
    REQUIRE(spread.size() == 2);
    CHECK(spread[0].nodes == std::vector<uint32_t>{1, 0, 2});
    CHECK(spread[1].nodes == std::vector<uint32_t>{4, 3, 5});
    // Each group names its nodes in the leader zone, whoever leads it.
    CHECK(spread[0].leader_zone_nodes == std::vector<uint32_t>{1, 2});
    CHECK(spread[1].leader_zone_nodes == std::vector<uint32_t>{4, 5});

    // A group without a node in the zone keeps its start node.
    auto partial = Placements(6, 3, 0, {"a", "a", "a", "b", "b", "b"}, "a");
    CHECK(partial[0].nodes == std::vector<uint32_t>{0, 1, 2});
    CHECK(partial[1].nodes == std::vector<uint32_t>{3, 4, 5});
    CHECK(partial[0].leader_zone_nodes == std::vector<uint32_t>{0, 1, 2});
    CHECK(partial[1].leader_zone_nodes.empty());

    // Zones without a leader zone change nothing.
    auto unused = Placements(6, 3, 6, abc, "");
    for (uint32_t g = 0; g < 6; ++g)
    {
        CHECK(unused[g].nodes.front() == g);
        CHECK(unused[g].leader_zone_nodes.empty());
    }
}

TEST_CASE("Zone leaders follow the rules and spread optimally",
          "[LogGroupLayout]")
{
    for (uint32_t nodes = 2; nodes <= 6; ++nodes)
    {
        for (uint32_t replicas = 1; replicas <= std::min(nodes, 3u); ++replicas)
        {
            const uint32_t default_count = (nodes + replicas - 1) / replicas;
            for (uint32_t count = 1; count <= nodes; ++count)
            {
                const uint32_t in_effect = std::max(count, default_count);
                for (uint32_t mask = 1; mask < (1u << nodes); ++mask)
                {
                    std::vector<std::string> zones;
                    std::vector<uint32_t> zone_a;
                    for (uint32_t n = 0; n < nodes; ++n)
                    {
                        zones.push_back((mask >> n) & 1 ? "a" : "b");
                        if ((mask >> n) & 1)
                        {
                            zone_a.push_back(n);
                        }
                    }
                    // Tx nodes on zone-a log nodes (they share one zone), in
                    // both orders, padded with node groups whose tx node runs
                    // no log server: as many as log groups, and one more, as
                    // after adding a node group.
                    std::vector<std::vector<uint32_t>> tx_variants{{}};
                    for (bool reverse : {false, true})
                    {
                        std::vector<uint32_t> order = zone_a;
                        if (reverse)
                        {
                            std::reverse(order.begin(), order.end());
                        }
                        for (uint32_t size : {in_effect, in_effect + 1})
                        {
                            std::vector<uint32_t> tx(size, UINT32_MAX);
                            for (uint32_t i = 0; i < size && i < order.size();
                                 ++i)
                            {
                                tx[i] = order[i];
                            }
                            tx_variants.push_back(tx);
                        }
                    }
                    // Step 2 applies when transactions are routed by node
                    // group, however many node groups there are.
                    std::vector<std::pair<std::vector<uint32_t>, bool>> cases;
                    for (const std::vector<uint32_t> &tx : tx_variants)
                    {
                        cases.emplace_back(tx, false);
                        cases.emplace_back(tx, true);
                    }
                    for (const auto &[tx_log_nodes, prefer] : cases)
                    {
                        CAPTURE(
                            nodes, replicas, count, mask, tx_log_nodes, prefer);
                        auto groups = Placements(nodes,
                                                 replicas,
                                                 count,
                                                 zones,
                                                 "a",
                                                 tx_log_nodes,
                                                 prefer);
                        REQUIRE(groups.size() == in_effect);
                        std::vector<size_t> led(nodes, 0);
                        std::vector<bool> led_by_tx_node(nodes, false);
                        for (uint32_t g = 0; g < groups.size(); ++g)
                        {
                            const auto &group = groups[g];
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
                                has_zone_node =
                                    has_zone_node || zones[n] == "a";
                            }
                            const uint32_t tx_node = g < tx_log_nodes.size()
                                                         ? tx_log_nodes[g]
                                                         : UINT32_MAX;
                            const bool tx_node_in_group =
                                std::find(group.nodes.begin(),
                                          group.nodes.end(),
                                          tx_node) != group.nodes.end();
                            if (!has_zone_node)
                            {
                                CHECK(leader == group.start_node);
                            }
                            else if (prefer && tx_node_in_group)
                            {
                                CHECK(leader == tx_node);
                                led_by_tx_node[tx_node] = true;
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
                        // Step 3: an in-zone start node leads its group
                        // unless step 2 chose another leader for it, or chose
                        // the start node for another group.
                        for (uint32_t g = 0; g < groups.size(); ++g)
                        {
                            const auto &group = groups[g];
                            if (zones[group.start_node] == "a" &&
                                !led_by_tx_node[group.start_node] &&
                                group.nodes.front() != group.start_node)
                            {
                                CHECK(prefer);
                                CHECK(group.nodes.front() == tx_log_nodes[g]);
                            }
                        }
                        CHECK(*std::max_element(led.begin(), led.end()) ==
                              BruteForceMaxLoad(groups,
                                                zones,
                                                "a",
                                                prefer
                                                    ? tx_log_nodes
                                                    : std::vector<uint32_t>{}));
                    }
                }
            }
        }
    }
}

TEST_CASE("Tx nodes lead their node group's log group", "[LogGroupLayout]")
{
    // By default group g does not serve node group g, and the start nodes
    // lead, also with as many log groups as node groups. Four nodes and four
    // node groups: lg1 = (3,0,1) is led by node 3, although tx node 1 runs
    // node 1.
    auto kept = Placements(4, 3, 0, {}, "", {0, 1, 2, 3});
    CHECK(kept[0].nodes == std::vector<uint32_t>{0, 1, 2});
    CHECK(kept[1].nodes == std::vector<uint32_t>{3, 0, 1});
    auto kept_ring = Placements(6, 3, 6, {}, "", {1, 2, 3, 4, 5, 0});
    for (uint32_t g = 0; g < 6; ++g)
    {
        CHECK(kept_ring[g].nodes.front() == g);
    }

    // Routed by node group, the ring with tx node i on log node i+1: group
    // i = (i, i+1, i+2) is led by node i+1.
    auto shifted = Placements(6, 3, 6, {}, "", {1, 2, 3, 4, 5, 0}, true);
    for (uint32_t g = 0; g < 6; ++g)
    {
        CHECK(shifted[g].nodes.front() == (g + 1) % 6);
    }
    // A seventh node group, added later on a tx node without a log server,
    // changes no leader.
    auto scaled =
        Placements(6, 3, 6, {}, "", {1, 2, 3, 4, 5, 0, UINT32_MAX}, true);
    for (uint32_t g = 0; g < 6; ++g)
    {
        CHECK(scaled[g].nodes == shifted[g].nodes);
    }

    // The multi-zone deployment: tx nodes T0-T2 in zone a run log servers;
    // log-only nodes in zones b and c. Listed T0,B0,C0,T1,B1,C1,T2,B2,C2,
    // each group is one node per zone, and with no leader zone named it is
    // the tx nodes' zone.
    const std::vector<std::string> zones{
        "a", "b", "c", "a", "b", "c", "a", "b", "c"};
    auto multi_zone = Placements(9, 3, 3, zones, "", {0, 3, 6}, true);
    CHECK(multi_zone[0].nodes == std::vector<uint32_t>{0, 1, 2});
    CHECK(multi_zone[1].nodes == std::vector<uint32_t>{3, 4, 5});
    CHECK(multi_zone[2].nodes == std::vector<uint32_t>{6, 7, 8});
    // Listed so that a tx node is not a group's start node, the group's tx
    // node still leads: B0,T0,C0,...
    const std::vector<std::string> zones_shifted{
        "b", "a", "c", "b", "a", "c", "b", "a", "c"};
    auto tx_led = Placements(9, 3, 3, zones_shifted, "", {1, 4, 7}, true);
    CHECK(tx_led[0].nodes == std::vector<uint32_t>{1, 0, 2});
    CHECK(tx_led[1].nodes == std::vector<uint32_t>{4, 3, 5});
    CHECK(tx_led[2].nodes == std::vector<uint32_t>{7, 6, 8});

    // A named leader zone wins over the tx nodes' zone, with a warning.
    auto named = Placements(9, 3, 3, zones, "b", {0, 3, 6}, true);
    CHECK(named[0].nodes.front() == 1);
    std::vector<txlog::LogGroupPlacement> groups;
    std::string warning;
    CHECK(txlog::ComputeLogGroupLayout(
              9, 3, 3, zones, "b", {0, 3, 6}, true, &groups, &warning)
              .empty());
    CHECK_FALSE(warning.empty());
    CHECK(txlog::ComputeLogGroupLayout(
              9, 3, 3, zones, "a", {0, 3, 6}, true, &groups, &warning)
              .empty());
    CHECK(warning.empty());

    // Tx nodes in two zones are refused, leader zone named or not; zones
    // without tx nodes or a leader zone change nothing.
    CHECK_FALSE(LayoutError(3, {"a", "b", "c"}, "", {0, 1}).empty());
    CHECK_FALSE(LayoutError(3, {"a", "b", "c"}, "a", {0, 1}).empty());
    CHECK(LayoutError(3, {"a", "b", "c"}, "", {}).empty());
    CHECK(LayoutError(3, {"a", "b", "c"}, "", {0, UINT32_MAX}).empty());
}

TEST_CASE("A log node list drops blanks and refuses bad entries",
          "[LogGroupLayout]")
{
    std::vector<std::string> ips;
    std::vector<uint16_t> ports;
    const std::vector<std::string> hosts{"10.0.0.1", "node-2", "10.0.0.3"};
    const std::vector<uint16_t> numbers{9000, 9001, 9002};
    for (const char *list : {"10.0.0.1:9000,node-2:9001,10.0.0.3:9002",
                             " 10.0.0.1:9000, node-2:9001 ,\t10.0.0.3:9002 ",
                             "10.0.0.1 : 9000,node-2: 9001,,10.0.0.3:9002,"})
    {
        CAPTURE(list);
        CHECK(txlog::LogUtil::ParseLogNodes(list, &ips, &ports).empty());
        CHECK(ips == hosts);
        CHECK(ports == numbers);
    }
    for (const char *empty : {"", "  ", ","})
    {
        CAPTURE(empty);
        CHECK(txlog::LogUtil::ParseLogNodes(empty, &ips, &ports).empty());
        CHECK(ips.empty());
    }
    // A dropped entry would shift the ids of the nodes after it.
    for (const char *bad : {"a:1,b",
                            "a:1,b:",
                            "a:1,:2",
                            "a:1,b:x",
                            "a:1,b:0",
                            "a:1,b:65536",
                            "a:1,b:2c"})
    {
        CAPTURE(bad);
        CHECK_FALSE(txlog::LogUtil::ParseLogNodes(bad, &ips, &ports).empty());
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

TEST_CASE("Tx number fields ignore the log group 0 pin", "[LogGroupLayout]")
{
    // Node group 5, core 3, identity 7.
    const uint64_t plain = (uint64_t{(5u << 10) | 3u} << 32) | 7u;
    const uint64_t pinned = plain | txservice::kTxNumberPinnedToLogGroup0;
    CHECK_FALSE(txservice::TxNumberPinnedToLogGroup0(plain));
    CHECK(txservice::TxNumberPinnedToLogGroup0(pinned));
    for (uint64_t txn : {plain, pinned})
    {
        CHECK(txservice::TxNumberNodeGroup(txn) == 5);
        CHECK(txservice::TxNumberGlobalCoreId(txn) == ((5u << 10) | 3u));
        CHECK(txservice::GlobalCoreIdNodeGroup(
                  static_cast<uint32_t>(txn >> 32)) == 5);
    }
    // The largest node group id still decodes.
    const uint64_t top_ng = uint64_t{(1u << 21) - 1} << 42;
    CHECK(txservice::TxNumberNodeGroup(top_ng |
                                       txservice::kTxNumberPinnedToLogGroup0) ==
          (1u << 21) - 1);
}

TEST_CASE("Identities compare across the wraparound", "[LogGroupLayout]")
{
    using txservice::TxIdentityNotBefore;
    CHECK(TxIdentityNotBefore(101, 100));
    CHECK_FALSE(TxIdentityNotBefore(100, 101));
    CHECK(TxIdentityNotBefore(0, 4294967295u));
    CHECK_FALSE(TxIdentityNotBefore(4294967295u, 0));
    CHECK(TxIdentityNotBefore(7, 7));
    // Less than half the range ahead is later; more is earlier.
    CHECK(TxIdentityNotBefore(2147483646u, 0));
    CHECK_FALSE(TxIdentityNotBefore(2147483647u, 0));
}

TEST_CASE("The agent maps a transaction number to one log group",
          "[LogGroupLayout]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    FLAGS_txlog_group_count = 3;
    std::vector<std::string> ips(3, "127.0.0.1");
    std::vector<uint16_t> ports = {1, 2, 3};
    txlog::LogAgent agent;
    agent.Init(ips, ports, 5, 3);

    for (uint64_t txn : {uint64_t{0},
                         uint64_t{1},
                         uint64_t{2},
                         (uint64_t{7} << 42) | 11,
                         (uint64_t{2} << 42) | (uint64_t{3} << 32) | 4})
    {
        CAPTURE(txn);
        // Unpinned: the group at index number % count.
        CHECK(agent.LogGroupIdOfTx(txn) == agent.LogGroupId(txn % 3));
        // Pinned: log group 0, the lowest id (5 here), whatever the number.
        CHECK(agent.LogGroupIdOfTx(txn |
                                   txservice::kTxNumberPinnedToLogGroup0) == 5);
    }
}

TEST_CASE("Tx node addresses reach the generated group configs",
          "[LogGroupLayout]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    FLAGS_txlog_group_count = 3;
    FLAGS_txlog_route_by_node_group = true;
    // Node group 0's tx node runs log node 1, node group 1's log node 2 and
    // node group 2's log node 0.
    NodeGroupLogAddresses addresses({2, 3, 1});

    std::vector<std::string> ips(3, "127.0.0.1");
    std::vector<uint16_t> ports = {1, 2, 3};
    CHECK(txlog::LogUtil::TxLogNodes(ips, ports) ==
          std::vector<uint32_t>{1, 2, 0});
    // And the other way round.
    CHECK(txlog::LogUtil::NodeGroupOfLogNode("127.0.0.1", 1) == 2);
    CHECK(txlog::LogUtil::NodeGroupOfLogNode("127.0.0.1", 2) == 0);
    CHECK(txlog::LogUtil::NodeGroupOfLogNode("127.0.0.1", 4) == UINT32_MAX);
    CHECK(txlog::LogUtil::NodeGroupOfLogNode("127.0.0.2", 1) == UINT32_MAX);
    auto config = txlog::LogUtil::GenerateLogRaftGroupConfig(ips, ports, 0, 3);
    REQUIRE(config.first.size() == 3);
    // Ring group 0 is (0,1,2); tx node 0's log node 1 leads it.
    CHECK(config.first.at(0).group_conf_ ==
          "127.0.0.1:2:0,127.0.0.1:1:0,127.0.0.1:3:0");
    CHECK(config.first.at(1).group_nodes_.front() == 2);
    CHECK(config.first.at(2).group_nodes_.front() == 0);
}

TEST_CASE("The setting alone decides how the agent routes a transaction",
          "[LogGroupLayout]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    FLAGS_txlog_group_count = 3;
    std::vector<std::string> ips(3, "127.0.0.1");
    std::vector<uint16_t> ports = {1, 2, 3};
    /** A number coordinated by a node group. */
    auto txn_of = [](uint64_t ng, uint64_t identity)
    { return (ng << 42) | (uint64_t{1} << 32) | identity; };

    // Three tx nodes that each lead a log group; the same cluster after a
    // fourth was added, which has no log server; no known tx node. A running
    // node keeps the first view while an added node starts with the second,
    // so both must route every transaction alike.
    const std::vector<std::vector<uint16_t>> views{{1, 2, 3}, {1, 2, 3, 0}, {}};

    SECTION("By default, the transaction number modulo the group count")
    {
        for (const std::vector<uint16_t> &view : views)
        {
            NodeGroupLogAddresses addresses(view);
            txlog::LogAgent agent;
            agent.Init(ips, ports, 0, 3);
            for (uint64_t ng = 0; ng < 5; ++ng)
            {
                for (uint64_t identity = 0; identity < 4; ++identity)
                {
                    const uint64_t txn = txn_of(ng, identity);
                    CAPTURE(view, ng, identity);
                    CHECK(agent.LogGroupIdOfTx(txn) ==
                          agent.LogGroupId(txn % 3));
                }
                // A node group's transactions spread over every group.
                CHECK_FALSE(agent.LogGroupIdOfNodeGroup(ng).has_value());
            }
        }
    }

    SECTION("Routed by node group, the node group modulo the group count")
    {
        FLAGS_txlog_route_by_node_group = true;
        for (const std::vector<uint16_t> &view : views)
        {
            NodeGroupLogAddresses addresses(view);
            txlog::LogAgent agent;
            agent.Init(ips, ports, 0, 3);
            for (uint64_t ng = 0; ng < 5; ++ng)
            {
                for (uint64_t identity = 0; identity < 4; ++identity)
                {
                    const uint64_t txn = txn_of(ng, identity);
                    CAPTURE(view, ng, identity);
                    CHECK(agent.LogGroupIdOfTx(txn) == ng % 3);
                    CHECK(agent.LogGroupIdOfTx(
                              txn | txservice::kTxNumberPinnedToLogGroup0) ==
                          0);
                }
                CHECK(agent.LogGroupIdOfNodeGroup(ng) ==
                      std::optional<uint32_t>(ng % 3));
            }
        }
    }
}
