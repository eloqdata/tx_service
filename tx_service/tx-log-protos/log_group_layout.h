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
 * @file log_group_layout.h
 * @brief Which log nodes replicate each log group, and which of them leads.
 *
 * Every log node and every tx node computes the layout on its own from the
 * same inputs: the log node list, the replica count R, the group count G,
 * optionally each node's availability zone and the zone leaders should run
 * in, and, in a tx process, which log nodes run inside tx processes and
 * whether transactions are routed by node group. Nothing is exchanged at
 * runtime, so these inputs must be identical on every process of a cluster and
 * must not change after it is created; node groups may be added. A standalone
 * log server knows no tx nodes; its own node list (with its start group id)
 * decides its groups and leaders, and must agree with the tx nodes' view. In
 * a list that mixes the two it therefore needs the zones and the leader zone
 * when zones are given, and, when transactions are routed by node group, a
 * list in which tx node g's log node is the start node of group g, so that its
 * step 3 picks the node step 2 picks in a tx process.
 *
 * Group g replicates the R consecutive nodes from its start node, wrapping past
 * the end of the list. With N nodes there are at least ceil(N / R) groups, so
 * that every node replicates one; a smaller G (and 0) means ceil(N / R):
 * - G = ceil(N / R): group g starts at node g * R, the layout clusters have
 *   always had (N = 4, R = 3 gives (0,1,2) and (3,0,1));
 * - G > ceil(N / R): group g starts at node floor(g * N / G), which spreads
 *   the starts evenly; G = N starts a group on every node (the ring layout).
 * Either way no two groups start on the same node, every node replicates at
 * least one group, and the number of groups a node replicates differs by at
 * most one between any two nodes.
 *
 * A group's first node is its designated (preferred) leader: braft's election
 * and the log service's leader transfer bring leadership back to it. The
 * candidates of group g are its nodes in the leader zone, or all its nodes
 * without one; tx node g is the leader of node group g. Group g is led by
 * 1. its start node, if it has no candidate;
 * 2. else the log node in tx node g's process, if that node is a candidate;
 * 3. else its start node, if that is a candidate not chosen in step 2;
 * 4. else one of its candidates, chosen so that the largest number of groups
 *    one node leads, counting steps 2 and 3, is as small as it can be (ties
 *    to the lower node index).
 * Step 2 applies only when transactions are routed by node group
 * (--txlog_route_by_node_group): only then does group g serve node group g.
 * By default every node group writes to every log group, so step 2 would gain
 * nothing; without zones the start node then leads, as it always has.
 *
 * Zones assume that the tx nodes run in one zone, with the log groups'
 * leaders in that zone and their followers in others. When zones are given,
 * the log nodes in tx processes must therefore share one zone, and the leader
 * zone defaults to it. --txlog_leader_zone overrides it (a warning when it
 * differs); a separate log service, with no log node in a tx process, and a
 * standalone log server in a mixed list must name it.
 *
 * Kept free of brpc, braft and gflags so the rules can be tested on their own.
 */
#pragma once

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

namespace txlog
{
/** @brief Where one log group's replicas run. */
struct LogGroupPlacement
{
    uint32_t start_node{0};  ///< First node of the group's run of nodes.
    /**
     * The group's nodes: its designated leader first, then the others in run
     * order (from the start node on, wrapping).
     */
    std::vector<uint32_t> nodes;
    /**
     * The group's nodes that are in the leader zone, in node order; empty if
     * the cluster has no leader zone.
     */
    std::vector<uint32_t> leader_zone_nodes;
};

/**
 * @brief Splits a comma-separated zone list and trims blanks around entries.
 *
 * @param zones The zone setting, e.g. "az1, az2,az3".
 * @return The entries in order; an empty or blank setting gives no entries.
 */
inline std::vector<std::string> SplitLogNodeZones(const std::string &zones)
{
    std::vector<std::string> entries;
    if (zones.find_first_not_of(" \t") == std::string::npos)
    {
        return entries;
    }
    size_t begin = 0;
    while (true)
    {
        const size_t end = zones.find(',', begin);
        std::string entry = zones.substr(
            begin, end == std::string::npos ? std::string::npos : end - begin);
        const size_t first = entry.find_first_not_of(" \t");
        const size_t last = entry.find_last_not_of(" \t");
        entries.push_back(first == std::string::npos
                              ? std::string()
                              : entry.substr(first, last - first + 1));
        if (end == std::string::npos)
        {
            break;
        }
        begin = end + 1;
    }
    return entries;
}

namespace detail
{
/**
 * @brief Tries to give a group a leader in the leader zone, moving other
 * groups' leaders along augmenting paths (Kuhn's matching) when needed.
 *
 * @param group The group to place.
 * @param candidates Leader candidates of each group, by node index.
 * @param capacity Groups each node may still lead within the current cap.
 * @param[in,out] led_by_node Groups this pass assigned to each node.
 * @param[in,out] visited Nodes already tried on this augmenting path.
 * @return true if the group got a leader.
 */
inline bool AssignLeader(uint32_t group,
                         const std::vector<std::vector<uint32_t>> &candidates,
                         const std::vector<size_t> &capacity,
                         std::vector<std::vector<uint32_t>> &led_by_node,
                         std::vector<bool> &visited)
{
    for (uint32_t node : candidates[group])
    {
        if (visited[node])
        {
            continue;
        }
        visited[node] = true;
        if (led_by_node[node].size() < capacity[node])
        {
            led_by_node[node].push_back(group);
            return true;
        }
        // The node is full: free one of its slots by moving a group it leads
        // to another of that group's candidates.
        for (size_t slot = 0; slot < led_by_node[node].size(); ++slot)
        {
            const uint32_t other = led_by_node[node][slot];
            if (AssignLeader(other, candidates, capacity, led_by_node, visited))
            {
                led_by_node[node][slot] = group;
                return true;
            }
        }
    }
    return false;
}
}  // namespace detail

/**
 * @brief Computes the log groups' nodes and designated leaders.
 *
 * See the file comment for the rules.
 *
 * @param node_count Number of log nodes (N), identified 0..N-1 by list order.
 * @param replica_num Replicas per group (R), 1..N.
 * @param group_count Number of groups (G), at most N; below ceil(N / R),
 * including 0, it means ceil(N / R).
 * @param node_zones Each node's zone in node order, or empty for no zones.
 * @param leader_zone_setting The zone leaders should run in, or empty to
 * derive it from the tx nodes' zone (or for none).
 * @param tx_log_nodes For each node group (index), the log node in its tx
 * node's process, or UINT32_MAX if that process runs none; empty outside a tx
 * process.
 * @param route_by_node_group Whether node group g's transactions log to group
 * g (modulo the group count), so that tx node g's log node should lead it.
 * @param[out] groups Receives the groups in order; its size is the group
 * count in effect.
 * @param[out] warning If not null, receives a warning for a valid but
 * questionable setting; empty if there is none.
 * @return An error message; empty on success.
 */
inline std::string ComputeLogGroupLayout(
    uint32_t node_count,
    uint32_t replica_num,
    uint32_t group_count,
    const std::vector<std::string> &node_zones,
    const std::string &leader_zone_setting,
    const std::vector<uint32_t> &tx_log_nodes,
    bool route_by_node_group,
    std::vector<LogGroupPlacement> *groups,
    std::string *warning = nullptr)
{
    groups->clear();
    if (warning != nullptr)
    {
        warning->clear();
    }
    if (node_count == 0)
    {
        return "";
    }
    if (replica_num == 0 || replica_num > node_count)
    {
        return "the replica count " + std::to_string(replica_num) +
               " must be between 1 and the log node count " +
               std::to_string(node_count);
    }
    const uint32_t default_count = (node_count + replica_num - 1) / replica_num;
    // Fewer groups would leave the nodes past the last run without any.
    const uint32_t count =
        group_count < default_count ? default_count : group_count;
    if (count > node_count)
    {
        return "the log group count " + std::to_string(count) +
               " exceeds the log node count " + std::to_string(node_count) +
               "; each group needs its own start node";
    }
    if (!node_zones.empty() && node_zones.size() != node_count)
    {
        return "the node zone list has " + std::to_string(node_zones.size()) +
               " entries, but there are " + std::to_string(node_count) +
               " log nodes; give one zone per log node, in log node order";
    }
    for (const std::string &zone : node_zones)
    {
        if (zone.empty())
        {
            return "the node zone list has an empty entry";
        }
    }
    for (uint32_t node : tx_log_nodes)
    {
        if (node != UINT32_MAX && node >= node_count)
        {
            return "a tx node's log node " + std::to_string(node) +
                   " is not in the log node list";
        }
    }
    // The zone of the log nodes in tx processes, which must share one.
    std::string tx_zone;
    if (!node_zones.empty())
    {
        for (uint32_t node : tx_log_nodes)
        {
            if (node == UINT32_MAX)
            {
                continue;
            }
            if (tx_zone.empty())
            {
                tx_zone = node_zones[node];
            }
            else if (node_zones[node] != tx_zone)
            {
                return "the log nodes in tx processes span zones " + tx_zone +
                       " and " + node_zones[node] +
                       "; zones assume all tx nodes run in one zone";
            }
        }
    }
    std::string leader_zone = leader_zone_setting;
    if (leader_zone.empty())
    {
        leader_zone = tx_zone;
    }
    else if (!tx_zone.empty() && leader_zone != tx_zone && warning != nullptr)
    {
        *warning = "the leader zone " + leader_zone +
                   " is not the tx nodes' zone " + tx_zone +
                   "; log group leaders run away from the tx nodes";
    }
    const bool by_zone = !leader_zone.empty();
    if (by_zone)
    {
        if (node_zones.empty())
        {
            return "a leader zone needs the zone of every log node";
        }
        bool zone_has_node = false;
        for (const std::string &zone : node_zones)
        {
            zone_has_node = zone_has_node || zone == leader_zone;
        }
        if (!zone_has_node)
        {
            return "no log node is in the leader zone " + leader_zone;
        }
    }

    // Each group's run of nodes, from its start node on.
    groups->resize(count);
    for (uint32_t g = 0; g < count; ++g)
    {
        LogGroupPlacement &group = (*groups)[g];
        group.start_node =
            count == default_count
                ? g * replica_num
                : static_cast<uint32_t>(static_cast<uint64_t>(g) * node_count /
                                        count);
        for (uint32_t i = 0; i < replica_num; ++i)
        {
            group.nodes.push_back((group.start_node + i) % node_count);
        }
    }
    // Steps 1-3 fix some leaders; step 4 places the rest under the smallest
    // cap on the groups one node leads that admits them all.
    std::vector<uint32_t> leader(count, UINT32_MAX);
    std::vector<size_t> preload(node_count, 0);
    std::vector<std::vector<uint32_t>> candidates(count);
    for (uint32_t g = 0; g < count; ++g)
    {
        for (uint32_t node : (*groups)[g].nodes)
        {
            if (!by_zone || node_zones[node] == leader_zone)
            {
                candidates[g].push_back(node);
            }
        }
        if (candidates[g].empty())
        {
            leader[g] = (*groups)[g].start_node;  // step 1
            continue;
        }
        const uint32_t tx_node =
            g < tx_log_nodes.size() ? tx_log_nodes[g] : UINT32_MAX;
        if (route_by_node_group &&
            std::find(candidates[g].begin(), candidates[g].end(), tx_node) !=
                candidates[g].end())
        {
            leader[g] = tx_node;  // step 2
            ++preload[tx_node];
        }
    }
    std::vector<uint32_t> pending;
    for (uint32_t g = 0; g < count; ++g)
    {
        if (leader[g] != UINT32_MAX)
        {
            continue;
        }
        const uint32_t start = (*groups)[g].start_node;
        if (preload[start] == 0 &&
            std::find(candidates[g].begin(), candidates[g].end(), start) !=
                candidates[g].end())
        {
            leader[g] = start;  // step 3
            ++preload[start];
        }
        else
        {
            pending.push_back(g);
        }
    }
    for (std::vector<uint32_t> &group_candidates : candidates)
    {
        // Lower node indexes first, so that ties go to them.
        std::sort(group_candidates.begin(), group_candidates.end());
    }
    for (size_t cap = 1; !pending.empty(); ++cap)
    {
        std::vector<size_t> capacity(node_count, 0);
        for (uint32_t node = 0; node < node_count; ++node)
        {
            capacity[node] = cap > preload[node] ? cap - preload[node] : 0;
        }
        std::vector<std::vector<uint32_t>> led_by_node(node_count);
        bool placed_all = true;
        for (uint32_t g : pending)
        {
            std::vector<bool> visited(node_count, false);
            if (!detail::AssignLeader(
                    g, candidates, capacity, led_by_node, visited))
            {
                placed_all = false;
                break;
            }
        }
        if (placed_all)
        {
            for (uint32_t node = 0; node < node_count; ++node)
            {
                for (uint32_t g : led_by_node[node])
                {
                    leader[g] = node;
                }
            }
            break;
        }
    }

    // Move each designated leader to the front, keeping the others in order.
    for (uint32_t g = 0; g < count; ++g)
    {
        LogGroupPlacement &group = (*groups)[g];
        std::vector<uint32_t> ordered{leader[g]};
        for (uint32_t node : group.nodes)
        {
            if (node != leader[g])
            {
                ordered.push_back(node);
            }
        }
        group.nodes = std::move(ordered);
        if (by_zone)
        {
            group.leader_zone_nodes = candidates[g];
        }
    }
    return "";
}
}  // namespace txlog
