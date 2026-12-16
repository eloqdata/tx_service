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
 * @brief The roles of cc node group members (NodeConfig::role_), in clusters
 * with standbys: assigned from the config, given back by every stored form,
 * which holds a candidate flag only, and kept up by scaling. Also the cluster
 * scale log, which must hold every member's address, and the transaction
 * numbers of a standby that takes over a node group whose id is not its own.
 */
#include <unistd.h>

#include <array>
#include <atomic>
#include <catch2/catch_all.hpp>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <string>
#include <tuple>
#include <unordered_map>
#include <utility>
#include <vector>

// The scaling functions compute from the Sharder's current config, which only
// a running node sets, and a shard's next transaction number is private.
// These headers also replace Catch2's CHECK with glog's: use REQUIRE.
#define protected public
#define private public
#include "cc/cc_shard.h"
#include "cc/local_cc_shards.h"
#include "cluster_config_record.h"
#include "cluster_scale_log.h"
#include "fault/cc_node.h"
#include "sharder.h"
#include "util.h"
#undef private
#undef protected

namespace txservice
{
namespace
{
using NgConfigs = std::unordered_map<NodeGroupId, std::vector<NodeConfig>>;
/** Node id, host, port and role: all there is to a member. */
using Member = std::tuple<NodeId, std::string, uint16_t, NodeRole>;

constexpr NodeRole kLeader = NodeRole::PreferredLeader;
constexpr NodeRole kStandby = NodeRole::Standby;
constexpr NodeRole kVoter = NodeRole::Voter;

/**
 * @brief The members of each node group, in order, as comparable values.
 * @param ng_configs The config.
 * @return The members by node group id.
 */
std::map<NodeGroupId, std::vector<Member>> Members(const NgConfigs &ng_configs)
{
    std::map<NodeGroupId, std::vector<Member>> members;
    for (const auto &[ng_id, nodes] : ng_configs)
    {
        std::vector<Member> &group = members.try_emplace(ng_id).first->second;
        for (const NodeConfig &node : nodes)
        {
            group.emplace_back(
                node.node_id_, node.host_name_, node.port_, node.role_);
        }
    }
    return members;
}

/**
 * @brief Tx nodes a, b and c with one standby each: node ids 0-2 and 3-5.
 * @return The config, with each node group's third member taken from the
 * next.
 */
NgConfigs ThreeTxNodesWithStandbys()
{
    NgConfigs ng_configs;
    REQUIRE(ParseNgConfig(
        "a:10,b:20,c:30", "a1:40,b1:50,c1:60", "", ng_configs, 3));
    return ng_configs;
}

/** Gives the Sharder a current cluster config for one test. */
struct CurrentConfig
{
    /**
     * @brief Sets the config.
     * @param ng_configs The members of each node group.
     */
    explicit CurrentConfig(const NgConfigs &ng_configs)
    {
        ClusterConfig &config = Sharder::Instance().cluster_config_;
        config.ng_configs_ = ng_configs;
        config.nodes_configs_ =
            std::make_shared<std::unordered_map<uint32_t, NodeConfig>>();
        ExtractNodesConfigs(ng_configs, *config.nodes_configs_);
        Sharder::Instance().rep_group_cnt_ = 3;
    }

    ~CurrentConfig()
    {
        ClusterConfig &config = Sharder::Instance().cluster_config_;
        config.ng_configs_.clear();
        config.nodes_configs_ = nullptr;
    }
};

/** A LocalCcShards with two shards and no services. */
struct ShardsFixture
{
    ShardsFixture()
        : shards(3,
                 0,
                 config,
                 factories,
                 nullptr,
                 &ng_configs,
                 1,
                 nullptr,
                 nullptr,
                 false)
    {
    }

    /** The least configuration LocalCcShards reads. */
    const std::map<std::string, uint32_t> config{
        {"core_num", 2},
        {"node_memory_limit_mb", 1024},
        {"range_slice_memory_limit_percent", 1},
        {"realtime_sampling", 0},
        {"range_split_worker_num", 1},
        {"enable_shard_heap_defragment", 0}};
    CatalogFactory *factories[NUM_EXTERNAL_ENGINES]{};  ///< No engine.
    NgConfigs ng_configs{ThreeTxNodesWithStandbys()};   ///< The cluster.
    LocalCcShards shards;  ///< The shards of node 3, standby a1.
};
}  // namespace

TEST_CASE("The config gives every member a role", "[NodeRole]")
{
    // The third member is the next tx node, only a voter there.
    REQUIRE(
        Members(ThreeTxNodesWithStandbys()) ==
        std::map<NodeGroupId, std::vector<Member>>{{0,
                                                    {{0, "a", 10, kLeader},
                                                     {3, "a1", 40, kStandby},
                                                     {1, "b", 20, kVoter}}},
                                                   {1,
                                                    {{1, "b", 20, kLeader},
                                                     {4, "b1", 50, kStandby},
                                                     {2, "c", 30, kVoter}}},
                                                   {2,
                                                    {{2, "c", 30, kLeader},
                                                     {5, "c1", 60, kStandby},
                                                     {0, "a", 10, kVoter}}}});

    // Two standbys, and a voter-only node.
    NgConfigs single;
    REQUIRE(ParseNgConfig("a:10", "a1:20|a2:30", "v:40", single, 3));
    REQUIRE(Members(single) == std::map<NodeGroupId, std::vector<Member>>{
                                   {0,
                                    {{0, "a", 10, kLeader},
                                     {1, "a1", 20, kStandby},
                                     {2, "a2", 30, kStandby},
                                     {3, "v", 40, kVoter}}}});

    REQUIRE(NodeConfig(0, "a", 1, kLeader).IsCandidate());
    REQUIRE(NodeConfig(0, "a", 1, kStandby).IsCandidate());
    REQUIRE_FALSE(NodeConfig(0, "a", 1).IsCandidate());
}

TEST_CASE("A cluster config file gives the roles back", "[NodeRole]")
{
    std::string path = (std::filesystem::temp_directory_path() /
                        ("node_role_test_" + std::to_string(getpid()) + ".cnf"))
                           .string();
    {
        // Node group 0 lost tx node a: standby a1, after a voter, is its
        // first candidate. The candidate flags are all the file holds.
        std::ofstream file(path);
        file << "2\n"
             << "0 1 b 20 0 3 a1 40 1 6 a2 70 1 \n"
             << "1 1 b 20 1 4 b1 50 1 3 a1 40 0 \n"
             << "7\n";
    }
    NgConfigs ng_configs;
    uint64_t version = 0;
    REQUIRE(ReadClusterConfigFile(path, ng_configs, version));
    std::filesystem::remove(path);
    REQUIRE(version == 7);
    REQUIRE(Members(ng_configs) == std::map<NodeGroupId, std::vector<Member>>{
                                       {0,
                                        {{1, "b", 20, kVoter},
                                         {3, "a1", 40, kLeader},
                                         {6, "a2", 70, kStandby}}},
                                       {1,
                                        {{1, "b", 20, kLeader},
                                         {4, "b1", 50, kStandby},
                                         {3, "a1", 40, kVoter}}}});
}

TEST_CASE("The cluster config record gives the roles back", "[NodeRole]")
{
    const NgConfigs ng_configs = ThreeTxNodesWithStandbys();
    ClusterConfigRecord record;
    record.SetVersion(5);
    record.SetNodeGroupConfigs(&ng_configs);
    std::string bytes;
    record.Serialize(bytes);

    ClusterConfigRecord decoded;
    size_t offset = 0;
    decoded.Deserialize(bytes.data(), offset);
    REQUIRE(offset == bytes.size());
    REQUIRE(Members(decoded.GetNodeGroupConfigs()) == Members(ng_configs));
}

TEST_CASE("Adding a tx node to a cluster with standbys", "[NodeRole]")
{
    const NgConfigs current = ThreeTxNodesWithStandbys();
    CurrentConfig config(current);
    const NgConfigs scaled =
        Sharder::Instance().AddNodeGroupToCluster({{"d", 70}});

    // The existing groups do not change.
    std::map<NodeGroupId, std::vector<Member>> members = Members(scaled);
    REQUIRE(members.size() == 4);
    const auto before = Members(current);
    for (NodeGroupId ng = 0; ng < 3; ++ng)
    {
        REQUIRE(members.at(ng) == before.at(ng));
    }
    // The standbys took node ids 3-5, so node group 3's tx node is node 6,
    // and its other members are voters, whatever they are elsewhere.
    const std::vector<Member> &added = members.at(3);
    REQUIRE(added.size() == 3);
    REQUIRE(added.at(0) == Member{6, "d", 70, kLeader});
    REQUIRE(std::get<NodeRole>(added.at(1)) == kVoter);
    REQUIRE(std::get<NodeRole>(added.at(2)) == kVoter);

    SECTION("The scale log holds every member's address")
    {
        ::txlog::ClusterScaleOpMessage record;
        WriteClusterConfig(scaled, record);
        REQUIRE(record.new_ng_configs_size() == 4);
        REQUIRE(record.node_configs_size() == 7);  // a-d, a1, b1, c1; once each
        REQUIRE(Members(ReadClusterConfig(record)) == members);
    }

    SECTION("A record without the standbys' addresses keeps their ids")
    {
        // As binaries before this wrote it: each group's first member only.
        ::txlog::ClusterScaleOpMessage record;
        WriteClusterConfig(scaled, record);
        record.clear_node_configs();
        for (const auto &[ng_id, nodes] : scaled)
        {
            ::txlog::NodeConfig *node = record.add_node_configs();
            node->set_node_id(nodes.front().node_id_);
            node->set_host_name(nodes.front().host_name_);
            node->set_port(nodes.front().port_);
        }
        const auto read = Members(ReadClusterConfig(record));
        REQUIRE(read.at(0) == std::vector<Member>{{0, "a", 10, kLeader},
                                                  {3, "", 0, kStandby},
                                                  {1, "b", 20, kVoter}});
    }
}

TEST_CASE("Removing a tx node promotes its first standby", "[NodeRole]")
{
    CurrentConfig config(ThreeTxNodesWithStandbys());
    auto members =
        Members(Sharder::Instance().RemoveNodeFromCluster({{"a", 10}}));
    REQUIRE(members.size() == 3);
    const std::vector<Member> &group = members.at(0);
    REQUIRE(group.size() == 3);
    REQUIRE(group.at(0) == Member{3, "a1", 40, kLeader});
    REQUIRE(group.at(1) == Member{1, "b", 20, kVoter});
    REQUIRE(std::get<NodeRole>(group.at(2)) == kVoter);
    // Node group 2 lost its voter a and keeps its tx node.
    REQUIRE(members.at(2).at(0) == Member{2, "c", 30, kLeader});
    REQUIRE(members.at(2).at(1) == Member{5, "c1", 60, kStandby});

    // Without its standby, node group 0 goes too.
    members = Members(
        Sharder::Instance().RemoveNodeFromCluster({{"a", 10}, {"a1", 40}}));
    REQUIRE(members.size() == 2);
    REQUIRE(members.count(0) == 0);
}

TEST_CASE("Peers added to a node group are standbys or voters", "[NodeRole]")
{
    CurrentConfig config(ThreeTxNodesWithStandbys());
    const auto members = Members(Sharder::Instance().AddNodeGroupPeersToCluster(
        0, {{"a2", 70}, {"v", 80}}, {true, false}));
    const std::vector<Member> &group = members.at(0);
    REQUIRE(group.size() == 5);
    REQUIRE(group.at(0) == Member{0, "a", 10, kLeader});
    REQUIRE(group.at(3) == Member{6, "a2", 70, kStandby});
    REQUIRE(group.at(4) == Member{7, "v", 80, kVoter});
}

TEST_CASE("A standby that takes over continues the transaction numbers",
          "[NodeRole]")
{
    // Node 3, standby a1, becomes the leader of node group 0, its native
    // node group, and of node group 1 too.
    ShardsFixture fixture;
    Sharder &sharder = Sharder::Instance();
    sharder.native_ng_ = 0;
    sharder.cc_nodes_init_.store(true);  // terms read as -1 before
    constexpr int64_t kTerm = 5;
    for (NodeGroupId ng : {0, 1})
    {
        sharder.SetLeaderTerm(ng, -1);
        sharder.SetCandidateTerm(ng, kTerm);
    }

    // One of two log groups finishes its replay, so recovery goes on. This
    // node's transactions carry its native node group's id: another group's
    // numbers do not matter.
    fault::CcNode other(1, 3, fixture.shards, 2);
    other.FinishLogGroupReplay(0, kTerm, 1000, 1);
    for (const auto &shard : fixture.shards.cc_shards_)
    {
        REQUIRE(shard->next_tx_ident_ == 0);
    }

    fault::CcNode native(0, 3, fixture.shards, 2);
    native.FinishLogGroupReplay(0, kTerm, 41, 1);
    for (const auto &shard : fixture.shards.cc_shards_)
    {
        REQUIRE(shard->next_tx_ident_ == 42);
    }

    for (NodeGroupId ng : {0, 1})
    {
        sharder.SetCandidateTerm(ng, -1);
    }
    sharder.cc_nodes_init_.store(false);
}
}  // namespace txservice
