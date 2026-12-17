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
 * numbers of a standby that takes over a node group whose id is not its own,
 * which log replay restores across the counter's wraparound.
 */
#include <unistd.h>

#include <algorithm>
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
#include "fault/log_replay_service.h"
#include "sharder.h"
#include "util.h"
#undef private
#undef protected

#include <gflags/gflags.h>

#include <optional>

#include "eloq_log_wrapper.h"
#include "tx_number.h"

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

/** The term in which a node group recovers. */
constexpr int64_t kTerm = 5;

/** A log group's id and its latest committed identity for a node group. */
using ReplayReport = std::pair<uint32_t, uint32_t>;

/**
 * Makes a node group this node's native one, and puts the Sharder state and
 * log agent back when the test ends.
 */
struct NativeNodeGroup
{
    /**
     * @brief Sets the native node group.
     * @param ng_id The node group this node leads or is a standby of.
     */
    explicit NativeNodeGroup(NodeGroupId ng_id)
    {
        Sharder &sharder = Sharder::Instance();
        sharder.native_ng_ = ng_id;
        sharder.cc_nodes_init_.store(true);  // terms read as -1 before
    }

    ~NativeNodeGroup()
    {
        Sharder &sharder = Sharder::Instance();
        for (NodeGroupId ng : {0, 1, 2})
        {
            sharder.SetLeaderTerm(ng, -1);
            sharder.SetCandidateTerm(ng, -1);
        }
        sharder.cc_nodes_init_.store(false);
        sharder.log_agent_.reset();
    }

    NativeNodeGroup(const NativeNodeGroup &) = delete;
    NativeNodeGroup &operator=(const NativeNodeGroup &) = delete;
};

/**
 * @brief Recovers a node group from the reports the log groups send at the
 * end of their replay.
 * @param shards The node's shards.
 * @param ng_id The recovering node group.
 * @param counter The identity every core would start its next transaction
 * with before the replay.
 * @param reports One report per log group, in arrival order.
 * @param resumed The transactions the replay resumes.
 * @return The identity every core starts its next transaction with.
 */
uint32_t Recover(LocalCcShards &shards,
                 NodeGroupId ng_id,
                 uint32_t counter,
                 const std::vector<ReplayReport> &reports,
                 const std::vector<TxNumber> &resumed = {})
{
    Sharder &sharder = Sharder::Instance();
    sharder.SetLeaderTerm(ng_id, -1);
    sharder.SetCandidateTerm(ng_id, kTerm);
    for (const auto &shard : shards.cc_shards_)
    {
        shard->next_tx_ident_ = counter;
    }
    fault::CcNode node(ng_id, 3, shards, static_cast<uint32_t>(reports.size()));
    node.CountResumedTxs(kTerm, resumed);
    for (const auto &[log_group_id, identity] : reports)
    {
        // Nothing changes until every log group has reported.
        REQUIRE(sharder.LeaderTerm(ng_id) == -1);
        REQUIRE(shards.cc_shards_.front()->next_tx_ident_ == counter);
        node.FinishLogGroupReplay(log_group_id, kTerm, identity, 1);
    }
    REQUIRE(sharder.LeaderTerm(ng_id) == kTerm);
    const uint32_t next = shards.cc_shards_.front()->next_tx_ident_;
    for (const auto &shard : shards.cc_shards_)
    {
        REQUIRE(shard->next_tx_ident_ == next);
    }
    return next;
}

/**
 * @brief The number of a pinned transaction on a node group's second core.
 * @param ng_id The coordinator's node group.
 * @param identity The transaction's identity.
 * @return The transaction number.
 */
TxNumber PinnedTx(NodeGroupId ng_id, uint32_t identity)
{
    return kTxNumberPinnedToLogGroup0 |
           static_cast<uint64_t>((ng_id << 10) | 1) << 32 | identity;
}

/**
 * @brief Gives the Sharder a log agent with three log groups that routes by
 * node group. The caller saves and sets the flags; NativeNodeGroup removes
 * the agent.
 */
void UseLogAgentRoutingByNodeGroup()
{
    std::vector<std::string> ips(3, "127.0.0.1");
    std::vector<uint16_t> ports = {1, 2, 3};
    auto agent = std::make_unique<EloqLogAgent>(3);
    agent->Init(ips, ports, 0);
    Sharder::Instance().log_agent_ = std::move(agent);
}

/**
 * @brief Recovers a node group from the same reports in every arrival
 * order, and checks that each order gives the same start.
 * @param shards The node's shards.
 * @param ng_id The recovering node group.
 * @param counter The identity every core would start its next transaction
 * with before the replay.
 * @param reports One report per log group.
 * @return The identity every core starts its next transaction with.
 */
uint32_t RecoverInEveryOrder(LocalCcShards &shards,
                             NodeGroupId ng_id,
                             uint32_t counter,
                             std::vector<ReplayReport> reports)
{
    std::sort(reports.begin(), reports.end());
    const uint32_t next = Recover(shards, ng_id, counter, reports);
    while (std::next_permutation(reports.begin(), reports.end()))
    {
        std::string order;
        for (const auto &[log_group_id, identity] : reports)
        {
            order += std::to_string(log_group_id) + ":" +
                     std::to_string(identity) + " ";
        }
        INFO("reports in arrival order: " << order);
        REQUIRE(Recover(shards, ng_id, counter, reports) == next);
    }
    return next;
}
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
    NativeNodeGroup native(0);

    // This node's transactions carry its native node group's id: another
    // group's numbers do not matter.
    REQUIRE(Recover(fixture.shards, 1, 0, {{0, 1000}, {1, 1000}}) == 0);
    REQUIRE(Recover(fixture.shards, 0, 0, {{0, 41}, {1, 40}}) == 42);
    // As a standby it ran transactions of its own, which never reach the
    // log. Their identities stay behind.
    REQUIRE(Recover(fixture.shards, 0, 10, {{0, 41}, {1, 40}}) == 42);
}

TEST_CASE("Log replay continues the transaction numbers across a wraparound",
          "[NodeRole]")
{
    ShardsFixture fixture;
    NativeNodeGroup native(0);

    // Without a log agent every log group counts, as under the hash rule.
    // 4294967295 is the latest, and the counter goes on at 0.
    REQUIRE(RecoverInEveryOrder(fixture.shards,
                                0,
                                4294967000u,
                                {{0, 4294967294u}, {1, 4294967295u}}) == 0);
    // Past the wraparound, the latest is the smaller number.
    REQUIRE(RecoverInEveryOrder(
                fixture.shards, 0, 4294967000u, {{0, 4294967295u}, {1, 2}}) ==
            3);
    // The node's counters are from an earlier term, and another leader went
    // past the wraparound meanwhile: they are behind and move forward.
    REQUIRE(Recover(fixture.shards, 0, 4294967000u, {{0, 1000}, {1, 999}}) ==
            1001);
}

TEST_CASE("Log replay never moves the transaction numbers back", "[NodeRole]")
{
    ShardsFixture fixture;
    NativeNodeGroup native(0);

    // The node leads its node group again. Last time it gave out identities up
    // to 1049 and committed up to 1000; read-only and aborted transactions
    // never reach the log. Its finished transactions still hold 1001 to 1049,
    // so it goes on at 1050.
    REQUIRE(RecoverInEveryOrder(
                fixture.shards, 0, 1050, {{0, 1000}, {1, 999}}) == 1050);
    // The same across the wraparound.
    REQUIRE(RecoverInEveryOrder(
                fixture.shards, 0, 5, {{0, 4294967290u}, {1, 4294967295u}}) ==
            5);
}

TEST_CASE("Routed by node group, only the own log group's report counts",
          "[NodeRole]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    FLAGS_txlog_group_count = 3;
    FLAGS_txlog_route_by_node_group = true;
    ShardsFixture fixture;

    SECTION("a node group on log group 1")
    {
        NativeNodeGroup native(1);
        UseLogAgentRoutingByNodeGroup();
        REQUIRE(Sharder::Instance().GetLogAgent()->LogGroupIdOfNodeGroup(1) ==
                std::optional<uint32_t>(1));
        // Log group 0's number is from the last scale-out, long ago. Log group
        // 2 never saw node group 1 and reports 0.
        REQUIRE(
            RecoverInEveryOrder(fixture.shards,
                                1,
                                2999999000u,
                                {{1, 3000000000u}, {0, 1500000000u}, {2, 0}}) ==
            3000000001u);
        // Node group 1 went past the wraparound since.
        REQUIRE(RecoverInEveryOrder(
                    fixture.shards,
                    1,
                    3000000001u,
                    {{1, 1000000u}, {0, 3500000000u}, {2, 0}}) == 1000001u);
        // Log group 0 never saw a pinned transaction. Its 0 compares as ahead
        // just before the wraparound.
        REQUIRE(RecoverInEveryOrder(fixture.shards,
                                    1,
                                    4294967000u,
                                    {{1, 4294967294u}, {0, 0}, {2, 0}}) ==
                4294967295u);
        // The newest transaction was a pinned one that has finished.
        REQUIRE(RecoverInEveryOrder(
                    fixture.shards, 1, 900, {{1, 1000}, {0, 1005}, {2, 0}}) ==
                1001);
    }
    SECTION("a node group on log group 0")
    {
        // Its latest transaction took identity 0 after the wraparound.
        NativeNodeGroup native(0);
        UseLogAgentRoutingByNodeGroup();
        REQUIRE(RecoverInEveryOrder(fixture.shards,
                                    0,
                                    4294967000u,
                                    {{0, 0}, {1, 4294967290u}, {2, 7}}) == 1);
    }
}

TEST_CASE("New transactions start after the ones replay resumes", "[NodeRole]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    FLAGS_txlog_group_count = 3;
    FLAGS_txlog_route_by_node_group = true;
    ShardsFixture fixture;
    NativeNodeGroup native(1);
    UseLogAgentRoutingByNodeGroup();

    // A scale and its migration transactions, newer than the log's latest.
    REQUIRE(
        Recover(fixture.shards,
                1,
                0,
                {{0, 1007}, {1, 1000}, {2, 0}},
                {PinnedTx(1, 1005), PinnedTx(1, 1007), PinnedTx(1, 1006)}) ==
        1008);
    // An older one changes nothing.
    REQUIRE(Recover(fixture.shards,
                    1,
                    0,
                    {{0, 900}, {1, 1000}, {2, 0}},
                    {PinnedTx(1, 900)}) == 1001);
    // Across the wraparound.
    REQUIRE(Recover(fixture.shards,
                    1,
                    4294967000u,
                    {{0, 3}, {1, 4294967294u}, {2, 0}},
                    {PinnedTx(1, 3)}) == 4);

    // A replay of an earlier term, and one of another node group than the
    // native one, count nothing.
    fault::CcNode node(1, 3, fixture.shards, 3);
    Sharder::Instance().SetCandidateTerm(1, kTerm);
    node.CountResumedTxs(kTerm - 1, {PinnedTx(1, 5)});
    REQUIRE_FALSE(node.replay_latest_txn_no_.has_value());
    fault::CcNode other(2, 3, fixture.shards, 3);
    Sharder::Instance().SetCandidateTerm(2, kTerm);
    other.CountResumedTxs(kTerm, {PinnedTx(2, 5)});
    REQUIRE_FALSE(other.replay_latest_txn_no_.has_value());
}

TEST_CASE("The pinned transactions a replay message resumes", "[NodeRole]")
{
    constexpr uint64_t kNow = 1800000000000000ULL;  // in microseconds
    using Txs = std::vector<TxNumber>;
    using Migration = ::txlog::NodeGroupMigrateMessage;

    ::txlog::ReplayMessage msg;
    msg.set_cc_node_group_id(1);
    REQUIRE(fault::ResumedPinnedTxs(msg, kNow).empty());

    SECTION("cluster scale and data migration")
    {
        // Node group 0 coordinates the scale; node groups 1 and 2 migrate.
        ::txlog::ClusterScaleOpMessage scale_op;
        auto &migrations =
            *scale_op.mutable_node_group_bucket_migrate_process();
        for (NodeGroupId ng : {1, 2})
        {
            Migration &migration = migrations.try_emplace(ng).first->second;
            migration.set_stage(Migration::Prepared);
            migration.add_migration_txns(PinnedTx(ng, 11));
            migration.add_migration_txns(PinnedTx(ng, 12));
        }
        ::txlog::ReplayClusterScaleMsg &scale =
            *msg.mutable_cluster_scale_op_msg();
        scale.set_txn(PinnedTx(0, 10));
        // However long ago it started: the log replays only unfinished ones.
        scale.set_commit_ts(1);
        scale.set_cluster_scale_op_blob(scale_op.SerializeAsString());

        REQUIRE(fault::ResumedPinnedTxs(msg, kNow) ==
                Txs{PinnedTx(1, 11), PinnedTx(1, 12)});
        msg.set_cc_node_group_id(0);
        REQUIRE(fault::ResumedPinnedTxs(msg, kNow) == Txs{PinnedTx(0, 10)});

        // Node group 1 has finished its migration, node group 2 not.
        migrations.at(1).set_stage(Migration::Cleaned);
        scale.set_cluster_scale_op_blob(scale_op.SerializeAsString());
        msg.set_cc_node_group_id(1);
        REQUIRE(fault::ResumedPinnedTxs(msg, kNow).empty());
        msg.set_cc_node_group_id(2);
        REQUIRE(fault::ResumedPinnedTxs(msg, kNow) ==
                Txs{PinnedTx(2, 11), PinnedTx(2, 12)});
    }
    SECTION("the cluster gate, for an hour")
    {
        const bool paused = GENERATE(true, false);
        ::txlog::ClusterGateLogMessage value;
        value.set_paused(paused);
        ::txlog::ReplayClusterGateMsg &gate = *msg.mutable_cluster_gate_msg();
        gate.set_txn(PinnedTx(1, 20));
        gate.set_cluster_gate_blob(value.SerializeAsString());

        gate.set_commit_ts(kNow - fault::kGateTxResumeWindowUs + 1);
        REQUIRE(fault::ResumedPinnedTxs(msg, kNow) == Txs{PinnedTx(1, 20)});
        // The coordinator's clock may be ahead of this node's.
        gate.set_commit_ts(kNow + 1000);
        REQUIRE(fault::ResumedPinnedTxs(msg, kNow) == Txs{PinnedTx(1, 20)});
        gate.set_commit_ts(kNow - fault::kGateTxResumeWindowUs);
        REQUIRE(fault::ResumedPinnedTxs(msg, kNow).empty());

        // Another node group coordinated it.
        gate.set_commit_ts(kNow);
        msg.set_cc_node_group_id(0);
        REQUIRE(fault::ResumedPinnedTxs(msg, kNow).empty());
    }
}
}  // namespace txservice
