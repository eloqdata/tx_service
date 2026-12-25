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
// clang-format off
// log_agent.h first: it includes braft and brpc in the order their logging
// setup needs, and include sorting would move it after Catch2.
#include "log_agent.h"
// clang-format on

#include <brpc/server.h>
#include <gflags/gflags.h>

#include <atomic>
#include <catch2/catch_all.hpp>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "log_util.h"
#include "rcu_domain.h"

/**
 * @file
 * Tests of the log agent's config, which readers use under RCU and which a
 * change of a log group's members replaces (LogAgent::UpdateLogGroupConfig).
 */

namespace
{
/**
 * @brief The addresses of log nodes on this host.
 * @param ports The nodes' ports.
 * @param[out] ips One "127.0.0.1" per port.
 * @param[out] port_list The ports.
 */
void LocalNodes(const std::vector<uint16_t> &ports,
                std::vector<std::string> *ips,
                std::vector<uint16_t> *port_list)
{
    ips->assign(ports.size(), "127.0.0.1");
    *port_list = ports;
}

/** A closure that counts how often it runs. */
struct CountingClosure : public ::google::protobuf::Closure
{
    /** @brief Counts the run. */
    void Run() override
    {
        ++runs_;
    }

    int runs_{0};  ///< How often Run() was called.
};

/** A log group that answers checkpoint timestamps with a fixed status. */
class CheckpointLogService : public txlog::LogService
{
public:
    void UpdateCheckpointTs(::google::protobuf::RpcController *,
                            const txlog::LogRequest *request,
                            txlog::LogResponse *response,
                            ::google::protobuf::Closure *done) override
    {
        brpc::ClosureGuard done_guard(done);
        last_ts_ = request->update_ckpt_ts_request().ckpt_timestamp();
        response->set_response_status(status_);
    }

    std::atomic<uint64_t> last_ts_{0};  ///< The last timestamp received.
    /** The status of every answer. */
    std::atomic<txlog::LogResponse::ResponseStatus> status_{
        txlog::LogResponse::Success};
};
}  // namespace

TEST_CASE("A checkpoint timestamp counts once every log group has recorded it",
          "[LogAgentConfig]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    // One node, one replica, per log group.
    FLAGS_txlog_group_count = 2;
    CheckpointLogService services[2];
    brpc::Server servers[2];
    std::vector<uint16_t> node_ports;
    for (int i = 0; i < 2; ++i)
    {
        REQUIRE(servers[i].AddService(&services[i],
                                      brpc::SERVER_DOESNT_OWN_SERVICE) == 0);
        REQUIRE(servers[i].Start("127.0.0.1:0", nullptr) == 0);
        node_ports.push_back(servers[i].listen_address().port);
    }
    std::vector<std::string> ips;
    std::vector<uint16_t> ports;
    LocalNodes(node_ports, &ips, &ports);
    {
        txlog::LogAgent agent;
        agent.Init(ips, ports, 0, 1);
        REQUIRE(agent.LogGroupCount() == 2);
        agent.UpdateLeaderCache(0, 0);
        agent.UpdateLeaderCache(1, 1);

        CHECK(agent.UpdateCheckpointTs(1, 5, 100));
        CHECK(services[0].last_ts_ == 100);
        CHECK(services[1].last_ts_ == 100);

        // A group that refuses it does not keep it from the others.
        services[0].status_ = txlog::LogResponse::Fail;
        CHECK_FALSE(agent.UpdateCheckpointTs(1, 5, 200));
        CHECK(services[1].last_ts_ == 200);
        services[0].status_ = txlog::LogResponse::Success;
        services[1].status_ = txlog::LogResponse::NotLeader;
        CHECK_FALSE(agent.UpdateCheckpointTs(1, 5, 300));

        services[1].status_ = txlog::LogResponse::Success;
        CHECK(agent.UpdateCheckpointTs(1, 5, 400));

        // A group that does not answer.
        servers[1].Stop(0);
        servers[1].Join();
        CHECK_FALSE(agent.UpdateCheckpointTs(1, 5, 500));
        CHECK(services[0].last_ts_ == 500);
    }
    servers[0].Stop(0);
    servers[0].Join();
    txservice::RcuBarrier();
}

TEST_CASE("The agent has no log group before Init", "[LogAgentConfig]")
{
    txlog::LogAgent agent;
    CHECK(agent.LogGroupCount() == 0);
    CHECK(agent.GetChannel(0) == nullptr);
    CHECK_FALSE(agent.LogNodeByAddress(0, "127.0.0.1:1").has_value());
}

TEST_CASE(
    "An update of a log group gives a node the channel it could not create "
    "before",
    "[LogAgentConfig]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    // Three nodes, three groups of two: group 0 has nodes 0 and 1, group 1
    // nodes 1 and 2.
    FLAGS_txlog_group_count = 3;
    std::vector<std::string> ips;
    std::vector<uint16_t> ports;
    LocalNodes({1, 2, 3}, &ips, &ports);
    {
        txlog::LogAgent agent;
        agent.Init(ips, ports, 0, 2);
        agent.UpdateLeaderCache(0, 1);
        agent.UpdateLeaderCache(1, 1);

        // Node 1 has no channel, as if creating it had failed.
        agent.TEST_DropChannel(1);
        REQUIRE(agent.GetChannel(0) == nullptr);
        REQUIRE(agent.GetChannel(1) == nullptr);

        // Group 0's members, unchanged.
        std::vector<std::string> member_ips;
        std::vector<uint16_t> member_ports;
        LocalNodes({1, 2}, &member_ips, &member_ports);
        REQUIRE(agent.UpdateLogGroupConfig(member_ips, member_ports, 0));

        CHECK(agent.GetChannel(0) != nullptr);
        CHECK(agent.TEST_LogGroupLeaderNode(0) == 1);
        // Group 1 lists node 1 too and uses the same channel.
        CHECK(agent.GetChannel(1) == agent.GetChannel(0));
        CHECK(agent.LogNodeByAddress(0, "127.0.0.1:1") == 0u);
    }
    txservice::RcuBarrier();
}

TEST_CASE("A call to a log group without a channel still runs its closure",
          "[LogAgentConfig]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    FLAGS_txlog_group_count = 3;
    std::vector<std::string> ips;
    std::vector<uint16_t> ports;
    LocalNodes({1, 2, 3}, &ips, &ports);
    {
        txlog::LogAgent agent;
        agent.Init(ips, ports, 0, 2);

        // Log group 99 does not exist, so it has no channel.
        SECTION("WriteLog")
        {
            brpc::Controller cntl;
            txlog::LogRequest request;
            txlog::LogResponse response;
            CountingClosure done;
            agent.WriteLog(99, &cntl, &request, &response, &done);
            CHECK(cntl.Failed());
            CHECK(done.runs_ == 1);
        }
        SECTION("CheckMigrationIsFinished")
        {
            brpc::Controller cntl;
            txlog::CheckMigrationIsFinishedRequest request;
            txlog::CheckMigrationIsFinishedResponse response;
            CountingClosure done;
            agent.CheckMigrationIsFinished(
                99, &cntl, &request, &response, &done);
            CHECK(cntl.Failed());
            CHECK(done.runs_ == 1);
        }
    }
    txservice::RcuBarrier();
}

TEST_CASE(
    "A change of a log group's members keeps the cached leaders and the nodes "
    "other groups list",
    "[LogAgentConfig]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    // Three nodes, three groups of two: group g has nodes g and g + 1, modulo
    // 3, so every node serves two groups.
    FLAGS_txlog_group_count = 3;
    std::vector<std::string> ips;
    std::vector<uint16_t> ports;
    LocalNodes({1, 2, 3}, &ips, &ports);
    {
        txlog::LogAgent agent;
        agent.Init(ips, ports, 0, 2);
        REQUIRE(agent.LogGroupCount() == 3);
        REQUIRE(agent.LogNodeByAddress(0, "127.0.0.1:1") == 0u);
        REQUIRE(agent.LogNodeByAddress(0, "127.0.0.1:2") == 1u);
        REQUIRE(agent.LogNodeByAddress(2, "127.0.0.1:1") == 0u);
        agent.UpdateLeaderCache(0, 1);
        agent.UpdateLeaderCache(1, 2);
        agent.UpdateLeaderCache(2, 0);

        // Group 0 replaces node 0 with a new node on port 4.
        std::vector<std::string> new_ips;
        std::vector<uint16_t> new_ports;
        LocalNodes({2, 4}, &new_ips, &new_ports);
        REQUIRE(agent.UpdateLogGroupConfig(new_ips, new_ports, 0));

        // The new node gets the lowest unused id.
        CHECK(agent.LogNodeByAddress(0, "127.0.0.1:4") == 3u);
        CHECK(agent.LogNodeByAddress(0, "127.0.0.1:2") == 1u);
        CHECK_FALSE(agent.LogNodeByAddress(0, "127.0.0.1:1").has_value());
        // Node 0 left group 0 but still serves group 2.
        CHECK(agent.LogNodeByAddress(2, "127.0.0.1:1") == 0u);
        CHECK(agent.GetChannel(2) != nullptr);
        // Every group keeps its cached leader.
        CHECK(agent.TEST_LogGroupLeaderNode(0) == 1);
        CHECK(agent.TEST_LogGroupLeaderNode(1) == 2);
        CHECK(agent.TEST_LogGroupLeaderNode(2) == 0);
        CHECK(agent.GetChannel(0) != nullptr);
        CHECK(agent.LogGroupCount() == 3);

        // Group 0 replaces the node on port 4, which no other group lists:
        // that node is dropped.
        LocalNodes({2, 5}, &new_ips, &new_ports);
        REQUIRE(agent.UpdateLogGroupConfig(new_ips, new_ports, 0));
        CHECK(agent.LogNodeByAddress(0, "127.0.0.1:5") == 4u);
        CHECK_FALSE(agent.LogNodeByAddress(0, "127.0.0.1:4").has_value());

        // The same members again change nothing.
        REQUIRE(agent.UpdateLogGroupConfig(new_ips, new_ports, 0));
        CHECK(agent.LogNodeByAddress(0, "127.0.0.1:5") == 4u);
        CHECK(agent.TEST_LogGroupLeaderNode(0) == 1);

        // A group the agent does not have is refused.
        CHECK_FALSE(agent.UpdateLogGroupConfig(new_ips, new_ports, 99));
        CHECK(agent.GetChannel(99) == nullptr);
        CHECK_FALSE(agent.LogNodeByAddress(99, "127.0.0.1:2").has_value());
    }
    // The replaced configs are deleted once no reader can hold them.
    txservice::RcuBarrier();
}
