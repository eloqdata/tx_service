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
 * @brief Which replica leads a log group: the one in the process of the cc node
 * group's leader, if the group's preferred leader is that node group's log
 * server, else the preferred leader. Runs three log servers in this process.
 */

#include <braft/route_table.h>
#include <brpc/channel.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "log.pb.h"
#include "log_server.h"
#include "log_util.h"
#include "port_util.h"

// butil's logging (through log_utils.h) defines CHECK; Catch2 needs its own.
#undef CHECK
#include <catch2/catch_all.hpp>

#if defined(LOG_STATE_TYPE_RKDB)
namespace
{
/** Every process of the test runs on this host. */
constexpr char kHost[] = "127.0.0.1";
/** Longer than a replica waits before it asks for the leadership. */
constexpr std::chrono::seconds kSettleTime{7};
/** Within this a group must have moved its leadership. */
constexpr std::chrono::seconds kMoveTime{25};

/**
 * @brief Picks a port that nothing listens on.
 * @return The port.
 */
uint16_t FreePort()
{
    const auto [fd, port] = txservice::test::BindEphemeralPort();
    close(fd);
    return port;
}

/**
 * @brief Three log servers that replicate log group 0. The first is the log
 * server of the tx node that by configuration leads cc node group 0.
 */
class LogServers
{
public:
    LogServers()
    {
        std::string dir = "/tmp/log-leader-test.XXXXXX";
        REQUIRE(mkdtemp(dir.data()) != nullptr);
        dir_ = dir;
        for (int i = 0; i < 3; ++i)
        {
            ports_.push_back(FreePort());
        }
        txlog::LogUtil::SetNodeGroupLogAddresses({{kHost, ports_[0]}});
        const std::vector<std::string> hosts(ports_.size(), kHost);
        for (uint32_t i = 0; i < ports_.size(); ++i)
        {
            const std::string path = dir + "/" + std::to_string(i);
            std::filesystem::create_directories(path);
            servers_.push_back(
                std::make_unique<txlog::LogServer>(i,
                                                   ports_[i],
                                                   hosts,
                                                   ports_,
                                                   "local://" + path + "/raft",
                                                   0,
                                                   3,
                                                   path + "/state",
                                                   1));
        }
        std::string conf;
        for (size_t i = 0; i < servers_.size(); ++i)
        {
            REQUIRE(servers_[i]->Start(false) == 0);
            conf += (i == 0 ? "" : ",") + (kHost + (":" + Port(i) + ":0"));
        }
        REQUIRE(braft::rtb::update_configuration(kGroup, conf) == 0);
    }
    ~LogServers()
    {
        servers_.clear();
        txlog::LogUtil::SetNodeGroupLogAddresses({});
        std::filesystem::remove_all(dir_);
    }
    LogServers(const LogServers &) = delete;
    LogServers &operator=(const LogServers &) = delete;

    /**
     * @brief Finds the log group's leader.
     * @return Its index; -1 if there is none now.
     */
    int Leader() const
    {
        braft::PeerId leader;
        if (!braft::rtb::refresh_leader(kGroup, 1000).ok() ||
            braft::rtb::select_leader(kGroup, &leader) != 0)
        {
            return -1;
        }
        for (size_t i = 0; i < ports_.size(); ++i)
        {
            if (ports_[i] == leader.addr.port)
            {
                return static_cast<int>(i);
            }
        }
        return -1;
    }

    /**
     * @brief Waits until a server leads the group.
     * @param server Its index.
     * @return Whether it does within kMoveTime.
     */
    bool WaitForLeader(int server) const
    {
        const auto end = std::chrono::steady_clock::now() + kMoveTime;
        while (Leader() != server)
        {
            if (std::chrono::steady_clock::now() > end)
            {
                return false;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        return true;
    }

    /**
     * @brief Tells the group that cc node group 0 has a new leader, as the
     * leader itself does.
     * @param term The leader's term.
     * @param log_port The port that a log server in its process would have.
     * @param replay Whether it also asks for the log records to recover from.
     */
    void SetCcNgLeader(int64_t term, uint16_t log_port, bool replay = false)
    {
        txlog::LogRequest request;
        txlog::ReplayLogRequest *replay_log =
            request.mutable_replay_log_request();
        replay_log->set_cc_node_group_id(0);
        replay_log->set_term(term);
        replay_log->set_source_ip(kHost);
        replay_log->set_source_port(log_port + 1);
        replay_log->set_log_group_id(0);
        replay_log->set_no_replay(!replay);
        const auto end = std::chrono::steady_clock::now() + kMoveTime;
        txlog::LogResponse response;
        do
        {
            response.Clear();
            brpc::Controller controller;
            Channel channel(LeaderPort());
            txlog::LogService_Stub(&channel.channel_)
                .ReplayLog(&controller, &request, &response, nullptr);
        } while (!response.replay_log_response().term_registered() &&
                 std::chrono::steady_clock::now() < end);
        REQUIRE(response.replay_log_response().term_registered());
    }

    /**
     * @brief Sends the group's leader a TransferLeader request.
     * @param request The request.
     * @return Whether the leader refused it.
     */
    bool TransferRefused(const txlog::TransferRequest &request) const
    {
        txlog::TransferResponse response;
        brpc::Controller controller;
        Channel channel(LeaderPort());
        txlog::LogService_Stub(&channel.channel_)
            .TransferLeader(&controller, &request, &response, nullptr);
        REQUIRE_FALSE(controller.Failed());
        return response.error();
    }

    std::vector<uint16_t> ports_;  ///< The servers' ports.

private:
    /** @brief A connection to one server. */
    struct Channel
    {
        /** @param port The server's port. */
        explicit Channel(uint16_t port)
        {
            channel_.Init(kHost, port, nullptr);
        }
        brpc::Channel channel_;
    };

    /**
     * @brief A server's port as text.
     * @param server Its index.
     * @return The port.
     */
    std::string Port(size_t server) const
    {
        return std::to_string(ports_[server]);
    }

    /** @brief The port of the group's leader; of any server if it has none. */
    uint16_t LeaderPort() const
    {
        const int leader = Leader();
        return ports_[leader < 0 ? 0 : leader];
    }

    /** The raft group's name. */
    static constexpr char kGroup[] = "lg0";
    std::filesystem::path dir_;  ///< Holds the servers' data.
    std::vector<std::unique_ptr<txlog::LogServer>> servers_;
};
}  // namespace

TEST_CASE("The log leadership follows the cc node group's leader",
          "[log-leader]")
{
    LogServers servers;
    // Nothing is known of the cc node group yet: the preferred leader leads.
    REQUIRE(servers.WaitForLeader(0));
    servers.SetCcNgLeader(1, servers.ports_[0]);
    REQUIRE(servers.WaitForLeader(0));

    // A failover. The preferred leader does not take the leadership back.
    servers.SetCcNgLeader(2, servers.ports_[1]);
    REQUIRE(servers.WaitForLeader(1));
    std::this_thread::sleep_for(kSettleTime);
    CHECK(servers.Leader() == 1);

    // Whoever else comes to lead gives it back.
    txlog::TransferRequest request;
    request.set_lg_id(0);
    request.set_leader_idx(2);
    CHECK_FALSE(servers.TransferRefused(request));
    REQUIRE(servers.WaitForLeader(2));
    REQUIRE(servers.WaitForLeader(1));

    // The new leader's process has no replica of the group.
    servers.SetCcNgLeader(3, FreePort());
    REQUIRE(servers.WaitForLeader(0));

    // The leadership stays while the new leader still waits for log records:
    // nothing listens at its address here, so it never gets them.
    servers.SetCcNgLeader(4, servers.ports_[1], /*replay=*/true);
    request.set_cc_node_group_id(0);
    CHECK(servers.TransferRefused(request));
    std::this_thread::sleep_for(kSettleTime);
    CHECK(servers.Leader() == 0);
}
#endif
