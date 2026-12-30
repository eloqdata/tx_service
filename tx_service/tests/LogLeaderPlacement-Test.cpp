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
 * @brief Which log replica leads a log group: the log replica that co-locates
 * with a cc node group's leader, if the log group's preferred leader
 * co-locates with that cc node group's preferred leader, else the log group's
 * preferred leader. While that log replica cannot take over, a log group's
 * leader outside the leader zone hands over to a log replica in the leader
 * zone. The log group's leader hands the log group's leadership over by
 * itself. Runs three log servers in this process.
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
/** Long enough for a log group's leader that should not lead to hand over. */
constexpr std::chrono::seconds kSettleTime{3};
/** Longer than a log replica waits between two hand-overs that it starts. */
constexpr std::chrono::seconds kRetryTime{12};
/** Within this a log group must have moved its leadership. */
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
 * @brief Three log servers that replicate log group 0. The first is log group
 * 0's preferred leader and has the address of a log server that co-locates
 * with the tx node that by configuration leads cc node group 0.
 */
class LogServers
{
public:
    /**
     * @param zones Each log server's zone, as --txlog_node_zones takes it;
     * empty for a cluster without zones. The leader zone is the first log
     * server's, since that log server co-locates with a tx node.
     */
    explicit LogServers(const std::string &zones = "")
    {
        FLAGS_txlog_node_zones = zones;
        std::string dir = "/tmp/log-leader-test.XXXXXX";
        REQUIRE(mkdtemp(dir.data()) != nullptr);
        dir_ = dir;
        for (int i = 0; i < 3; ++i)
        {
            ports_.push_back(FreePort());
        }
        txlog::LogUtil::SetNodeGroupLogAddresses({{kHost, ports_[0]}});
        servers_.resize(ports_.size());
        std::string conf;
        for (uint32_t i = 0; i < ports_.size(); ++i)
        {
            std::filesystem::create_directories(dir_ / std::to_string(i));
            Start(i);
            conf += (i == 0 ? "" : ",") + (kHost + (":" + Port(i) + ":0"));
        }
        REQUIRE(braft::rtb::update_configuration(kGroup, conf) == 0);
    }
    ~LogServers()
    {
        servers_.clear();
        FLAGS_txlog_node_zones = "";
        txlog::LogUtil::SetNodeGroupLogAddresses({});
        std::filesystem::remove_all(dir_);
    }
    LogServers(const LogServers &) = delete;
    LogServers &operator=(const LogServers &) = delete;

    /**
     * @brief Starts a log server on the data it has.
     * @param server Its index.
     */
    void Start(uint32_t server)
    {
        const std::vector<std::string> hosts(ports_.size(), kHost);
        const std::string path = (dir_ / std::to_string(server)).string();
        servers_[server] =
            std::make_unique<txlog::LogServer>(server,
                                               ports_[server],
                                               hosts,
                                               ports_,
                                               "local://" + path + "/raft",
                                               0,
                                               3,
                                               path + "/state",
                                               1);
        REQUIRE(servers_[server]->Start(false) == 0);
    }

    /**
     * @brief Stops a log server and keeps its data.
     * @param server Its index.
     */
    void Stop(uint32_t server)
    {
        servers_[server].reset();
    }

    /**
     * @brief Finds the log group's leader.
     * @return The index of the log server that leads the log group; -1 if
     * none does now.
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
     * @brief Waits until a log server leads the log group.
     * @param server Its index.
     * @return Whether it leads the log group within kMoveTime.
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
     * @brief Waits until one of the other log servers leads the log group.
     * @param server The index of the log server that must not lead.
     * @return Whether another log server leads the log group within
     * kMoveTime.
     */
    bool WaitForOtherLeader(int server) const
    {
        const auto end = std::chrono::steady_clock::now() + kMoveTime;
        for (int leader = Leader(); leader < 0 || leader == server;
             leader = Leader())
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
     * @brief Moves the log group's leadership to a log server, as an
     * operator's request does (LogService::TransferLeader), and repeats the
     * request until the log group's leader starts the transfer: a log
     * replica that has just become the log group's leader refuses at first.
     * @param server Its index.
     * @return Whether the log group's leader started the transfer within
     * kMoveTime.
     */
    bool MoveLeadershipTo(uint32_t server) const
    {
        txlog::TransferRequest request;
        request.set_lg_id(0);
        request.set_leader_idx(server);
        const auto end = std::chrono::steady_clock::now() + kMoveTime;
        while (std::chrono::steady_clock::now() < end)
        {
            txlog::TransferResponse response;
            brpc::Controller controller;
            Channel channel(LeaderPort());
            txlog::LogService_Stub(&channel.channel_)
                .TransferLeader(&controller, &request, &response, nullptr);
            if (!controller.Failed() && !response.error())
            {
                return true;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        return false;
    }

    /**
     * @brief Tells the log group that a cc node group has a new leader, as
     * the cc node group's leader itself does, and repeats the request until
     * the log group accepts it.
     * @param cc_ng The cc node group.
     * @param term The cc node group leader's term.
     * @param log_port The port that a log server would have if it co-located
     * with the cc node group's leader.
     * @param replay Whether the cc node group's leader also asks for the log
     * records to recover from.
     * @return How often the log group's leader answered that it does not lead
     * the log group any more.
     */
    int SetCcNgLeader(uint32_t cc_ng,
                      int64_t term,
                      uint16_t log_port,
                      bool replay = false)
    {
        txlog::LogRequest request;
        txlog::ReplayLogRequest *replay_log =
            request.mutable_replay_log_request();
        replay_log->set_cc_node_group_id(cc_ng);
        replay_log->set_term(term);
        replay_log->set_source_ip(kHost);
        replay_log->set_source_port(log_port + 1);
        replay_log->set_log_group_id(0);
        replay_log->set_no_replay(!replay);
        const auto end = std::chrono::steady_clock::now() + kMoveTime;
        // The log group's leader answers once the request is applied; a log
        // server that does not lead the log group, or does not answer, fails
        // it.
        txlog::LogResponse response;
        bool applied = false;
        int not_leader = 0;
        do
        {
            response.Clear();
            brpc::Controller controller;
            Channel channel(LeaderPort());
            txlog::LogService_Stub(&channel.channel_)
                .ReplayLog(&controller, &request, &response, nullptr);
            applied = !controller.Failed() &&
                      response.response_status() ==
                          txlog::LogResponse::ResponseStatus::
                              LogResponse_ResponseStatus_Success;
            if (!controller.Failed() &&
                response.response_status() ==
                    txlog::LogResponse::ResponseStatus::
                        LogResponse_ResponseStatus_NotLeader)
            {
                ++not_leader;
            }
        } while (!applied && std::chrono::steady_clock::now() < end);
        REQUIRE(applied);
        return not_leader;
    }

    std::vector<uint16_t> ports_;  ///< The log servers' ports.

private:
    /** @brief A connection to one log server. */
    struct Channel
    {
        /** @param port The log server's port. */
        explicit Channel(uint16_t port)
        {
            channel_.Init(kHost, port, nullptr);
        }
        brpc::Channel channel_;
    };

    /**
     * @brief A log server's port as text.
     * @param server Its index.
     * @return The port.
     */
    std::string Port(size_t server) const
    {
        return std::to_string(ports_[server]);
    }

    /**
     * @brief The port of the log group's leader; of any log server if the log
     * group has no leader.
     */
    uint16_t LeaderPort() const
    {
        const int leader = Leader();
        return ports_[leader < 0 ? 0 : leader];
    }

    /** The name of the log group's raft group. */
    static constexpr char kGroup[] = "lg0";
    std::filesystem::path dir_;  ///< Holds the log servers' data.
    std::vector<std::unique_ptr<txlog::LogServer>> servers_;
};
}  // namespace

TEST_CASE("A log group's leadership follows the cc node group's leader",
          "[log-leader]")
{
    LogServers servers;
    // Nothing is known of the cc node group yet: the log group's preferred
    // leader leads.
    REQUIRE(servers.WaitForLeader(0));
    CHECK(servers.SetCcNgLeader(0, 1, servers.ports_[0]) == 0);
    REQUIRE(servers.WaitForLeader(0));

    // A failover of the cc node group. The log group's leader hands the log
    // group's leadership over before it sends any log records, so the cc node
    // group's new leader asks again, and the log group's preferred leader
    // does not take the leadership back.
    CHECK(servers.SetCcNgLeader(0, 2, servers.ports_[1], /*replay=*/true) > 0);
    REQUIRE(servers.WaitForLeader(1));
    std::this_thread::sleep_for(kSettleTime);
    CHECK(servers.Leader() == 1);

    // The log replica that should lead is down: another log replica leads,
    // and gives the log group's leadership back once that log replica has
    // returned.
    servers.Stop(1);
    REQUIRE(servers.WaitForOtherLeader(1));
    std::this_thread::sleep_for(kSettleTime);
    const int stand_in = servers.Leader();
    CHECK(stand_in >= 0);
    CHECK(stand_in != 1);
    servers.Start(1);
    REQUIRE(servers.WaitForLeader(1));

    // No log replica of the log group co-locates with the cc node group's
    // new leader: the log group's preferred leader leads.
    CHECK(servers.SetCcNgLeader(0, 3, FreePort()) == 0);
    REQUIRE(servers.WaitForLeader(0));

    // The log group's leadership stays while the log group's leader still
    // sends another cc node group's leader its log records: nothing listens
    // at that address here, so that cc node group leader never gets them.
    servers.SetCcNgLeader(1, 1, FreePort(), /*replay=*/true);
    CHECK(servers.SetCcNgLeader(0, 4, servers.ports_[1]) == 0);
    std::this_thread::sleep_for(kRetryTime);
    CHECK(servers.Leader() == 0);
}

TEST_CASE(
    "A log group's leader outside the leader zone hands over to a log "
    "replica in it",
    "[log-leader]")
{
    // The first two log servers are in the leader zone, the third is not.
    LogServers servers("a,a,b");
    REQUIRE(servers.WaitForLeader(0));

    // The log group's preferred leader is down. Whichever of the other two
    // log replicas is elected, the one in the leader zone leads in the end.
    servers.Stop(0);
    REQUIRE(servers.WaitForLeader(1));

    // The log replica outside the leader zone gets the log group's
    // leadership and hands it to the one in the leader zone, which keeps it.
    REQUIRE(servers.MoveLeadershipTo(2));
    REQUIRE(servers.WaitForLeader(2));
    REQUIRE(servers.WaitForLeader(1));
    std::this_thread::sleep_for(kSettleTime);
    CHECK(servers.Leader() == 1);

    // The log group's preferred leader is back and gets the log group's
    // leadership.
    servers.Start(0);
    REQUIRE(servers.WaitForLeader(0));
}
#endif
