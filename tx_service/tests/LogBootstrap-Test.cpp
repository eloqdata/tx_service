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
 * @brief Bootstrap of a multi-node cluster with log group layout settings.
 *
 * Bootstrap starts one node of the cluster alone, with a temporary log
 * service, so nothing the cluster's log service is configured with may reach
 * it: the layout would be invalid for a single log node, log groups with
 * replicas on nodes that do not run elect no leader, and the log directory and
 * cloud paths belong to the cluster's log groups.
 */

// clang-format off
// The project headers first: they define glog's CHECK, which must not replace
// Catch2's.
#include "data_substrate.h"
#include "sharder.h"

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <catch2/catch_all.hpp>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>

#include "port_util.h"
// clang-format on

namespace
{
/**
 * @brief A node's data directory, removed at the end of the test.
 */
struct DataDir
{
    DataDir()
        : path(std::filesystem::temp_directory_path() /
               ("log_bootstrap_test_" + std::to_string(getpid())))
    {
        std::filesystem::create_directories(path);
    }

    ~DataDir()
    {
        std::filesystem::remove_all(path);
    }

    const std::filesystem::path path;  ///< The directory.
};

/** Exit codes of the bootstrapping process. */
enum ExitCode
{
    kBootstrapped = 0,
    kInitFailed = 10,
    kStartFailed = 11,
    kWrongLogService = 12,
    kLogDataTouched = 13,
    kLogDataLeft = 14,
    kInterrupted = 15,
};

/**
 * @brief How many directories of bootstrap log services a node has.
 * @param dir The node's data directory.
 * @return The number of data/bootstrap_log_service.<unique>.
 */
size_t LogDirs(const std::filesystem::path &dir)
{
    size_t count = 0;
    for (const auto &entry : std::filesystem::directory_iterator(dir / "data"))
    {
        const std::string name = entry.path().filename().string();
        count += name.rfind("bootstrap_log_service.", 0) == 0 ? 1 : 0;
    }
    return count;
}

/**
 * @brief Bootstraps the first of three tx nodes in a child process, which an
 * invalid layout aborts and a log group without a leader keeps waiting.
 *
 * @param dir The node's data directory.
 * @param cluster_settings Lines for the config file's [cluster] section; each
 * LOG1, LOG2 and LOG3 is replaced with a tx node's log address.
 * @param local_settings Lines for its [local] section.
 * @param interrupt Ends the process once bootstrap has started, without a
 * shutdown.
 * @return The child's exit code, or the negated signal that ended it: SIGALRM
 * if it did not finish in time.
 */
int Bootstrap(const std::filesystem::path &dir,
              std::string cluster_settings,
              const std::string &local_settings = "",
              bool interrupt = false)
{
    const uint16_t port = txservice::test::ReserveTxPortWindow();
    const std::string host = "127.0.0.1:";
    // Ports of the other tx nodes; nothing listens there.
    const uint16_t ports[] = {port,
                              txservice::test::ReserveTxPortWindow(),
                              txservice::test::ReserveTxPortWindow()};
    std::string tx_nodes;
    for (int i = 0; i < 3; ++i)
    {
        tx_nodes += (i == 0 ? "" : ",") + host + std::to_string(ports[i]);
        const std::string name = "LOG" + std::to_string(i + 1);
        const size_t pos = cluster_settings.find(name);
        if (pos != std::string::npos)
        {
            cluster_settings.replace(
                pos, name.size(), host + std::to_string(ports[i] + 2));
        }
    }

    // What the node's own log service keeps, also in a RocksDB log state, and
    // data of the node's that a user put where bootstrap's directories go.
    const std::filesystem::path kept[] = {
        dir / "data" / "log_service" / "rocksdb" / "0" / "CURRENT",
        dir / "data" / "bootstrap_log_service" / "db" / "CURRENT"};
    for (const std::filesystem::path &file : kept)
    {
        std::filesystem::create_directories(file.parent_path());
        std::ofstream(file) << "MANIFEST-000001";
    }
    const std::string config = (dir / "node.ini").string();
    std::ofstream(config) << "[local]\n"
                          << "bootstrap = true\n"
                          << "tx_ip = 127.0.0.1\n"
                          << "tx_port = " << port << "\n"
                          << "eloq_data_path = " << (dir / "data").string()
                          << "\n"
                          << "core_number = 1\n"
                          << "event_dispatcher_num = 1\n"
                          << "node_memory_limit_mb = 1024\n"
                          << "enable_data_store = false\n"
                          << "enable_cache_replacement = false\n"
                          << local_settings << "[cluster]\n"
                          << "tx_ip_port_list = " << tx_nodes << "\n"
                          << cluster_settings;

    const size_t log_dirs_before = LogDirs(dir);
    std::fflush(nullptr);
    const pid_t child = fork();
    REQUIRE(child >= 0);
    if (child == 0)
    {
        signal(SIGALRM, SIG_DFL);
        alarm(60);
        if (!DataSubstrate::Init(config))
        {
            _exit(kInitFailed);
        }
        // Returns once every log group has finished its replay.
        if (!DataSubstrate::Instance().Start())
        {
            _exit(kStartFailed);
        }
        if (interrupt)
        {
            _exit(kInterrupted);
        }
        const bool own_log_service =
            txservice::Sharder::Instance().GetLogAgent()->LogGroupCount() == 1;
        DataSubstrate::Instance().Shutdown();
        _exit(own_log_service ? kBootstrapped : kWrongLogService);
    }
    int status = 0;
    REQUIRE(waitpid(child, &status, 0) == child);
    const int result =
        WIFEXITED(status) ? WEXITSTATUS(status) : -WTERMSIG(status);
    if (result != kBootstrapped)
    {
        return result;
    }
    for (const std::filesystem::path &file : kept)
    {
        if (!std::filesystem::exists(file))
        {
            return kLogDataTouched;
        }
    }
    return LogDirs(dir) == log_dirs_before ? kBootstrapped : kLogDataLeft;
}
}  // namespace

TEST_CASE("Bootstrap without log settings", "[LogBootstrap]")
{
    DataDir dir;
    CHECK(Bootstrap(dir.path, "") == kBootstrapped);
}

TEST_CASE("Bootstrap of a cluster with a log group per tx node",
          "[LogBootstrap]")
{
    DataDir dir;
    CHECK(Bootstrap(dir.path,
                    "txlog_group_count = 3\n"
                    "txlog_route_by_node_group = true\n") == kBootstrapped);
}

TEST_CASE("Bootstrap of a cluster with zones", "[LogBootstrap]")
{
    DataDir dir;
    CHECK(Bootstrap(dir.path,
                    "txlog_node_zones = a,a,a\n"
                    "txlog_leader_zone = a\n") == kBootstrapped);
}

TEST_CASE("Bootstrap with a log node list that names the tx nodes",
          "[LogBootstrap]")
{
    DataDir dir;
    CHECK(Bootstrap(dir.path,
                    "txlog_service_list = LOG1,LOG2,LOG3\n"
                    "txlog_group_count = 3\n") == kBootstrapped);
}

TEST_CASE("Bootstrap uses no cloud storage for its log", "[LogBootstrap]")
{
    // Nothing listens on the endpoint's port, and the first path is empty: a
    // build with a RocksDB Cloud log state could not open either.
    DataDir dir;
    CHECK(Bootstrap(dir.path,
                    "txlog_group_count = 3\n",
                    "txlog_rocksdb_cloud_s3_endpoint_url = http://127.0.0.1:1\n"
                    "txlog_rocksdb_cloud_object_path = ,g1,g2\n") ==
          kBootstrapped);
}

TEST_CASE("Bootstrap finds its node in a log node list with spaces",
          "[LogBootstrap]")
{
    // Otherwise it would wait for the listed log servers, which do not run.
    DataDir dir;
    CHECK(Bootstrap(dir.path,
                    "txlog_service_list = LOG2, LOG1 , LOG3\n"
                    "txlog_group_count = 3\n") == kBootstrapped);
}

TEST_CASE("Bootstrap starts over after an interrupted attempt",
          "[LogBootstrap]")
{
    // Every attempt reserves other ports, so the raft state the first one
    // leaves behind names a peer that is gone.
    DataDir dir;
    REQUIRE(Bootstrap(dir.path, "", "", true) == kInterrupted);
    REQUIRE(LogDirs(dir.path) == 1);
    CHECK(Bootstrap(dir.path, "") == kBootstrapped);
}
