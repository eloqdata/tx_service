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
 * @brief What DataSubstrate passes to the log group layout.
 *
 * - The config file's settings (ApplyLogGroupLayoutSettings):
 *   txlog_group_count, txlog_route_by_node_group, txlog_node_zones and
 *   txlog_leader_zone under [cluster] set their gflags, a flag already set
 *   keeps its value, and an invalid value fails initialization.
 *   ResetLogGroupLayoutSettings undoes them for bootstrap.
 * - Each node group's tx node (NodeGroupLogAddresses), also where node ids
 *   and node group ids differ.
 */

// clang-format off
// The project headers first: they define glog's CHECK, which must not replace
// Catch2's.
#include "data_substrate.h"
#include "sharder.h"
#include "util.h"

#include <gflags/gflags.h>

#include <catch2/catch_all.hpp>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "INIReader.h"
// clang-format on

DECLARE_uint32(txlog_group_count);
DECLARE_bool(txlog_route_by_node_group);
DECLARE_string(txlog_node_zones);
DECLARE_string(txlog_leader_zone);

namespace
{
/**
 * @brief Parses an INI text.
 *
 * @param text The file's contents.
 * @return The reader.
 */
INIReader Parse(const std::string &text)
{
    return INIReader(text.data(), text.size());
}
}  // namespace

TEST_CASE("[cluster] sets the log group layout gflags",
          "[LogGroupLayoutConfig]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    INIReader reader = Parse(
        "[local]\n"
        "txlog_group_count = 99\n"
        "[cluster]\n"
        "txlog_group_count = 6\n"
        "txlog_route_by_node_group = true\n"
        "txlog_node_zones = a,b,c,a,b,c\n"
        "txlog_leader_zone = a\n");
    REQUIRE(reader.ParseError() == 0);
    CHECK(DataSubstrate::ApplyLogGroupLayoutSettings(reader));
    // Only [cluster] is read: the [local] line with the same name is ignored.
    CHECK(FLAGS_txlog_group_count == 6);
    CHECK(FLAGS_txlog_route_by_node_group);
    CHECK(FLAGS_txlog_node_zones == "a,b,c,a,b,c");
    CHECK(FLAGS_txlog_leader_zone == "a");
}

TEST_CASE("A layout gflag already set keeps its value",
          "[LogGroupLayoutConfig]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    GFLAGS_NAMESPACE::SetCommandLineOption("txlog_group_count", "3");
    INIReader reader = Parse(
        "[cluster]\n"
        "txlog_group_count = 6\n"
        "txlog_leader_zone = b\n");
    CHECK(DataSubstrate::ApplyLogGroupLayoutSettings(reader));
    CHECK(FLAGS_txlog_group_count == 3);
    CHECK(FLAGS_txlog_leader_zone == "b");
}

TEST_CASE("An invalid layout value is refused", "[LogGroupLayoutConfig]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    INIReader invalid = Parse("[cluster]\ntxlog_group_count = six\n");
    CHECK_FALSE(DataSubstrate::ApplyLogGroupLayoutSettings(invalid));
    CHECK(FLAGS_txlog_group_count == 0);

    // No layout settings: nothing changes.
    INIReader none = Parse("[cluster]\ntxlog_service_list = \n");
    CHECK(DataSubstrate::ApplyLogGroupLayoutSettings(none));
    CHECK(FLAGS_txlog_group_count == 0);
    CHECK_FALSE(FLAGS_txlog_route_by_node_group);
    CHECK(FLAGS_txlog_node_zones.empty());
}

TEST_CASE("The layout settings can be set back to their defaults",
          "[LogGroupLayoutConfig]")
{
    // Whether a value came from the config file or the command line.
    GFLAGS_NAMESPACE::FlagSaver saver;
    GFLAGS_NAMESPACE::SetCommandLineOption("txlog_group_count", "3");
    INIReader reader = Parse(
        "[cluster]\n"
        "txlog_route_by_node_group = true\n"
        "txlog_node_zones = a,b,c\n"
        "txlog_leader_zone = a\n");
    REQUIRE(DataSubstrate::ApplyLogGroupLayoutSettings(reader));
    DataSubstrate::ResetLogGroupLayoutSettings();
    CHECK(FLAGS_txlog_group_count == 0);
    CHECK_FALSE(FLAGS_txlog_route_by_node_group);
    CHECK(FLAGS_txlog_node_zones.empty());
    CHECK(FLAGS_txlog_leader_zone.empty());
}

TEST_CASE("A node group's tx node is its preferred leader",
          "[LogGroupLayoutConfig]")
{
    using txservice::NodeConfig;
    using txservice::NodeRole;
    using Addresses = std::vector<std::pair<std::string, uint16_t>>;
    /** The members of each cc node group. */
    std::unordered_map<uint32_t, std::vector<NodeConfig>> ng_configs;

    SECTION("Parsed from the config, with and without standbys")
    {
        const Addresses expected{{"a", 12}, {"b", 22}, {"c", 32}};
        for (const char *standbys : {"", "a1:40,b1:50,c1:60"})
        {
            CAPTURE(standbys);
            ng_configs.clear();
            REQUIRE(txservice::ParseNgConfig(
                "a:10,b:20,c:30", standbys, "", ng_configs, 3));
            CHECK(DataSubstrate::NodeGroupLogAddresses(ng_configs) == expected);
        }
    }

    SECTION("A tx node added to a cluster with standbys")
    {
        // The standbys have node ids 3-5, so the new tx node d gets 6 and
        // leads node group 3, where standby a1, node 3, is a voter.
        REQUIRE(txservice::ParseNgConfig(
            "a:10,b:20,c:30", "a1:40,b1:50,c1:60", "", ng_configs, 3));
        ng_configs.try_emplace(
            3,
            std::vector<NodeConfig>{{6, "d", 70, NodeRole::PreferredLeader},
                                    {3, "a1", 40, NodeRole::Voter},
                                    {4, "b1", 50, NodeRole::Voter}});
        const Addresses expected{{"a", 12}, {"b", 22}, {"c", 32}, {"d", 72}};
        CHECK(DataSubstrate::NodeGroupLogAddresses(ng_configs) == expected);
    }

    SECTION("After a tx node was removed")
    {
        // Standby a1, listed after a voter, succeeded node group 0's tx node.
        // Node group 1 is gone.
        ng_configs.try_emplace(
            0,
            std::vector<NodeConfig>{{2, "c", 30, NodeRole::Voter},
                                    {3, "a1", 40, NodeRole::PreferredLeader}});
        ng_configs.try_emplace(
            2,
            std::vector<NodeConfig>{{2, "c", 30, NodeRole::PreferredLeader},
                                    {3, "a1", 40, NodeRole::Voter}});
        const Addresses expected{{"a1", 42}, {"", 0}, {"c", 32}};
        CHECK(DataSubstrate::NodeGroupLogAddresses(ng_configs) == expected);
    }
}
