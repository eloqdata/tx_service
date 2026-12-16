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
 * @brief The log group layout settings of the config file
 * (DataSubstrate::ApplyLogGroupLayoutSettings): txlog_group_count,
 * txlog_route_by_node_group, txlog_node_zones and txlog_leader_zone under
 * [cluster] set their gflags, a flag already set keeps its value, and an
 * invalid value fails initialization.
 */

#include <gflags/gflags.h>

#include <catch2/catch_all.hpp>
#include <cstdint>
#include <string>

#include "INIReader.h"
#include "data_substrate.h"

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
