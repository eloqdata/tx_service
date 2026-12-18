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
 * @brief A tx node's config file (DataSubstrate::ApplyConfigFile): every
 * setting is a gflag, given under its section or, without one, at the top
 * level under its name; the command line wins; unknown or misplaced
 * top-level keys and invalid values fail initialization; an empty value
 * leaves a setting at its default; credentials stay out of their flags;
 * Data Substrate's library defaults can be changed, and the library flags it
 * always sets cannot.
 */

// clang-format off
// The project headers first: they define glog's CHECK, which must not replace
// Catch2's.
#include "data_substrate.h"
#include "config_file_flags.h"

#include <gflags/gflags.h>

#include <catch2/catch_all.hpp>
#include <cstdint>
#include <string>
// clang-format on

DECLARE_uint32(txlog_group_count);
DECLARE_bool(txlog_route_by_node_group);
DECLARE_string(txlog_node_zones);
DECLARE_string(txlog_leader_zone);
DECLARE_bool(enable_tx_metrics);
DECLARE_uint32(collect_tx_duration_round);
DECLARE_bool(enable_wal);
DECLARE_bool(enable_io_uring);
DECLARE_uint32(maxclients);
DECLARE_int32(checkpointer_interval);
DEFINE_int32(ds_config_test_free, 7, "Set only by this test.");

namespace
{
/**
 * @brief Parses INI text that must be valid.
 *
 * @param text The file's contents.
 * @return The values.
 */
txlog::ConfigFileValues Parse(const std::string &text)
{
    txlog::ConfigFileValues file;
    REQUIRE(txlog::ParseConfigText(text, &file).empty());
    return file;
}
}  // namespace

TEST_CASE("Settings come from their sections", "[DataSubstrateConfigFile]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    CHECK(DataSubstrate::ApplyConfigFile(
        Parse("[local]\n"
              "txlog_group_count = 99\n"
              "[cluster]\n"
              "txlog_group_count = 6\n"
              "txlog_route_by_node_group = true\n"
              "txlog_node_zones = a,b,c,a,b,c\n"
              "txlog_leader_zone = a\n"
              "[metrics]\n"
              "enable_tx_metrics = false\n"
              "collect_tx_duration_round = 50\n")));
    // [local] is not where the log group count belongs: that line is ignored.
    CHECK(FLAGS_txlog_group_count == 6);
    CHECK(FLAGS_txlog_route_by_node_group);
    CHECK(FLAGS_txlog_node_zones == "a,b,c,a,b,c");
    CHECK(FLAGS_txlog_leader_zone == "a");
    CHECK_FALSE(FLAGS_enable_tx_metrics);
    CHECK(FLAGS_collect_tx_duration_round == 50);
}

TEST_CASE("A host engine's config file applies", "[DataSubstrateConfigFile]")
{
    // The [local] section as EloqKV ships it: booleans written on and off,
    // next to keys that belong to the engine (ip, port) and are not checked.
    GFLAGS_NAMESPACE::FlagSaver saver;
    CHECK(
        DataSubstrate::ApplyConfigFile(Parse("[local]\n"
                                             "bind_all=true\n"
                                             "ip = 127.0.0.1\n"
                                             "port = 6379\n"
                                             "maxclients = 1000\n"
                                             "enable_io_uring=on\n"
                                             "enable_wal = off\n"
                                             "[cluster]\n"
                                             "[store]\n")));
    CHECK(FLAGS_enable_io_uring);
    CHECK_FALSE(FLAGS_enable_wal);
    CHECK(FLAGS_maxclients == 1000);
}

TEST_CASE("A gflag without a section sits at the top level",
          "[DataSubstrateConfigFile]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    CHECK(DataSubstrate::ApplyConfigFile(
        Parse("ds_config_test_free = 11\n[local]\n")));
    CHECK(FLAGS_ds_config_test_free == 11);
}

TEST_CASE("The command line wins over the config file",
          "[DataSubstrateConfigFile]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    GFLAGS_NAMESPACE::SetCommandLineOption("txlog_group_count", "3");
    GFLAGS_NAMESPACE::SetCommandLineOption("ds_config_test_free", "1");
    CHECK(
        DataSubstrate::ApplyConfigFile(Parse("ds_config_test_free = 11\n"
                                             "[cluster]\n"
                                             "txlog_group_count = 6\n"
                                             "txlog_leader_zone = b\n")));
    CHECK(FLAGS_txlog_group_count == 3);
    CHECK(FLAGS_ds_config_test_free == 1);
    CHECK(FLAGS_txlog_leader_zone == "b");
}

TEST_CASE("An empty value leaves its setting at the default",
          "[DataSubstrateConfigFile]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    CHECK(
        DataSubstrate::ApplyConfigFile(Parse("[local]\n"
                                             "checkpointer_interval =\n"
                                             "enable_wal =\n")));
    CHECK(FLAGS_checkpointer_interval == 10);
    CHECK(FLAGS_enable_wal);
}

TEST_CASE("Credentials stay out of their flags", "[DataSubstrateConfigFile]")
{
    // brpc's /flags page, served on the cc node port, shows every flag.
    GFLAGS_NAMESPACE::CommandLineFlagInfo info;
    if (!GFLAGS_NAMESPACE::GetCommandLineFlagInfo("aws_secret_key", &info))
    {
        SKIP("This build has no AWS credential flags.");
    }
    GFLAGS_NAMESPACE::FlagSaver saver;
    txlog::ConfigFileValues file = Parse(
        "[store]\n"
        "aws_access_key_id = id\n"
        "aws_secret_key = secret\n");
    CHECK(DataSubstrate::ApplyConfigFile(file));
    for (const char *flag : {"aws_access_key_id", "aws_secret_key"})
    {
        INFO(flag);
        std::string value;
        REQUIRE(GFLAGS_NAMESPACE::GetCommandLineOption(flag, &value));
        CHECK(value.empty());
    }
    CHECK(DataSubstrate::SecretSetting(file, "aws_access_key_id") == "id");
    CHECK(DataSubstrate::SecretSetting(file, "aws_secret_key") == "secret");
    CHECK_FALSE(
        DataSubstrate::ApplyConfigFile(Parse("aws_secret_key = secret\n")));
    CHECK_FALSE(
        DataSubstrate::ApplyConfigFile(Parse("aws-secret-key = secret\n")));
    std::string value;
    REQUIRE(GFLAGS_NAMESPACE::GetCommandLineOption("aws_secret_key", &value));
    CHECK(value.empty());
}

TEST_CASE("Data Substrate's library defaults can be changed",
          "[DataSubstrateConfigFile]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    std::string value;
    CHECK(DataSubstrate::ApplyConfigFile(Parse("")));
    REQUIRE(GFLAGS_NAMESPACE::GetCommandLineOption("max_body_size", &value));
    CHECK(value == "536870912");
    CHECK(DataSubstrate::ApplyConfigFile(Parse("max_body_size = 1048576\n")));
    REQUIRE(GFLAGS_NAMESPACE::GetCommandLineOption("max_body_size", &value));
    CHECK(value == "1048576");
    // A flag Data Substrate always sets itself is refused, in either
    // spelling gflags accepts.
    CHECK_FALSE(
        DataSubstrate::ApplyConfigFile(Parse("bthread_concurrency = 4\n")));
    CHECK_FALSE(
        DataSubstrate::ApplyConfigFile(Parse("bthread-concurrency = 4\n")));
    // So is a sectioned setting at the top level.
    CHECK_FALSE(DataSubstrate::ApplyConfigFile(Parse("core-number = 4\n")));
    // Library flags Data Substrate sets from its own settings, and those a
    // log server sets when it starts.
    for (const char *text : {"use_io_uring = true\n",
                             "raft_use_bthread_fsync = true\n",
#if (WITH_LOG_SERVICE)
                             "raft_enable_leader_lease = false\n",
                             "circuit_breaker_max_isolation_duration_ms = 1\n",
#endif
                             "flagfile = /tmp/extra.flags\n"})
    {
        INFO(text);
        GFLAGS_NAMESPACE::CommandLineFlagInfo info;
        const std::string name(text, std::string(text).find(' '));
        if (GFLAGS_NAMESPACE::GetCommandLineFlagInfo(name.c_str(), &info))
        {
            CHECK_FALSE(DataSubstrate::ApplyConfigFile(Parse(text)));
        }
    }
}

TEST_CASE("Bad settings fail initialization", "[DataSubstrateConfigFile]")
{
    GFLAGS_NAMESPACE::FlagSaver saver;
    CHECK_FALSE(DataSubstrate::ApplyConfigFile(
        Parse("[cluster]\ntxlog_group_count = six\n")));
    CHECK(FLAGS_txlog_group_count == 0);
    // A top-level key must name a gflag, and not one with a section.
    CHECK_FALSE(
        DataSubstrate::ApplyConfigFile(Parse("no_such_gflag_anywhere = 1\n")));
    CHECK_FALSE(
        DataSubstrate::ApplyConfigFile(Parse("txlog_group_count = 6\n")));
    CHECK(FLAGS_txlog_group_count == 0);
    // Nothing to apply.
    CHECK(DataSubstrate::ApplyConfigFile(Parse("")));
}
