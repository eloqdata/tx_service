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
 * @brief The standalone log server's settings (log_server_settings.h): the
 * keys launch_sv and AttachLog both read, their sections and defaults, the
 * node list, and, in RocksDB Cloud builds, the cloud config built from them.
 */

#include <cstdint>
#include <string>
#include <vector>

#include "INIReader.h"
#include "log_server_settings.h"

// butil's logging (through log_utils.h) defines CHECK; Catch2 needs its own.
#undef CHECK
#include <catch2/catch_all.hpp>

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

TEST_CASE("Keys are read from their sections, others keep their defaults",
          "[log-server-settings]")
{
    INIReader reader = Parse(
        "[local]\n"
        "conf = 127.0.0.1:9000,127.0.0.1:9001\n"
        "node_id = 1\n"
        "start_log_group_id = 4\n"
        "storage_path = /data/raft\n"
        "enable_request_checkpoint = true\n"
        "notify_checkpointer_threshold_size = 2GB\n"
        "[rocksdb]\n"
        "rocksdb_max_background_jobs = 6\n"
        "rocksdb_target_file_size_base = 32MB\n"
        // A key in the wrong section is not read.
        "snapshot_interval = 5\n");
    REQUIRE(reader.ParseError() == 0);

    txlog::LogServerSettings settings;
    CHECK(txlog::ReadLogServerSettings(reader, &settings).empty());
    CHECK(settings.conf == "127.0.0.1:9000,127.0.0.1:9001");
    CHECK(settings.node_id == 1);
    CHECK(settings.start_log_group_id == 4);
    CHECK(settings.storage_path == "/data/raft");
    CHECK(settings.enable_request_checkpoint);
    CHECK(settings.notify_checkpointer_threshold_size == "2GB");
    CHECK(settings.rocksdb_max_background_jobs == 6);
    CHECK(settings.rocksdb_target_file_size_base == "32MB");
    CHECK(settings.snapshot_interval == 600);
    CHECK(settings.log_group_replica_num == 3);
    CHECK(settings.rocksdb_max_write_buffer_number == 4);
    CHECK(txlog::LogStateStoragePath(settings) == "/data/raft/rocksdb");
}

TEST_CASE("[cluster] wins over [local] for the cluster-wide settings",
          "[log-server-settings]")
{
    SECTION("Both places")
    {
        INIReader reader = Parse(
            "[local]\n"
            "conf = 10.0.0.1:9000\n"
            "log_group_replica_num = 1\n"
            "[cluster]\n"
            "conf = 10.0.0.2:9000,10.0.0.3:9000\n"
            "log_group_replica_num = 2\n");
        txlog::LogServerSettings settings;
        CHECK(txlog::ReadLogServerSettings(reader, &settings).empty());
        CHECK(settings.conf == "10.0.0.2:9000,10.0.0.3:9000");
        CHECK(settings.log_group_replica_num == 2);
    }
    SECTION("The old place only")
    {
        INIReader reader = Parse("[local]\nconf = 10.0.0.1:9000\n");
        txlog::LogServerSettings settings;
        CHECK(txlog::ReadLogServerSettings(reader, &settings).empty());
        CHECK(settings.conf == "10.0.0.1:9000");
        CHECK(settings.log_group_replica_num == 3);
    }
    SECTION("The new place given empty")
    {
        // A template's empty [cluster] keys must not hide [local]: launch_sv
        // reads an empty value as unset, and AttachLog must agree.
        INIReader reader = Parse(
            "[cluster]\n"
            "conf =\n"
            "log_group_replica_num =\n"
            "[local]\n"
            "conf = 127.0.0.1:9100\n"
            "log_group_replica_num = 1\n");
        txlog::LogServerSettings settings;
        CHECK(txlog::ReadLogServerSettings(reader, &settings).empty());
        CHECK(settings.conf == "127.0.0.1:9100");
        CHECK(settings.log_group_replica_num == 1);
    }
}

TEST_CASE("Values are read as launch_sv reads them", "[log-server-settings]")
{
    SECTION("Integers as gflags reads them, in full")
    {
        INIReader reader = Parse(
            "[local]\n"
            "start_log_group_id = 12\n"
            "node_id = 0x2\n");
        txlog::LogServerSettings settings;
        CHECK(txlog::ReadLogServerSettings(reader, &settings).empty());
        CHECK(settings.start_log_group_id == 12);
        CHECK(settings.node_id == 2);
    }
    SECTION("A leading zero is refused")
    {
        // AttachLog used to read 010 as 8, gflags reads 10: refusing it
        // keeps an upgrade from opening another log group.
        INIReader reader = Parse("[local]\nstart_log_group_id = 010\n");
        txlog::LogServerSettings settings;
        const std::string err = txlog::ReadLogServerSettings(reader, &settings);
        CHECK(err.find("start_log_group_id") != std::string::npos);
        CHECK(err.find("leading 0") != std::string::npos);
    }
    SECTION("An invalid value is refused")
    {
        for (const char *text :
             {"[local]\nstart_log_group_id = 10s\n",
              "[local]\nlog_group_replica_num = -1\n",
              "[local]\nlog_group_replica_num = 4294967296\n",
              "[local]\nenable_request_checkpoint = maybe\n"})
        {
            INFO(text);
            txlog::LogServerSettings settings;
            CHECK_FALSE(
                txlog::ReadLogServerSettings(Parse(text), &settings).empty());
        }
    }
    SECTION("Booleans in every spelling config files use")
    {
        INIReader reader = Parse("[local]\nenable_request_checkpoint = Off\n");
        txlog::LogServerSettings settings;
        settings.enable_request_checkpoint = true;
        CHECK(txlog::ReadLogServerSettings(reader, &settings).empty());
        CHECK_FALSE(settings.enable_request_checkpoint);
    }
}

TEST_CASE("launch_sv's flag keys follow the settings table",
          "[log-server-settings]")
{
    const std::vector<txlog::LogServerSettingKey> settings =
        txlog::LogServerSettingKeys();
    const std::vector<txlog::ConfigFileKey> flags =
        txlog::LogServerConfigFileKeys();
    REQUIRE(flags.size() == settings.size());
    for (size_t i = 0; i < flags.size(); ++i)
    {
        CHECK(std::string(flags[i].section) == settings[i].section);
        CHECK(std::string(flags[i].key) == settings[i].key);
        // Each launch_sv flag is named like its key.
        CHECK(std::string(flags[i].flag) == settings[i].key);
        // As ReadLogServerSettings reads them: only the archive path takes an
        // empty value, and the credentials never go into launch_sv's flags.
        const std::string key(settings[i].key);
        CHECK(flags[i].empty_is_value == (key == "archive_object_path"));
        CHECK(flags[i].secret ==
              (key == "aws_access_key_id" || key == "aws_secret_key"));
    }
}

TEST_CASE("AttachLog keeps its own defaults", "[log-server-settings]")
{
    const txlog::LogServerSettings launch;
    const txlog::LogServerSettings attach = txlog::AttachLogDefaults();
    CHECK(launch.object_path == "rocksdb_cloud");
    CHECK(attach.object_path.empty());
    CHECK(launch.sst_file_cache_size == "5GB");
    CHECK(attach.sst_file_cache_size == "10GB");
    CHECK(attach.storage_path == launch.storage_path);
    CHECK(attach.rocksdb_max_write_buffer_number ==
          launch.rocksdb_max_write_buffer_number);
}

TEST_CASE("The node list gives every node's address", "[log-server-settings]")
{
    std::vector<std::string> ips;
    std::vector<uint16_t> ports;
    CHECK(
        txlog::ParseLogNodeList("10.0.0.1:9000, 10.0.0.2:9001", 1, &ips, &ports)
            .empty());
    CHECK(ips == std::vector<std::string>{"10.0.0.1", "10.0.0.2"});
    CHECK(ports == std::vector<uint16_t>{9000, 9001});

    CHECK_FALSE(
        txlog::ParseLogNodeList("10.0.0.1:9000", 1, &ips, &ports).empty());
    CHECK_FALSE(
        txlog::ParseLogNodeList("10.0.0.1:9000", -1, &ips, &ports).empty());
    CHECK_FALSE(
        txlog::ParseLogNodeList("10.0.0.1:9000,10.0.0.2", 0, &ips, &ports)
            .empty());
}

#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
TEST_CASE("The cloud config follows the settings", "[log-server-settings]")
{
    SECTION("Per-group object paths get per-group archive defaults")
    {
        INIReader reader = Parse(
            "[rocksdb_cloud]\n"
            "object_path = txlog_g0,txlog_g1\n"
            "bucket_name = logs\n");
        txlog::LogServerSettings settings;
        CHECK(txlog::ReadLogServerSettings(reader, &settings).empty());
        txlog::RocksDBCloudConfig config;
        REQUIRE(txlog::BuildRocksDBCloudConfig(settings, &config).empty());
        CHECK(config.object_path_ == "txlog_g0,txlog_g1");
        CHECK(config.archive_object_path_ ==
              "txlog_g0_archives,txlog_g1_archives");
        CHECK(config.bucket_name_ == "logs");
    }

    SECTION("An OSS URL list is validated and gives the archive defaults")
    {
        txlog::LogServerSettings settings;
        settings.oss_url = "s3://b/p0,s3://b/p1";
        txlog::RocksDBCloudConfig config;
        REQUIRE(txlog::BuildRocksDBCloudConfig(settings, &config).empty());
        CHECK(config.archive_object_path_ == "p0_archives,p1_archives");
        settings.oss_url = "s3://b/p0,nope";
        CHECK_FALSE(txlog::BuildRocksDBCloudConfig(settings, &config).empty());
        // A single URL is validated too: no object path.
        settings.oss_url = "s3://logs";
        CHECK_FALSE(txlog::BuildRocksDBCloudConfig(settings, &config).empty());
        // A single URL's archives follow the path in the URL, not the
        // object_path setting.
        settings.oss_url = "s3://logs/p";
        REQUIRE(txlog::BuildRocksDBCloudConfig(settings, &config).empty());
        CHECK(config.archive_object_path_ == "p_archives");
    }

    SECTION("An archive path given empty disables archiving")
    {
        INIReader empty = Parse(
            "[rocksdb_cloud]\n"
            "object_path = p\n"
            "archive_object_path =\n");
        txlog::LogServerSettings settings;
        CHECK(txlog::ReadLogServerSettings(empty, &settings).empty());
        CHECK(settings.archive_object_path_given);
        txlog::RocksDBCloudConfig config;
        REQUIRE(txlog::BuildRocksDBCloudConfig(settings, &config).empty());
        CHECK(config.archive_object_path_.empty());

        // Not given at all: the default.
        INIReader absent = Parse("[rocksdb_cloud]\nobject_path = p\n");
        txlog::LogServerSettings defaults;
        CHECK(txlog::ReadLogServerSettings(absent, &defaults).empty());
        CHECK_FALSE(defaults.archive_object_path_given);
        REQUIRE(txlog::BuildRocksDBCloudConfig(defaults, &config).empty());
        CHECK(config.archive_object_path_ == "p_archives");

        // An attached server keeps the empty value too.
        INIReader attach = Parse("[rocksdb_cloud]\narchive_object_path =\n");
        txlog::LogServerSettings attached = txlog::AttachLogDefaults();
        CHECK(txlog::ReadLogServerSettings(attach, &attached).empty());
        REQUIRE(txlog::BuildRocksDBCloudConfig(attached, &config).empty());
        txlog::AttachedBucketLayout(attached, &config);
        CHECK(config.archive_object_path_.empty());
    }

    SECTION("A bad purger schedule is refused")
    {
        txlog::LogServerSettings settings;
        settings.log_purger_schedule = "noon";
        txlog::RocksDBCloudConfig config;
        CHECK_FALSE(txlog::BuildRocksDBCloudConfig(settings, &config).empty());
    }

    SECTION("An attached server keeps its bucket per start group id")
    {
        INIReader reader = Parse(
            "[local]\n"
            "start_log_group_id = 3\n"
            "[rocksdb_cloud]\n"
            "bucket_prefix = pre-\n"
            "bucket_name = logs\n");
        txlog::LogServerSettings settings = txlog::AttachLogDefaults();
        CHECK(txlog::ReadLogServerSettings(reader, &settings).empty());
        txlog::RocksDBCloudConfig config;
        REQUIRE(txlog::BuildRocksDBCloudConfig(settings, &config).empty());
        txlog::AttachedBucketLayout(settings, &config);
        CHECK(config.bucket_prefix_ == "pre-3-");
        CHECK(config.object_path_.empty());
        CHECK(config.archive_object_path_ == "pre-3-logs_archives");

        // With an OSS URL, an attached server's archives follow the URL's
        // path, as at startup.
        txlog::LogServerSettings with_url = txlog::AttachLogDefaults();
        with_url.oss_url = "s3://logs/p";
        REQUIRE(txlog::BuildRocksDBCloudConfig(with_url, &config).empty());
        txlog::AttachedBucketLayout(with_url, &config);
        CHECK(config.archive_object_path_ == "p_archives");

        // With an object path list, the archives follow the paths.
        settings.object_path = "g0,g1";
        REQUIRE(txlog::BuildRocksDBCloudConfig(settings, &config).empty());
        txlog::AttachedBucketLayout(settings, &config);
        CHECK(config.bucket_prefix_ == "pre-3-");
        CHECK(config.archive_object_path_ == "g0_archives,g1_archives");
    }
}
#endif
