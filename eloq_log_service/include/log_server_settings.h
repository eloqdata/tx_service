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
 * @file log_server_settings.h
 * @brief The settings of a standalone log server, and the one place that reads
 * them from a config file.
 *
 * Two entry points configure a standalone log server: launch_sv, from its
 * flags and the file named by --config_path, and LogServiceImpl::AttachLog,
 * from the file the control plane names. Both read the same keys in the same
 * sections through ReadLogServerSettings:
 * - [local]: the node list (conf), node id, start group id, storage paths,
 *   snapshot and checkpoint settings;
 * - [rocksdb]: the log state's RocksDB tuning;
 * - [rocksdb_cloud]: the RocksDB Cloud location (object_path or oss_url,
 *   bucket, region, endpoint), archive, cache and purge settings, and keys.
 * Each key is named like the launch_sv flag that overrides it. A log server
 * inside a tx node is configured differently, through txlog_-prefixed keys
 * (core/src/log_init.cpp).
 */
#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <type_traits>
#include <vector>

#include "INIReader.h"
#include "log_utils.h"

#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
#include <ctime>
#include <iomanip>
#include <sstream>

#include "log_group_cloud_paths.h"
#include "rocksdb_cloud_config.h"
#endif

namespace txlog
{
/**
 * @brief Settings of a standalone log server, named like their config keys.
 *
 * The defaults are launch_sv's; AttachLogDefaults() lists where AttachLog's
 * differ. Sizes stay strings ("64MB") until a config is built from them.
 */
struct LogServerSettings
{
    // [local]
    uint32_t start_log_group_id{0};   ///< Id of the deployment's first group.
    std::string conf;                 ///< Log nodes, "ip:port,ip:port,...".
    int32_t node_id{0};               ///< This node's index in conf.
    uint32_t snapshot_interval{600};  ///< Raft snapshot interval, seconds.
    std::string storage_path{"/tmp/log_service/raft_data"};  ///< Raft root.
    /** Log state root; empty means <storage_path>/rocksdb. */
    std::string rocksdb_storage_path;
    uint32_t log_group_replica_num{3};      ///< Replicas per log group.
    bool enable_request_checkpoint{false};  ///< Groups ask for checkpoints.
    uint32_t check_replay_log_size_interval_sec{10};  ///< Size check period.
    /** Replay log size that asks tx nodes for a checkpoint. */
    std::string notify_checkpointer_threshold_size{"1GB"};
    uint64_t txlog_cdc_retention_seconds{0};  ///< Change data kept for CDC.

    // [rocksdb]
    uint32_t rocksdb_max_write_buffer_number{4};  ///< Memtables per state.
    uint32_t rocksdb_max_background_jobs{12};     ///< Background jobs.
    std::string rocksdb_target_file_size_base{"64MB"};  ///< Target SST size.
    std::string rocksdb_sst_files_size_limit{"500MB"};  ///< Local SST limit.
    uint32_t rocksdb_scan_threads{1};  ///< Scan threads of each log state.
    /** Data log queue limit of a cloud log state. */
    uint32_t in_mem_data_log_queue_size_high_watermark{50 * 10000};

    // [rocksdb_cloud]
    std::string aws_access_key_id;  ///< S3 builds only.
    std::string aws_secret_key;     ///< S3 builds only.
    /** OSS URL, or one per log group; decides the location when set. */
    std::string oss_url;
    std::string region;         ///< Cloud region.
    std::string bucket_name;    ///< Bucket name (legacy location setting).
    std::string bucket_prefix;  ///< Bucket name prefix (legacy).
    /** Object path, or one per log group (legacy location setting). */
    std::string object_path{"rocksdb_cloud"};
    std::string endpoint_url;                   ///< Storage endpoint (legacy).
    std::string sst_file_cache_size{"5GB"};     ///< Local SST cache size.
    uint32_t sst_file_cache_num_shard_bits{5};  ///< SST cache shard bits.
    uint32_t rocksdb_cloud_ready_timeout{10};   ///< New leader DB wait, s.
    uint32_t rocksdb_cloud_file_deletion_delay{3600};  ///< Deletion delay, s.
    uint32_t log_retention_days{90};  ///< Days the purger keeps logs.
    std::string log_purger_schedule{"00:00:01"};  ///< Daily purge, HH:MM:SS.
    /**
     * Archive path, or one per log group. Meaningful only when
     * archive_object_path_given; given empty, it disables archiving.
     */
    std::string archive_object_path;
    /**
     * Whether archive_object_path was given (on launch_sv's command line or
     * in the config file), even empty. Not given, each location entry gets
     * <object path>_archives (BuildRocksDBCloudConfig).
     */
    bool archive_object_path_given{false};
    uint32_t archive_move_interval_seconds{600};  ///< Archive move period, s.
    std::string prefer_zone;   ///< WITH_CLOUD_AZ_INFO builds only.
    std::string current_zone;  ///< WITH_CLOUD_AZ_INFO builds only.
};

/**
 * @brief The defaults AttachLog has always used.
 *
 * They differ from launch_sv's in two places, kept so that an attached server
 * keeps its data and its cache: no object path (the DB sits at the root of a
 * bucket per start group id, see AttachedBucketLayout) and a 10GB SST cache.
 *
 * @return The defaults.
 */
inline LogServerSettings AttachLogDefaults()
{
    LogServerSettings settings;
    settings.object_path = "";
    settings.sst_file_cache_size = "10GB";
    return settings;
}

/**
 * @brief Reads the settings a config file gives.
 *
 * Every key the file does not give keeps its value in settings, and so does
 * every key keep() selects (launch_sv keeps the flags set on its command
 * line). Keys are read only in the builds that use them, as launch_sv defines
 * the matching flags only there.
 *
 * @param reader The parsed config file.
 * @param keep Returns true for a key whose current value wins over the file;
 * may be empty.
 * @param[in,out] settings The defaults on entry; the settings on return.
 */
inline void ReadLogServerSettings(
    const INIReader &reader,
    const std::function<bool(const std::string &key)> &keep,
    LogServerSettings *settings)
{
    auto read_string =
        [&](const char *section, const char *key, std::string *value)
    {
        if (!keep || !keep(key))
        {
            *value = reader.GetString(section, key, *value);
        }
    };
    auto read_bool = [&](const char *section, const char *key, bool *value)
    {
        if (!keep || !keep(key))
        {
            *value = reader.GetBoolean(section, key, *value);
        }
    };
    // INIReader returns long; every integer setting fits.
    auto read_int = [&](const char *section, const char *key, auto *value)
    {
        if (!keep || !keep(key))
        {
            *value = static_cast<std::remove_reference_t<decltype(*value)>>(
                reader.GetInteger(section, key, static_cast<int64_t>(*value)));
        }
    };

    read_int("local", "start_log_group_id", &settings->start_log_group_id);
    read_string("local", "conf", &settings->conf);
    read_int("local", "node_id", &settings->node_id);
    read_int("local", "snapshot_interval", &settings->snapshot_interval);
    read_string("local", "storage_path", &settings->storage_path);
    read_string(
        "local", "rocksdb_storage_path", &settings->rocksdb_storage_path);
    read_int(
        "local", "log_group_replica_num", &settings->log_group_replica_num);
    read_bool("local",
              "enable_request_checkpoint",
              &settings->enable_request_checkpoint);
    read_int("local",
             "check_replay_log_size_interval_sec",
             &settings->check_replay_log_size_interval_sec);
    read_string("local",
                "notify_checkpointer_threshold_size",
                &settings->notify_checkpointer_threshold_size);
    read_int("local",
             "txlog_cdc_retention_seconds",
             &settings->txlog_cdc_retention_seconds);

    read_int("rocksdb",
             "rocksdb_max_write_buffer_number",
             &settings->rocksdb_max_write_buffer_number);
    read_int("rocksdb",
             "rocksdb_max_background_jobs",
             &settings->rocksdb_max_background_jobs);
    read_string("rocksdb",
                "rocksdb_target_file_size_base",
                &settings->rocksdb_target_file_size_base);
    read_string("rocksdb",
                "rocksdb_sst_files_size_limit",
                &settings->rocksdb_sst_files_size_limit);
    read_int(
        "rocksdb", "rocksdb_scan_threads", &settings->rocksdb_scan_threads);
    read_int("rocksdb",
             "in_mem_data_log_queue_size_high_watermark",
             &settings->in_mem_data_log_queue_size_high_watermark);

#if defined(LOG_STATE_TYPE_RKDB_S3)
    read_string(
        "rocksdb_cloud", "aws_access_key_id", &settings->aws_access_key_id);
    read_string("rocksdb_cloud", "aws_secret_key", &settings->aws_secret_key);
#endif
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
    read_string("rocksdb_cloud", "oss_url", &settings->oss_url);
    read_string("rocksdb_cloud", "region", &settings->region);
    read_string("rocksdb_cloud", "bucket_name", &settings->bucket_name);
    read_string("rocksdb_cloud", "bucket_prefix", &settings->bucket_prefix);
    read_string("rocksdb_cloud", "object_path", &settings->object_path);
    read_string("rocksdb_cloud", "endpoint_url", &settings->endpoint_url);
    read_string(
        "rocksdb_cloud", "sst_file_cache_size", &settings->sst_file_cache_size);
    read_int("rocksdb_cloud",
             "sst_file_cache_num_shard_bits",
             &settings->sst_file_cache_num_shard_bits);
    read_int("rocksdb_cloud",
             "rocksdb_cloud_ready_timeout",
             &settings->rocksdb_cloud_ready_timeout);
    read_int("rocksdb_cloud",
             "rocksdb_cloud_file_deletion_delay",
             &settings->rocksdb_cloud_file_deletion_delay);
    read_int(
        "rocksdb_cloud", "log_retention_days", &settings->log_retention_days);
    read_string(
        "rocksdb_cloud", "log_purger_schedule", &settings->log_purger_schedule);
    // An archive path given empty disables archiving, so the key's presence
    // counts, not only its value: GetString reads an empty value as missing.
    if ((!keep || !keep("archive_object_path")) &&
        reader.HasValue("rocksdb_cloud", "archive_object_path"))
    {
        settings->archive_object_path =
            reader.Get("rocksdb_cloud", "archive_object_path", "");
        settings->archive_object_path_given = true;
    }
    read_int("rocksdb_cloud",
             "archive_move_interval_seconds",
             &settings->archive_move_interval_seconds);
#endif
#ifdef WITH_CLOUD_AZ_INFO
    read_string("rocksdb_cloud", "prefer_zone", &settings->prefer_zone);
    read_string("rocksdb_cloud", "current_zone", &settings->current_zone);
#endif
}

/**
 * @brief The log state's storage root.
 *
 * @param settings The settings.
 * @return rocksdb_storage_path, or <storage_path>/rocksdb when it is empty.
 */
inline std::string LogStateStoragePath(const LogServerSettings &settings)
{
    return settings.rocksdb_storage_path.empty()
               ? settings.storage_path + "/rocksdb"
               : settings.rocksdb_storage_path;
}

/**
 * @brief Splits the node list and checks this node's index in it.
 *
 * @param conf The node list, "ip:port,ip:port,...".
 * @param node_id This node's index in the list.
 * @param[out] ips Receives the hosts, in node order.
 * @param[out] ports Receives the ports, parallel to ips.
 * @return An error message; empty on success.
 */
inline std::string ParseLogNodeList(const std::string &conf,
                                    int32_t node_id,
                                    std::vector<std::string> *ips,
                                    std::vector<uint16_t> *ports)
{
    ips->clear();
    ports->clear();
    const std::vector<std::string> ip_port_list = split(conf, ",");
    if (node_id < 0 || static_cast<size_t>(node_id) >= ip_port_list.size())
    {
        return "Invalid configuration: `node_id` must be less than node size, "
               "node id = " +
               std::to_string(node_id) +
               ", node size = " + std::to_string(ip_port_list.size());
    }
    for (const std::string &ip_port : ip_port_list)
    {
        const size_t colon = ip_port.find(':');
        if (colon == std::string::npos)
        {
            return "Invalid configuration: expecting ip:port,ip:port,... in "
                   "conf";
        }
        ips->push_back(ip_port.substr(0, colon));
        ports->push_back(
            static_cast<uint16_t>(std::stoi(ip_port.substr(colon + 1))));
    }
    return "";
}

#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
/**
 * @brief Builds the RocksDB Cloud config from the settings.
 *
 * Every OSS URL, single or in a list, is validated here (each group's log
 * state parses its own URL again when it opens). Without an archive path
 * given, each location entry gets <object path>_archives, where an OSS URL's
 * object path is the path in the URL (s3://logs/p gives p_archives), as in a
 * tx node; an archive path given empty disables archiving.
 *
 * @param settings The settings.
 * @param[out] config Receives the config; per-group lists are kept as lists
 * for LogServiceImpl::AddLogReplicas to resolve.
 * @return An error message; empty on success.
 */
inline std::string BuildRocksDBCloudConfig(const LogServerSettings &settings,
                                           RocksDBCloudConfig *config)
{
    *config = RocksDBCloudConfig{};
#if defined(LOG_STATE_TYPE_RKDB_S3)
    config->aws_access_key_id_ = settings.aws_access_key_id;
    config->aws_secret_key_ = settings.aws_secret_key;
#endif
    config->oss_url_ = settings.oss_url;
    config->region_ = settings.region;
    config->bucket_name_ = settings.bucket_name;
    config->bucket_prefix_ = settings.bucket_prefix;
    config->object_path_ = settings.object_path;
    config->endpoint_url_ = settings.endpoint_url;
    config->sst_file_cache_size_ = parse_size(settings.sst_file_cache_size);
    config->sst_file_cache_num_shard_bits_ =
        static_cast<int>(settings.sst_file_cache_num_shard_bits);
    config->db_ready_timeout_us_ =
        settings.rocksdb_cloud_ready_timeout * 1000 * 1000;
    config->db_file_deletion_delay_ =
        settings.rocksdb_cloud_file_deletion_delay;
    config->log_retention_days_ = settings.log_retention_days;
    config->archive_move_interval_seconds_ =
        settings.archive_move_interval_seconds;

    // Every OSS URL is validated here, a single one included, so that a bad
    // URL fails the configuration instead of the cloud open later.
    std::string location_object_paths = settings.object_path;
    if (!settings.oss_url.empty())
    {
        std::string url_object_paths;
        const std::string url_err =
            ObjectPathsOfOssUrls(settings.oss_url, &url_object_paths);
        if (!url_err.empty())
        {
            return "invalid oss_url: " + url_err;
        }
        location_object_paths = url_object_paths;
    }
    config->archive_object_path_ =
        !settings.archive_object_path_given
            ? DefaultArchivePaths(location_object_paths)
            : settings.archive_object_path;

    std::tm purger_tm{};
    std::istringstream purger_schedule(settings.log_purger_schedule);
    purger_schedule >> std::get_time(&purger_tm, "%H:%M:%S");
    if (purger_schedule.fail())
    {
        return "the argument `log_purger_schedule` has invalid time format, "
               "expected HH:MM:SS";
    }
    config->log_purger_starting_hour_ = purger_tm.tm_hour;
    config->log_purger_starting_minute_ = purger_tm.tm_min;
    config->log_purger_starting_second_ = purger_tm.tm_sec;
    return "";
}

/**
 * @brief Applies the bucket naming AttachLog has always used.
 *
 * An attached server keeps its DB in the bucket <bucket_prefix><start group
 * id>-<bucket_name>. Without any location setting (no object_path and no
 * oss_url in the file, the only form AttachLog read before) and without an
 * archive path, the default archive path is that bucket's name plus
 * "_archives", as it always was; with a location, the archive defaults
 * follow it, as in launch_sv. An archive path given, even empty, is kept.
 *
 * @param settings The settings read for the attach.
 * @param[in,out] config The config BuildRocksDBCloudConfig built.
 */
inline void AttachedBucketLayout(const LogServerSettings &settings,
                                 RocksDBCloudConfig *config)
{
    config->bucket_prefix_ = settings.bucket_prefix +
                             std::to_string(settings.start_log_group_id) + '-';
    if (!settings.archive_object_path_given && settings.object_path.empty() &&
        settings.oss_url.empty())
    {
        config->archive_object_path_ =
            config->bucket_prefix_ + settings.bucket_name + "_archives";
    }
}
#endif
}  // namespace txlog
