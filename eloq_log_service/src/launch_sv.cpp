#include <gflags/gflags.h>
#include <gflags/gflags_declare.h>
#include <unistd.h>

#include <cassert>
#include <cstdint>
#include <iostream>
#include <string>
#include <vector>

#include "log_server.h"
#include "log_server_settings.h"
#include "log_utils.h"

#if BRPC_WITH_GLOG
#include "glog_error_logging.h"
#endif

#ifdef OVERRIDE_GFLAGS_NAMESPACE
namespace GFLAGS_NAMESPACE = gflags;
#else
#ifndef GFLAGS_NAMESPACE
namespace GFLAGS_NAMESPACE = google;
#endif
#endif

#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
#include "rocksdb_cloud_config.h"
#endif

#if defined(LOG_STATE_TYPE_RKDB_S3)
#include <aws/core/Aws.h>
#endif

DEFINE_string(config_path, "", "Configuration file path");

DEFINE_uint32(start_log_group_id, 0, "Start log group id");
DEFINE_string(conf, "", "Initial configuration of all group");
DEFINE_int32(node_id, 0, "node id in conf");
DEFINE_uint32(snapshot_interval, 600, "snapshot interval");
DEFINE_string(storage_path, "/tmp/log_service/raft_data", "raft storage path");
DEFINE_string(rocksdb_storage_path, "", "Storage path for rocksdb");
DEFINE_uint32(in_mem_data_log_queue_size_high_watermark,
              50 * 10000,
              "In memory data log queue max size");
DEFINE_uint32(log_group_replica_num, 3, "replica number in one log group");
DEFINE_uint32(rocksdb_max_write_buffer_number,
              4,
              "Max memtables (64 MB each) of the log state's RocksDB");
DEFINE_uint32(rocksdb_max_background_jobs, 12, "Max background jobs");
DEFINE_string(rocksdb_target_file_size_base,
              "64MB",
              "Target file size base for rocksdb");
DEFINE_string(rocksdb_sst_files_size_limit,
              "500MB",
              "The total RocksDB sst files size before purge");

DEFINE_bool(enable_request_checkpoint,
            false,
            "Enable sending checkpoint requests when the criteria are met.");

DEFINE_uint32(check_replay_log_size_interval_sec,
              10,
              "The interval for checking txlogs size used in tx recovery.");

DEFINE_string(notify_checkpointer_threshold_size,
              "1GB",
              "When the size of non-checkpoint txlogs reache this threshold, "
              "the log_service sends a checkpoint request to tx_service.");

DEFINE_uint64(txlog_cdc_retention_seconds,
              0,
              "How far behind the checkpoint the log state keeps the data log "
              "for change data capture: no purge removes a record within this "
              "window. 0 keeps no window.");

DEFINE_bool(enable_brpc_builtin_services,
            true,
            "Enable showing brpc builtin services through http.");

DEFINE_uint32(rocksdb_scan_threads, 1, "The number of rocksdb scan threads");

#if defined(LOG_STATE_TYPE_RKDB_S3)
DEFINE_string(aws_access_key_id, "", "AWS_ACCESS_KEY_ID");
DEFINE_string(aws_secret_key, "", "AWS_SECRET_KEY");
#endif

#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
DEFINE_string(oss_url,
              "",
              "OSS URL. Format: s3://{bucket}/{path}, gs://{bucket}/{path}, or "
              "http(s)://{host}:{port}/{bucket}/{path}. "
              "Takes precedence over legacy config if provided. A "
              "comma-separated list gives one URL per log group, in log group "
              "id order.");
DEFINE_string(region, "", "Cloud service regin");
DEFINE_string(bucket_name,
              "",
              "Cloud storage bucket name (legacy, use oss_url instead)");
DEFINE_string(
    bucket_prefix,
    "",
    "Cloud storage bucket prefix (legacy, not supported with oss_url)");
DEFINE_string(object_path,
              "rocksdb_cloud",
              "Cloud storage object path, used to store the log files (legacy, "
              "use oss_url instead). A node that hosts replicas of several log "
              "groups needs one path per log group: a comma-separated list in "
              "log group id order, the same on every node.");
DEFINE_string(sst_file_cache_size, "5GB", "Local sst cache size");
DEFINE_uint32(sst_file_cache_num_shard_bits,
              5,
              "Number of shards for sst file cache, default is 2^5 = 32");
DEFINE_uint32(
    rocksdb_cloud_ready_timeout,
    10,
    "Timeout before rocksdb cloud becoming ready on new log group leader");
DEFINE_uint32(rocksdb_cloud_file_deletion_delay,
              3600,
              "The file deletion delay for rocksdb cloud file");
DEFINE_uint32(log_retention_days,
              90,
              "The number of days for which logs should be retained");
DEFINE_string(log_purger_schedule,
              "00:00:01",
              "Time (in regular format: HH:MM:SS) to run log purger daily, "
              "deleting logs older than log_retention_days.");
DEFINE_string(archive_object_path,
              "",
              "Cloud storage object path for archive files, in the bucket "
              "of the log state. Not set: <object path>_archives for each "
              "location entry (the path in an OSS URL). Set empty: archiving "
              "is disabled. A comma-separated list gives one path per log "
              "group.");
DEFINE_uint32(archive_move_interval_seconds,
              600,
              "Interval in seconds between archive move operations. Default: "
              "600 (10 minutes).");
DEFINE_string(
    endpoint_url,
    "",
    "Cloud storage service endpoint url (legacy, use oss_url instead)");
#endif
#ifdef WITH_CLOUD_AZ_INFO
DEFINE_string(prefer_zone, "", "user preferred deployed availability zone");
DEFINE_string(current_zone,
              "",
              "the log service server node deployed on currently");
#endif

DEFINE_string(log_file_name_prefix,
              "log-service.log",
              "Sets the prefix for log files. Default is 'log-service.log'");

#if defined(LOG_STATE_TYPE_RKDB_S3)
Aws::SDKOptions aws_options;

static void aws_init()
{
    aws_options.httpOptions.installSigPipeHandler = true;
    aws_options.loggingOptions.logLevel = Aws::Utils::Logging::LogLevel::Info;
    Aws::InitAPI(aws_options);
}

static void aws_deinit()
{
    Aws::ShutdownAPI(aws_options);
}
#endif

/**
 * @brief launch_sv's flags as log server settings.
 *
 * main() applies the config file to the flags first, so the settings follow
 * the command line, then the config file, then the flags' defaults.
 *
 * @return The settings the flags give.
 */
static txlog::LogServerSettings SettingsFromFlags()
{
    txlog::LogServerSettings settings;
    settings.start_log_group_id = FLAGS_start_log_group_id;
    settings.conf = FLAGS_conf;
    settings.node_id = FLAGS_node_id;
    settings.snapshot_interval = FLAGS_snapshot_interval;
    settings.storage_path = FLAGS_storage_path;
    settings.rocksdb_storage_path = FLAGS_rocksdb_storage_path;
    settings.log_group_replica_num = FLAGS_log_group_replica_num;
    settings.enable_request_checkpoint = FLAGS_enable_request_checkpoint;
    settings.check_replay_log_size_interval_sec =
        FLAGS_check_replay_log_size_interval_sec;
    settings.notify_checkpointer_threshold_size =
        FLAGS_notify_checkpointer_threshold_size;
    settings.txlog_cdc_retention_seconds = FLAGS_txlog_cdc_retention_seconds;
    settings.rocksdb_max_write_buffer_number =
        FLAGS_rocksdb_max_write_buffer_number;
    settings.rocksdb_max_background_jobs = FLAGS_rocksdb_max_background_jobs;
    settings.rocksdb_target_file_size_base =
        FLAGS_rocksdb_target_file_size_base;
    settings.rocksdb_sst_files_size_limit = FLAGS_rocksdb_sst_files_size_limit;
    settings.rocksdb_scan_threads = FLAGS_rocksdb_scan_threads;
    settings.in_mem_data_log_queue_size_high_watermark =
        FLAGS_in_mem_data_log_queue_size_high_watermark;
#if defined(LOG_STATE_TYPE_RKDB_S3)
    settings.aws_access_key_id = FLAGS_aws_access_key_id;
    settings.aws_secret_key = FLAGS_aws_secret_key;
#endif
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
    settings.oss_url = FLAGS_oss_url;
    settings.region = FLAGS_region;
    settings.bucket_name = FLAGS_bucket_name;
    settings.bucket_prefix = FLAGS_bucket_prefix;
    settings.object_path = FLAGS_object_path;
    settings.endpoint_url = FLAGS_endpoint_url;
    settings.sst_file_cache_size = FLAGS_sst_file_cache_size;
    settings.sst_file_cache_num_shard_bits =
        FLAGS_sst_file_cache_num_shard_bits;
    settings.rocksdb_cloud_ready_timeout = FLAGS_rocksdb_cloud_ready_timeout;
    settings.rocksdb_cloud_file_deletion_delay =
        FLAGS_rocksdb_cloud_file_deletion_delay;
    settings.log_retention_days = FLAGS_log_retention_days;
    settings.log_purger_schedule = FLAGS_log_purger_schedule;
    settings.archive_object_path = FLAGS_archive_object_path;
    // Set on the command line or in the config file (main() applied it to
    // the flags), even empty, which disables archiving.
    settings.archive_object_path_given =
        !gflags::GetCommandLineFlagInfoOrDie("archive_object_path").is_default;
    settings.archive_move_interval_seconds =
        FLAGS_archive_move_interval_seconds;
#endif
#ifdef WITH_CLOUD_AZ_INFO
    settings.prefer_zone = FLAGS_prefer_zone;
    settings.current_zone = FLAGS_current_zone;
#endif
    return settings;
}

/**
 * @brief Runs a log server with the settings until the process ends.
 *
 * @param settings The log server settings.
 * @param rocksdb_cloud_config The RocksDB Cloud config built from them.
 * @return false if the log server did not start (a bad node list, or a
 * configuration the server refuses, such as one cloud path for several log
 * groups); it does not return while the server runs.
 */
bool launch(const txlog::LogServerSettings &settings
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
            ,
            const txlog::RocksDBCloudConfig &rocksdb_cloud_config
#endif
)
{
    std::vector<std::string> ip_list;
    std::vector<uint16_t> port_list;
    const std::string conf_err = txlog::ParseLogNodeList(
        settings.conf, settings.node_id, &ip_list, &port_list);
    if (!conf_err.empty())
    {
        LOG(ERROR) << conf_err;
        if (!FLAGS_alsologtostderr)
        {
            std::cout << "Failed to start LogServer: " << conf_err << std::endl;
        }
        return false;
    }

    uint64_t notify_checkpointer_threshold_size =
        txlog::parse_size(settings.notify_checkpointer_threshold_size);
#if defined(LOG_STATE_TYPE_RKDB_ALL)
    uint64_t rocksdb_target_file_size_base =
        txlog::parse_size(settings.rocksdb_target_file_size_base);
#if !defined(LOG_STATE_TYPE_RKDB_CLOUD)
    size_t rocksdb_sst_files_size_limit =
        txlog::parse_size(settings.rocksdb_sst_files_size_limit);
#endif
#endif
    const uint32_t node_id = static_cast<uint32_t>(settings.node_id);
    txlog::LogServer server(node_id,
                            port_list[node_id],
                            ip_list,
                            port_list,
                            "local://" + settings.storage_path,
                            settings.start_log_group_id,
                            settings.log_group_replica_num,
#ifdef WITH_CLOUD_AZ_INFO
                            settings.prefer_zone,
                            settings.current_zone,
#endif

#if defined(LOG_STATE_TYPE_RKDB_ALL)
                            txlog::LogStateStoragePath(settings),
                            settings.rocksdb_scan_threads,
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
                            rocksdb_cloud_config,
                            settings.in_mem_data_log_queue_size_high_watermark,
#else
                            rocksdb_sst_files_size_limit,
#endif
                            settings.rocksdb_max_write_buffer_number,
                            settings.rocksdb_max_background_jobs,
                            rocksdb_target_file_size_base,
#endif
                            settings.snapshot_interval,
                            settings.enable_request_checkpoint,
                            settings.check_replay_log_size_interval_sec,
                            notify_checkpointer_threshold_size,
                            settings.txlog_cdc_retention_seconds);

    int start_status = server.Start(FLAGS_enable_brpc_builtin_services);
    if (start_status != 0)
    {
        LOG(ERROR) << "Failed to start log server, status: " << start_status;
        if (!FLAGS_alsologtostderr)
        {
            std::cout << "Failed to start LogServer, please check log file for "
                         "details."
                      << std::endl;
        }
        return false;
    }
    if (!FLAGS_alsologtostderr)
    {
        std::cout << "LogServer Started, listenning on port "
                  << port_list[node_id] << "." << std::endl;
    }

    while (true)
    {
        sleep(100);
    }
    return true;
}

void PrintHelloText()
{
    std::cout << "* Welcome to use LogServer." << std::endl;
    std::cout << "* Running logs will be written to the following path:"
              << std::endl;
    std::cout << FLAGS_log_dir << std::endl;
    std::cout << "* The above log path can be specified by arg --log_dir."
              << std::endl;
    std::cout << "* You can also run with [--help] for all available flags."
              << std::endl;
    std::cout << std::endl;
}

int main(int argc, char *argv[])
{
    // launch_sv's own defaults for library flags: as defaults, so that the
    // config file and the command line can still set them. Increase max
    // allowed rpc message size to 512mb.
    GFLAGS_NAMESPACE::SetCommandLineOptionWithMode(
        "max_body_size", "536870912", GFLAGS_NAMESPACE::SET_FLAGS_DEFAULT);
    GFLAGS_NAMESPACE::SetCommandLineOptionWithMode(
        "graceful_quit_on_sigterm",
        "true",
        GFLAGS_NAMESPACE::SET_FLAGS_DEFAULT);
    // The log's raft segments are preallocated and synced with fdatasync: an
    // append then overwrites existing blocks, and its sync needs no update of
    // the file system's metadata. An older braft cannot load a preallocated
    // open segment: before going back to one, start once with
    // raft_preallocate_segments=false.
    GFLAGS_NAMESPACE::SetCommandLineOptionWithMode(
        "raft_preallocate_segments",
        "true",
        GFLAGS_NAMESPACE::SET_FLAGS_DEFAULT);
    GFLAGS_NAMESPACE::SetCommandLineOptionWithMode(
        "raft_use_fsync_rather_than_fdatasync",
        "false",
        GFLAGS_NAMESPACE::SET_FLAGS_DEFAULT);
#if BRPC_WITH_GLOG
    SetGoogleLoggingDefaults();
#endif
    GFLAGS_NAMESPACE::ParseCommandLineFlags(&argc, &argv, true);

    // Every setting is a flag: apply the config file to the flags (a flag set
    // on the command line wins; any gflag may sit at the top level under its
    // name), then read the settings from the flags. AttachLog reads the same
    // log server keys (LogServerSettingKeys). The file goes first, so that
    // its glog flags (log_dir, logtostderr) apply when logging starts.
    std::vector<txlog::ConfigFileKey> keys = txlog::LogServerConfigFileKeys();
    keys.insert(keys.end(),
                {
                    {"local", "log_file_name_prefix", "log_file_name_prefix"},
                    {"local",
                     "enable_brpc_builtin_services",
                     "enable_brpc_builtin_services"},
                    {"cluster", "txlog_group_count", "txlog_group_count"},
                    {"cluster", "txlog_node_zones", "txlog_node_zones"},
                    {"cluster", "txlog_leader_zone", "txlog_leader_zone"},
                });
    txlog::ConfigFileValues config_values;
    std::string config_err =
        txlog::ParseConfigFile(FLAGS_config_path, &config_values);
    if (config_err.empty())
    {
        config_err = txlog::ApplyConfigFileFlags(
            config_values, keys, true, txlog::LogServerForcedFlagNames());
    }
    if (!config_err.empty())
    {
        // Logging has not started: report on the console.
        std::cerr << "Failed to start LogServer: " << config_err << std::endl;
        return -1;
    }
#if BRPC_WITH_GLOG
    InitGoogleLogging(argv);
#endif
    txlog::LogServerSettings settings = SettingsFromFlags();
#if defined(LOG_STATE_TYPE_RKDB_S3)
    // The credentials are not in their flags (LogServerConfigFileKeys).
    settings.aws_access_key_id =
        txlog::ConfigFileSecret(config_values, keys, "aws_access_key_id");
    settings.aws_secret_key =
        txlog::ConfigFileSecret(config_values, keys, "aws_secret_key");
#endif

    if (!FLAGS_alsologtostderr)
    {
        PrintHelloText();
        std::cout << "Starting log server with follow configs ..."
                  << "\n conf: " << settings.conf << "; "
                  << "start log group id: " << settings.start_log_group_id
                  << "; "
                  << "node_id: " << settings.node_id << "; "
                  << "raft storage_path: " << settings.storage_path << "; "
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
                  << "log retention days: " << settings.log_retention_days
                  << "; "
#endif
                  << std::endl;
    }
    LOG(INFO) << "log server starting... conf: " << settings.conf << "; "
              << "start log group id: " << settings.start_log_group_id << "; "
              << "node_id: " << settings.node_id << "; "
              << "raft storage_path: " << settings.storage_path << "; "
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
              << "log retention days: " << settings.log_retention_days << "; "
#endif
              << std::endl;

#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
    txlog::RocksDBCloudConfig rocksdb_cloud_config;
    const std::string cloud_err =
        txlog::BuildRocksDBCloudConfig(settings, &rocksdb_cloud_config);
    if (!cloud_err.empty())
    {
        LOG(ERROR) << "Invalid RocksDB Cloud settings: " << cloud_err;
        return 1;
    }
#if defined(LOG_STATE_TYPE_RKDB_S3)
    aws_init();
#endif
    const bool started = launch(settings, rocksdb_cloud_config);
#else
    const bool started = launch(settings);
#endif

#if defined(LOG_STATE_TYPE_RKDB_S3)
    aws_deinit();
#endif

    if (!FLAGS_alsologtostderr)
    {
        std::cout << "LogServer Stopped." << std::endl;
    }

    // A failed start exits with a failure status, so that a supervisor sees
    // it as one.
    return started ? 0 : 1;
}
