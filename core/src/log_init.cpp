#include <algorithm>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "INIReader.h"
#include "data_substrate.h"
#include "log_server.h"
#include "log_utils.h"
#include "sharder.h"
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
#include "rocksdb_cloud_config.h"
#endif

DEFINE_string(txlog_service_list, "", "Log group servers configuration");
DEFINE_int32(txlog_group_replica_num, 3, "Replica number of one log group");
DEFINE_string(log_service_data_path, "", "path for log_service data");

DEFINE_string(txlog_rocksdb_storage_path,
              "",
              "Storage path for txlog rocksdb state");
DEFINE_uint32(txlog_rocksdb_max_write_buffer_number,
              4,
              "Max memtables (64 MB each) of the log state's RocksDB");
DEFINE_string(txlog_rocksdb_sst_files_size_limit,
              "500MB",
              "The total RocksDB sst files size before purge");
DEFINE_uint32(txlog_rocksdb_scan_threads,
              1,
              "The number of rocksdb scan threads");

DEFINE_uint32(txlog_rocksdb_max_background_jobs, 12, "Max background jobs");
DEFINE_string(txlog_rocksdb_target_file_size_base,
              "64MB",
              "Target file size base for rocksdb");

DEFINE_uint32(logserver_snapshot_interval, 600, "logserver_snapshot interval");

DEFINE_bool(enable_txlog_request_checkpoint,
            true,
            "Enable txlog server sending checkpoint requests when the criteria "
            "are met.");

#if defined(LOG_STATE_TYPE_RKDB_S3)
DECLARE_string(aws_access_key_id);
DECLARE_string(aws_secret_key);
#endif
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
DEFINE_string(txlog_rocksdb_cloud_region,
              "ap-northeast-1",
              "Cloud service regin");
DEFINE_string(txlog_rocksdb_cloud_bucket_name,
              "rocksdb-cloud-test",
              "Cloud storage bucket name");
DEFINE_string(txlog_rocksdb_cloud_bucket_prefix,
              "txlog-",
              "Cloud storage bucket prefix");
DEFINE_string(txlog_rocksdb_cloud_object_path,
              "eloqkv_txlog",
              "Cloud storage object path, if not set, will use bucket name and "
              "prefix. A node that hosts replicas of several log groups needs "
              "one path per log group: a comma-separated list in log group id "
              "order, the same on every node.");
DEFINE_uint32(
    txlog_rocksdb_cloud_ready_timeout,
    10,
    "Timeout before rocksdb cloud becoming ready on new log group leader");
DEFINE_uint32(txlog_rocksdb_cloud_file_deletion_delay,
              3600,
              "The file deletion delay for rocksdb cloud file");
DEFINE_uint32(txlog_rocksdb_cloud_log_retention_days,
              90,
              "The number of days for which logs should be retained");
DEFINE_string(txlog_rocksdb_cloud_log_purger_schedule,
              "00:00:01",
              "Time (in regular format: HH:MM:SS) to run log purger daily, "
              "deleting logs older than log_retention_days.");
DEFINE_uint32(txlog_in_mem_data_log_queue_size_high_watermark,
              50 * 10000,
              "In memory data log queue max size");
DEFINE_string(txlog_rocksdb_cloud_s3_endpoint_url,
              "",
              "Endpoint url of cloud storage service");
DEFINE_string(txlog_rocksdb_cloud_sst_file_cache_size,
              "3GB",
              "Local sst cache size for txlog");
DEFINE_uint32(txlog_rocksdb_cloud_sst_file_cache_num_shard_bits,
              0,
              "TxLog RocksDB Cloud SST file cache num shard bits");
DEFINE_string(
    txlog_rocksdb_cloud_object_store_service_url,
    "",
    "Object Store Service URL for txlog RocksDB Cloud storage. Format: "
    "s3://{bucket}/{path}, gs://{bucket}/{path}, or "
    "http(s)://{host}:{port}/{bucket}/{path}. "
    "Takes precedence over legacy config if provided. A comma-separated list "
    "gives one URL per log group, in log group id order.");
DEFINE_string(txlog_rocksdb_cloud_archive_object_path,
              "",
              "S3 object path (prefix) for archiving old log state SST files. "
              "If not set, defaults to txlog_rocksdb_cloud_object_path + "
              "\"_archives\" (for each entry of a per-group list). A "
              "comma-separated list gives one path per log group.");
DEFINE_uint32(txlog_rocksdb_cloud_archive_move_interval_seconds,
              600,
              "Interval in seconds for Stage 1 purger to move SST files from "
              "active DB to archive path. Default: 600 (10 minutes).");
#endif
#ifdef WITH_CLOUD_AZ_INFO
DEFINE_string(txlog_rocksdb_cloud_prefer_zone,
              "",
              "user preferred deployed availability zone");
DEFINE_string(txlog_rocksdb_cloud_current_zone,
              "",
              "the log service server node deployed on currently");
#endif

DEFINE_uint32(check_replay_log_size_interval_sec,
              10,
              "The interval for checking replay log size.");

DEFINE_string(notify_checkpointer_threshold_size,
              "1GB",
              "When the replay log size reaches this threshold the txlog "
              "server sends a checkpoint request to tx_service.");

DEFINE_uint64(txlog_cdc_retention_seconds,
              0,
              "How far behind the checkpoint the log state keeps the data log "
              "for change data capture: no purge removes a record within this "
              "window. Set it above the worst-case CDC consumer lag. 0 keeps "
              "no window, so every checkpointed record may be purged.");

std::vector<std::pair<std::string, uint16_t>>
DataSubstrate::NodeGroupLogAddresses(
    const std::unordered_map<uint32_t, std::vector<txservice::NodeConfig>>
        &ng_configs)
{
    std::vector<std::pair<std::string, uint16_t>> addresses;
    for (const auto &[ng_id, members] : ng_configs)
    {
        if (ng_id >= addresses.size())
        {
            addresses.resize(ng_id + 1);
        }
        // Not the member whose node id is ng_id: standbys take node ids
        // without adding a node group, so a tx node added later gets a larger
        // node id than its node group's, and that id can be a standby's.
        const auto leader = std::find_if(members.begin(),
                                         members.end(),
                                         [](const txservice::NodeConfig &member)
                                         { return member.is_candidate_; });
        if (leader != members.end())
        {
            addresses.at(ng_id) = {leader->host_name_,
                                   static_cast<uint16_t>(leader->port_ + 2)};
        }
    }
    return addresses;
}

bool DataSubstrate::InitializeLogService(const INIReader &config_reader)
{
    std::string txlog_service =
        !CheckCommandLineFlagIsDefault("txlog_service_list")
            ? FLAGS_txlog_service_list
            : config_reader.GetString(
                  "cluster", "txlog_service_list", FLAGS_txlog_service_list);
    uint32_t txlog_group_replica_num =
        !CheckCommandLineFlagIsDefault("txlog_group_replica_num")
            ? FLAGS_txlog_group_replica_num
            : config_reader.GetInteger("cluster",
                                       "txlog_group_replica_num",
                                       FLAGS_txlog_group_replica_num);

    std::string log_service_data_path =
        !CheckCommandLineFlagIsDefault("log_service_data_path")
            ? FLAGS_log_service_data_path
            : config_reader.GetString("local", "log_service_data_path", "");
    std::string log_path("local://");
    if (log_service_data_path.empty())
    {
        log_path.append(core_config_.data_path);
    }
    else
    {
        log_path.append(log_service_data_path);
    }
    log_path.append("/log_service");
    log_service_config_.txlog_group_replica_num = txlog_group_replica_num;
    std::vector<std::string> &txlog_ips = log_service_config_.txlog_ips;
    std::vector<uint16_t> &txlog_ports = log_service_config_.txlog_ports;
    // Built anew on every attempt: a Start() retried after a refused one
    // must not append the endpoints a second time.
    txlog_ips.clear();
    txlog_ports.clear();
    if (!txlog_service.empty())
    {
        std::string token;
        std::istringstream txlog_ip_port_list_stream(txlog_service);
        while (std::getline(txlog_ip_port_list_stream, token, ','))
        {
            size_t c_idx = token.find_first_of(':');
            if (c_idx != std::string::npos)
            {
                txlog_ips.emplace_back(token.substr(0, c_idx));
                uint16_t pt = std::stoi(token.substr(c_idx + 1));
                txlog_ports.emplace_back(pt);
            }
        }
    }
#if defined(WITH_LOG_SERVICE)
    {
        // A node runs a log server in its own process when its log address
        // (tx port + 2) is a log node: always when the log node list is
        // derived from the cc node groups' members, standbys included (no
        // txlog_service_list), and otherwise when the list names it. Its log
        // node id is its index in the list.
        uint32_t txlog_node_id = 0;
        bool host_log_server = false;
        uint16_t log_server_port = network_config_.local_port + 2;
        if (txlog_service.empty())
        {
            uint32_t next_txlog_node_id = 0;
            std::unordered_set<uint32_t> tx_node_ids;
            size_t visited_ngs = 0;
            for (uint32_t ng = 0;
                 visited_ngs < network_config_.ng_configs.size();
                 ng++)
            {
                const auto ng_it = network_config_.ng_configs.find(ng);
                if (ng_it == network_config_.ng_configs.end())
                {
                    continue;  // removing a node group leaves a gap in the ids
                }
                ++visited_ngs;
                for (const txservice::NodeConfig &member : ng_it->second)
                {
                    if (tx_node_ids.count(member.node_id_) == 0)
                    {
                        tx_node_ids.insert(member.node_id_);
                        if (member.port_ == network_config_.local_port &&
                            member.host_name_ == network_config_.local_ip)
                        {
                            // is local node, set txlog_node_id
                            txlog_node_id = next_txlog_node_id;
                        }
                        next_txlog_node_id++;
                        txlog_ports.emplace_back(member.port_ + 2);
                        txlog_ips.emplace_back(member.host_name_);
                    }
                }
            }
            host_log_server = true;
        }
        else
        {
            for (uint32_t idx = 0; idx < txlog_ips.size(); ++idx)
            {
                if (txlog_ips[idx] == network_config_.local_ip &&
                    txlog_ports[idx] == log_server_port)
                {
                    txlog_node_id = idx;
                    host_log_server = true;
                    break;
                }
            }
        }

        // Bootstrap runs on one node before the cluster is up, and removes its
        // log server's data at the end. That log server forms a log service of
        // its own: the other log nodes may not run yet, and the layout
        // settings describe the cluster's log nodes. A bootstrapping node that
        // hosts no log server uses the listed ones, as they are.
        [[maybe_unused]] const bool bootstrap_log_service =
            core_config_.bootstrap && host_log_server;
        if (bootstrap_log_service)
        {
            txlog_node_id = 0;
            txlog_ips.assign(1, network_config_.local_ip);
            txlog_ports.assign(1, log_server_port);
            ResetLogGroupLayoutSettings();
        }

        // The log group layout uses them for the leader zone and, when
        // transactions are routed by node group, for the leaders.
        ::txlog::LogUtil::SetNodeGroupLogAddresses(
            NodeGroupLogAddresses(network_config_.ng_configs));

        // Init before store handler so they can init in parallel
        if (host_log_server)
        {
            if (txlog_ips.empty() || txlog_ports.empty())
            {
                LOG(ERROR)
                    << "WAL is enabled but `txlog_service_list` is empty and "
                       "built-in log server initialization failed, "
                       "unable to proceed.";
                return false;
            }

            [[maybe_unused]] size_t txlog_rocksdb_scan_threads =
                !CheckCommandLineFlagIsDefault("txlog_rocksdb_scan_threads")
                    ? FLAGS_txlog_rocksdb_scan_threads
                    : config_reader.GetInteger(
                          "local",
                          "txlog_rocksdb_scan_threads",
                          FLAGS_txlog_rocksdb_scan_threads);

            size_t txlog_rocksdb_max_write_buffer_number =
                !CheckCommandLineFlagIsDefault(
                    "txlog_rocksdb_max_write_buffer_number")
                    ? FLAGS_txlog_rocksdb_max_write_buffer_number
                    : config_reader.GetInteger(
                          "local",
                          "txlog_rocksdb_max_write_buffer_number",
                          FLAGS_txlog_rocksdb_max_write_buffer_number);

            size_t txlog_rocksdb_max_background_jobs =
                !CheckCommandLineFlagIsDefault(
                    "txlog_rocksdb_max_background_jobs")
                    ? FLAGS_txlog_rocksdb_max_background_jobs
                    : config_reader.GetInteger(
                          "local",
                          "txlog_rocksdb_max_background_jobs",
                          FLAGS_txlog_rocksdb_max_background_jobs);

            size_t txlog_rocksdb_target_file_size_base_val =
                !CheckCommandLineFlagIsDefault(
                    "txlog_rocksdb_target_file_size_base")
                    ? txlog::parse_size(
                          FLAGS_txlog_rocksdb_target_file_size_base)
                    : txlog::parse_size(config_reader.GetString(
                          "local",
                          "txlog_rocksdb_target_file_size_base",
                          FLAGS_txlog_rocksdb_target_file_size_base));

            [[maybe_unused]] size_t logserver_snapshot_interval =
                !CheckCommandLineFlagIsDefault("logserver_snapshot_interval")
                    ? FLAGS_logserver_snapshot_interval
                    : config_reader.GetInteger(
                          "local",
                          "logserver_snapshot_interval",
                          FLAGS_logserver_snapshot_interval);

            [[maybe_unused]] bool enable_txlog_request_checkpoint =
                !CheckCommandLineFlagIsDefault(
                    "enable_txlog_request_checkpoint")
                    ? FLAGS_enable_txlog_request_checkpoint
                    : config_reader.GetBoolean(
                          "local",
                          "enable_txlog_request_checkpoint",
                          FLAGS_enable_txlog_request_checkpoint);

            [[maybe_unused]] size_t check_replay_log_size_interval_sec =
                !CheckCommandLineFlagIsDefault(
                    "check_replay_log_size_interval_sec")
                    ? FLAGS_check_replay_log_size_interval_sec
                    : config_reader.GetInteger(
                          "local",
                          "check_replay_log_size_interval_sec",
                          FLAGS_check_replay_log_size_interval_sec);

            [[maybe_unused]] size_t notify_checkpointer_threshold_size_val =
                !CheckCommandLineFlagIsDefault(
                    "notify_checkpointer_threshold_size")
                    ? txlog::parse_size(
                          FLAGS_notify_checkpointer_threshold_size)
                    : txlog::parse_size(config_reader.GetString(
                          "local",
                          "notify_checkpointer_threshold_size",
                          FLAGS_notify_checkpointer_threshold_size));

            [[maybe_unused]] uint64_t txlog_cdc_retention_seconds =
                !CheckCommandLineFlagIsDefault("txlog_cdc_retention_seconds")
                    ? FLAGS_txlog_cdc_retention_seconds
                    : config_reader.GetInteger(
                          "local",
                          "txlog_cdc_retention_seconds",
                          FLAGS_txlog_cdc_retention_seconds);

#if defined(LOG_STATE_TYPE_RKDB_ALL)
            std::string txlog_rocksdb_storage_path =
                !CheckCommandLineFlagIsDefault("txlog_rocksdb_storage_path")
                    ? FLAGS_txlog_rocksdb_storage_path
                    : config_reader.GetString(
                          "local", "txlog_rocksdb_storage_path", "");
            if (txlog_rocksdb_storage_path.empty())
            {
                // remove "local://" prefix from log_path
                txlog_rocksdb_storage_path = log_path.substr(8) + "/rocksdb";
            }

#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
            txlog::RocksDBCloudConfig txlog_rocksdb_cloud_config;
#if defined(LOG_STATE_TYPE_RKDB_S3)
            txlog_rocksdb_cloud_config.aws_access_key_id_ =
                !CheckCommandLineFlagIsDefault("aws_access_key_id")
                    ? FLAGS_aws_access_key_id
                    : config_reader.GetString("store", "aws_access_key_id", "");
            txlog_rocksdb_cloud_config.aws_secret_key_ =
                !CheckCommandLineFlagIsDefault("aws_secret_key")
                    ? FLAGS_aws_secret_key
                    : config_reader.GetString("store", "aws_secret_key", "");
#endif /* LOG_STATE_TYPE_RKDB_S3 */
            txlog_rocksdb_cloud_config.oss_url_ =
                !CheckCommandLineFlagIsDefault(
                    "txlog_rocksdb_cloud_object_store_service_url")
                    ? FLAGS_txlog_rocksdb_cloud_object_store_service_url
                    : config_reader.GetString(
                          "local",
                          "txlog_rocksdb_cloud_object_store_service_url",
                          FLAGS_txlog_rocksdb_cloud_object_store_service_url);
            txlog_rocksdb_cloud_config.endpoint_url_ =
                !CheckCommandLineFlagIsDefault(
                    "txlog_rocksdb_cloud_s3_endpoint_url")
                    ? FLAGS_txlog_rocksdb_cloud_s3_endpoint_url
                    : config_reader.GetString(
                          "local",
                          "txlog_rocksdb_cloud_s3_endpoint_url",
                          FLAGS_txlog_rocksdb_cloud_s3_endpoint_url);
            txlog_rocksdb_cloud_config.bucket_name_ =
                !CheckCommandLineFlagIsDefault(
                    "txlog_rocksdb_cloud_bucket_name")
                    ? FLAGS_txlog_rocksdb_cloud_bucket_name
                    : config_reader.GetString(
                          "local",
                          "txlog_rocksdb_cloud_bucket_name",
                          FLAGS_txlog_rocksdb_cloud_bucket_name);
            txlog_rocksdb_cloud_config.bucket_prefix_ =
                !CheckCommandLineFlagIsDefault(
                    "txlog_rocksdb_cloud_bucket_prefix")
                    ? FLAGS_txlog_rocksdb_cloud_bucket_prefix
                    : config_reader.GetString(
                          "local",
                          "txlog_rocksdb_cloud_bucket_prefix",
                          FLAGS_txlog_rocksdb_cloud_bucket_prefix);
            txlog_rocksdb_cloud_config.object_path_ =
                !CheckCommandLineFlagIsDefault(
                    "txlog_rocksdb_cloud_object_path")
                    ? FLAGS_txlog_rocksdb_cloud_object_path
                    : config_reader.GetString(
                          "local",
                          "txlog_rocksdb_cloud_object_path",
                          FLAGS_txlog_rocksdb_cloud_object_path);
            txlog_rocksdb_cloud_config.region_ =
                !CheckCommandLineFlagIsDefault("txlog_rocksdb_cloud_region")
                    ? FLAGS_txlog_rocksdb_cloud_region
                    : config_reader.GetString("local",
                                              "txlog_rocksdb_cloud_region",
                                              FLAGS_txlog_rocksdb_cloud_region);
            uint32_t db_ready_timeout_us =
                !CheckCommandLineFlagIsDefault(
                    "txlog_rocksdb_cloud_ready_timeout")
                    ? FLAGS_txlog_rocksdb_cloud_ready_timeout
                    : config_reader.GetInteger(
                          "local",
                          "txlog_rocksdb_cloud_ready_timeout",
                          FLAGS_txlog_rocksdb_cloud_ready_timeout);
            txlog_rocksdb_cloud_config.db_ready_timeout_us_ =
                db_ready_timeout_us * 1000 * 1000;
            txlog_rocksdb_cloud_config.db_file_deletion_delay_ =
                !CheckCommandLineFlagIsDefault(
                    "txlog_rocksdb_cloud_file_deletion_delay")
                    ? FLAGS_txlog_rocksdb_cloud_file_deletion_delay
                    : config_reader.GetInteger(
                          "local",
                          "txlog_rocksdb_cloud_file_deletion_delay",
                          FLAGS_txlog_rocksdb_cloud_file_deletion_delay);
            txlog_rocksdb_cloud_config.log_retention_days_ =
                !CheckCommandLineFlagIsDefault(
                    "txlog_rocksdb_cloud_log_retention_days")
                    ? FLAGS_txlog_rocksdb_cloud_log_retention_days
                    : config_reader.GetInteger(
                          "local",
                          "txlog_rocksdb_cloud_log_retention_days",
                          FLAGS_txlog_rocksdb_cloud_log_retention_days);
            txlog_rocksdb_cloud_config.sst_file_cache_num_shard_bits_ =
                !CheckCommandLineFlagIsDefault(
                    "txlog_rocksdb_cloud_sst_file_cache_num_shard_bits")
                    ? FLAGS_txlog_rocksdb_cloud_sst_file_cache_num_shard_bits
                    : config_reader.GetInteger(
                          "local",
                          "txlog_rocksdb_cloud_sst_file_cache_num_shard_bits",
                          FLAGS_txlog_rocksdb_cloud_sst_file_cache_num_shard_bits);
            txlog_rocksdb_cloud_config.sst_file_cache_size_ =
                !CheckCommandLineFlagIsDefault(
                    "txlog_rocksdb_cloud_sst_file_cache_size")
                    ? txlog::parse_size(
                          FLAGS_txlog_rocksdb_cloud_sst_file_cache_size)
                    : txlog::parse_size(config_reader.GetString(
                          "local",
                          "txlog_rocksdb_cloud_sst_file_cache_size",
                          FLAGS_txlog_rocksdb_cloud_sst_file_cache_size));
            std::tm log_purger_tm{};
            std::string log_purger_schedule =
                !CheckCommandLineFlagIsDefault(
                    "txlog_rocksdb_cloud_log_purger_schedule")
                    ? FLAGS_txlog_rocksdb_cloud_log_purger_schedule
                    : config_reader.GetString(
                          "local",
                          "txlog_rocksdb_cloud_log_purger_schedule",
                          FLAGS_txlog_rocksdb_cloud_log_purger_schedule);
            std::istringstream iss(log_purger_schedule);
            iss >> std::get_time(&log_purger_tm, "%H:%M:%S");

            if (iss.fail())
            {
                LOG(ERROR) << "Invalid time format." << std::endl;
            }
            else
            {
                txlog_rocksdb_cloud_config.log_purger_starting_hour_ =
                    log_purger_tm.tm_hour;
                txlog_rocksdb_cloud_config.log_purger_starting_minute_ =
                    log_purger_tm.tm_min;
                txlog_rocksdb_cloud_config.log_purger_starting_second_ =
                    log_purger_tm.tm_sec;
            }
            // Bootstrap's own log service has one log group: of a list with
            // one location per log group it uses the first, group 0's.
            if (bootstrap_log_service)
            {
                txlog_rocksdb_cloud_config.object_path_ =
                    txlog::SplitCloudPathList(
                        txlog_rocksdb_cloud_config.object_path_)
                        .front();
            }
            // A single OSS URL is used without surrounding blanks, as each
            // entry of a list is (SplitCloudPathList), so that the URL parsed
            // here is the one each log group opens.
            if (bootstrap_log_service ||
                txlog_rocksdb_cloud_config.oss_url_.find(',') ==
                    std::string::npos)
            {
                txlog_rocksdb_cloud_config.oss_url_ =
                    txlog::SplitCloudPathList(
                        txlog_rocksdb_cloud_config.oss_url_)
                        .front();
            }
            // Parse OSS URL if provided (takes precedence over legacy config)
            if (txlog_rocksdb_cloud_config.oss_url_.find(',') !=
                std::string::npos)
            {
                // One URL per log group: each group's log state parses its
                // own URL when it opens; here they are only validated, and
                // their object paths give the default archive paths.
                std::string url_object_paths;
                const std::string url_err = txlog::ObjectPathsOfOssUrls(
                    txlog_rocksdb_cloud_config.oss_url_, &url_object_paths);
                if (!url_err.empty())
                {
                    LOG(FATAL) << "Invalid "
                                  "txlog_rocksdb_cloud_object_store_service_"
                                  "url: "
                               << url_err;
                    return false;
                }
                txlog_rocksdb_cloud_config.bucket_prefix_ = "";
                txlog_rocksdb_cloud_config.object_path_ = url_object_paths;
                LOG(INFO) << "Using one Object Store Service URL per log "
                             "group for txlog: "
                          << txlog_rocksdb_cloud_config.oss_url_;
            }
            else if (!txlog_rocksdb_cloud_config.oss_url_.empty())
            {
                txlog::S3UrlComponents url_components =
                    txlog::ParseS3Url(txlog_rocksdb_cloud_config.oss_url_);
                if (!url_components.is_valid)
                {
                    LOG(FATAL)
                        << "Invalid "
                           "txlog_rocksdb_cloud_object_store_service_url: "
                        << url_components.error_message
                        << ". URL format: s3://{bucket}/{path}, "
                           "gs://{bucket}/{path}, or "
                           "http(s)://{host}:{port}/{bucket}/{path}. "
                        << "Examples: s3://my-bucket/my-path, "
                        << "gs://my-bucket/my-path, "
                        << "http://localhost:9000/my-bucket/my-path";
                    return false;
                }

                // Override legacy config with parsed values
                txlog_rocksdb_cloud_config.bucket_name_ =
                    url_components.bucket_name;
                txlog_rocksdb_cloud_config.bucket_prefix_ =
                    "";  // No prefix in URL-based config
                txlog_rocksdb_cloud_config.object_path_ =
                    url_components.object_path;
                txlog_rocksdb_cloud_config.endpoint_url_ =
                    url_components.endpoint_url;

                LOG(INFO) << "Using Object Store Service URL configuration for "
                             "txlog (overrides "
                             "legacy config if "
                             "present): "
                          << " (bucket: "
                          << txlog_rocksdb_cloud_config.bucket_name_
                          << ", object_path: "
                          << txlog_rocksdb_cloud_config.object_path_
                          << ", endpoint: "
                          << (txlog_rocksdb_cloud_config.endpoint_url_.empty()
                                  ? "default"
                                  : txlog_rocksdb_cloud_config.endpoint_url_)
                          << ")";
            }

            // Archive config
            txlog_rocksdb_cloud_config.archive_object_path_ =
                !CheckCommandLineFlagIsDefault(
                    "txlog_rocksdb_cloud_archive_object_path")
                    ? FLAGS_txlog_rocksdb_cloud_archive_object_path
                    : config_reader.Get(
                          "local",
                          "txlog_rocksdb_cloud_archive_object_path",
                          txlog::DefaultArchivePaths(
                              txlog_rocksdb_cloud_config.object_path_));
            if (bootstrap_log_service)
            {
                txlog_rocksdb_cloud_config.archive_object_path_ =
                    txlog::SplitCloudPathList(
                        txlog_rocksdb_cloud_config.archive_object_path_)
                        .front();
            }

            txlog_rocksdb_cloud_config.archive_move_interval_seconds_ =
                !CheckCommandLineFlagIsDefault(
                    "txlog_rocksdb_cloud_archive_move_interval_seconds")
                    ? FLAGS_txlog_rocksdb_cloud_archive_move_interval_seconds
                    : config_reader.GetInteger(
                          "local",
                          "txlog_rocksdb_cloud_archive_move_interval_seconds",
                          FLAGS_txlog_rocksdb_cloud_archive_move_interval_seconds);

            if (core_config_.bootstrap)
            {
                log_server_ = std::make_unique<::txlog::LogServer>(
                    txlog_node_id,
                    log_server_port,
                    txlog_ips,
                    txlog_ports,
                    log_path,
                    0,
                    txlog_group_replica_num,
#ifdef WITH_CLOUD_AZ_INFO
                    FLAGS_txlog_rocksdb_cloud_prefer_zone,
                    FLAGS_txlog_rocksdb_cloud_current_zone,
#endif
                    txlog_rocksdb_storage_path,
                    txlog_rocksdb_scan_threads,
                    txlog_rocksdb_cloud_config,
                    FLAGS_txlog_in_mem_data_log_queue_size_high_watermark,
                    txlog_rocksdb_max_write_buffer_number,
                    txlog_rocksdb_max_background_jobs,
                    txlog_rocksdb_target_file_size_base_val,
                    logserver_snapshot_interval);
            }
            else
            {
                log_server_ = std::make_unique<::txlog::LogServer>(
                    txlog_node_id,
                    log_server_port,
                    txlog_ips,
                    txlog_ports,
                    log_path,
                    0,
                    txlog_group_replica_num,
#ifdef WITH_CLOUD_AZ_INFO
                    FLAGS_txlog_rocksdb_cloud_prefer_zone,
                    FLAGS_txlog_rocksdb_cloud_current_zone,
#endif
                    txlog_rocksdb_storage_path,
                    txlog_rocksdb_scan_threads,
                    txlog_rocksdb_cloud_config,
                    FLAGS_txlog_in_mem_data_log_queue_size_high_watermark,
                    txlog_rocksdb_max_write_buffer_number,
                    txlog_rocksdb_max_background_jobs,
                    txlog_rocksdb_target_file_size_base_val,
                    logserver_snapshot_interval,
                    enable_txlog_request_checkpoint,
                    check_replay_log_size_interval_sec,
                    notify_checkpointer_threshold_size_val,
                    txlog_cdc_retention_seconds);
            }
#else
            size_t txlog_rocksdb_sst_files_size_limit_val =
                !CheckCommandLineFlagIsDefault(
                    "txlog_rocksdb_sst_files_size_limit")
                    ? txlog::parse_size(
                          FLAGS_txlog_rocksdb_sst_files_size_limit)
                    : txlog::parse_size(config_reader.GetString(
                          "local",
                          "txlog_rocksdb_sst_files_size_limit",
                          FLAGS_txlog_rocksdb_sst_files_size_limit));

            // Start internal logserver.
            if (core_config_.bootstrap)
            {
                log_server_ = std::make_unique<::txlog::LogServer>(
                    txlog_node_id,
                    log_server_port,
                    txlog_ips,
                    txlog_ports,
                    log_path,
                    0,
                    txlog_group_replica_num,
                    txlog_rocksdb_storage_path,
                    txlog_rocksdb_scan_threads,
                    txlog_rocksdb_sst_files_size_limit_val,
                    txlog_rocksdb_max_write_buffer_number,
                    txlog_rocksdb_max_background_jobs,
                    txlog_rocksdb_target_file_size_base_val,
                    logserver_snapshot_interval);
            }
            else
            {
                log_server_ = std::make_unique<::txlog::LogServer>(
                    txlog_node_id,
                    log_server_port,
                    txlog_ips,
                    txlog_ports,
                    log_path,
                    0,
                    txlog_group_replica_num,
                    txlog_rocksdb_storage_path,
                    txlog_rocksdb_scan_threads,
                    txlog_rocksdb_sst_files_size_limit_val,
                    txlog_rocksdb_max_write_buffer_number,
                    txlog_rocksdb_max_background_jobs,
                    txlog_rocksdb_target_file_size_base_val,
                    logserver_snapshot_interval,
                    enable_txlog_request_checkpoint,
                    check_replay_log_size_interval_sec,
                    notify_checkpointer_threshold_size_val,
                    txlog_cdc_retention_seconds);
            }
#endif
#endif
            DLOG(INFO) << "Log server started, node_id: " << txlog_node_id
                       << ", log_server_port: " << log_server_port
                       << ", txlog_group_replica_num: "
                       << txlog_group_replica_num << ", log_path: " << log_path;
            int err = log_server_->Start();

            if (err != 0)
            {
                LOG(ERROR) << "Failed to start the log service.";
                return false;
            }
        }
    }
#endif
    return true;
}
