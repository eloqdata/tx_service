/**
 *    Copyright (C) 2025 EloqData Inc.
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

#include <bthread/bthread.h>
#include <gflags/gflags.h>
#include <sys/sysinfo.h>

#include <algorithm>
#include <cassert>
#include <iostream>
#include <mutex>
#include <string>

#include "INIReader.h"
#include "config_file_flags.h"
// clang-format off
#include "tx_service.h"
// clang-format on
#include "data_substrate.h"
#include "log_server.h"
#if (WITH_LOG_SERVICE)
#include "log_service_metrics.h"
#endif
#include "sequences/sequences.h"
#include "store/data_store_handler.h"
#include "util.h"
#ifdef ELOQDS
#include "eloq_data_store_service/data_store_service.h"
#endif
#ifdef DATA_STORE_TYPE_ELOQDSS_ELOQSTORE
DECLARE_string(eloq_store_cloud_store_path);
DECLARE_uint32(eloq_store_cloud_request_threads);
#endif

// Data Substrate gflags definitions
DEFINE_string(eloq_data_path, "/tmp/eloq_data", "Data substrate data path");
DEFINE_int32(core_number, 8, "Number of cores for data substrate");
DEFINE_int32(node_memory_limit_mb, 8192, "Node memory limit in MB");
DEFINE_bool(enable_heap_defragment, false, "Enable heap defragmentation");
DEFINE_bool(enable_wal, true, "Enable WAL");
DEFINE_bool(enable_data_store, true, "Enable data store");
DEFINE_bool(enable_io_uring, false, "Enable io_uring as the IO engine");
DEFINE_bool(raft_log_async_fsync,
            false,
            "Whether raft log fsync is performed asynchronously (blocking the "
            "bthread) instead of blocking the worker thread");
DEFINE_bool(bootstrap, false, "init system tables and exit");
DEFINE_bool(enable_cache_replacement, true, "Enable cache replacement");
DEFINE_bool(enable_mvcc, false, "Enable mvcc");

// Network configuration gflags
DEFINE_string(tx_ip, "127.0.0.1", "Local tx service IP address");
DEFINE_int32(tx_port, 16379, "Local tx service port");
DEFINE_string(tx_ip_port_list, "", "IP list for cluster");
DEFINE_string(tx_standby_ip_port_list, "", "Standby IP list");
DEFINE_string(tx_voter_ip_port_list, "", "Voter IP list");

DEFINE_string(cluster_config_file, "", "Cluster configuration file");
DEFINE_int32(node_group_replica_num, 3, "Node group replica number");
DEFINE_bool(
    bind_all,
    false,
    "Listen on all interfaces if enabled, otherwise listen on local.ip");
DEFINE_uint32(maxclients, 500000, "maxclients");
DEFINE_string(log_file_name_prefix,
              "eloqdb.log",
              "Sets the prefix for log files. Default is 'eloqdb.log'");

namespace brpc
{
DECLARE_int32(event_dispatcher_num);
}
const auto NUM_VCPU = std::thread::hardware_concurrency();

// Static mutex for protecting initialization state
static std::mutex instance_mutex_;

namespace
{
#ifdef ELOQ_MODULE_ENABLED
/**
 * @brief Starts brpc's bthread workers if none runs yet, by running one
 * bthread to completion.
 *
 * With ELOQ_MODULE_ENABLED, EloqStore's shards run on the bthread workers as
 * a brpc module, so a request to EloqStore completes only once workers exist.
 * Attaching a data shard in cloud mode is such a request, made while the
 * storage handler starts. A serving node has started the workers by then, its
 * brpc servers and clients having run bthreads; a bootstrap may have started
 * none, and would wait on the attach forever.
 * @return true if the workers run.
 */
bool EnsureBthreadWorkers()
{
    bthread_t tid;
    if (bthread_start_background(
            &tid, nullptr, [](void *) -> void * { return nullptr; }, nullptr) !=
        0)
    {
        return false;
    }
    return bthread_join(tid, nullptr) == 0;
}
#endif
}  // namespace

DataSubstrate &DataSubstrate::Instance()
{
    static DataSubstrate instance_;
    return instance_;
}

namespace
{
/**
 * @brief Where a tx node's config file gives each Data Substrate setting.
 *
 * Every setting is the gflag of the same name, under the section that fits
 * its meaning. A gflag this table does not list (a braft, brpc or glog flag,
 * or a tx service tuning flag) may sit at the top level of the file under
 * its name. Keys of flags a build does not define are ignored. An empty value
 * leaves its setting unset, except for the archive path, where it turns
 * archiving off; the credentials stay out of their flags (SecretSetting).
 */
constexpr txlog::ConfigFileKey kConfigFileKeys[] = {
    // [cluster]
    {"cluster", "cluster_config_file", "cluster_config_file"},
    {"cluster", "node_group_replica_num", "node_group_replica_num"},
    {"cluster", "txlog_service_list", "txlog_service_list"},
    {"cluster", "txlog_group_replica_num", "txlog_group_replica_num"},
    {"cluster", "tx_ip_port_list", "tx_ip_port_list"},
    {"cluster", "tx_standby_ip_port_list", "tx_standby_ip_port_list"},
    {"cluster", "tx_voter_ip_port_list", "tx_voter_ip_port_list"},
    {"cluster", "txlog_group_count", "txlog_group_count"},
    {"cluster", "txlog_route_by_node_group", "txlog_route_by_node_group"},
    {"cluster", "txlog_node_zones", "txlog_node_zones"},
    {"cluster", "txlog_leader_zone", "txlog_leader_zone"},
    // [local]
    {"local", "tx_ip", "tx_ip"},
    {"local", "tx_port", "tx_port"},
    {"local", "bind_all", "bind_all"},
    {"local", "eloq_data_path", "eloq_data_path"},
    {"local", "enable_heap_defragment", "enable_heap_defragment"},
    {"local", "enable_cache_replacement", "enable_cache_replacement"},
    {"local", "maxclients", "maxclients"},
    {"local", "bootstrap", "bootstrap"},
    {"local", "enable_wal", "enable_wal"},
    {"local", "enable_data_store", "enable_data_store"},
    {"local", "enable_mvcc", "enable_mvcc"},
    {"local", "enable_io_uring", "enable_io_uring"},
    {"local", "raft_log_async_fsync", "raft_log_async_fsync"},
    {"local", "txlog_rocksdb_scan_threads", "txlog_rocksdb_scan_threads"},
    {"local",
     "txlog_rocksdb_max_write_buffer_number",
     "txlog_rocksdb_max_write_buffer_number"},
    {"local",
     "txlog_rocksdb_max_background_jobs",
     "txlog_rocksdb_max_background_jobs"},
    {"local",
     "txlog_rocksdb_target_file_size_base",
     "txlog_rocksdb_target_file_size_base"},
    {"local", "logserver_snapshot_interval", "logserver_snapshot_interval"},
    {"local",
     "enable_txlog_request_checkpoint",
     "enable_txlog_request_checkpoint"},
    {"local",
     "check_replay_log_size_interval_sec",
     "check_replay_log_size_interval_sec"},
    {"local",
     "notify_checkpointer_threshold_size",
     "notify_checkpointer_threshold_size"},
    {"local", "txlog_cdc_retention_seconds", "txlog_cdc_retention_seconds"},
    {"local",
     "txlog_rocksdb_cloud_object_store_service_url",
     "txlog_rocksdb_cloud_object_store_service_url"},
    {"local",
     "txlog_rocksdb_cloud_s3_endpoint_url",
     "txlog_rocksdb_cloud_s3_endpoint_url"},
    {"local",
     "txlog_rocksdb_cloud_bucket_name",
     "txlog_rocksdb_cloud_bucket_name"},
    {"local",
     "txlog_rocksdb_cloud_bucket_prefix",
     "txlog_rocksdb_cloud_bucket_prefix"},
    {"local",
     "txlog_rocksdb_cloud_object_path",
     "txlog_rocksdb_cloud_object_path"},
    {"local", "txlog_rocksdb_cloud_region", "txlog_rocksdb_cloud_region"},
    {"local",
     "txlog_rocksdb_cloud_ready_timeout",
     "txlog_rocksdb_cloud_ready_timeout"},
    {"local",
     "txlog_rocksdb_cloud_file_deletion_delay",
     "txlog_rocksdb_cloud_file_deletion_delay"},
    {"local",
     "txlog_rocksdb_cloud_log_retention_days",
     "txlog_rocksdb_cloud_log_retention_days"},
    {"local",
     "txlog_rocksdb_cloud_sst_file_cache_num_shard_bits",
     "txlog_rocksdb_cloud_sst_file_cache_num_shard_bits"},
    {"local",
     "txlog_rocksdb_cloud_sst_file_cache_size",
     "txlog_rocksdb_cloud_sst_file_cache_size"},
    {"local",
     "txlog_rocksdb_cloud_log_purger_schedule",
     "txlog_rocksdb_cloud_log_purger_schedule"},
    {"local",
     "txlog_rocksdb_cloud_archive_move_interval_seconds",
     "txlog_rocksdb_cloud_archive_move_interval_seconds"},
    {"local",
     "txlog_rocksdb_sst_files_size_limit",
     "txlog_rocksdb_sst_files_size_limit"},
    {"local", "checkpointer_interval", "checkpointer_interval"},
    {"local", "checkpointer_delay_seconds", "checkpointer_delay_seconds"},
    {"local",
     "checkpointer_min_ckpt_request_interval",
     "checkpointer_min_ckpt_request_interval"},
    {"local",
     "collect_active_tx_ts_interval_seconds",
     "collect_active_tx_ts_interval_seconds"},
    {"local", "max_standby_lag", "max_standby_lag"},
    {"local", "kickout_data_for_test", "kickout_data_for_test"},
    {"local", "enable_key_cache", "enable_key_cache"},
    {"local", "tx_service_data_path", "tx_service_data_path"},
    {"local",
     "range_slice_memory_limit_percent",
     "range_slice_memory_limit_percent"},
    {"local",
     "deadlock_check_interval_seconds",
     "deadlock_check_interval_seconds"},
    {"local", "ddl_kv_retry_interval_seconds", "ddl_kv_retry_interval_seconds"},
    {"local", "realtime_sampling", "realtime_sampling"},
    {"local", "range_split_worker_num", "range_split_worker_num"},
    {"local", "auto_redirect", "auto_redirect"},
    {"local", "dirty_memory_check_interval", "dirty_memory_check_interval"},
    {"local",
     "dirty_memory_size_threshold_mb",
     "dirty_memory_size_threshold_mb"},
    {"local", "fork_host_manager", "fork_host_manager"},
    {"local", "hm_ip", "hm_ip"},
    {"local", "hm_port", "hm_port"},
    {"local", "hm_bin_path", "hm_bin_path"},
    {"local", "cache_evict_policy", "cache_evict_policy"},
    {"local", "lolru_large_obj_threshold_kb", "lolru_large_obj_threshold_kb"},
    {"local", "core_number", "core_number"},
    {"local", "node_memory_limit_mb", "node_memory_limit_mb"},
    {"local", "event_dispatcher_num", "event_dispatcher_num"},
    {"local", "shard_clean_release_kb", "shard_clean_release_kb"},
    {"local", "log_service_data_path", "log_service_data_path"},
    {"local", "txlog_rocksdb_storage_path", "txlog_rocksdb_storage_path"},
    {"local",
     "txlog_rocksdb_cloud_archive_object_path",
     "txlog_rocksdb_cloud_archive_object_path",
     /*empty_is_value=*/true},
    // [store]
    {"store", "eloq_store_cloud_store_path", "eloq_store_cloud_store_path"},
    {"store", "eloq_dss_peer_node", "eloq_dss_peer_node"},
    {"store", "eloq_dss_branch_name", "eloq_dss_branch_name"},
    {"store",
     "eloq_store_cloud_request_threads",
     "eloq_store_cloud_request_threads"},
    {"store",
     "aws_access_key_id",
     "aws_access_key_id",
     /*empty_is_value=*/false,
     /*secret=*/true},
    {"store",
     "aws_secret_key",
     "aws_secret_key",
     /*empty_is_value=*/false,
     /*secret=*/true},
    {"store", "snapshot_sync_worker_num", "snapshot_sync_worker_num"},
    // [metrics]
    {"metrics", "enable_metrics", "enable_metrics"},
    {"metrics", "metrics_port", "metrics_port"},
    {"metrics", "enable_memory_usage", "enable_memory_usage"},
    {"metrics", "collect_memory_usage_round", "collect_memory_usage_round"},
    {"metrics", "enable_cache_hit_rate", "enable_cache_hit_rate"},
    {"metrics", "enable_tx_metrics", "enable_tx_metrics"},
    {"metrics", "collect_tx_duration_round", "collect_tx_duration_round"},
    {"metrics", "enable_busy_round_metrics", "enable_busy_round_metrics"},
    {"metrics", "busy_round_threshold", "busy_round_threshold"},
    {"metrics",
     "enable_remote_request_metrics",
     "enable_remote_request_metrics"},
    {"metrics", "enable_kv_metrics", "enable_kv_metrics"},
    {"metrics", "enable_eloqstore_metrics", "enable_eloqstore_metrics"},
    {"metrics", "enable_log_service_metrics", "enable_log_service_metrics"},
    {"metrics", "enable_standby_metrics", "enable_standby_metrics"},
    {"metrics",
     "collect_standby_metrics_round",
     "collect_standby_metrics_round"},
    {"metrics", "enable_mysql_tx_metrics", "enable_mysql_tx_metrics"},
    {"metrics", "enable_mysql_dml_metrics", "enable_mysql_dml_metrics"},
};

/**
 * @brief The log group layout settings: they decide the log groups, so every
 * node must give the same values.
 */
constexpr const char *kLogGroupLayoutSettings[] = {"txlog_group_count",
                                                   "txlog_route_by_node_group",
                                                   "txlog_node_zones",
                                                   "txlog_leader_zone"};

/**
 * @brief Library gflags that Data Substrate always sets itself, from its own
 * settings (core_number, enable_io_uring, raft_log_async_fsync) or because
 * the engine needs the value, so that a config file cannot set them. A log
 * server's (kLogServerForcedFlags) join them in builds with the log service.
 */
constexpr const char *kManagedFlags[] = {
    "bthread_concurrency",
    "use_pthread_event_dispatcher",
    "use_io_uring",
    "raft_use_bthread_fsync",
#ifdef ELOQ_MODULE_ENABLED
    "worker_polling_time_us",
    "brpc_worker_as_ext_processor",
#endif
#ifdef DATA_STORE_TYPE_ELOQDSS_ELOQSTORE
    "eloq_store_worker_num",
#endif
};

/**
 * @brief kConfigFileKeys as the table txlog::ApplyConfigFileFlags takes.
 * @return The keys, in table order.
 */
std::vector<txlog::ConfigFileKey> ConfigFileKeys()
{
    return std::vector<txlog::ConfigFileKey>(std::begin(kConfigFileKeys),
                                             std::end(kConfigFileKeys));
}
}  // namespace

bool DataSubstrate::ApplyConfigFile(const txlog::ConfigFileValues &file)
{
    // Data Substrate's own defaults for library flags: as defaults, so that
    // the config file and the command line can still set them. Increase the
    // largest allowed RPC message to 512 MB.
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

    std::vector<std::string> managed(std::begin(kManagedFlags),
                                     std::end(kManagedFlags));
#if (WITH_LOG_SERVICE)
    for (const std::string &name : txlog::LogServerForcedFlagNames())
    {
        managed.push_back(name);
    }
#endif
    const std::string err =
        txlog::ApplyConfigFileFlags(file, ConfigFileKeys(), true, managed);
    if (!err.empty())
    {
        LOG(ERROR) << "Config file: " << err;
        return false;
    }
    return true;
}

std::string DataSubstrate::SecretSetting(const txlog::ConfigFileValues &file,
                                         const std::string &flag)
{
    return txlog::ConfigFileSecret(file, ConfigFileKeys(), flag);
}

void DataSubstrate::ResetLogGroupLayoutSettings()
{
    for (const char *name : kLogGroupLayoutSettings)
    {
        GFLAGS_NAMESPACE::CommandLineFlagInfo info;
        if (GFLAGS_NAMESPACE::GetCommandLineFlagInfo(name, &info))
        {
            GFLAGS_NAMESPACE::SetCommandLineOption(name,
                                                   info.default_value.c_str());
        }
    }
}

bool DataSubstrate::Init(const std::string &config_file_path)
{
    std::lock_guard<std::mutex> lock(instance_mutex_);

    DataSubstrate &instance = Instance();

    if (instance.init_state_ != InitState::NotInitialized)
    {
        LOG(WARNING) << "DataSubstrate already initialized";
        return true;
    }

    // Save config file path for use in Start()
    instance.config_file_path_ = config_file_path;

    // Every setting is read from its gflag: apply the config file to the
    // gflags before anything reads them. The command line keeps winning.
    txlog::ConfigFileValues config_values;
    const std::string config_err =
        txlog::ParseConfigFile(config_file_path, &config_values);
    if (!config_err.empty())
    {
        LOG(ERROR) << config_err;
        instance.init_state_ = InitState::NotInitialized;
        return false;
    }
    if (!ApplyConfigFile(config_values))
    {
        instance.init_state_ = InitState::NotInitialized;
        return false;
    }
    // The credentials stay out of their flags, which brpc's /flags page
    // shows; keep the values the readers take.
    for (const txlog::ConfigFileKey &entry : kConfigFileKeys)
    {
        if (entry.secret)
        {
            instance.secret_settings_.insert_or_assign(
                entry.flag, SecretSetting(config_values, entry.flag));
        }
    }

    // Phase 1: Load core and network configuration only
    if (!instance.LoadCoreAndNetworkConfig())
    {
        instance.init_state_ = InitState::NotInitialized;
        return false;
    }

    // Add Sequences table (system table, not engine-specific)
    instance.prebuilt_tables_.try_emplace(
        txservice::Sequences::table_name_,
        std::string(txservice::Sequences::kv_table_name_sv_));

    // Mark as initialized (but not started)
    instance.init_state_ = InitState::ConfigLoaded;

    LOG(INFO) << "DataSubstrate initialized (config loaded)";
    return true;
}

bool DataSubstrate::Start()
{
    std::lock_guard<std::mutex> lock(instance_mutex_);

    DataSubstrate &instance = Instance();

    txservice::InitializeTscFrequency();

    if (instance.init_state_ == InitState::NotInitialized)
    {
        LOG(ERROR) << "Cannot start: DataSubstrate not initialized. Call "
                      "Init() first.";
        return false;
    }

    if (instance.init_state_ == InitState::Started)
    {
        LOG(WARNING) << "DataSubstrate already started";
        return true;
    }

    // Use config file path saved during Init()
    INIReader config_file_reader(instance.config_file_path_);
    if (!instance.config_file_path_.empty() &&
        config_file_reader.ParseError() != 0)
    {
        LOG(ERROR) << "Failed to parse config file: "
                   << instance.config_file_path_;
        return false;
    }

    // Phase 1: Initialize log service
    if (!instance.InitializeLogService())
    {
        LOG(ERROR) << "Failed to initialize log service";
        return false;
    }

    // Phase 2: Initialize metrics (basic initialization, before storage
    // handler)
    if (!instance.InitializeMetrics())
    {
        LOG(ERROR) << "Failed to initialize metrics";
        return false;
    }
#if (WITH_LOG_SERVICE)
    // The log service started in phase 1, before the registry existed.
    if (metrics::enable_metrics && metrics::enable_log_service_metrics &&
        instance.log_server_ != nullptr)
    {
        instance.log_server_->EnableMetrics(instance.metrics_registry_.get(),
                                            instance.tx_service_common_labels_);
    }
#endif

#ifdef ELOQ_MODULE_ENABLED
    // The storage handler's first EloqStore requests need running bthread
    // workers (EnsureBthreadWorkers).
    if (!EnsureBthreadWorkers())
    {
        LOG(ERROR) << "Failed to start the bthread workers";
        return false;
    }
#endif

    // Phase 3: Initialize storage handler
    if (instance.GetCoreConfig().enable_data_store &&
        !instance.InitializeStorageHandler(config_file_reader))
    {
        LOG(ERROR) << "Failed to initialize storage handler";
        return false;
    }

    // Phase 4: Register KV store metrics (after storage handler is initialized)
    if (!instance.RegisterKvStoreMetrics())
    {
        LOG(ERROR) << "Failed to register KV store metrics";
        return false;
    }

    // Phase 5: Initialize TxService
    if (!instance.InitializeTxService())
    {
        LOG(ERROR) << "Failed to initialize TxService";
        return false;
    }

    instance.init_state_ = InitState::Started;
    LOG(INFO) << "DataSubstrate started successfully";

    // Notify all waiting engine threads that DataSubstrate has started
    // (instance_mutex_ is already held, which is what
    // data_substrate_started_cv_ uses)
    instance.data_substrate_started_cv_.notify_all();

    return true;
}

DataSubstrate::~DataSubstrate()
{
    // Note: We can't call Shutdown() here because TxService is an incomplete
    // type The actual shutdown will be handled by the component that owns the
    // TxService For now, just reset the pointers
    tx_service_ = nullptr;
    store_hd_ = nullptr;
#ifdef ELOQDS
    data_store_service_ = nullptr;
#endif
    log_server_ = nullptr;
    metrics_registry_ = nullptr;
}

void DataSubstrate::Shutdown()
{
#ifdef ELOQ_MODULE_ELOQSQL
    if (system_handler_ != nullptr)
    {
        system_handler_->Shutdown();
        system_handler_ = nullptr;
    }
#endif
    if (tx_service_ != nullptr)
    {
        LOG(INFO) << "Shutting down the tx service.";
        tx_service_->Shutdown();
        LOG(INFO) << "Tx service shut down.";
    }

    if (store_hd_ != nullptr)
    {
        LOG(INFO) << "Shutting down the storage handler.";
        store_hd_ = nullptr;  // Wait for all in-fight requests complete.
#if ELOQDS
        if (data_store_service_ != nullptr)
        {
            data_store_service_ = nullptr;
        }
#endif
        LOG(INFO) << "Storage handler shut down.";
    }

#if (WITH_LOG_SERVICE)
    if (log_server_ != nullptr)
    {
        LOG(INFO) << "Shutting down the internal logservice.";
        log_server_ = nullptr;
        RemoveBootstrapLogData();
        LOG(INFO) << "Internal logservice shut down.";
    }
#endif
    txservice::Sequences::Destory();

#if defined(DATA_STORE_TYPE_ELOQDSS_ROCKSDB_CLOUD_S3) || \
    defined(LOG_STATE_TYPE_RKDB_S3)
    Aws::ShutdownAPI(aws_options_);
#endif

    tx_service_ = nullptr;
}

bool DataSubstrate::RegisterEngine(
    txservice::TableEngine engine_type,
    txservice::CatalogFactory *factory,
    txservice::SystemHandler *system_handler,
    std::vector<std::pair<txservice::TableName, std::string>> &&prebuilt_tables,
    std::vector<std::tuple<metrics::Name,
                           metrics::Type,
                           std::vector<metrics::LabelGroup>>> &&engine_metrics,
    std::function<void(std::string_view, std::string_view)> publish_func)
{
    // Acquire mutex to protect RegisterEngine() and init_state_ access
    // This is thread-safe as RegisterEngine() may be called from different
    // threads Note: instance_mutex_ is a static mutex declared in the .cpp file
    std::lock_guard<std::mutex> lock(instance_mutex_);

    DataSubstrate &instance = Instance();

    // Check init_state_ (protected by mutex) - must be ConfigLoaded
    if (instance.init_state_ != InitState::ConfigLoaded)
    {
        if (instance.init_state_ == InitState::NotInitialized)
        {
            LOG(ERROR)
                << "Cannot register engine: DataSubstrate not initialized. "
                   "Call Init() first.";
        }
        else if (instance.init_state_ == InitState::Started)
        {
            LOG(ERROR)
                << "Cannot register engine: DataSubstrate already started. "
                   "Register engines before calling Start().";
        }
        return false;
    }

    // Validate engine type (must be one of the external engines: EloqSql=1,
    // EloqKv=2, EloqDoc=3)
    if (engine_type == txservice::TableEngine::None ||
        engine_type < txservice::TableEngine::EloqSql ||
        engine_type > txservice::TableEngine::EloqDoc)
    {
        LOG(ERROR) << "Invalid engine type: " << static_cast<int>(engine_type);
        return false;
    }

    // Find engine slot (EloqSql=1 -> index 0, EloqKv=2 -> index 1, EloqDoc=3 ->
    // index 2)
    size_t engine_index = static_cast<size_t>(engine_type) - 1;
    if (engine_index >= NUM_EXTERNAL_ENGINES)
    {
        LOG(ERROR) << "Engine type out of range: "
                   << static_cast<int>(engine_type);
        return false;
    }

    // Check for duplicate registration by checking if engine is already enabled
    // Use engine_registration_mutex_ to protect engine_registered flag
    std::lock_guard<std::mutex> reg_lock(instance.engine_registration_mutex_);
    if (instance.engines_[engine_index].engine_registered)
    {
        LOG(ERROR) << "Engine " << static_cast<int>(engine_type)
                   << " already registered";
        return false;
    }

    // Register the engine
    instance.engines_[engine_index].engine = engine_type;
    instance.engines_[engine_index].catalog_factory = factory;

    // Store system handler if provided (only one system handler is allowed)
    if (system_handler != nullptr)
    {
        if (instance.system_handler_ != nullptr &&
            instance.system_handler_ != system_handler)
        {
            LOG(WARNING)
                << "SystemHandler already set, replacing with new handler";
        }
        instance.system_handler_ = system_handler;
    }

    // Store prebuilt tables
    for (auto &[table_name, table_string] : prebuilt_tables)
    {
        instance.prebuilt_tables_.try_emplace(std::move(table_name),
                                              std::move(table_string));
    }

    // Note: The Sequences table is a special prebuilt table that was previously
    // added in RegisterEngines(). It should be added separately if needed, or
    // engines can include it in their prebuilt_tables vector.

    // Store engine metrics
    for (auto &metric : engine_metrics)
    {
        instance.external_metrics_.push_back(std::move(metric));
    }

    instance.publish_func_ = publish_func;

    LOG(INFO) << "Engine " << static_cast<int>(engine_type)
              << " registered successfully";
    // Note: instance_mutex_ is released here when lock goes out of scope

    // Set engine_registered and notify waiting threads
    instance.engines_[engine_index].engine_registered = true;
    instance.engine_registration_cv_.notify_all();

    return true;
}

void DataSubstrate::EnableEngine(txservice::TableEngine engine_type)
{
    // Validate engine type
    if (engine_type == txservice::TableEngine::None ||
        engine_type < txservice::TableEngine::EloqSql ||
        engine_type > txservice::TableEngine::EloqDoc)
    {
        LOG(ERROR) << "Invalid engine type for EnableEngine: "
                   << static_cast<int>(engine_type);
        return;
    }

    // Find engine slot
    size_t engine_index = static_cast<size_t>(engine_type) - 1;
    if (engine_index >= NUM_EXTERNAL_ENGINES)
    {
        LOG(ERROR) << "Engine type out of range: "
                   << static_cast<int>(engine_type);
        return;
    }

    DataSubstrate &instance = Instance();
    std::lock_guard<std::mutex> reg_lock(instance.engine_registration_mutex_);
    instance.engines_[engine_index].enable_engine = true;
    instance.engines_[engine_index].engine_registered =
        false;  // Initialize to false
    instance.engines_[engine_index].engine = engine_type;
}

bool DataSubstrate::WaitForEnabledEnginesRegistered(
    std::chrono::milliseconds timeout)
{
    DataSubstrate &instance = Instance();
    std::unique_lock<std::mutex> lock(instance.engine_registration_mutex_);

    auto deadline = std::chrono::steady_clock::now() + timeout;

    while (true)
    {
        // Check if all enabled engines are registered
        bool all_registered = true;
        for (size_t i = 0; i < NUM_EXTERNAL_ENGINES; i++)
        {
            if (instance.engines_[i].enable_engine &&
                !instance.engines_[i].engine_registered)
            {
                all_registered = false;
                break;
            }
        }

        if (all_registered)
        {
            return true;
        }

        // Wait with timeout
        if (instance.engine_registration_cv_.wait_until(lock, deadline) ==
            std::cv_status::timeout)
        {
            // Timeout - check one more time
            all_registered = true;
            for (size_t i = 0; i < NUM_EXTERNAL_ENGINES; i++)
            {
                if (instance.engines_[i].enable_engine &&
                    !instance.engines_[i].engine_registered)
                {
                    all_registered = false;
                    break;
                }
            }
            return all_registered;
        }
    }
}

bool DataSubstrate::WaitForDataSubstrateStarted(
    std::chrono::milliseconds timeout)
{
    DataSubstrate &instance = Instance();
    std::unique_lock<std::mutex> lock(instance_mutex_);

    // Check if already started
    if (instance.init_state_ == InitState::Started)
    {
        return true;
    }

    // Wait for Start() to complete
    auto deadline = std::chrono::steady_clock::now() + timeout;
    bool started = instance.data_substrate_started_cv_.wait_until(
        lock,
        deadline,
        [&instance] { return instance.init_state_ == InitState::Started; });

    return started;
}

bool DataSubstrate::LoadNetworkConfig(bool is_bootstrap,
                                      const std::string &default_data_path,
                                      NetworkConfig &network_config)
{
    // Load network and cluster configuration with gflags priority
    network_config.local_ip = FLAGS_tx_ip;

    network_config.local_port = FLAGS_tx_port;
    std::string local_ip_port = network_config.local_ip + ":" +
                                std::to_string(network_config.local_port);
    DLOG(INFO) << "Local tx service ip port: " << local_ip_port;

    if (is_bootstrap)
    {
        network_config.ip_list = local_ip_port;
    }
    else
    {
        // Unset on the command line and in the config file: a cluster of
        // this node alone.
        network_config.ip_list =
            CheckCommandLineFlagIsDefault("tx_ip_port_list")
                ? local_ip_port
                : FLAGS_tx_ip_port_list;
        network_config.standby_ip_list = FLAGS_tx_standby_ip_port_list;
        network_config.voter_ip_list = FLAGS_tx_voter_ip_port_list;
    }
    network_config.cluster_config_file_path = FLAGS_cluster_config_file;

    network_config.node_group_replica_num = FLAGS_node_group_replica_num;

    network_config.bind_all = FLAGS_bind_all;

    // Try to read cluster config from file. Cluster config file is written by
    // host manager when cluster config updates.
    if (network_config.cluster_config_file_path.empty())
    {
        network_config.cluster_config_file_path =
            default_data_path + "/tx_service/cluster_config";
    }

    network_config.cluster_config_version = 2;
    if (!txservice::ReadClusterConfigFile(
            network_config.cluster_config_file_path,
            network_config.ng_configs,
            network_config.cluster_config_version))
    {
        // Read cluster topology from general config file in this case
        auto parse_res =
            txservice::ParseNgConfig(network_config.ip_list,
                                     network_config.standby_ip_list,
                                     network_config.voter_ip_list,
                                     network_config.ng_configs,
                                     network_config.node_group_replica_num,
                                     0);
        if (!parse_res)
        {
            LOG(ERROR)
                << "Failed to extract cluster configs from tx_ip_port_list.";
            return false;
        }
    }

    // check whether this node is in cluster.
    bool found = false;
    network_config.node_id = 0;
    network_config.native_ng_id = 0;
    for (auto &pair : network_config.ng_configs)
    {
        auto &ng_nodes = pair.second;
        for (size_t i = 0; i < ng_nodes.size(); i++)
        {
            if (ng_nodes[i].host_name_ == network_config.local_ip &&
                ng_nodes[i].port_ == network_config.local_port)
            {
                network_config.node_id = ng_nodes[i].node_id_;
                found = true;
                if (ng_nodes[i].IsCandidate())
                {
                    // found native_ng_id.
                    network_config.native_ng_id = pair.first;
                    break;
                }
            }
        }
    }

    if (!found)
    {
        LOG(ERROR) << "!!!!!!!! Current node does not belong to the "
                      "cluster, startup is terminated !!!!!!!!";
        return false;
    }

    return true;
}

bool DataSubstrate::LoadCoreAndNetworkConfig()
{
    // Load core data substrate configuration with gflags priority
    core_config_.data_path = FLAGS_eloq_data_path;

    core_config_.enable_heap_defragment = FLAGS_enable_heap_defragment;

    core_config_.enable_cache_replacement = FLAGS_enable_cache_replacement;

    core_config_.maxclients = FLAGS_maxclients;
    core_config_.bootstrap = FLAGS_bootstrap;

    core_config_.enable_wal = !core_config_.bootstrap && (FLAGS_enable_wal);

    core_config_.enable_data_store = FLAGS_enable_data_store;
    if (core_config_.enable_wal && !core_config_.enable_data_store)
    {
        LOG(ERROR) << "When set enable_wal, should also set enable_data_store";
        return false;
    }

    if (!core_config_.enable_data_store &&
        core_config_.enable_cache_replacement)
    {
        LOG(WARNING) << "When set enable_cache_replacement, should also set "
                        "enable_data_store, reset to false";
        core_config_.enable_cache_replacement = false;
    }

    const char *field_core = "core_number";
    core_config_.core_num = FLAGS_core_number;
    // Unset on the command line and in the config file: sized from the vCPUs.
    if (CheckCommandLineFlagIsDefault(field_core))
    {
        if (!NUM_VCPU)
        {
            LOG(ERROR) << "config is missing: " << field_core;
            return false;
        }
        core_config_.core_num = std::max(1u, (NUM_VCPU * 9) / 10);
        core_config_.core_num_auto_config_ = true;
        LOG(INFO) << "config is automatically set: " << field_core << "="
                  << core_config_.core_num << ", vcpu=" << NUM_VCPU;
#ifdef DATA_STORE_TYPE_ELOQDSS_ELOQSTORE
        if (core_config_.enable_data_store)
        {
            std::string cloud_store_path = FLAGS_eloq_store_cloud_store_path;
            if (!cloud_store_path.empty())
            {
                size_t cloud_request_threads = 0;
                if (!CheckCommandLineFlagIsDefault(
                        "eloq_store_cloud_request_threads"))
                {
                    cloud_request_threads =
                        FLAGS_eloq_store_cloud_request_threads;
                }
                else
                {
                    cloud_request_threads =
                        std::max<size_t>(1, core_config_.core_num / 4);
                }

                if (cloud_request_threads > 0 && core_config_.core_num > 1)
                {
                    auto reserved_cpu =
                        std::max<size_t>(1, cloud_request_threads);
                    auto decrease = std::min<size_t>(reserved_cpu,
                                                     core_config_.core_num - 1);
                    if (decrease > 0)
                    {
                        core_config_.core_num -= decrease;
                        LOG(INFO) << "decrease core_number to "
                                  << core_config_.core_num
                                  << " to reserve cpu for eloqstore "
                                     "threads.";
                        auto adjusted_core_num =
                            std::to_string(core_config_.core_num);
                        GFLAGS_NAMESPACE::SetCommandLineOption(
                            "bthread_concurrency", adjusted_core_num.c_str());
                        GFLAGS_NAMESPACE::SetCommandLineOption(
                            "eloq_store_worker_num", adjusted_core_num.c_str());
                    }
                }
            }
        }
#endif
    }
    const char *field_mem = "node_memory_limit_mb";
    // Unset on the command line and in the config file: from system memory.
    if (CheckCommandLineFlagIsDefault(field_mem))
    {
        struct sysinfo meminfo;
        if (sysinfo(&meminfo))
        {
            LOG(ERROR) << "Failed to get system memory info: "
                       << strerror(errno)
                       << " when node_memory_limit_mb is not set";
            return false;
        }
        uint32_t mem_limit_mib =
            meminfo.totalram * meminfo.mem_unit / (1024 * 1024) * 4 / 5;
        core_config_.node_memory_limit_mb = std::max(2048u, mem_limit_mib);
        LOG(INFO) << "config is automatically set: " << field_mem << "="
                  << core_config_.node_memory_limit_mb
                  << "(MiB), available memory="
                  << meminfo.totalram * meminfo.mem_unit / (1024 * 1024);
    }
    else
    {
        core_config_.node_memory_limit_mb = FLAGS_node_memory_limit_mb;
    }

    core_config_.enable_mvcc = FLAGS_enable_mvcc;

    // Load network configuration
    if (!LoadNetworkConfig(
            core_config_.bootstrap, core_config_.data_path, network_config_))
    {
        LOG(ERROR) << "Failed to load network configuration.";
        return false;
    }

    // print out ng_configs
    LOG(INFO) << "Cluster Node Group Configurations:";
    for (auto &pair : network_config_.ng_configs)
    {
        DLOG(INFO) << "ng_id: " << pair.first;
        for (auto &node : pair.second)
        {
            DLOG(INFO) << "node_id: " << node.node_id_
                       << ", host_name: " << node.host_name_
                       << ", port: " << node.port_;
        }
    }

    const char *field_ed = "event_dispatcher_num";
    uint num_iothreads = brpc::FLAGS_event_dispatcher_num;
    // Unset on the command line and in the config file: from the core count.
    if (CheckCommandLineFlagIsDefault(field_ed))
    {
        if (!NUM_VCPU)
        {
            LOG(ERROR) << "config is missing: " << field_ed;
            return false;
        }
        num_iothreads = std::max(uint(1), (core_config_.core_num + 5) / 6);
        LOG(INFO) << "config is automatically set: " << field_ed << "="
                  << num_iothreads << ", vcpu=" << NUM_VCPU;
    }
    GFLAGS_NAMESPACE::SetCommandLineOption(
        field_ed, std::to_string(num_iothreads).c_str());

    // Set bthread concurrency
    GFLAGS_NAMESPACE::SetCommandLineOption(
        "bthread_concurrency", std::to_string(core_config_.core_num).c_str());
#ifdef ELOQ_MODULE_ENABLED
    GFLAGS_NAMESPACE::SetCommandLineOption("worker_polling_time_us", "100000");
    GFLAGS_NAMESPACE::SetCommandLineOption("brpc_worker_as_ext_processor",
                                           "true");
#endif
    GFLAGS_NAMESPACE::SetCommandLineOption("use_pthread_event_dispatcher",
                                           "true");
#ifdef DATA_STORE_TYPE_ELOQDSS_ELOQSTORE
    GFLAGS_NAMESPACE::SetCommandLineOption(
        "eloq_store_worker_num", std::to_string(core_config_.core_num).c_str());
#endif

    bool enable_io_uring = FLAGS_enable_io_uring;

    bool raft_log_async_fsync = FLAGS_raft_log_async_fsync;
    if (raft_log_async_fsync && !enable_io_uring)
    {
        LOG(ERROR) << "Invalid config: when set `enable_io_uring`, "
                      "should also set `enable_io_uring`.";
        return false;
    }
    GFLAGS_NAMESPACE::SetCommandLineOption("use_io_uring",
                                           enable_io_uring ? "true" : "false");
    GFLAGS_NAMESPACE::SetCommandLineOption(
        "raft_use_bthread_fsync", raft_log_async_fsync ? "true" : "false");
#if defined(DATA_STORE_TYPE_ELOQDSS_ROCKSDB_CLOUD_S3) || \
    defined(LOG_STATE_TYPE_RKDB_S3)
    aws_options_.httpOptions.installSigPipeHandler = true;
    aws_options_.loggingOptions.logLevel = Aws::Utils::Logging::LogLevel::Info;
    if (!FLAGS_log_dir.empty())
    {
        static std::string logprefix = FLAGS_log_dir + std::string("/aws_sdk_");
        aws_options_.loggingOptions.defaultLogPrefix = logprefix.c_str();
    }
    Aws::InitAPI(aws_options_);
#endif

    return true;
}
