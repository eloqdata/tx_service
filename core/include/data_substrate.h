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
#pragma once

#include <gflags/gflags.h>

#include <cassert>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#if (defined(DATA_STORE_TYPE_ELOQDSS_ROCKSDB_CLOUD_S3) ||  \
     defined(DATA_STORE_TYPE_ELOQDSS_ROCKSDB_CLOUD_GCS) || \
     defined(DATA_STORE_TYPE_ELOQDSS_ROCKSDB) ||           \
     defined(DATA_STORE_TYPE_ELOQDSS_ELOQSTORE))
#define ELOQDS 1
#endif

// Log state type
#if !defined(LOG_STATE_TYPE_RKDB_CLOUD)

// Only if LOG_STATE_TYPE_RKDB_CLOUD undefined
#if ((defined(LOG_STATE_TYPE_RKDB_S3) || defined(LOG_STATE_TYPE_RKDB_GCS)) && \
     !defined(LOG_STATE_TYPE_RKDB))
#define LOG_STATE_TYPE_RKDB_CLOUD 1
#endif

#endif

#if !defined(LOG_STATE_TYPE_RKDB_ALL)

// Only if LOG_STATE_TYPE_RKDB_ALL undefined
#if (defined(LOG_STATE_TYPE_RKDB_S3) || defined(LOG_STATE_TYPE_RKDB_GCS) || \
     defined(LOG_STATE_TYPE_RKDB))
#define LOG_STATE_TYPE_RKDB_ALL 1
#endif

#endif

#if (defined(LOG_STATE_TYPE_RKDB_S3) || \
     defined(DATA_STORE_TYPE_ELOQDSS_ROCKSDB_CLOUD_S3))
#include <aws/core/Aws.h>
#include <aws/core/utils/logging/AWSLogging.h>
#include <aws/core/utils/logging/DefaultLogSystem.h>
#include <aws/core/utils/memory/stl/AWSString.h>
#endif
#include "meter.h"
#include "metrics.h"
#include "type.h"

// Forward declaration for INIReader
class INIReader;
namespace txlog
{
struct ConfigFileValues;
}  // namespace txlog

// Forward declarations
namespace txservice
{
class TxService;
struct NodeConfig;
class CatalogFactory;
class SystemHandler;
namespace store
{
class DataStoreHandler;
}
}  // namespace txservice

#ifdef ELOQDS
namespace EloqDS
{
class DataStoreService;
}  // namespace EloqDS
#endif

namespace txlog
{
class LogServer;
class LogAgent;
}  // namespace txlog

namespace metrics
{
class MetricsRegistry;
}  // namespace metrics

class DataSubstrate
{
public:
    enum class InitState
    {
        NotInitialized,
        ConfigLoaded,
        Started
    };

    struct EngineConfig
    {
        txservice::CatalogFactory *catalog_factory{nullptr};
        txservice::TableEngine engine{txservice::TableEngine::None};
        bool enable_engine{false};  // Set by main thread before engine init
        bool engine_registered{
            false};  // Set true when engine calls RegisterEngine()
    };

    // Core data substrate configuration
    struct CoreConfig
    {
        std::string data_path;
        uint32_t core_num;
        bool core_num_auto_config_{false};
        bool enable_heap_defragment;
        bool enable_wal;
        bool enable_data_store;
        bool bootstrap;
        bool enable_cache_replacement;
        bool enable_mvcc;
        uint32_t maxclients;
        uint32_t node_memory_limit_mb;
    };

    // Network and cluster configuration
    struct NetworkConfig
    {
        std::string local_ip;
        uint32_t local_port;
        std::string ip_list;
        std::string standby_ip_list;
        std::string voter_ip_list;
        uint32_t node_group_replica_num;
        bool bind_all;
        // Parsed service lists
        std::unordered_map<uint32_t, std::vector<txservice::NodeConfig>>
            ng_configs;
        uint64_t cluster_config_version;
        uint32_t node_id;
        uint32_t native_ng_id;
        std::string cluster_config_file_path;

        bool IsSingleNode() const
        {
            return (standby_ip_list.empty() && voter_ip_list.empty() &&
                    ip_list.find(',') == ip_list.npos);
        }
    };

    struct LogServiceConfig
    {
        uint32_t txlog_group_replica_num;
        std::vector<std::string> txlog_ips;
        std::vector<uint16_t> txlog_ports;
    };

    // New singleton access methods
    static DataSubstrate &Instance();
    /**
     * @brief Loads the config file and the core and network configuration.
     *
     * @param config_file_path The config file; empty for none.
     * @return false if the file or a setting is invalid.
     * @note The config file's settings go into process-wide gflags. A failed
     * Init leaves them set, so a process should exit rather than call Init
     * again with a corrected file.
     */
    static bool Init(const std::string &config_file_path);

    /**
     * @brief Applies a config file's settings to their gflags.
     *
     * Every Data Substrate setting is a gflag. The config file gives it
     * under its section (the table in data_substrate.cpp), or, for a gflag
     * without one, at the top level under its name; a value already set on
     * the command line keeps winning (txlog::ApplyConfigFileFlags). Init()
     * calls it before it reads any setting, so every reader takes the flag.
     *
     * An empty value leaves its setting unset, except for the archive path,
     * where it turns archiving off. The credentials (aws_access_key_id,
     * aws_secret_key) never go into their flags, which brpc's /flags page
     * shows; SecretSetting() reads them. Data Substrate's defaults for
     * max_body_size and graceful_quit_on_sigterm apply as flag defaults first,
     * so the file and the command line can change them.
     *
     * @param file The parsed config file.
     * @return false if a top-level key names no gflag, belongs in a section
     * or names a library flag Data Substrate always sets itself
     * (bthread_concurrency and the like), or a value is invalid for its flag.
     */
    static bool ApplyConfigFile(const txlog::ConfigFileValues &file);

    /**
     * @brief Reads a credential setting, which ApplyConfigFile() leaves out
     * of its flag.
     *
     * @param file The parsed config file.
     * @param flag The setting's gflag: aws_access_key_id or aws_secret_key.
     * @return The command-line value if the flag was set, else the config
     * file's non-empty value, else the flag's default.
     */
    static std::string SecretSetting(const txlog::ConfigFileValues &file,
                                     const std::string &flag);

    /**
     * @brief Sets the log group layout gflags (txlog_group_count,
     * txlog_route_by_node_group, txlog_node_zones, txlog_leader_zone) back to
     * their defaults, wherever their values came from.
     *
     * Bootstrap does so (StartBootstrapLogService).
     */
    static void ResetLogGroupLayoutSettings();

    /**
     * @brief Where a log server inside each cc node group's tx node listens:
     * the preferred leader's host and tx port + 2.
     *
     * @param ng_configs The members of each cc node group, by group id.
     * @return Host and port, indexed by node group id; an empty host for an id
     * without a node group, or whose group has no preferred leader.
     */
    static std::vector<std::pair<std::string, uint16_t>> NodeGroupLogAddresses(
        const std::unordered_map<uint32_t, std::vector<txservice::NodeConfig>>
            &ng_configs);

    // Complete initialization by starting all services
    // Must be called after Init() and all engines have registered
    // Uses config file path saved during Init()
    bool Start();

    // Register an engine with data substrate
    // Returns true on success, false on failure (e.g., duplicate registration)
    bool RegisterEngine(
        txservice::TableEngine engine_type,
        txservice::CatalogFactory *factory,
        txservice::SystemHandler *system_handler,  // Optional, can be nullptr
        std::vector<std::pair<txservice::TableName, std::string>>
            &&prebuilt_tables,
        std::vector<std::tuple<metrics::Name,
                               metrics::Type,
                               std::vector<metrics::LabelGroup>>>
            &&engine_metrics,
        std::function<void(std::string_view, std::string_view)> publish_func =
            nullptr);

    // Called in main thread before starting engine init threads
    void EnableEngine(txservice::TableEngine engine_type);

    // Wait until all enabled engines have registered (or timeout)
    bool WaitForEnabledEnginesRegistered(std::chrono::milliseconds timeout);

    // Called by engine threads to wait until DataSubstrate has fully started
    bool WaitForDataSubstrateStarted(std::chrono::milliseconds timeout);

    // Shutdown DataSubstrate instance
    void Shutdown();

    // Component accessors
    txservice::TxService *GetTxService() const
    {
        return tx_service_.get();
    }
    txservice::store::DataStoreHandler *GetStoreHandler() const
    {
        return store_hd_.get();
    }
    txlog::LogServer *GetLogServer() const
    {
        return log_server_.get();
    }
    metrics::MetricsRegistry *GetMetricsRegistry() const
    {
        return metrics_registry_.get();
    }
    // Configuration accessors
    const CoreConfig &GetCoreConfig() const
    {
        return core_config_;
    }
    const NetworkConfig &GetNetworkConfig() const
    {
        return network_config_;
    }

    ~DataSubstrate();

private:
    // Make constructor private for singleton pattern
    DataSubstrate() = default;

    DataSubstrate(const DataSubstrate &) = delete;
    DataSubstrate &operator=(const DataSubstrate &) = delete;
    DataSubstrate(DataSubstrate &&) = delete;
    DataSubstrate &operator=(DataSubstrate &&) = delete;

    // Initialization state tracking
    InitState init_state_ = InitState::NotInitialized;

    // Config file path saved during Init() for use in Start()
    std::string config_file_path_;
    /**
     * The credential settings by gflag name (SecretSetting()), kept from
     * Init() for the readers in Start().
     */
    std::unordered_map<std::string, std::string> secret_settings_;

    // Private methods that call component initialization files
    bool LoadNetworkConfig(bool is_bootstrap,
                           const std::string &default_data_path,
                           NetworkConfig &network_config);
    bool LoadCoreAndNetworkConfig();
    bool InitializeStorageHandler(const INIReader &config_file_reader);
    bool InitializeLogService();
#if defined(WITH_LOG_SERVICE)
    /**
     * @brief Starts bootstrap's log service: this node alone, with one log
     * group whose state is kept in memory.
     *
     * Bootstrap runs on one node before the cluster is up, with WAL disabled,
     * but still logs schema operations. It cannot use the cluster's log
     * service: the other log nodes may not run yet, the layout settings
     * describe the cluster's log nodes, and the configured log directory and
     * cloud paths belong to the cluster's log groups, whose data a bootstrap
     * must neither write nor remove. Replaces the log node list and the layout
     * settings for this process, so that the log agent follows.
     *
     * @param data_root The directory that holds the node's log data; the raft
     * log goes to a new subdirectory, bootstrap_log_service.<unique>, which
     * Shutdown() removes. An interrupted bootstrap leaves its own behind; no
     * later one uses it.
     * @return false if the directory could not be created or the log server
     * did not start.
     */
    bool StartBootstrapLogService(const std::string &data_root);

    /**
     * @brief Removes the directory StartBootstrapLogService() created, if any,
     * once the log server that uses it is gone.
     */
    void RemoveBootstrapLogData();
#endif
    bool InitializeTxService();
    bool InitializeMetrics();
    bool RegisterKvStoreMetrics();

    // Configuration storage
    CoreConfig core_config_;
    NetworkConfig network_config_;
    LogServiceConfig log_service_config_;
    metrics::CommonLabels tx_service_common_labels_{};
    std::vector<std::tuple<metrics::Name,
                           metrics::Type,
                           std::vector<metrics::LabelGroup>>>
        external_metrics_ = {};
    // TODO(liunyl): system handler is used to refresh auth related cache. In
    // converged db, there should only be one system handler.
    txservice::SystemHandler *system_handler_{nullptr};

    // This is for publish subscribe feature in eloqkv.
    std::function<void(std::string_view, std::string_view)> publish_func_{
        nullptr};

    // Component instances
    std::unique_ptr<txservice::TxService> tx_service_;
#if defined(DATA_STORE_TYPE_ELOQDSS_ROCKSDB_CLOUD_S3) || \
    defined(LOG_STATE_TYPE_RKDB_S3)
    Aws::SDKOptions aws_options_;
#endif

    std::unique_ptr<txservice::store::DataStoreHandler> store_hd_;
#ifdef ELOQDS
    std::unique_ptr<EloqDS::DataStoreService> data_store_service_;
#endif
    std::unique_ptr<txlog::LogServer> log_server_;
    /** The directory StartBootstrapLogService() created; empty if none. */
    std::string bootstrap_log_dir_;
    std::shared_ptr<metrics::MetricsRegistry> metrics_registry_{nullptr};

    // Engine registry
    EngineConfig engines_[NUM_EXTERNAL_ENGINES];

    std::unordered_map<txservice::TableName, std::string> prebuilt_tables_;

    // Synchronization for engine registration (Option A: condition_variable)
    std::condition_variable engine_registration_cv_;
    std::mutex engine_registration_mutex_;

    // Synchronization for DataSubstrate::Start() completion (engines wait on
    // this) Uses instance_mutex_ and init_state_ instead of separate mutex/flag
    std::condition_variable data_substrate_started_cv_;
};

// Helper function to check if a gflag was set from command line
static inline bool CheckCommandLineFlagIsDefault(const char *name)
{
    gflags::CommandLineFlagInfo flag_info;
    bool flag_found = gflags::GetCommandLineFlagInfo(name, &flag_info);
    // Make sure the flag is declared.
    assert(flag_found);
    (void) flag_found;

    // Return `true` if the flag has the default value and has not been set
    // explicitly from the cmdline or via SetCommandLineOption
    return flag_info.is_default;
}
