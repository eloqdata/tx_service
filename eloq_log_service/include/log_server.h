#pragma once

#include <brpc/server.h>

#include <cstdint>
#include <string>
#include <vector>

#include "log_service.h"
#include "log_utils.h"

#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
#include "rocksdb_cloud_config.h"
#endif

namespace txlog
{
const auto NUM_VCPU = std::thread::hardware_concurrency();

/** @brief A library gflag every log server sets when it starts. */
struct LogServerForcedFlag
{
    const char *name;   ///< The gflag.
    const char *value;  ///< The value the log server gives it.
};

/**
 * @brief The library gflags LogServer::Start() sets, overriding any value,
 * so that a config file must not give them (ApplyConfigFileFlags refuses
 * them as managed flags).
 */
inline constexpr LogServerForcedFlag kLogServerForcedFlags[] = {
    // Raft leader lease.
    {"raft_enable_leader_lease", "true"},
    // brpc's circuit breaker isolates a node for less than the election
    // timeout, so that a restarted node joins its raft group before it tries
    // to start a vote.
    {"circuit_breaker_max_isolation_duration_ms", "4500"},
};

/**
 * @brief The names of kLogServerForcedFlags.
 * @return The flag names, in table order.
 */
inline std::vector<std::string> LogServerForcedFlagNames()
{
    std::vector<std::string> names;
    for (const LogServerForcedFlag &flag : kLogServerForcedFlags)
    {
        names.emplace_back(flag.name);
    }
    return names;
}

/*
 * LogServer is the driver of log service. It used to
 * 1. setup route table for braft service.
 * 2. initialize raft log service.
 * 3. register brpc server with raft log service and braft service.
 * 4. start brpc server and braft state machine.
 */
class LogServer
{
public:
    LogServer(uint32_t node_id,
              uint16_t port,
              const std::vector<std::string> &ip_list,
              const std::vector<uint16_t> &port_list,
              const std::string &storage_path,
              const uint32_t start_log_group_id,
              uint32_t log_group_replica_num,
#ifdef WITH_CLOUD_AZ_INFO
              const std::string &prefer_zone,
              const std::string &current_zone,
#endif
#if defined(LOG_STATE_TYPE_RKDB_ALL)
              const std::string &rocksdb_storage_path,
              const size_t rocksdb_scan_threads,
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
              RocksDBCloudConfig rocksdb_cloud_config,
              // The high water mark size of the in-memory data log queue
              // determines the threshold at which a snapshot is triggered to
              // purge the log queue. When the size of the log queue reaches
              // this threshold, the system initiates a snapshot operation to
              // remove older log entries and free up memory resources
              const size_t in_mem_data_log_queue_size_high_watermark = 50 *
                                                                       10000,
#else
              const size_t sst_files_size_limit = 500 * 1024 * 1024,
#endif
              const size_t rocksdb_max_write_buffer_number = 4,
              const size_t rocksdb_max_background_jobs = 12,
              const size_t rocksdb_target_file_size_base = 64 * 1024 * 1024,
#endif
              uint32_t snapshot_interval = 600,
              bool enable_request_checkpoint = false,
              uint32_t check_replay_log_size_interval_sec = 10,
              uint64_t notify_checkpointer_threshold_size = 128 * 1024 * 1024,
              uint64_t cdc_retention_seconds = 0);

    /**
     * @brief A log server of one node that keeps its log state in memory.
     *
     * For a log service that does not outlive this process's run, as
     * bootstrap's: whatever the binary's log state is, it opens no RocksDB and
     * no cloud storage. Its raft log is on disk, under the storage path. It
     * hosts one log group; the log group layout flags must be at their
     * defaults, as any other layout is invalid for one node.
     *
     * @param ip The address it listens on.
     * @param port The port it listens on.
     * @param storage_path Directory of the raft log, with its "local://"
     * prefix.
     */
    LogServer(const std::string &ip,
              uint16_t port,
              const std::string &storage_path);

    ~LogServer()
    {
        brpc_server_.Stop(0);  // legacy parameter. Just pass in 0.
        brpc_server_.Join();

        raft_log_service_.Shutdown();
        raft_log_service_.Join();
    }

    void CloseBraft()
    {
        raft_log_service_.Shutdown();
        brpc_server_.Stop(0);
    }

    int Start(bool enable_brpc_builtin_services = true);

    /**
     * @brief Starts exporting the log groups' change data capture metrics. The
     * metrics registry is made after the log server, so this is called once
     * both exist.
     *
     * @param registry The process's metrics registry; outlives the server.
     * @param node_labels The node's common labels.
     */
    void EnableMetrics(metrics::MetricsRegistry *registry,
                       const metrics::CommonLabels &node_labels)
    {
        raft_log_service_.EnableMetrics(registry, node_labels);
    }

private:
    brpc::Server brpc_server_;
    LogServiceImpl raft_log_service_;

    uint32_t port_;
    /**
     * False when this node's log groups have no valid RocksDB Cloud paths
     * (ResolveGroupCloudPaths refused them, e.g. one object path for several
     * hosted groups). AddLogReplicas then registered nothing; the constructor
     * cannot fail, so Start() refuses instead of serving no log group.
     */
    bool group_cloud_paths_valid_{false};

    /** @brief Sets the library gflags of kLogServerForcedFlags. */
    void SetCommandLineOptions();
};
}  // namespace txlog
