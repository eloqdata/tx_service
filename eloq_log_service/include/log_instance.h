#pragma once
#include <braft/protobuf_file.h>  // braft::ProtoBufFile
#include <braft/raft.h>           // braft::Node braft::StateMachine
#include <brpc/channel.h>
#include <butil/time.h>

#include <atomic>
#include <chrono>
#include <condition_variable>

#include "log_utils.h"
#ifdef WITH_CLOUD_AZ_INFO
#include <braft/route_table.h>  // braft::rtb::refresh_leader
#endif
#include <braft/storage.h>    // braft::SnapshotWriter
#include <braft/util.h>       // braft::AsyncClosureGuard
#include <brpc/controller.h>  // brpc::Controller
#include <brpc/server.h>      // brpc::Server
#include <bthread/bthread.h>
#include <gflags/gflags.h>

#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cdc_long_poll.h"
#include "log.pb.h"
#include "log_shipping_agent.h"
#include "log_state.h"
#include "log_state_memory_impl.h"
#include "log_util.h"
#include "meter.h"
#include "metrics.h"

#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
#include "rocksdb_cloud_config.h"
#endif

#if defined(LOG_STATE_TYPE_RKDB_ALL)
#include "log_state_rocksdb_impl.h"
#endif

namespace txlog
{
struct Peer
{
    std::string ip;
    uint32_t port;
};

struct TaskInfo
{
    TaskInfo() = default;
    TaskInfo(const LogRequest *request,
             LogResponse *response,
             google::protobuf::Closure *done,
             uint32_t log_group_id,
             int64_t term)
        : request_(request),
          response_(response),
          done_(done),
          log_group_id_(log_group_id),
          term_(term)
    {
    }

    // TaskInfo& operator=(const TaskInfo& other)
    //{
    // request_= other.request_;
    // response_=other.response_;
    // log_group_id_=other.log_group_id_;
    // term_=other.term_;

    // return *this;
    //}

    const LogRequest *request_;
    LogResponse *response_;
    google::protobuf::Closure *done_;
    uint32_t log_group_id_;
    int64_t term_;
};

class LogInstance : public braft::StateMachine
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
    ,
                    public LogStateRocksDBCloudImplObserver
#endif
{
public:
    explicit LogInstance(uint32_t log_group_id,
                         uint32_t node_id,
                         const std::string &ip,
                         uint32_t port,
                         const std::string &raft_conf,
                         const std::string &group,
                         const std::string &storage_path,
#ifdef WITH_CLOUD_AZ_INFO
                         const std::string &prefer_zone,
                         const std::string &current_zone,
#endif
#if defined(LOG_STATE_TYPE_RKDB_ALL)
                         const std::string &rocksdb_storage_path,
                         const size_t rocksdb_scan_threads,
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
                         const RocksDBCloudConfig &rocksdb_cloud_config,
                         const size_t in_mem_data_log_queue_size_high_watermark,
#else
                         const size_t sst_files_size_limit,
#endif
                         const size_t rocksdb_max_write_buffer_number,
                         const size_t rocksdb_max_background_jobs,
                         const size_t rocksdb_target_file_size_base,
#endif
                         uint32_t snapshot_interval,
                         bool enable_request_checkpoint,
                         uint32_t check_replay_log_size_interval_sec,
                         uint64_t notify_checkpointer_threshold_size,
                         uint64_t cdc_retention_seconds,
                         bool in_memory_log_state = false)
        : log_group_id_(log_group_id),
          node_id_(node_id),
          node_(NULL),
          term_if_is_lg_leader_(-1),
          log_state_(),
#ifdef WITH_CLOUD_AZ_INFO
          prefer_zone_(prefer_zone),
          current_zone_(current_zone),
#endif
          ip_(ip),
          port_(port),
          raft_conf_(raft_conf),
          group_(group),
          storage_path_(storage_path),
          log_replay_workers_mutex_(),
          snapshot_interval_(snapshot_interval),
          enable_request_checkpoint_(enable_request_checkpoint),
          check_replay_log_size_interval_sec_(
              check_replay_log_size_interval_sec),
          notify_checkpointer_threshold_size_(
              notify_checkpointer_threshold_size),
          config_mutex_()
#if defined(LOG_STATE_TYPE_RKDB_ALL)
          ,
          rocksdb_storage_path_(rocksdb_storage_path)
#endif
    {
        // Parse raft_conf_ to get peers' information
        // raft_conf_ format: ip:port:0,ip:port:1,ip:port:2
        DLOG(INFO) << "This raft node conf_ is " << raft_conf_;

        for (size_t i = 0; i < raft_conf_.size();)
        {
            size_t pos = raft_conf_.find(',', i);
            if (pos == std::string::npos)
                pos = raft_conf_.size();
            std::string str = raft_conf_.substr(i, pos - i);
            i = pos + 1;

            pos = str.find(':');
            size_t pos2 = str.find(':', pos + 1);
            Peer peer;
            peer.ip = str.substr(0, pos);
            peer.port = std::stoi(str.substr(pos + 1, pos2 - pos - 1));
            peer_vct_.push_back(peer);
        }
        if (!peer_vct_.empty())
        {
            home_cc_ng_ = LogUtil::NodeGroupOfLogNode(peer_vct_.front().ip,
                                                      peer_vct_.front().port);
        }

#if defined(LOG_STATE_TYPE_RKDB_ALL)
        if (!in_memory_log_state)
        {
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
            auto cloud_log_state = std::make_unique<LogStateRocksDBCloudImpl>(
                rocksdb_storage_path_,
                rocksdb_cloud_config,
                term_if_is_lg_leader_,
                this,
                in_mem_data_log_queue_size_high_watermark,
                rocksdb_max_write_buffer_number,
                rocksdb_max_background_jobs,
                rocksdb_target_file_size_base,
                rocksdb_scan_threads);
            cloud_log_state_ = cloud_log_state.get();
            log_state_ = std::move(cloud_log_state);
#else
            // specify log_state rocksdb path from braft storage path, trimming
            // "local://" prefix.
            log_state_ = std::make_unique<LogStateRocksDBImpl>(
                rocksdb_storage_path_,
                sst_files_size_limit,
                rocksdb_scan_threads,
                rocksdb_max_write_buffer_number,
                rocksdb_max_background_jobs);
#endif
        }
#endif
        if (log_state_ == nullptr)
        {
            log_state_ = std::make_unique<LogStateMemoryImpl>();
        }
        log_state_->SetCdcRetentionSeconds(cdc_retention_seconds);
    }

    ~LogInstance() override
    {
        shutdown();
        join();
        delete node_;
    }

    static void SetWriteLogErrorResponse(
        const LogRequest *request,
        LogResponse *response,
        LogResponse::ResponseStatus status = LogResponse_ResponseStatus_Fail);

    void GetLogGroupConfig(const GetLogGroupConfigRequest *request,
                           GetLogGroupConfigResponse *response,
                           google::protobuf::Closure *done)
    {
        brpc::ClosureGuard done_guard(done);

        // Get the current configuration
        std::unique_lock<bthread::Mutex> lock(config_mutex_);
        for (const auto &peer : peer_vct_)
        {
            response->add_ip(peer.ip);
            response->add_port(peer.port);
        }
        response->set_error(false);
    }

    static void SetWriteLogErrorResponse(const LogRequest *request,
                                         LogResponse *response);

    int Start()
    {
        LOG(INFO) << "starting log instance at " << ip_ << ":" << port_;

        // start rocksdb log_state if it is not rocksdb cloud.
        DLOG(INFO) << "starting log_state";
        int log_state_start_status = log_state_->Start();
        if (log_state_start_status != 0)
        {
            LOG(ERROR) << "Fail to start log_state";
            return log_state_start_status;
        }

        braft::NodeOptions node_options = BaseNodeOptions();
        /*
         * Setting the log node election_timeout_ms to 5 seconds on the
         * non-preferred leader node is to ensure that the preferred leader is
         * elected promptly during the boot-up phase of the log node cluster.
         */
#ifndef NDEBUG
        node_options.election_timeout_ms = IsPreferLeader() ? 1000 : 5000;
#endif
        braft::PeerId log_node;
        int err = SetDefaultOptions(&node_options);
        if (err != 0)
        {
            LOG(ERROR) << "Fail to SetDefaultOption";
            return err;
        }
        // assign different peerId if there are more than one raft instance in
        // one server.
        DLOG(INFO) << "initializing raft node";
        if (0 != butil::str2ip(ip_.c_str(), &log_node.addr.ip))
        {
            // for case `ip_` is hostname format
            log_node.type_ = braft::PeerId::Type::HostName;
            log_node.hostname_addr.hostname = ip_;
            log_node.hostname_addr.port = port_;

#ifdef WITH_CLOUD_AZ_INFO
            log_node.prefer_zone.assign(prefer_zone_);
            log_node.current_zone.assign(current_zone_);
#endif
            // node init process would check ip addr is not butil::IP_ANY
            log_node.addr.ip = butil::my_ip();
            log_node.addr.port = port_;
        }
        else
        {
            butil::str2endpoint(ip_.c_str(), port_, &log_node.addr);
        }
        node_ = new braft::Node(group_, log_node);
        DLOG(INFO) << "This raft node initial conf is "
                   << node_options.initial_conf;
        if (node_->init(node_options) != 0)
        {
            LOG(ERROR) << "Fail to init raft node";
            delete node_;
            node_ = nullptr;
            return -1;
        }
        placement_thd_ = std::thread(&LogInstance::PlaceLeadership, this);
        return 0;
    }

    /**
     * @brief Records which log replicas of this log group are in the leader
     * zone, the zone that the log groups' leaders should run in
     * (--txlog_leader_zone, or else the tx nodes' zone).
     * @param replicas This log group's log replicas in the leader zone; empty
     * if the cluster has no leader zone.
     * @note Call before init(); the list is read without a lock afterwards.
     */
    void SetLeaderZoneReplicas(std::vector<Peer> replicas)
    {
        leader_zone_replicas_ = std::move(replicas);
    }

    bool WaitForLeaderReady()
    {
        if (term_if_is_lg_leader_.load(butil::memory_order_acquire) == -1)
        {
            LOG(INFO) << "This node is lg" << log_group_id_ << "not leader";
            return false;
        }

        return true;
    }

    // Implements Service methods
    void WriteLog(const LogRequest *request,
                  LogResponse *response,
                  google::protobuf::Closure *done);

    /**
     * @brief Proposes a bundle of data logs as one raft entry and waits until
     * it is applied.
     *
     * The request attachment is the raft entry, built by the sender
     * (AppendWriteLogBundleHead): kWriteLogBundleEntryMarker, the record
     * count as a varint32, then the records, length-delimited. It is checked
     * (CheckWriteLogBundle) and proposed as is; the records are parsed only
     * when the entry is applied.
     *
     * @param controller The call's controller; its request attachment is the
     * bundle, and is consumed by the proposal.
     * @param request The write_log_bundle_request.
     * @param[out] response NotLeader, Fail for a malformed bundle, Unknown if
     * raft cannot apply it, else Success with each record's status.
     * @param done Run before this returns.
     */
    void WriteLogBundle(brpc::Controller *controller,
                        const LogRequest *request,
                        LogResponse *response,
                        google::protobuf::Closure *done);

    void ReplayLog(const LogRequest *request,
                   LogResponse *response,
                   google::protobuf::Closure *done);

    void NotifyCheckpointTs(const LogRequest *request,
                            LogResponse *response,
                            google::protobuf::Closure *done);

    void RemoveCcNodeGroup(const LogRequest *request,
                           LogResponse *response,
                           google::protobuf::Closure *done);

    void RecoverTx(const RecoverTxRequest *request,
                   RecoverTxResponse *response,
                   google::protobuf::Closure *done);

    void CheckMigrationIsFinished(
        const CheckMigrationIsFinishedRequest *request,
        CheckMigrationIsFinishedResponse *response,
        google::protobuf::Closure *done);

    void CheckClusterScaleStatus(const LogRequest *request,
                                 LogResponse *response,
                                 google::protobuf::Closure *done);

    /**
     * @brief Serves one page of the CDC log scan (cdc_scan.h) from this
     * replica, holding it first if the request asks to wait.
     *
     * A page with nothing emittable whose request has a wait_ms is parked
     * (the long poll, cdc_long_poll.h) and served again once the group's
     * arrival_complete_ts advances or the wait elapses; it is answered with
     * NotLeader if this node stops leading meanwhile, and with the empty page
     * if the client cancels. With cdc_scan_max_parked scans already parked,
     * the empty page is answered at once.
     *
     * @param cntl The RPC controller; failures that no retry fixes fail the
     *        RPC through it.
     * @param request The scan request.
     * @param[out] response The page, or the NotLeader answer.
     * @param done Run when the response is complete, possibly after this
     *        returns.
     */
    void CdcScan(brpc::Controller *cntl,
                 const CdcScanRequest *request,
                 CdcScanResponse *response,
                 google::protobuf::Closure *done);

    /**
     * @brief Starts exporting the group's change data capture metrics:
     * cdc_arrival_complete_ts and cdc_scan_parked_requests
     * (log_service_metrics.h), labelled with the node's labels and lg_id.
     *
     * Called once, after the group has started serving: the metrics registry
     * is made after the log service. The meter is complete before it is
     * published, so a thread that sees it can use it.
     *
     * @param registry The process's metrics registry; outlives this instance.
     * @param node_labels The node's common labels.
     */
    void EnableMetrics(metrics::MetricsRegistry *registry,
                       const metrics::CommonLabels &node_labels);

    void TransferLeader(const TransferRequest *request,
                        TransferResponse *response,
                        google::protobuf::Closure *done);
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
    void OnInMemStateFull(
        size_t log_count,
        size_t log_size,
        std::function<void(bool, uint64_t)> done) const override;
#endif

    static void *ManualSnapshot(void *arg);

    void ApplyTask(const braft::Task &task)
    {
        node_->apply(task);
    }

    int64_t GetTermIfIsLgLeader() const
    {
        return term_if_is_lg_leader_.load(butil::memory_order_acquire);
    }

    bool is_leader() const
    {
        return term_if_is_lg_leader_.load(butil::memory_order_acquire) > 0;
    }

    // Shut this node down.
    void shutdown()
    {
        {
            std::lock_guard lk(placement_mutex_);
            stop_placement_ = true;
        }
        placement_cond_.notify_all();
        if (node_)
        {
            node_->shutdown(nullptr);
        }
    }

    // Blocking this thread until the node is eventually down.
    void join()
    {
        if (node_)
        {
            node_->join();
        }
        if (placement_thd_.joinable())
        {
            placement_thd_.join();
        }
    }

    void CheckReplayLogSizeAndNotifyCkptIfNeeded();

    void ChangePeersToAdd(const std::vector<Peer> &new_peers,
                          uint32_t log_group_id,
                          ChangePeersResponse *response,
                          google::protobuf::Closure *done);
    void ChangePeersToRemove(const std::vector<Peer> &remove_peers,
                             uint32_t log_group_id,
                             ChangePeersResponse *response,
                             google::protobuf::Closure *done);

private:
    /**
     * @brief Replaces peer_vct_ and raft_conf_ with a committed configuration.
     *
     * Peers that stay keep their current position and new peers are
     * appended, so the configured order survives: the first peer remains the
     * group's preferred leader (see IsPreferLeader() and TransferLeader).
     * braft::Configuration itself is ordered by address.
     * @param new_peers the committed configuration
     */
    void UpdateInMemoryConfig(const braft::Configuration &new_peers);

    /**
     * @brief The log replica of this log group that co-locates with a cc
     * node group's leader, as far as this log replica's log state knows.
     *
     * Two things co-locate when they run in the same process. The log
     * replica is found by its address: a log server that co-locates with a
     * tx node listens on the tx node's host, on the port before the tx
     * node's log replay service's (LogUtil::LogPortOfReplayPort).
     *
     * @param cc_ng_id The cc node group.
     * @return The log replica that co-locates with the cc node group's
     * leader; nullopt if the cc node group's leader is unknown or no log
     * replica of this log group co-locates with it.
     */
    std::optional<Peer> PeerOfCcNgLeader(uint32_t cc_ng_id);

    /**
     * @brief A log replica's raft peer id.
     * @param replica The log replica.
     * @return The raft peer id, by address or by host name as the log replica
     * is configured.
     */
    static braft::PeerId ToPeerId(const Peer &replica);

    /**
     * @brief Which other log replica should lead this log group instead of
     * this log replica.
     *
     * If this log group's preferred leader co-locates with the tx node that
     * by configuration leads a cc node group (home_cc_ng_), the log replica
     * that co-locates with that cc node group's current leader should lead
     * this log group, whichever tx node leads the cc node group. If there is
     * no such cc node group, or its leader is unknown, or no log replica of
     * this log group co-locates with its leader, this log group's preferred
     * leader should lead (IsPreferLeader). A log server outside a tx process
     * knows no cc node groups, so there the preferred leader should lead.
     *
     * Zones need no check here. The tx nodes are expected to run in one zone,
     * so a log replica that co-locates with a tx node is in that zone, and
     * in a cluster with a leader zone the preferred leader is a log replica
     * in the leader zone (ComputeLogGroupLayout).
     *
     * @param[out] at_cc_ng_leader If not null: whether the returned log
     * replica co-locates with the cc node group's current leader.
     * @return The log replica that should lead this log group; nullopt if
     * that is this log replica.
     */
    std::optional<Peer> ReplicaThatShouldLead(bool *at_cc_ng_leader = nullptr);

    /**
     * @brief A log replica in the leader zone that can lead this log group
     * until the log replica that should lead it (ReplicaThatShouldLead) can
     * take over.
     *
     * Only a log group's leader outside the leader zone looks for one. A log
     * group's leader in the leader zone keeps the log group's leadership
     * until the log replica that should lead can take over.
     *
     * @return The first log replica in this log group's list that is in the
     * leader zone and would take the log group's leadership over at once
     * (CanTakeOver); nullopt if there is none, if this log replica is in the
     * leader zone, or if the cluster has no leader zone.
     */
    std::optional<Peer> StandInLeader();

    /**
     * @brief Whether a follower of this log group would take the log group's
     * leadership over at once.
     *
     * The follower must pass three checks:
     * - it is not receiving a snapshot;
     * - it misses fewer than kHandOverMaxLag log entries;
     * - its process is alive: it has answered a raft request (a heartbeat or
     *   log entries) that this log replica sent after it became the log
     *   group's leader, no more than kHandOverFreshMs ago.
     *
     * During a transfer to a log replica that does not take over, the log
     * group accepts no writes until braft gives up, one election timeout
     * later.
     *
     * @param replica The follower, a log replica of this log group.
     * @param runs True if the caller already knows that the follower's
     * process is alive. The third check is then skipped; the first two still
     * apply.
     * @return Whether the follower would take the log group's leadership over
     * at once.
     */
    bool CanTakeOver(const Peer &replica, bool runs);

    /**
     * @brief As this log group's leader, hands the log group's leadership to
     * the log replica that should lead it (ReplicaThatShouldLead), if the
     * hand-over can start now.
     *
     * If that log replica cannot take over (CanTakeOver) and this log replica
     * is outside the leader zone, the log group's leadership goes to a log
     * replica in the leader zone instead (StandInLeader). That log replica
     * hands it on once the log replica that should lead can take over.
     *
     * The hand-over cannot start while this log replica sends a cc node
     * group's leader the log records to recover from (the recovery would
     * start again), while neither of these log replicas can take over, or
     * within kHandOverRetryInterval of the last hand-over this log replica
     * started.
     *
     * @param cc_ng_leader_runs Whether the caller knows that the process of
     * the cc node group home_cc_ng_'s leader runs, as when that cc node group
     * leader has just sent a request.
     * @return Whether braft started the transfer of the log group's
     * leadership. braft then calls on_leader_stop, and on_leader_start again
     * if the other log replica does not take over.
     */
    bool HandOverLeadership(bool cc_ng_leader_runs = false);

    /**
     * @brief Tells placement_thd_ that the answer of
     * ReplicaThatShouldLead may have changed: this log replica became the log
     * group's leader, its log state learned a cc node group's new leader, or
     * the log group's members changed.
     */
    void CheckLeaderPlacement();

    /**
     * @brief placement_thd_'s loop. Sleeps until CheckLeaderPlacement();
     * then, while this log replica leads the log group and another log
     * replica should, tries to hand the log group's leadership over every
     * kHandOverCheckInterval.
     */
    void PlaceLeadership();

    /**
     * How often a log group's leader that should not lead it tries to hand
     * the log group's leadership over.
     */
    static constexpr std::chrono::seconds kHandOverCheckInterval{1};
    /** The least time between two hand-overs that a log replica starts. */
    static constexpr std::chrono::seconds kHandOverRetryInterval{10};
    /**
     * How recent the last answer of a follower of the log group must be for a
     * hand-over to it: two heartbeat periods of a log group's leader with the
     * longest election timeout (5 s).
     */
    static constexpr int64_t kHandOverFreshMs = 1000;
    /**
     * How many log entries a follower of the log group may at most miss for a
     * hand-over to it.
     */
    static constexpr int64_t kHandOverMaxLag = 4096;

    uint32_t log_group_id_;
    uint32_t node_id_;
    braft::Node *volatile node_;
    /**
     * log raft group term if I am the leader, otherwise -1.
     * might be false positive, i.e. this node might not know it's not leader
     * anymore and still thinks it's leader.
     * This can be used to determine this node is not leader but can not be
     * used to determine this node is the latest leader. Use
     * leader_lease_valid() instead.
     */
    butil::atomic<int64_t> term_if_is_lg_leader_;
    /**
     * The log state: the RocksDB one the binary is built with, or the
     * in-memory one (LogServer's in-memory constructor, and builds without
     * RocksDB).
     */
    std::unique_ptr<LogState> log_state_;
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
    /** log_state_ if it is the RocksDB Cloud one, else null. */
    LogStateRocksDBCloudImpl *cloud_log_state_{nullptr};
#ifdef WITH_CLOUD_AZ_INFO
    std::string prefer_zone_;
    std::string current_zone_;
#endif
#endif
    std::string ip_;
    uint32_t port_;
    std::string raft_conf_;
    std::vector<Peer> peer_vct_;  // Parsed from raft_conf_
    std::string group_;
    std::string storage_path_;
    std::unordered_map<uint32_t, std::unique_ptr<LogShippingAgent>>
        log_replay_workers_;
    std::mutex log_replay_workers_mutex_;
    uint32_t snapshot_interval_{600};
    bool enable_request_checkpoint_;
    uint32_t check_replay_log_size_interval_sec_;
    uint64_t notify_checkpointer_threshold_size_;
    std::atomic<bool> stop_replay_log_size_checker_thd_{false};
    std::mutex stop_replay_log_size_checker_mutex_;
    std::condition_variable stop_replay_log_size_checker_cond_;
    std::thread replay_log_size_checker_thd_;
    /** Runs PlaceLeadership(). */
    std::thread placement_thd_;
    /**
     * This log group's log replicas in the leader zone, the zone that the
     * log groups' leaders should run in (--txlog_leader_zone, or else the tx
     * nodes' zone); empty if the cluster has no leader zone. Set before
     * init() and not changed after it.
     */
    std::vector<Peer> leader_zone_replicas_;
    /**
     * The cc node group whose leader by configuration is the tx node that
     * this log group's preferred leader co-locates with
     * (LogUtil::NodeGroupOfLogNode); UINT32_MAX if there is no such cc node
     * group. Taken from the log group's configured list when the log replica
     * starts and kept when the log group's members change: the log group
     * still serves the same cc node group.
     */
    uint32_t home_cc_ng_{UINT32_MAX};
    std::mutex placement_mutex_;  ///< Guards the next two members.
    bool stop_placement_{false};  ///< Ends PlaceLeadership().
    /** Counts the calls of CheckLeaderPlacement(). */
    uint64_t placement_checks_{0};
    std::condition_variable placement_cond_;  ///< Wakes PlaceLeadership().
    /**
     * Serializes HandOverLeadership(), which the thread that applies log
     * entries and placement_thd_ both call, and guards the next member.
     */
    bthread::Mutex hand_over_mutex_;
    /** Before this time HandOverLeadership() starts no other hand-over. */
    std::chrono::steady_clock::time_point next_hand_over_{};
    /**
     * When this log replica last became the log group's leader
     * (butil::monotonic_time_ms()); braft also calls on_leader_start when a
     * transfer of the log group's leadership did not complete.
     */
    std::atomic<int64_t> leader_since_ms_{0};
    /**
     * The term of the cc node group home_cc_ng_'s leader for whose first
     * replay request this log replica tried to hand the log group's
     * leadership over instead of sending the log records. If that cc node
     * group leader asks again, this log replica sends them. Used only by the
     * thread that applies log entries.
     */
    int64_t hand_over_tried_term_{-1};

    brpc::Channel channel_;
    bthread::Mutex config_mutex_;  // Mutex to protect raft_conf_ and peer_vct_
                                   //
#if defined(LOG_STATE_TYPE_RKDB_ALL)
    std::string rocksdb_storage_path_;
#endif

#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
    /**
     * @brief Puts the log items of the leader term that just ended back into
     * the in-memory state.
     *
     * As leader, the node moves its in-memory log items into the term's
     * RocksDB Cloud DB and adds new ones only there; the DB runs without a
     * WAL, so the items since the latest snapshot flush live only in its
     * memtable. Followers keep them in their in-memory state until a
     * PostSnapshotRequest purges them. This flushes the DB, then reads the
     * SST files numbered above the recorded boundary (the last file number
     * at the DB open or the latest snapshot flush) back into the in-memory
     * state, so the node holds the same items as a follower whatever comes
     * next. Called from on_leader_stop, on the FSM queue.
     * @param dbc The DB of the term that ended, taken before StopRocksDB().
     * @warning Aborts the process if the flush fails or the flushed SST files
     * cannot be read: a restart rebuilds the state from the snapshot and the
     * raft log.
     */
    void RefillInMemStateAfterStepDown(std::shared_ptr<DBCloudContainer> dbc);
#endif

    friend class WriteLogClosure;

    struct LogStateAddLogItemTask
    {
        const WriteLogRequest *write_log_request{};
        braft::Closure *done{};
    };

    static constexpr size_t kLogStateAddLogItemTaskBatchSize = 256;

    /**
     * @brief Capacity reserved, on first use, for the requests on_apply
     * parses and batches.
     *
     * Most on_apply calls carry far fewer entries than a batch holds, so the
     * vector starts at 64 and grows only when a call needs more. Growing is
     * safe for the batch: it points to each request's WriteLogRequest, which a
     * LogRequest owns through a pointer, and the vector moves its elements
     * with LogRequest's noexcept move, which (without an arena) swaps that
     * pointer, so the WriteLogRequest stays where it is. log_instance.cpp
     * checks both conditions at compile time.
     */
    static constexpr size_t kParsedLogRequestReserve = 64;

    bool BatchAddLogItems(
        std::array<LogStateAddLogItemTask, kLogStateAddLogItemTaskBatchSize>
            &write_log_tasks,
        size_t num) const;

    /**
     * @brief Applies a raft entry that holds a bundle of data logs.
     *
     * Each record goes through execute() exactly as a single WriteLog entry
     * would, so every replica reaches the same per-record outcome. The batched
     * records are flushed before the bundle is acknowledged; a record that
     * cannot be parsed is skipped as Fail on every replica.
     *
     * The batch is on_apply's: the bundle's records join the data logs of
     * earlier entries still pending, so the log state receives them in raft
     * order, and consecutive entries reuse the same storage instead of
     * allocating their own.
     *
     * @param iter The iterator positioned at the bundle entry; its done (on
     * the leader) is run here.
     * @param[in,out] write_log_batch Data logs waiting for BatchAddLogItems;
     * empty when this returns.
     * @param[in,out] batch_idx Number of entries used in write_log_batch; 0
     * when this returns.
     * @param[in,out] requests The parsed requests write_log_batch points into;
     * empty (capacity kept) when this returns.
     */
    void ApplyWriteLogBundle(
        braft::Iterator &iter,
        std::array<LogStateAddLogItemTask, kLogStateAddLogItemTaskBatchSize>
            &write_log_batch,
        size_t &batch_idx,
        std::vector<LogRequest> &requests);

    void on_apply(braft::Iterator &iter) override;

    enum struct ExecuteResult
    {
        Finished = 0,
        NeedBatch = 1
    };

    ExecuteResult execute(const LogRequest *request, LogResponse *response);

    void on_leader_start(int64_t term) override
    {
        LOG(INFO) << "Log node " << ip_ << ":" << port_
                  << " becomes the leader of the log group #" << log_group_id_
                  << ", term: " << term << ", leader lease valid? "
                  << (IsLatestLeader() ? "yes" : "no");

        leader_since_ms_.store(butil::monotonic_time_ms(),
                               std::memory_order_release);
        term_if_is_lg_leader_.store(term, butil::memory_order_release);
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
        // Open RocksDB Cloud in async manner, and log item will be cached in
        // in-memory state
        if (cloud_log_state_ != nullptr)
        {
            cloud_log_state_->AsyncStartCloudDB(term - 1, term);
        }
#endif
        LogGroupLeaderUpdate();
        CheckLeaderPlacement();
        if (enable_request_checkpoint_ &&
            !replay_log_size_checker_thd_.joinable())
        {
            stop_replay_log_size_checker_thd_.store(false,
                                                    std::memory_order_release);
            replay_log_size_checker_thd_ = std::thread(
                &LogInstance::CheckReplayLogSizeAndNotifyCkptIfNeeded, this);
            LOG(INFO) << "Start checking replay log size every "
                      << check_replay_log_size_interval_sec_ << " seconds.";
            LOG(INFO) << "notify_checkpointer_threshold_size: "
                      << FormatSize(notify_checkpointer_threshold_size_);
        }
    }

    void on_leader_stop(const butil::Status &status) override;

    void on_shutdown() override
    {
        cdc_long_poll_.CompleteAll(CdcLongPoll::Wake::kStop);
    }

    void on_error(const ::braft::Error &e) override
    {
        LOG(ERROR) << "Met raft error " << e;
    }

    using braft::StateMachine::on_configuration_committed;
    void on_configuration_committed(const ::braft::Configuration &conf) override
    {
        UpdateInMemoryConfig(conf);
        CheckLeaderPlacement();
    }

    void on_stop_following(const ::braft::LeaderChangeContext &ctx) override
    {
    }

    bool IsPreferLeader()
    {
        std::string my_peer = ip_ + ":" + std::to_string(port_) + ":0";
        std::lock_guard<bthread::Mutex> lock(config_mutex_);
        if (raft_conf_.find(my_peer) == 0)
        {
            return true;
        }
        return false;
    }

    void on_start_following(const ::braft::LeaderChangeContext &ctx) override;

    void on_snapshot_save(braft::SnapshotWriter *writer,
                          braft::Closure *done) override;

    int on_snapshot_load(braft::SnapshotReader *reader) override
    {
        LOG(INFO) << "start to load snapshot ";
        CHECK_EQ(-1, term_if_is_lg_leader_)
            << "Leader is not supposed to load snapshot";
        log_state_->Clear();
        const std::string &snapshot_path = reader->get_path();
        std::vector<std::string> files;
        reader->list_files(&files);
        int read_snapshot_status =
            log_state_->ReadSnapshot(snapshot_path, files);
        LOG(INFO) << "finish loading snapshot";
        arrival_complete_ts_.store(log_state_->MinCkptTs(),
                                   std::memory_order_release);
        ReportArrivalComplete();
        return read_snapshot_status;
    }

    static void *save_snapshot(void *arg);

    braft::NodeOptions BaseNodeOptions()
    {
        braft::NodeOptions node_options;
        node_options.election_timeout_ms = 1000;
        node_options.node_owns_fsm = false;
        node_options.snapshot_interval_s = snapshot_interval_;
        node_options.disable_cli = false;
        return node_options;
    }

    /*
     * Set braft node configuration.
     */
    int SetDefaultOptions(braft::NodeOptions *node_options);

    void LogGroupLeaderUpdate();

    /**
     * @return The address of the group's leader as this node knows it,
     *         "host:port", or empty while no leader is known.
     */
    std::string LeaderAddress() const;

    /**
     * @brief Serves one page of the CDC log scan at once.
     *
     * Only the leader serves. A follower, or a leader that lost its term
     * while the log state built the page, answers NotLeader with the
     * leader's address; a leader whose log state cannot serve a consistent
     * view yet answers NotLeader with its own, so the caller backs off and
     * retries here.
     *
     * @param cntl The RPC controller; failures that no retry fixes fail the
     *        RPC through it.
     * @param request The scan request.
     * @param[out] response The page, or the NotLeader answer.
     * @return True if the page holds no record and none is left below its
     *         bound: nothing was emittable, and the scan may wait.
     */
    bool ServeCdcScan(brpc::Controller *cntl,
                      const CdcScanRequest *request,
                      CdcScanResponse *response);

    /**
     * If this node is the group's latest leader.
     * Only available when all nodes in the raft group set
     * |raft_enable_leader_lease| flag to true.
     * If returns true, this node is guaranteed to be the latest leader for now.
     * @return
     */
    bool IsLatestLeader() const
    {
        return node_->is_leader_lease_valid();
    }

    void ProposeTaskAndWait(braft::Task &task,
                            const LogRequest *request,
                            LogResponse *response);

    /**
     * @brief Sets cdc_arrival_complete_ts to arrival_complete_ts_, if the
     * meter is published. Under arrival_metric_mutex_, so that
     * EnableMetrics()'s first report and the apply thread's later ones
     * cannot land out of order and leave the gauge behind the state.
     */
    void ReportArrivalComplete();

    /**
     * @brief The group's arrival_complete_ts as the apply thread last left
     * it (LogState::MinCkptTs()), for EnableMetrics(), which runs on another
     * thread and cannot read the log state.
     */
    std::atomic<uint64_t> arrival_complete_ts_{0};
    /** @brief Serializes ReportArrivalComplete(). */
    std::mutex arrival_metric_mutex_;

    /** @brief Owns the meter EnableMetrics() makes; kept until destruction. */
    std::unique_ptr<metrics::Meter> meter_;
    /**
     * @brief The meter once it is complete, else nullptr; what other threads
     * read. Declared before cdc_long_poll_, whose size observer uses it, so it
     * outlives the poll.
     */
    std::atomic<metrics::Meter *> published_meter_{nullptr};

    /**
     * @brief The parked long-poll CdcScan requests. Declared last so that it
     * is destroyed first: its destructor waits for the completions, which
     * serve scans from the members above.
     */
    CdcLongPoll cdc_long_poll_;
};

/**
 * Owns the captured snapshot until its worker finishes.
 *
 * The referenced state, writer, and completion belong to the LogInstance and
 * braft and outlive this task because Node::join waits for the completion
 * callback. Every pointer defaults to null so that a closure destroyed before
 * on_snapshot_save finished wiring it is harmless.
 */
struct SnapshotClosure
{
    /**
     * Releases the captured snapshot state, if any was attached.
     * @note Runs before the completion is notified: completion permits another
     * snapshot or destruction of the LogInstance after node join.
     */
    ~SnapshotClosure()
    {
        if (log_state_ref != nullptr)
        {
            log_state_ref->CleanSnapshotState();
        }
    }

    LogState *log_state_ref{nullptr};        ///< state being snapshotted
    LogInstance *log_instance_ref{nullptr};  ///< owning raft state machine
    braft::SnapshotWriter *writer{nullptr};  ///< braft's writer for this save
    braft::Closure *done{nullptr};           ///< braft's completion callback
#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
    /**
     * Copy of the log state's cloud DB container taken at on_snapshot_save,
     * so that a leader step-down during save_snapshot cannot release it.
     */
    std::shared_ptr<DBCloudContainer> dbc_flush;
    int64_t leader_term{-1};  ///< leader term at on_snapshot_save, -1 if none
    uint64_t last_tx_num{0};  ///< last applied tx number at on_snapshot_save
#endif
};

class SaveSnapshotDone : public braft::Closure
{
public:
    explicit SaveSnapshotDone(uint64_t log_count,
                              std::function<void(bool, uint64_t)> done)
        : log_count_(log_count), done_(std::move(done))
    {
    }

    void Run() override
    {
        LOG(INFO) << "TriggerSnapshotClosure::Run";
        std::unique_ptr<SaveSnapshotDone> self_guard(this);
        if (status().ok())
        {
            LOG(INFO) << "TriggerSnapshotClosure::Run status ok";
            done_(true, log_count_);
        }
        else
        {
            LOG(ERROR) << "Fail to trigger snapshot, status: "
                       << status().error_str();
            done_(false, 0);
        }
    }

private:
    uint64_t log_count_;
    std::function<void(bool, uint64_t)> done_;
};

}  // namespace txlog
