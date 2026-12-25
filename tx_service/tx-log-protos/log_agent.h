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
#include <braft/raft.h>
#include <braft/route_table.h>
#include <brpc/channel.h>
#include <brpc/controller.h>
#include <bthread/bthread.h>
#include <butil/iobuf.h>
#include <google/protobuf/service.h>

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <sstream>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

// By relative path: the standalone log service build, which also compiles the
// agent, does not have tx_service/include on its include path.
#include "../include/rcu_domain.h"
#include "../include/spinlock.h"
#include "log.pb.h"
#include "log_util.h"
namespace txlog
{
/*
 * LogAgent is used to send request to tx log service.
 * Sending request contains three steps:
 * 1. find current raft group leader to send the request in cache group_stub_.
 * 2. if failed to find in cache, then call RefreshLeader to get the new leader
 * and fill the cache again.
 * 3. send the request to group leader asynchronously.
 * 4. TODO: redirect the request to the new leader if previous send request
 * fails.
 *
 * Notice: since cache exists, it not safe in multi-thread environment. As a
 * result, we clone LogAgent for each thread.
 */
class LogAgent
{
public:
    static const uint16_t replication_cardinality = 3;

    LogAgent(const LogAgent &rhs) = delete;

    LogAgent()
    {
        check_leader_thd_ = std::thread([this] { CheckLeaderRun(); });
    }

    ~LogAgent()
    {
        {
            std::unique_lock lk(check_leader_mutex_);
            check_leader_terminate_ = true;
            check_leader_cv_.notify_one();
        }
        check_leader_thd_.join();
        // No thread uses the agent any more, so no reader holds the map or
        // the config.
        delete bundler_map_.load(std::memory_order_acquire);
        delete config_.load(std::memory_order_acquire);
    }

    /**
     * @brief Publishes the first config: the log groups of the layout over
     * the given log nodes, the routing rule, and a channel to each node; and
     * gives each log group a bundler.
     * @param ips The log nodes' host names or IP addresses, by node id.
     * @param ports The log nodes' ports, by node id.
     * @param start_log_group_id The first log group's id; the others count
     * up from it.
     * @param log_group_replica_num The replicas per log group.
     */
    void Init(std::vector<std::string> &ips,
              std::vector<uint16_t> &ports,
              const uint32_t start_log_group_id,
              const uint32_t log_group_replica_num = replication_cardinality);

    /*
     * Get the new leader from raft group given log_group_id.
     * Refresh the cache with the new leader information.
     */
    int RefreshLeader(uint32_t log_group_id, int timeout_ms = 1000);

    /*
     * Request the background check leader thread to refresh leader.
     */
    void RequestRefreshLeader(uint32_t log_group_id);

    /**
     * @brief Appends a log record to a log group, asynchronously.
     *
     * With --txlog_bundle_data_logs, a data-log record (write_log_request with
     * a data_log) joins the group's WriteLogBundler and travels in a
     * WriteLogBundle RPC; anything else is sent as one WriteLog RPC.
     *
     * @param log_group_id The log group.
     * @param controller The call's controller; reports an RPC failure.
     * @param request The record; a bundled record is serialized before this
     * returns.
     * @param[out] response The log group's answer.
     * @param done Run once the outcome is known. When the group has no
     * channel, the controller reports the failure and done runs before this
     * returns.
     */
    void WriteLog(uint32_t log_group_id,
                  brpc::Controller *controller,
                  const LogRequest *request,
                  LogResponse *response,
                  ::google::protobuf::Closure *done);

    /**
     * @brief Asks the group's cached leader whether a cluster scale
     * transaction's data migration has finished, asynchronously.
     * @param log_group_id The log group.
     * @param controller The call's controller; reports an RPC failure.
     * @param request The request.
     * @param[out] response The log group's answer.
     * @param done Run once the outcome is known. When the group has no
     * channel, the controller reports the failure and done runs before this
     * returns.
     */
    void CheckMigrationIsFinished(
        uint32_t log_group_id,
        brpc::Controller *controller,
        const CheckMigrationIsFinishedRequest *request,
        CheckMigrationIsFinishedResponse *response,
        ::google::protobuf::Closure *done);

    /**
     * @brief Sends a CdcScan to the group's cached leader, asynchronously.
     *
     * The caller handles NotLeader: it looks up the redirect's node ID with
     * LogNodeByAddress, points the cache at it with UpdateLeaderCache or asks
     * for a refresh, and scans again.
     *
     * @param log_group_id The log group to scan.
     * @param controller The call's controller; its timeout bounds the call.
     * @param request The scan request.
     * @param[out] response The scan response.
     * @param[out] node_id Set to the node ID the call is sent to, before it
     * is sent; left as is when the group has no channel.
     * @param done Run exactly once when the call completes. When the group has
     * no channel, the controller reports the failure and done runs before this
     * returns.
     */
    void CdcScan(uint32_t log_group_id,
                 brpc::Controller *controller,
                 const CdcScanRequest *request,
                 CdcScanResponse *response,
                 std::optional<uint32_t> *node_id,
                 ::google::protobuf::Closure *done);

    CheckClusterScaleStatusResponse::Status CheckClusterScaleStatus(
        uint32_t log_group_id, const std::string &id);

    /**
     * @brief Tells all log groups this node group's checkpoint timestamp.
     *
     * Blocks until each has answered or timed out.
     * @param cc_node_group_id The node group.
     * @param term The term of its leader, the caller.
     * @param checkpoint_timestamp The timestamp of a finished checkpoint.
     * @return Whether every log group has recorded the timestamp, so that none
     * will start the node group's replay before it.
     */
    bool UpdateCheckpointTs(uint32_t cc_node_group_id,
                            int64_t term,
                            uint64_t checkpoint_timestamp);

    /*
     * Pushes this cc node's term to all log groups. The method is invoked when
     * a cc node group is elected as the leader and is about to serve
     * concurrency control requests. The method and all its internal RPC calls
     * are synchronous, because the cc node cannot start serving until all log
     * groups are notified and re-install their un-checkpointed writes in the cc
     * node's cc maps which is typically the so-called replay process.
     * If log_group >= 0, send ReplayLogRequest to specified log_group, else
     * send to all log groups.
     */
    void ReplayLog(uint32_t cc_node_group_id,
                   int64_t term,
                   const std::string &source_ip,
                   uint16_t source_port,
                   int log_group,
                   uint64_t start_ts,
                   std::atomic<bool> &interrupt,
                   bool no_replay = false);

    /**
     * @brief Sends a ReplayLogRequest to one log group, once: looks up the
     * group's leader (at most 1 s) and sends the request (deadline
     * kReplayRequestTimeoutMs).
     *
     * A request or its reply may be lost without a trace, so the outcome
     * proves little: false if no leader was found or no reply came, true if
     * the leader accepted. Either way the caller learns that the log group got
     * the request from the replay stream it opens, and asks again if none
     * comes.
     *
     * @param cc_node_group_id The recovering node group.
     * @param term The node group's new term.
     * @param source_ip The address of the node's log replay service.
     * @param source_port The port of the node's log replay service.
     * @param log_group_id The log group.
     * @param start_ts The commit timestamp to replay from at the latest (0:
     * from the log group's last checkpoint).
     * @return true if the log group's leader accepted the request.
     */
    bool ReplayLogOnce(uint32_t cc_node_group_id,
                       int64_t term,
                       const std::string &source_ip,
                       uint16_t source_port,
                       uint32_t log_group_id,
                       uint64_t start_ts);

    /**
     * @brief Registers a node group's new term with one log group, once,
     * without asking for the replay: looks up the group's leader (at most 1 s)
     * and sends the request (deadline kReplayRequestTimeoutMs).
     *
     * From then on the log group refuses the checkpoints of older terms, so
     * what it returns stays true until the new term's first checkpoint.
     *
     * @param cc_node_group_id The node group.
     * @param term The node group's new term.
     * @param source_ip The address of the node's log replay service.
     * @param source_port The port of the node's log replay service.
     * @param log_group_id The log group.
     * @param[out] last_ckpt_ts The node group's last checkpoint; 0 if none.
     * @param[out] last_multi_stage_op_ts The commit timestamp of the newest
     * schema change, range split or cluster scale on record; UINT64_MAX while
     * one is unfinished, 0 if there is none.
     * @return true if the log group has registered the term. The outputs are
     * only set then.
     */
    bool RegisterTermOnce(uint32_t cc_node_group_id,
                          int64_t term,
                          const std::string &source_ip,
                          uint16_t source_port,
                          uint32_t log_group_id,
                          uint64_t &last_ckpt_ts,
                          uint64_t &last_multi_stage_op_ts);

    /** @brief The deadline of one request of ReplayLogOnce() or
     * RegisterTermOnce(), in milliseconds. */
    static constexpr int32_t kReplayRequestTimeoutMs = 2000;

    /*
     * RemoveCcNodeGroup request informs all log groups of this node
     * group is removed in cluster.
     */
    void RemoveCcNodeGroup(uint32_t cc_node_group_id, int64_t term);

    /*
     * @brief Recovery transaction when failover happens, e.g. the orphan lock.
     */
    RecoverTxResponse_TxStatus RecoverTx(uint64_t tx_number,
                                         int64_t tx_term,
                                         uint64_t write_lock_ts,
                                         uint32_t cc_ng_id,
                                         int64_t cc_ng_term,
                                         const std::string &source_ip,
                                         uint16_t source_port,
                                         uint32_t log_group_id);
    /**
     * @brief Transfer the leader for a log group (id=log_group_id) to node
     * (id=leader_id)
     */
    void TransferLeader(uint32_t log_group_id, uint32_t leader_idx);

    /*
     * @brief The total number of log groups in the log service.
     * Typically the number of log nodes = LogGroupCount() *
     * LogGroupReplicaNum()
     */
    uint32_t LogGroupCount();

    /**
     * @brief The id of a log group, by its index in the order the hash rule
     * of LogGroupIdOfTx() uses.
     * @param log_group_idx The index, below LogGroupCount().
     * @return The log group id.
     */
    uint32_t LogGroupId(uint32_t log_group_idx);

    /**
     * @brief The log group a transaction writes its log to.
     *
     * A number pinned to log group 0 (bit 63, tx_number.h) maps to the
     * lowest group id, log group 0 in every cluster. Any other number maps
     * to the group at index tx_number % LogGroupCount() (the hash rule), or,
     * with --txlog_route_by_node_group, to the group whose id is the
     * coordinator's node group, modulo LogGroupCount() (the node group
     * rule). Every process must map a number the same way, because orphan
     * lock recovery relies on it: RecoverTx asks this group whether the
     * transaction committed, and a group without the transaction's record
     * answers that it did not. The rule is therefore a setting, not derived
     * from the number of node groups: a node added at runtime starts with
     * more node groups than the running nodes started with.
     * @param tx_number The transaction number.
     * @return The log group id.
     */
    uint32_t LogGroupIdOfTx(uint64_t tx_number);

    /**
     * @brief The log group of a node group's unpinned transactions, if the
     * routing rule gives them one.
     * @param cc_ng_id The node group that coordinated the transactions.
     * @return With --txlog_route_by_node_group, the group LogGroupIdOfTx()
     * maps them to; with the hash rule, std::nullopt: they spread over every
     * group.
     */
    std::optional<uint32_t> LogGroupIdOfNodeGroup(uint32_t cc_ng_id);

    /**
     * @brief The number of log group replica. Default value is 3, which is
     * defined in log_server.h.
     */
    uint32_t LogGroupReplicaNum();

    /**
     * @brief The node id of a log group's cached leader (for tests).
     * @param log_group_id The log group, which must exist.
     * @return The node id.
     */
    uint32_t TEST_LogGroupLeaderNode(uint32_t log_group_id);

    /**
     * @brief The channel to a log group's cached leader.
     * @param log_group_id The log group.
     * @param[out] leader_id If not null, set to the leader's node id; left as
     * is when there is no channel.
     * @return The channel, or null if the agent has no such group or no
     * channel to its leader.
     */
    std::shared_ptr<brpc::Channel> GetChannel(uint32_t log_group_id,
                                              uint32_t *leader_id = nullptr);

    void UpdateLeaderCache(uint32_t lg_id, uint32_t node_id);

    /**
     * @brief The node ID configured with the given address in the log group.
     *
     * For a CdcScan NotLeader response, whose redirect names the leader as the
     * log service formats a peer address, "host:port"; matched against the
     * addresses of the group's node IDs as RefreshLeader matches braft's
     * leader.
     *
     * @param log_group_id The log group.
     * @param address A "host:port".
     * @return The node ID, or empty if no node ID of the group is configured
     * with that address or the address is malformed.
     */
    std::optional<uint32_t> LogNodeByAddress(uint32_t log_group_id,
                                             const std::string &address);

    bool UpdateLogGroupConfig(std::vector<std::string> &ips,
                              std::vector<uint16_t> &ports,
                              uint32_t log_group_id);

    /**
     * @brief Drops every log group's bundler from the bundler map, as
     * removing the log groups would (for tests). Records queued in a bundler
     * still leave in bundles; later data logs go as single WriteLog RPCs.
     */
    void TEST_RemoveBundlers();

    /**
     * @brief A weak reference to a log group's bundler (for tests: it
     * expires when the bundler is destroyed).
     * @param log_group_id The log group.
     * @return The reference; empty, and so expired, if the bundler map has
     * no bundler for the log group.
     */
    std::weak_ptr<const void> TEST_BundlerRef(uint32_t log_group_id);

    /**
     * @brief Publishes a config in which a log node has no channel, as if
     * creating it had failed (for tests).
     * @param node_id The log node, which must exist.
     */
    void TEST_DropChannel(uint32_t node_id);

private:
    /**
     * @brief Sends a ReplayLogRequest to the leader of its log group, once:
     * looks up the leader (at most 1 s) and sends it (deadline
     * kReplayRequestTimeoutMs).
     * @param req Carries the request.
     * @param[out] resp The leader's answer.
     * @return true if the leader accepted the request.
     */
    bool SendReplayLogRequest(const LogRequest &req, LogResponse &resp);

    /**
     * @brief Bundles the data-log WriteLog requests this node sends to one
     * log group into WriteLogBundle RPCs: group commit with a bounded window.
     *
     * A request joins the open queue. If fewer than
     * --txlog_bundle_max_inflight bundles to the group are in flight, the
     * queue leaves at once as one bundle; otherwise it leaves when a bundle
     * completes. An idle group therefore adds no delay, and under load the
     * bundles grow with the backlog instead of waiting for a timer. A queue
     * that reaches --txlog_bundle_max_records records or, unless one record
     * alone is larger, --txlog_bundle_max_bytes bytes is sealed: it waits
     * whole for a free slot, oldest first, and the next request starts a new
     * open queue. Taking a bundle is therefore O(1); no queue is walked or
     * cut.
     *
     * Each queue is a Bundle, so its record vector and RPC state are reused:
     * a completed bundle is emptied and kept for the next queue while fewer
     * than --txlog_bundle_max_inflight are kept, and freed otherwise.
     *
     * @note Thread-safe: TxProcessors on any worker call Add(), and bundle
     * completions run on brpc bthreads. mu_ guards only the queues and the
     * in-flight count, for O(1) work each time: no queue is allocated or
     * freed (only, rarely, a storage block of sealed_), no RPC is issued and
     * no closure runs while it is held. mu_ is a
     * spinlock, not a std::mutex: workers busy-poll, and a contended mutex
     * puts the waiting worker to sleep, stalling every transaction on its
     * core until the kernel wakes it (12-109 us at p99.99 in a benchmark,
     * against 9-14 us spinning). Neither copyable nor movable.
     *
     * @note Lifetime: the agent's bundler map shares the bundler, and readers
     * of the map use it inside an RCU read section only (see bundler_map_).
     * A bundle in flight completes on a brpc thread outside any read
     * section, so the bundler also holds a reference to itself while
     * inflight_ > 0: a bundler dropped from the map lives until its last
     * bundle has completed. That reference is taken and dropped only when
     * the group goes from idle to busy and back, under mu_, so a busy
     * group's reference count is never touched. Create with
     * std::make_shared.
     */
    class WriteLogBundler : public std::enable_shared_from_this<WriteLogBundler>
    {
    private:
        /** One queued record and how to answer it. */
        struct Record
        {
            brpc::Controller *controller{};       ///< Reports a failed bundle.
            LogResponse *response{};              ///< Receives the status.
            ::google::protobuf::Closure *done{};  ///< Run with the outcome.
            bool retry{false};   ///< write_log_request().retry() of the record.
            butil::IOBuf bytes;  ///< The record, length-delimited.
        };

    public:
        /**
         * A queue of records and, once sent, the bundle RPC carrying them;
         * brpc runs it when the RPC completes.
         */
        class Bundle : public ::google::protobuf::Closure
        {
        public:
            /**
             * @brief Creates an empty queue.
             * @param owner The bundler that sends it and is told when it
             * completes.
             */
            explicit Bundle(WriteLogBundler *owner) : owner_(owner)
            {
            }

            /** @brief Hands the completed bundle back to its bundler. */
            void Run() override
            {
                owner_->Complete(this);
            }

            /**
             * @brief Empties a completed bundle for reuse as a new queue:
             * drops the records (keeping the vector's capacity) and resets
             * the RPC state as if newly made.
             */
            void Reset()
            {
                records_.clear();
                bytes_ = 0;
                controller_.Reset();
                request_.Clear();
                response_.Clear();
            }

        private:
            friend class WriteLogBundler;

            WriteLogBundler *owner_;       ///< Sender of the bundle.
            std::vector<Record> records_;  ///< The records, in send order.
            size_t bytes_{0};              ///< Total bytes of records_.
            brpc::Controller controller_;  ///< Controller of the RPC.
            LogRequest request_;           ///< write_log_bundle_request.
            LogResponse response_;         ///< The log group's answer.
        };

        /**
         * @brief Creates the bundler of one log group.
         * @param agent The agent whose channels the bundles use; outlives the
         * bundler's bundles in flight.
         * @param log_group_id The log group.
         */
        WriteLogBundler(LogAgent *agent, uint32_t log_group_id);
        WriteLogBundler(const WriteLogBundler &) = delete;
        WriteLogBundler &operator=(const WriteLogBundler &) = delete;

        /**
         * @brief Queues a data-log record and, if the window allows, takes
         * the bundle to send.
         *
         * Sends nothing and runs no closure, so the caller may be inside an
         * RCU read section, which must not block or suspend.
         *
         * @param controller The record's controller; reports a failed bundle.
         * @param request The record; serialized before this returns.
         * @param[out] response Receives the record's status.
         * @param done Run once the record's outcome is known.
         * @param[out] to_send Set to the bundle the caller passes to Send,
         * or left null if the record waits for a bundle to complete.
         * @return false if the record cannot be serialized: it is not
         * queued, and the caller answers it.
         */
        bool Add(brpc::Controller *controller,
                 const LogRequest *request,
                 LogResponse *response,
                 ::google::protobuf::Closure *done,
                 std::unique_ptr<Bundle> *to_send);

        /**
         * @brief Sends a bundle; completes it at once if the group has no
         * channel.
         *
         * A bundle taken by Add is in flight, which keeps the bundler alive,
         * so its taker calls this after it left its read section.
         *
         * @param bundle The bundle, counted as in flight.
         */
        void Send(std::unique_ptr<Bundle> bundle);

    private:
        /**
         * @brief Takes the next queue to send, oldest first: a sealed queue,
         * else the open one, and counts it as in flight; the first bundle in
         * flight sets self_. O(1). The caller holds mu_ and, unless a bundle
         * is already in flight, keeps the bundler alive.
         * @return The queue, or null if no record waits.
         */
        std::unique_ptr<Bundle> TakeBundleLocked();

        /**
         * @brief An empty queue: a kept one if any, else the one the caller
         * allocated outside mu_. The caller holds mu_.
         * @param[in,out] fresh A queue allocated outside mu_, or null; taken
         * if no kept queue is left.
         * @return The queue, or null if none is kept and fresh is null.
         */
        std::unique_ptr<Bundle> NewQueueLocked(std::unique_ptr<Bundle> &fresh);

        /** @return --txlog_bundle_max_inflight, at least 1. */
        static size_t MaxInflight();

        /**
         * @brief Answers every record of a completed bundle, then sends the
         * next bundle if records are queued.
         * @param bundle The completed bundle; deleted here.
         * @warning May destroy the bundler before it returns, if this was the
         * last bundle in flight of a bundler dropped from the map: the
         * caller must not touch the bundler afterwards.
         */
        void Complete(Bundle *bundle);

        LogAgent *const agent_;        ///< Provides the group's channel.
        const uint32_t log_group_id_;  ///< The log group.
        /// Guards open_, sealed_, free_, inflight_ and self_.
        txservice::SimpleSpinlock mu_;
        /**
         * Keeps the bundler alive for its bundles in flight, whose completion
         * runs outside any read section: set exactly while inflight_ > 0.
         */
        std::shared_ptr<WriteLogBundler> self_;
        /** The queue new records join; null when no record waits in it. */
        std::unique_ptr<Bundle> open_;
        /** Full queues waiting for a free slot, oldest first. */
        std::deque<std::unique_ptr<Bundle>> sealed_;
        /** Emptied queues kept for reuse, at most MaxInflight(). */
        std::vector<std::unique_ptr<Bundle>> free_;
        size_t inflight_{0};  ///< Bundles in flight.
    };

    void CheckLeaderRun();

    /** Data-log bundler per log group; never modified once published. */
    using BundlerMap =
        std::unordered_map<uint32_t, std::shared_ptr<WriteLogBundler>>;

    /**
     * @brief Gives each listed log group that has none a bundler: publishes
     * a copy of the bundler map with them added and retires the old map.
     * Does not wait for readers.
     * @param log_group_ids The log groups.
     */
    void AddBundlers(const std::vector<uint32_t> &log_group_ids);

    /**
     * @brief Publishes a bundler map and retires the one it replaces
     * (RcuRetire): that one is deleted once no reader can still be using
     * it, without this call waiting for that. The caller holds
     * bundler_map_mutex_.
     * @param fresh The new map.
     */
    void ReplaceBundlerMapLocked(std::unique_ptr<const BundlerMap> fresh);

    /** Serializes the writers of bundler_map_. */
    std::mutex bundler_map_mutex_;
    /**
     * The bundler map, protected by RCU (rcu_domain.h): read on every data log
     * and replaced only when the set of log groups changes. A reader loads it
     * inside a read section of RcuDefaultDomain() and uses the map and its
     * bundlers inside that section only, without a lock or a reference
     * count. A writer, holding bundler_map_mutex_, stores a modified copy
     * and retires the old map, which is deleted after a grace period by
     * whoever drives reclamation (rcu_domain.h). Null before Init.
     */
    std::atomic<const BundlerMap *> bundler_map_{nullptr};

    /**
     * @brief The agent's view of the log service: the log groups, the routing
     * rule, the log nodes and the channels to them.
     *
     * Never modified once published in config_, except for each group's
     * leader: a hint that RefreshLeader and UpdateLeaderCache store without
     * publishing a new config.
     */
    struct LogAgentConfig
    {
        /** One log group. */
        struct Group
        {
            Group() = default;

            /**
             * @brief Copies a group into a new config, with its leader as
             * last stored.
             * @param rhs The group in the config being replaced.
             */
            Group(const Group &rhs)
                : nodes_(rhs.nodes_),
                  leader_(rhs.leader_.load(std::memory_order_acquire))
            {
            }

            std::vector<uint32_t> nodes_;  ///< The group's node ids.
            /** The node id of the group's leader as last seen. */
            mutable std::atomic<uint32_t> leader_{0};
        };

        /** One log node. */
        struct Node
        {
            std::string host_;  ///< Host name or IP address.
            uint16_t port_{0};  ///< Log service port.
            /** Channel to the node; null if it could not be initialized. */
            std::shared_ptr<brpc::Channel> channel_;
        };

        /**
         * @brief The node group rule: the log group of a node group's
         * unpinned transactions under --txlog_route_by_node_group.
         * @param cc_ng_id The coordinator's node group.
         * @return The log group id.
         */
        uint32_t NodeGroupRuleLogGroupId(uint32_t cc_ng_id) const;

        /**
         * --txlog_route_by_node_group as Init() read it: whether an unpinned
         * transaction logs to the group whose id is its node group, modulo
         * the group count, rather than to the group at tx_number % group
         * count.
         */
        bool route_by_node_group_{false};
        /**
         * The first log group's id, as given to Init(); the others count up
         * from it. Tx nodes always pass 0.
         */
        uint32_t first_log_group_id_{0};
        uint32_t replica_num_{0};  ///< Replicas per log group.
        /** The log group ids, in the order the hash rule indexes them. */
        std::vector<uint32_t> group_ids_;
        std::unordered_map<uint32_t, Group> groups_;  ///< By log group id.
        std::unordered_map<uint32_t, Node> nodes_;    ///< By log node id.
    };

    /**
     * @brief Publishes a config and retires the one it replaces
     * (RcuRetire), without waiting for readers. The caller holds
     * config_mutex_.
     * @param fresh The new config.
     */
    void ReplaceConfigLocked(std::unique_ptr<const LogAgentConfig> fresh);

    /**
     * @brief The log group ids, copied out of the config for a caller that
     * sends each group an RPC, which a read section does not allow.
     * @return The ids, in the order of LogGroupId(); empty before Init.
     */
    std::vector<uint32_t> LogGroupIds();

    /**
     * @brief Creates a channel to a log node.
     * @param host Host name or IP address.
     * @param port Log service port.
     * @return The channel, or null if it could not be initialized.
     */
    static std::shared_ptr<brpc::Channel> NewChannel(const std::string &host,
                                                     uint16_t port);

    /** Serializes the writers of config_. */
    std::mutex config_mutex_;
    /**
     * The config, protected by RCU (rcu_domain.h) as bundler_map_ is: read on
     * every transaction and log RPC, and replaced only when a log group's
     * members change or a node gets a channel it lacked. A reader loads it
     * inside a read section of RcuDefaultDomain() and uses it inside that
     * section only; a channel it keeps beyond the section it copies out as a
     * shared_ptr. A writer, holding config_mutex_, stores a modified copy and
     * retires the old config. Null before Init.
     */
    std::atomic<const LogAgentConfig *> config_{nullptr};

    // The background thread that periodically check the new log group leader.
    std::thread check_leader_thd_;
    int16_t request_check_group_leader_{-1};
    bool check_leader_terminate_{false};
    std::mutex check_leader_mutex_;
    std::condition_variable check_leader_cv_;
};
}  // namespace txlog
