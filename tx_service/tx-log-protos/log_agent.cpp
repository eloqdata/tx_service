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
#include "log_agent.h"

#include <braft/raft.h>
#include <braft/route_table.h>
#include <braft/storage.h>
#include <braft/util.h>
#include <brpc/channel.h>
#include <brpc/controller.h>
#include <bthread/bthread.h>
#include <butil/iobuf.h>
#include <gflags/gflags.h>
#include <google/protobuf/util/delimited_message_util.h>

#include <algorithm>
#include <cerrno>
#include <memory>
#include <mutex>
#include <thread>
#include <unordered_set>
#include <utility>

#include "log.pb.h"
#include "log_util.h"
#include "tx_number.h"

DEFINE_bool(
    txlog_bundle_data_logs,
    false,
    "Send data-log WriteLog requests to each log group in WriteLogBundle "
    "RPCs (one raft entry per bundle) instead of one WriteLog RPC each. "
    "Turn it on only when every log service replica runs a version that "
    "implements WriteLogBundle: a bundle is a new kind of raft entry, and an "
    "older replica that applies one aborts. Before downgrading the log "
    "service below that version, turn it off and wait until a raft snapshot "
    "covers the last bundle entry.");
/**
 * @brief Bundles in flight per log group. 32 (2026-12-01, 1 and 4 loggers):
 * smaller windows make data logs wait for a free slot while the log group is
 * not busy (window 8: +0.4-0.55 ms p50 and -14-17% SET/s at 112-448
 * connections), and 32 keeps the high-load gain.
 */
DEFINE_int32(
    txlog_bundle_max_inflight,
    32,
    "WriteLogBundle RPCs a node keeps in flight per log group; further "
    "data logs wait and leave together when one completes.");
/**
 * @brief Records per bundle. 128 records times the default window of 32
 * bundles in flight already exceeds the transactions a node has in flight,
 * so larger bundles would only form behind an overload.
 */
DEFINE_int32(txlog_bundle_max_records,
             128,
             "Most data logs in one WriteLogBundle RPC.");
DEFINE_int32(txlog_bundle_max_bytes,
             4 << 20,
             "Most bytes of data logs in one WriteLogBundle RPC, unless a "
             "single log is larger.");

/**
 * @brief Number of log groups (see ComputeLogGroupLayout).
 *
 * This and the three flags below are read by
 * LogUtil::GenerateLogRaftGroupConfig, the one place where both the log agent
 * (tx side) and the log service derive the log groups from the node list, so
 * a process can never disagree with itself. They are defined here because
 * log_agent.cpp is linked into every binary that hosts either side
 * (data_substrate, whose built-in log server also reads them, and launch_sv).
 * Every process of a cluster must set the same values when the cluster is
 * created: they decide how many groups exist, which nodes replicate each,
 * which node leads it and which group a transaction logs to.
 */
DEFINE_uint32(
    txlog_group_count,
    0,
    "Number of log groups, at most the log node count. A smaller value than "
    "ceil(nodes / replicas), including 0 (the default), means "
    "ceil(nodes / replicas), so that every node replicates a group: group g "
    "is then the replica-count nodes from node g * replicas, the layout "
    "clusters have always had. Above it, group g starts at node "
    "floor(g * nodes / count), spreading the groups evenly; count = nodes "
    "starts a group on every node, so each node leads one group and follows "
    "replicas-1 others. Set it identically on every log and tx node, and only "
    "when the cluster is created.");

/**
 * @brief Whether a transaction's log group follows its node group.
 *
 * Read by LogAgent::Init (the rule of LogAgent::LogGroupIdOfTx) and by
 * LogUtil::GenerateLogRaftGroupConfig (log group g is then led by tx node g).
 * An explicit setting on purpose: a rule derived from the number of node
 * groups would differ between the running nodes and a node added later.
 *
 * @warning A restart, even of the whole cluster, cannot change it safely:
 * recovery would resume unfinished operations in another log group than the
 * one that holds them (docs/10-log-service.md).
 */
DEFINE_bool(
    txlog_route_by_node_group,
    false,
    "Which log group a transaction writes to: the one numbered like its "
    "coordinator's node group (modulo the log group count) if true, the one "
    "at transaction number % log group count if false. True suits tx nodes "
    "that run the log servers themselves, with one log group per tx node: a "
    "tx node's log server then leads the log group its transactions write "
    "to, if it replicates that group. Set it identically on every tx node, "
    "and only when the cluster is created: changing it later, even with a "
    "full-cluster restart, needs a new log service "
    "(docs/10-log-service.md).");

/**
 * @brief Each log node's availability zone, for --txlog_leader_zone.
 */
DEFINE_string(txlog_node_zones,
              "",
              "Availability zone of each log node: a comma-separated list in "
              "log node order, the same on every log and tx node. Leaders go "
              "to the leader zone: --txlog_leader_zone, or else the zone of "
              "the log nodes that run in tx processes.");

/**
 * @brief The availability zone the log groups' leaders should run in.
 */
DEFINE_string(
    txlog_leader_zone,
    "",
    "Availability zone the log group leaders should run in; needs "
    "--txlog_node_zones. A tx process may leave it empty when tx nodes run "
    "log servers in process: the leader zone is then their zone, which they "
    "must share. A standalone log server (launch_sv) cannot derive that "
    "zone, so whenever zones are given, give it the leader zone the tx "
    "processes use. With --txlog_route_by_node_group, group g is led by tx "
    "node g's log server if that node belongs to group g and is in the zone; "
    "otherwise by its start node if in the zone, else by one of its nodes in "
    "the zone, spreading leaders as evenly as possible; a group with no node "
    "in the zone keeps its start node. Do not combine with the "
    "WITH_CLOUD_AZ_INFO prefer_zone/current_zone settings.");

namespace txlog
{
static const uint32_t RefreshThreshold = 5;

std::shared_ptr<brpc::Channel> LogAgent::NewChannel(const std::string &host,
                                                    uint16_t port)
{
    auto channel = std::make_shared<brpc::Channel>();
    brpc::ChannelOptions options;
    // brpc's default of 500 ms is too short, because a slow disk can delay a
    // log write for longer. After a timeout the transaction does not know
    // whether its log was written, so it has to send the log again.
    options.timeout_ms = 10000;
    options.max_retry = 3;
    butil::ip_t ip_t;
    int rc = 0;
    if (0 != butil::str2ip(host.c_str(), &ip_t))
    {
        // A host name: resolve it through braft's naming service.
        std::string naming_service_url;
        braft::HostNameAddr hostname_addr(host, port);
        braft::HostNameAddr2NSUrl(hostname_addr, naming_service_url);
        rc = channel->Init(
            naming_service_url.c_str(), braft::LOAD_BALANCER_NAME, &options);
    }
    else
    {
        rc = channel->Init(host.c_str(), static_cast<int>(port), &options);
    }
    if (rc != 0)
    {
        LOG(ERROR) << "Fail to init channel to " << host << ":" << port;
        return nullptr;
    }
    return channel;
}

/**
 * Builds the first config: the log groups of the layout, the routing rule
 * and one channel per log node, which every log group of the node uses.
 * brpc channels are thread safe, so TxProcessors and replay and recovery
 * threads share them.
 */
void LogAgent::Init(std::vector<std::string> &ip_list,
                    std::vector<uint16_t> &port_list,
                    const uint32_t start_log_group_id,
                    const uint32_t log_group_replica_num)
{
    auto fresh = std::make_unique<LogAgentConfig>();
    fresh->route_by_node_group_ = FLAGS_txlog_route_by_node_group;
    fresh->first_log_group_id_ = start_log_group_id;
    fresh->replica_num_ = log_group_replica_num;
    for (uint32_t i = 0; i < ip_list.size(); ++i)
    {
        LogAgentConfig::Node &node = fresh->nodes_.try_emplace(i).first->second;
        node.host_ = ip_list[i];
        node.port_ = port_list[i];
    }

    std::pair<std::unordered_map<uint32_t, LogUtil::RaftGroupConfig>, uint32_t>
        log_raft_group_config = LogUtil::GenerateLogRaftGroupConfig(
            ip_list, port_list, start_log_group_id, log_group_replica_num);

    LogUtil::DumpLogRaftGroupConfig(log_raft_group_config);

    // The hash rule indexes the groups in this map's iteration order, which
    // every process must therefore share; it is the order the agent has
    // always used.
    for (auto &[log_group_id, raft_group_config] : log_raft_group_config.first)
    {
        if (braft::rtb::update_configuration(raft_group_config.group_name_,
                                             raft_group_config.group_conf_) !=
            0)
        {
            LOG(ERROR) << "Fail to register in the routing table the log group "
                       << raft_group_config.group_conf_;
        }

        fresh->group_ids_.push_back(log_group_id);
        fresh->groups_.try_emplace(log_group_id).first->second.nodes_ =
            raft_group_config.group_nodes_;
        for (uint32_t node_id : raft_group_config.group_nodes_)
        {
            LogAgentConfig::Node &node = fresh->nodes_.at(node_id);
            if (node.channel_ == nullptr)
            {
                node.channel_ = NewChannel(node.host_, node.port_);
            }
        }
    }

    const size_t group_cnt = fresh->group_ids_.size();
    const bool route_by_node_group = fresh->route_by_node_group_;
    AddBundlers(fresh->group_ids_);
    {
        std::lock_guard<std::mutex> lk(config_mutex_);
        ReplaceConfigLocked(std::move(fresh));
    }
    LOG(INFO) << "Log agent: " << group_cnt
              << " log groups; a transaction logs to log group "
              << (route_by_node_group ? "(its node group % count)"
                                      : "(its number % count)");
}

void LogAgent::ReplaceConfigLocked(std::unique_ptr<const LogAgentConfig> fresh)
{
    const LogAgentConfig *replaced =
        config_.exchange(fresh.release(), std::memory_order_acq_rel);
    if (replaced != nullptr)
    {
        // Deleted once every read section that may have loaded it has ended;
        // its channels go with it unless a caller still holds them.
        txservice::RcuRetire(replaced);
    }
}

uint32_t LogAgent::LogGroupCount()
{
    std::lock_guard<txservice::RcuDomain> read_section(
        txservice::RcuDefaultDomain());
    const LogAgentConfig *config = config_.load(std::memory_order_acquire);
    return config == nullptr ? 0 : config->group_ids_.size();
}

uint32_t LogAgent::LogGroupId(uint32_t log_group_idx)
{
    std::lock_guard<txservice::RcuDomain> read_section(
        txservice::RcuDefaultDomain());
    const LogAgentConfig *config = config_.load(std::memory_order_acquire);
    assert(config != nullptr && log_group_idx < config->group_ids_.size());
    return config->group_ids_[log_group_idx];
}

std::vector<uint32_t> LogAgent::LogGroupIds()
{
    std::lock_guard<txservice::RcuDomain> read_section(
        txservice::RcuDefaultDomain());
    const LogAgentConfig *config = config_.load(std::memory_order_acquire);
    return config == nullptr ? std::vector<uint32_t>{} : config->group_ids_;
}

uint32_t LogAgent::LogGroupReplicaNum()
{
    std::lock_guard<txservice::RcuDomain> read_section(
        txservice::RcuDefaultDomain());
    const LogAgentConfig *config = config_.load(std::memory_order_acquire);
    return config == nullptr ? 0 : config->replica_num_;
}

uint32_t LogAgent::TEST_LogGroupLeaderNode(uint32_t log_group_id)
{
    std::lock_guard<txservice::RcuDomain> read_section(
        txservice::RcuDefaultDomain());
    const LogAgentConfig *config = config_.load(std::memory_order_acquire);
    assert(config != nullptr);
    return config->groups_.at(log_group_id)
        .leader_.load(std::memory_order_acquire);
}

uint32_t LogAgent::LogGroupIdOfTx(uint64_t tx_number)
{
    std::lock_guard<txservice::RcuDomain> read_section(
        txservice::RcuDefaultDomain());
    const LogAgentConfig *config = config_.load(std::memory_order_acquire);
    assert(config != nullptr && !config->group_ids_.empty());
    if (txservice::TxNumberPinnedToLogGroup0(tx_number))
    {
        return config->first_log_group_id_;
    }
    if (config->route_by_node_group_)
    {
        return config->NodeGroupRuleLogGroupId(
            txservice::TxNumberNodeGroup(tx_number));
    }
    return config->group_ids_[tx_number % config->group_ids_.size()];
}

std::optional<uint32_t> LogAgent::LogGroupIdOfNodeGroup(uint32_t cc_ng_id)
{
    std::lock_guard<txservice::RcuDomain> read_section(
        txservice::RcuDefaultDomain());
    const LogAgentConfig *config = config_.load(std::memory_order_acquire);
    if (config == nullptr || !config->route_by_node_group_)
    {
        return std::nullopt;
    }
    return config->NodeGroupRuleLogGroupId(cc_ng_id);
}

uint32_t LogAgent::LogAgentConfig::NodeGroupRuleLogGroupId(
    uint32_t cc_ng_id) const
{
    assert(!group_ids_.empty());
    // The node group id is the log group id, modulo the group count: a node
    // group added at runtime, as log groups cannot be, shares an existing
    // group. Group ids run from first_log_group_id_.
    return first_log_group_id_ + cc_ng_id % group_ids_.size();
}

std::shared_ptr<brpc::Channel> LogAgent::GetChannel(uint32_t log_group_id,
                                                    uint32_t *leader_id)
{
    std::lock_guard<txservice::RcuDomain> read_section(
        txservice::RcuDefaultDomain());
    const LogAgentConfig *config = config_.load(std::memory_order_acquire);
    if (config == nullptr)
    {
        return nullptr;
    }
    auto group_it = config->groups_.find(log_group_id);
    if (group_it == config->groups_.end())
    {
        return nullptr;
    }
    const uint32_t node_id =
        group_it->second.leader_.load(std::memory_order_acquire);
    auto node_it = config->nodes_.find(node_id);
    if (node_it == config->nodes_.end() || node_it->second.channel_ == nullptr)
    {
        return nullptr;
    }
    if (leader_id != nullptr)
    {
        *leader_id = node_id;
    }
    // A copy: the caller sends RPCs on it after the read section.
    return node_it->second.channel_;
}

/**
 * @brief Refresh log leader by asking braft service. Note that
 * braft::rtb::refresh_leader is a blocking call, don't use it in TxProcessor
 * thread.
 */
int LogAgent::RefreshLeader(uint32_t log_group_id, int timeout_ms)
{
    // Leader is unknown or outdated in the route table. Asks the route table to
    // refresh the leader by sending RPCs.
    std::string log_group_name("lg");
    log_group_name.append(std::to_string(log_group_id));
    butil::Status st = braft::rtb::refresh_leader(log_group_name, timeout_ms);

    if (!st.ok())
    {
        // Not sure about the leader, sleep for a while and the ask
        // again.
        LOG(WARNING) << "Fail to refresh_leader : " << st;
        return -1;
    }

    braft::PeerId leader;
    // Selects the leader of the target group from the route table.
    if (braft::rtb::select_leader(log_group_name, &leader) != 0)
    {
        LOG(WARNING) << "Fail to select leader : " << st;
        return -1;
    }
    std::string leader_ip_port;
    if (leader.type_ == braft::PeerId::Type::EndPoint)
    {
        leader_ip_port.append(butil::endpoint2str(leader.addr).c_str());
    }
    else
    {
        leader_ip_port.append(leader.hostname_addr.to_string());
    }

    size_t comma_pos = leader_ip_port.find(':');
    assert(comma_pos != std::string::npos);
    std::string leader_ip_str = leader_ip_port.substr(0, comma_pos);
    uint16_t leader_port = std::stoi(leader_ip_port.substr(comma_pos + 1));

    // Points the group's cached leader at the leader if the group lists the
    // leader's address, and returns the leader's channel then.
    auto cache_leader = [this, log_group_id, &leader_ip_str, leader_port](
                            bool *found) -> std::shared_ptr<brpc::Channel>
    {
        std::lock_guard<txservice::RcuDomain> read_section(
            txservice::RcuDefaultDomain());
        const LogAgentConfig *config = config_.load(std::memory_order_acquire);
        if (config == nullptr)
        {
            return nullptr;
        }
        auto group_it = config->groups_.find(log_group_id);
        if (group_it == config->groups_.end())
        {
            return nullptr;
        }
        const LogAgentConfig::Group &group = group_it->second;
        for (uint32_t node_id : group.nodes_)
        {
            const LogAgentConfig::Node &node = config->nodes_.at(node_id);
            if (node.host_ == leader_ip_str && node.port_ == leader_port)
            {
                const uint32_t old_node_id =
                    group.leader_.load(std::memory_order_acquire);
                if (old_node_id != node_id)
                {
                    LOG(INFO) << "Refresh log group:" << log_group_id
                              << " leader from node_id: " << old_node_id
                              << " to node_id: " << node_id;
                }
                group.leader_.store(node_id, std::memory_order_release);
                *found = true;
                return node.channel_;
            }
        }
        return nullptr;
    };

    bool found = false;
    std::shared_ptr<brpc::Channel> channel = cache_leader(&found);
    if (channel == nullptr)
    {
        // The group's config does not list the leader yet: ask the leader
        // for it on a channel of its own.
        channel = NewChannel(leader_ip_str, leader_port);
        if (channel == nullptr)
        {
            return -1;
        }
    }

    LogService_Stub stub(channel.get());
    GetLogGroupConfigRequest request;
    request.set_log_group_id(log_group_id);
    GetLogGroupConfigResponse resp;
    brpc::Controller cntl;
    cntl.set_timeout_ms(1000);
    stub.GetLogGroupConfig(&cntl, &request, &resp, nullptr);
    if (cntl.Failed())
    {
        LOG(ERROR) << "Failed to GetLogGroupConfig, error text:"
                   << cntl.ErrorText();
        return -1;
    }

    if (resp.error() == true)
    {
        LOG(ERROR) << "Failed to GetLogGroupConfig";
        return -1;
    }

    std::vector<std::string> ips;
    std::vector<uint16_t> ports;
    for (int i = 0; i < resp.ip_size(); ++i)
    {
        ips.push_back(resp.ip(i));
        ports.push_back(resp.port(i));
    }

    if (!UpdateLogGroupConfig(ips, ports, log_group_id))
    {
        // Failed to get latest log group config. It is not safe to visit
        // the new leader now since it might not been added to log group config
        // map yet.
        return -1;
    }

    if (!found)
    {
        // The updated config may list the leader now.
        cache_leader(&found);
    }

    return 0;
}

void LogAgent::RequestRefreshLeader(uint32_t log_group_id)
{
    std::unique_lock lk(check_leader_mutex_);
    request_check_group_leader_ = log_group_id;
    check_leader_cv_.notify_one();
}

void LogAgent::WriteLog(uint32_t log_group_id,
                        brpc::Controller *controller,
                        const LogRequest *request,
                        LogResponse *response,
                        ::google::protobuf::Closure *done)
{
    const bool is_data_log =
        request->has_write_log_request() &&
        request->write_log_request().log_content().has_data_log();
    if (FLAGS_txlog_bundle_data_logs && is_data_log)
    {
        WriteLogBundler *bundler = nullptr;
        std::unique_ptr<WriteLogBundler::Bundle> to_send;
        bool queued = false;
        {
            // The map and its bundlers are valid inside the read section
            // only. Add neither sends nor runs a closure, so nothing here
            // blocks or suspends.
            std::lock_guard<txservice::RcuDomain> read_section(
                txservice::RcuDefaultDomain());
            const BundlerMap *bundlers =
                bundler_map_.load(std::memory_order_acquire);
            if (bundlers != nullptr)
            {
                auto it = bundlers->find(log_group_id);
                if (it != bundlers->end())
                {
                    bundler = it->second.get();
                    queued = bundler->Add(
                        controller, request, response, done, &to_send);
                }
            }
        }
        if (bundler != nullptr)
        {
            if (!queued)
            {
                controller->SetFailed(EINVAL, "Fail to serialize the data log");
                done->Run();
            }
            else if (to_send != nullptr)
            {
                // The bundle is in flight, which keeps the bundler alive
                // outside the read section.
                bundler->Send(std::move(to_send));
            }
            return;
        }
    }

    auto channel = GetChannel(log_group_id);
    if (channel == nullptr)
    {
        controller->SetFailed("Log channel not found for group " +
                              std::to_string(log_group_id));
        // The caller waits for done, as for a failed RPC; a null done is a
        // synchronous call.
        if (done != nullptr)
        {
            done->Run();
        }
        return;
    }
    LogService_Stub stub(channel.get());
    stub.WriteLog(controller, request, response, done);
}

void LogAgent::AddBundlers(const std::vector<uint32_t> &log_group_ids)
{
    std::lock_guard<std::mutex> lk(bundler_map_mutex_);
    const BundlerMap *current = bundler_map_.load(std::memory_order_relaxed);
    auto fresh = current == nullptr ? std::make_unique<BundlerMap>()
                                    : std::make_unique<BundlerMap>(*current);
    bool added = false;
    for (uint32_t log_group_id : log_group_ids)
    {
        if (fresh->find(log_group_id) == fresh->end())
        {
            fresh->try_emplace(
                log_group_id,
                std::make_shared<WriteLogBundler>(this, log_group_id));
            added = true;
        }
    }
    if (added)
    {
        ReplaceBundlerMapLocked(std::move(fresh));
    }
}

void LogAgent::TEST_RemoveBundlers()
{
    std::lock_guard<std::mutex> lk(bundler_map_mutex_);
    ReplaceBundlerMapLocked(std::make_unique<BundlerMap>());
}

void LogAgent::TEST_DropChannel(uint32_t node_id)
{
    std::lock_guard<std::mutex> lk(config_mutex_);
    const LogAgentConfig *current = config_.load(std::memory_order_relaxed);
    assert(current != nullptr);
    auto fresh = std::make_unique<LogAgentConfig>(*current);
    fresh->nodes_.at(node_id).channel_ = nullptr;
    ReplaceConfigLocked(std::move(fresh));
}

std::weak_ptr<const void> LogAgent::TEST_BundlerRef(uint32_t log_group_id)
{
    std::lock_guard<txservice::RcuDomain> read_section(
        txservice::RcuDefaultDomain());
    const BundlerMap *bundlers = bundler_map_.load(std::memory_order_acquire);
    if (bundlers == nullptr)
    {
        return {};
    }
    auto it = bundlers->find(log_group_id);
    if (it == bundlers->end())
    {
        return {};
    }
    return it->second;
}

void LogAgent::ReplaceBundlerMapLocked(std::unique_ptr<const BundlerMap> fresh)
{
    const BundlerMap *replaced =
        bundler_map_.exchange(fresh.release(), std::memory_order_acq_rel);
    if (replaced != nullptr)
    {
        // Readers that loaded the replaced map are inside a read section;
        // once all of those have ended, nothing refers to it and whoever
        // drives reclamation (the tx service's timer thread) deletes it.
        // Its bundlers that are not in the new map go with it, unless they
        // have bundles in flight.
        txservice::RcuRetire(replaced);
    }
}

LogAgent::WriteLogBundler::WriteLogBundler(LogAgent *agent,
                                           uint32_t log_group_id)
    : agent_(agent), log_group_id_(log_group_id)
{
    // Kept queues never exceed the window, so pushing one never reallocates
    // while mu_ is held (unless the flag is raised at run time).
    free_.reserve(MaxInflight());
}

bool LogAgent::WriteLogBundler::Add(brpc::Controller *controller,
                                    const LogRequest *request,
                                    LogResponse *response,
                                    ::google::protobuf::Closure *done,
                                    std::unique_ptr<Bundle> *to_send)
{
    Record record;
    record.controller = controller;
    record.response = response;
    record.done = done;
    record.retry = request->write_log_request().retry();
    {
        // The stream must be destroyed before the bytes are complete.
        butil::IOBufAsZeroCopyOutputStream out(&record.bytes);
        if (!google::protobuf::util::SerializeDelimitedToZeroCopyStream(
                *request, &out))
        {
            return false;
        }
    }

    const size_t max_records =
        static_cast<size_t>(std::max(FLAGS_txlog_bundle_max_records, 1));
    const size_t max_bytes =
        static_cast<size_t>(std::max(FLAGS_txlog_bundle_max_bytes, 1));
    std::unique_ptr<Bundle> bundle;
    // A queue allocated outside mu_, for when no kept queue is left, so that
    // spinning workers never wait on an allocation.
    std::unique_ptr<Bundle> fresh;
    while (true)
    {
        {
            std::lock_guard<txservice::SimpleSpinlock> lk(mu_);
            // Seal the open queue if this record would take it past a limit;
            // the record starts the next queue. A record larger than
            // max_bytes still goes, alone.
            if (open_ != nullptr &&
                (open_->records_.size() >= max_records ||
                 open_->bytes_ + record.bytes.size() > max_bytes))
            {
                sealed_.push_back(std::move(open_));
            }
            if (open_ == nullptr)
            {
                open_ = NewQueueLocked(fresh);
            }
            if (open_ != nullptr)
            {
                open_->bytes_ += record.bytes.size();
                open_->records_.push_back(std::move(record));
                if (inflight_ < MaxInflight())
                {
                    bundle = TakeBundleLocked();
                }
                break;
            }
        }
        fresh = std::make_unique<Bundle>(this);
        fresh->records_.reserve(max_records);
    }
    // Unused if a kept queue turned up meanwhile; freed outside mu_.
    fresh.reset();
    *to_send = std::move(bundle);
    return true;
}

std::unique_ptr<LogAgent::WriteLogBundler::Bundle>
LogAgent::WriteLogBundler::TakeBundleLocked()
{
    std::unique_ptr<Bundle> bundle;
    if (!sealed_.empty())
    {
        bundle = std::move(sealed_.front());
        sealed_.pop_front();
    }
    else if (open_ != nullptr)
    {
        // Sent as it is; the next record starts a new open queue.
        bundle = std::move(open_);
    }
    if (bundle != nullptr)
    {
        ++inflight_;
        if (self_ == nullptr)
        {
            // The first bundle in flight: its completion needs the bundler
            // when no read section protects it any more.
            self_ = shared_from_this();
        }
    }
    return bundle;
}

std::unique_ptr<LogAgent::WriteLogBundler::Bundle>
LogAgent::WriteLogBundler::NewQueueLocked(std::unique_ptr<Bundle> &fresh)
{
    if (free_.empty())
    {
        return std::move(fresh);
    }
    std::unique_ptr<Bundle> queue = std::move(free_.back());
    free_.pop_back();
    return queue;
}

size_t LogAgent::WriteLogBundler::MaxInflight()
{
    return static_cast<size_t>(std::max(FLAGS_txlog_bundle_max_inflight, 1));
}

void LogAgent::WriteLogBundler::Send(std::unique_ptr<Bundle> bundle)
{
    WriteLogBundleRequest *header =
        bundle->request_.mutable_write_log_bundle_request();
    header->set_log_group_id(log_group_id_);
    // The attachment is built as the raft entry the leader will propose as
    // is: the head (marker, record count), then the records.
    butil::IOBuf &attachment = bundle->controller_.request_attachment();
    AppendWriteLogBundleHead(&attachment,
                             static_cast<uint32_t>(bundle->records_.size()));
    for (const Record &record : bundle->records_)
    {
        // Shares the record's blocks; no bytes are copied.
        attachment.append(record.bytes);
    }

    std::shared_ptr<brpc::Channel> channel = agent_->GetChannel(log_group_id_);
    Bundle *raw = bundle.release();
    if (channel == nullptr)
    {
        raw->controller_.SetFailed(
            EHOSTDOWN, "Log channel not found for group %u", log_group_id_);
        Complete(raw);
        return;
    }
    LogService_Stub stub(channel.get());
    stub.WriteLogBundle(
        &raw->controller_, &raw->request_, &raw->response_, raw);
}

void LogAgent::WriteLogBundler::Complete(Bundle *bundle)
{
    // Declared first, so released last: it may be the last reference to
    // the bundler.
    std::shared_ptr<WriteLogBundler> last_reference;
    std::unique_ptr<Bundle> completed(bundle);
    const bool failed = bundle->controller_.Failed();
    const LogResponse::ResponseStatus status =
        bundle->response_.response_status();
    const bool per_record =
        bundle->response_.has_write_log_bundle_response() &&
        static_cast<size_t>(bundle->response_.write_log_bundle_response()
                                .record_status_size()) ==
            bundle->records_.size();
    for (size_t i = 0; i < bundle->records_.size(); ++i)
    {
        Record &record = bundle->records_[i];
        if (failed)
        {
            // Unknown outcome, as for a failed WriteLog RPC.
            record.controller->SetFailed(
                bundle->controller_.ErrorCode(),
                "WriteLogBundle failed: %s",
                bundle->controller_.ErrorText().c_str());
        }
        else if (status == LogResponse::Success && per_record)
        {
            record.response->set_response_status(
                bundle->response_.write_log_bundle_response().record_status(
                    static_cast<int>(i)));
        }
        else if (status == LogResponse::Success)
        {
            // Applied, but without per-record outcomes: unknown, so the
            // transaction retries and learns the outcome.
            record.response->set_response_status(LogResponse::Unknown);
        }
        else if (status == LogResponse::NotLeader && record.retry)
        {
            // As LogInstance::SetWriteLogErrorResponse answers a retried
            // WriteLog: its earlier attempt may have succeeded.
            record.response->set_response_status(LogResponse::Unknown);
        }
        else
        {
            record.response->set_response_status(status);
        }
        // The transaction may reuse or resend the record as soon as this
        // runs; nothing of the record is touched afterwards.
        record.done->Run();
    }

    // Emptied outside mu_: releases the records' buffers and resets the RPC
    // state. brpc no longer touches the controller once it has run the
    // closure.
    completed->Reset();
    std::unique_ptr<Bundle> next;
    {
        std::lock_guard<txservice::SimpleSpinlock> lk(mu_);
        --inflight_;
        if (free_.size() < MaxInflight())
        {
            free_.push_back(std::move(completed));
        }
        if (inflight_ < MaxInflight())
        {
            next = TakeBundleLocked();
        }
        if (inflight_ == 0)
        {
            // Idle: no completion needs the bundler any more.
            last_reference = std::move(self_);
        }
    }
    // A queue beyond the kept ones is freed here, outside mu_.
    completed.reset();
    if (next != nullptr)
    {
        Send(std::move(next));
    }
}

void LogAgent::CheckMigrationIsFinished(
    uint32_t log_group_id,
    brpc::Controller *controller,
    const CheckMigrationIsFinishedRequest *request,
    CheckMigrationIsFinishedResponse *response,
    ::google::protobuf::Closure *done)
{
    auto channel = GetChannel(log_group_id);
    if (channel == nullptr)
    {
        controller->SetFailed("Log channel not found for group " +
                              std::to_string(log_group_id));
        // The caller waits for done, as for a failed RPC; a null done is a
        // synchronous call.
        if (done != nullptr)
        {
            done->Run();
        }
        return;
    }
    LogService_Stub stub(channel.get());
    stub.CheckMigrationIsFinished(controller, request, response, done);
}

void LogAgent::CdcScan(uint32_t log_group_id,
                       brpc::Controller *controller,
                       const CdcScanRequest *request,
                       CdcScanResponse *response,
                       std::optional<uint32_t> *node_id,
                       ::google::protobuf::Closure *done)
{
    uint32_t leader_id = 0;
    std::shared_ptr<brpc::Channel> channel =
        GetChannel(log_group_id, &leader_id);
    if (channel == nullptr)
    {
        controller->SetFailed("Log channel not found for group " +
                              std::to_string(log_group_id));
        done->Run();
        return;
    }
    // Before the call is sent: done may run on another thread before the stub
    // returns, and the caller reads the node ID from it.
    *node_id = leader_id;
    LogService_Stub stub(channel.get());
    stub.CdcScan(controller, request, response, done);
}

CheckClusterScaleStatusResponse::Status LogAgent::CheckClusterScaleStatus(
    uint32_t log_group_id, const std::string &id)
{
    assert(log_group_id == 0);

    brpc::Controller cntl;
    LogRequest request;
    CheckClusterScaleStatusRequest *check_cluster_scale_status_req =
        request.mutable_check_scale_status_request();
    check_cluster_scale_status_req->set_id(id);
    check_cluster_scale_status_req->set_log_group_id(log_group_id);
    LogResponse response;

    auto channel = GetChannel(log_group_id);
    if (channel == nullptr)
    {
        LOG(ERROR)
            << "CheckClusterScaleStatus: Log channel not found for group "
            << log_group_id;
        return CheckClusterScaleStatusResponse::Status::
            CheckClusterScaleStatusResponse_Status_UNKNOWN;
    }
    LogService_Stub stub(channel.get());

    cntl.Reset();
    cntl.set_timeout_ms(300);

    stub.CheckClusterScaleStatus(&cntl, &request, &response, nullptr);
    if (cntl.Failed())
    {
        LOG(INFO) << "Failed to send RPC#CheckClusterScaleStatus, error text:"
                  << cntl.ErrorText();
        return CheckClusterScaleStatusResponse::Status::
            CheckClusterScaleStatusResponse_Status_UNKNOWN;
    }

    if (response.response_status() !=
        LogResponse::ResponseStatus::LogResponse_ResponseStatus_Success)
    {
        return CheckClusterScaleStatusResponse::Status::
            CheckClusterScaleStatusResponse_Status_UNKNOWN;
    }

    return response.check_scale_status_response().status();
}

bool LogAgent::UpdateCheckpointTs(uint32_t cc_node_group_id,
                                  int64_t term,
                                  uint64_t checkpoint_timestamp)
{
    bool all_recorded = true;
    brpc::Controller cntl;
    // prepare request
    LogRequest req;
    UpdateCheckpointTsRequest *update_ckpt_ts_req =
        req.mutable_update_ckpt_ts_request();
    update_ckpt_ts_req->set_cc_node_group_id(cc_node_group_id);
    update_ckpt_ts_req->set_cc_ng_term(term);
    update_ckpt_ts_req->set_ckpt_timestamp(checkpoint_timestamp);
    LogResponse resp;
    // The calls block, which a read section does not allow: take the ids
    // first.
    for (uint32_t lg_id : LogGroupIds())
    {
        DLOG(INFO) << "UpdateCheckpointTs lg_id:" << lg_id
                   << " ckpt_ts:" << checkpoint_timestamp;
        cntl.Reset();
        cntl.set_timeout_ms(100);
        update_ckpt_ts_req->set_log_group_id(lg_id);
        auto channel = GetChannel(lg_id);
        if (channel == nullptr)
        {
            LOG(ERROR) << "UpdateCheckpointTs: Log channel not found for group "
                       << lg_id;
            all_recorded = false;
            continue;
        }
        resp.Clear();
        LogService_Stub stub(channel.get());
        stub.UpdateCheckpointTs(&cntl, &req, &resp, nullptr);
        if (cntl.Failed() ||
            resp.response_status() !=
                LogResponse::ResponseStatus::LogResponse_ResponseStatus_Success)
        {
            LOG(WARNING) << "Log group " << lg_id
                         << " has not recorded the checkpoint timestamp "
                         << checkpoint_timestamp << " of node group "
                         << cc_node_group_id << " at term " << term << ": "
                         << (cntl.Failed()
                                 ? cntl.ErrorText()
                                 : "status " + std::to_string(static_cast<int>(
                                                   resp.response_status())));
            // The cached leader may be out of date.
            RequestRefreshLeader(lg_id);
            all_recorded = false;
        }
    }
    return all_recorded;
}

void LogAgent::ReplayLog(uint32_t cc_node_group_id,
                         int64_t term,
                         const std::string &source_ip,
                         uint16_t source_port,
                         int log_group,
                         uint64_t start_ts,
                         std::atomic<bool> &interrupt,
                         bool no_replay)
{
    LogRequest req;
    ReplayLogRequest *replay_log_req = req.mutable_replay_log_request();
    replay_log_req->set_cc_node_group_id(cc_node_group_id);
    replay_log_req->set_term(term);
    replay_log_req->set_source_ip(source_ip);
    replay_log_req->set_source_port(source_port);
    replay_log_req->set_no_replay(no_replay);
    replay_log_req->set_start_ts(start_ts);
    LogResponse resp;
    resp.set_response_status(
        LogResponse::ResponseStatus::LogResponse_ResponseStatus_Fail);

    std::vector<uint32_t> dest_log_groups;
    if (log_group < 0)  // send ReplayLogRequest to all log groups
    {
        dest_log_groups = LogGroupIds();
    }
    else
    {
        dest_log_groups.push_back(log_group);
    }

    for (auto log_group_id : dest_log_groups)
    {
        // While loop to make sure recover is finished. If not re-sending the
        // message until it succeeds. (Or, the cc node is considered not
        // finishing failover and not being able to serve anyway.)
        while (true)
        {
            // get the leader of log_group using blocking RefreshLeader call.
            int err = RefreshLeader(log_group_id);
            while (err != 0)
            {
                DLOG(INFO) << "Refresh log group " << log_group_id
                           << " leader failed";
                if (interrupt.load(std::memory_order_acquire))
                {
                    return;
                }

                using namespace std::chrono_literals;
                std::this_thread::sleep_for(2s);
                err = RefreshLeader(log_group_id);
            }
            auto channel = GetChannel(log_group_id);
            if (channel == nullptr)
            {
                LOG(ERROR)
                    << "Failed to replay log, log channel not found for group "
                    << log_group_id;
                continue;
            }
            LogService_Stub stub(channel.get());

            replay_log_req->set_log_group_id(log_group_id);
            resp.clear_replay_log_response();
            brpc::Controller cntl;
            cntl.Reset();
            stub.ReplayLog(&cntl, &req, &resp, nullptr);

            auto res_status = resp.response_status();
            if (!cntl.Failed() && res_status ==
                                      LogResponse::ResponseStatus::
                                          LogResponse_ResponseStatus_Success)
            {
                break;
            }

            if (cntl.Failed())
            {
                LOG(ERROR) << "Failed to ReplayLog, cntl failed";
            }

            if (res_status !=
                LogResponse::ResponseStatus::LogResponse_ResponseStatus_Success)
            {
                LOG(ERROR) << "Failed to ReplayLog, status code: "
                           << res_status;
            }

            using namespace std::chrono_literals;
            std::this_thread::sleep_for(2s);

            if (interrupt.load(std::memory_order_acquire))
            {
                return;
            }
        }
    }
}

bool LogAgent::SendReplayLogRequest(const LogRequest &req, LogResponse &resp)
{
    const ReplayLogRequest &replay_log_req = req.replay_log_request();
    const uint32_t log_group_id = replay_log_req.log_group_id();
    std::string name(replay_log_req.no_replay() ? "RegisterTerm" : "ReplayLog");
    name.append(" for ng ")
        .append(std::to_string(replay_log_req.cc_node_group_id()))
        .append(" term ")
        .append(std::to_string(replay_log_req.term()));

    if (RefreshLeader(log_group_id) != 0)
    {
        LOG(WARNING) << name << " not sent: log group " << log_group_id
                     << " has no known leader";
        return false;
    }
    auto channel = GetChannel(log_group_id);
    if (channel == nullptr)
    {
        LOG(WARNING) << name << " not sent: no channel to log group "
                     << log_group_id << "'s leader";
        return false;
    }

    brpc::Controller cntl;
    cntl.set_timeout_ms(kReplayRequestTimeoutMs);
    LogService_Stub stub(channel.get());
    stub.ReplayLog(&cntl, &req, &resp, nullptr);
    if (cntl.Failed())
    {
        LOG(WARNING) << name << " to log group " << log_group_id
                     << ": no reply (" << cntl.ErrorText() << ")";
        return false;
    }
    if (resp.response_status() !=
        LogResponse::ResponseStatus::LogResponse_ResponseStatus_Success)
    {
        LOG(WARNING) << name << " to log group " << log_group_id
                     << ": refused, status " << resp.response_status();
        return false;
    }
    LOG(INFO) << name << " accepted by log group " << log_group_id;
    return true;
}

bool LogAgent::ReplayLogOnce(uint32_t cc_node_group_id,
                             int64_t term,
                             const std::string &source_ip,
                             uint16_t source_port,
                             uint32_t log_group_id,
                             uint64_t start_ts)
{
    LogRequest req;
    ReplayLogRequest *replay_log_req = req.mutable_replay_log_request();
    replay_log_req->set_cc_node_group_id(cc_node_group_id);
    replay_log_req->set_term(term);
    replay_log_req->set_source_ip(source_ip);
    replay_log_req->set_source_port(source_port);
    replay_log_req->set_start_ts(start_ts);
    replay_log_req->set_log_group_id(log_group_id);
    LogResponse resp;
    return SendReplayLogRequest(req, resp);
}

bool LogAgent::RegisterTermOnce(uint32_t cc_node_group_id,
                                int64_t term,
                                const std::string &source_ip,
                                uint16_t source_port,
                                uint32_t log_group_id,
                                uint64_t &last_ckpt_ts,
                                uint64_t &last_multi_stage_op_ts)
{
    LogRequest req;
    ReplayLogRequest *replay_log_req = req.mutable_replay_log_request();
    replay_log_req->set_cc_node_group_id(cc_node_group_id);
    replay_log_req->set_term(term);
    replay_log_req->set_source_ip(source_ip);
    replay_log_req->set_source_port(source_port);
    replay_log_req->set_log_group_id(log_group_id);
    replay_log_req->set_no_replay(true);
    LogResponse resp;
    if (!SendReplayLogRequest(req, resp) ||
        !resp.replay_log_response().term_registered())
    {
        return false;
    }
    last_ckpt_ts = resp.replay_log_response().last_ckpt_ts();
    last_multi_stage_op_ts =
        resp.replay_log_response().last_multi_stage_op_ts();
    return true;
}

void LogAgent::RemoveCcNodeGroup(uint32_t cc_node_group_id, int64_t term)
{
    brpc::Controller cntl;
    // prepare request
    LogRequest req;
    RemoveCcNodeGroupRequest *remove_cc_node_group_req =
        req.mutable_remove_cc_node_group_request();
    remove_cc_node_group_req->set_cc_node_group_id(cc_node_group_id);
    remove_cc_node_group_req->set_cc_ng_term(term);
    LogResponse resp;
    // The calls block, which a read section does not allow: take the ids
    // first.
    for (uint32_t lg_id : LogGroupIds())
    {
        DLOG(INFO) << "RemoveCcNodeGroup lg_id:" << lg_id
                   << ", cc_node_group_id:" << cc_node_group_id
                   << ", term:" << term;
        cntl.Reset();
        cntl.set_timeout_ms(100);
        remove_cc_node_group_req->set_log_group_id(lg_id);
        auto channel = GetChannel(lg_id);
        if (channel == nullptr)
        {
            LOG(ERROR) << "RemoveCcNodeGroup: Log channel not found for group "
                       << lg_id;
            continue;
        }
        LogService_Stub stub(channel.get());
        stub.RemoveCcNodeGroup(&cntl, &req, &resp, nullptr);
    }
}

RecoverTxResponse_TxStatus LogAgent::RecoverTx(uint64_t lock_tx_number,
                                               int64_t lock_tx_coord_term,
                                               uint64_t write_lock_ts,
                                               uint32_t cc_ng_id,
                                               int64_t cc_ng_term,
                                               const std::string &source_ip,
                                               uint16_t source_port,
                                               uint32_t log_group_id)
{
    RecoverTxRequest request;
    RecoverTxResponse response;

    // Create stub on the fly using channel
    auto channel = GetChannel(log_group_id);
    if (channel == nullptr)
    {
        LOG(ERROR) << "RecoverTx: Log channel not found for group "
                   << log_group_id;
        return RecoverTxResponse_TxStatus_RecoverError;
    }
    LogService_Stub stub(channel.get());

    request.set_lock_tx_number(lock_tx_number);
    request.set_lock_tx_coord_term(lock_tx_coord_term);
    request.set_cc_node_group_id(cc_ng_id);
    request.set_cc_ng_term(cc_ng_term);
    request.set_source_ip(source_ip);
    request.set_source_port(source_port);
    request.set_log_group_id(log_group_id);
    request.set_write_lock_ts(write_lock_ts);

    brpc::Controller cntl;
    stub.RecoverTx(&cntl, &request, &response, nullptr);

    // If there is an error, does nothing. The next conflicting tx will try a
    // new recovery.
    return cntl.Failed() ? RecoverTxResponse_TxStatus_RecoverError
                         : response.tx_status();
}

/**
 * @brief TransferLeader is used by test case only.
 */
void LogAgent::TransferLeader(uint32_t log_group_id, uint32_t leader_idx)
{
    TransferRequest req;
    TransferResponse res;
    req.set_lg_id(log_group_id);
    req.set_leader_idx(leader_idx);

    auto channel = GetChannel(log_group_id);
    if (channel == nullptr)
    {
        LOG(ERROR) << "TransferLeader: Log channel not found for group "
                   << log_group_id;
        return;
    }
    LogService_Stub stub(channel.get());
    brpc::Controller cntl;
    cntl.set_timeout_ms(-1);
    stub.TransferLeader(&cntl, &req, &res, nullptr);
    if (cntl.Failed())
    {
        LOG(ERROR) << "Fail the TransferLeader RPC of log group "
                   << log_group_id << ". Error code: " << cntl.ErrorCode()
                   << ". Msg: " << cntl.ErrorText();
    }
    else if (res.error())
    {
        // TODO: consider retry logic.
        LOG(ERROR) << "Fail to transfer the leader of log group "
                   << log_group_id;
    }
}
void LogAgent::CheckLeaderRun()
{
    int request_check_group_leader = -1;
    while (true)
    {
        if (request_check_group_leader != -1)
        {
            RefreshLeader(request_check_group_leader);
            request_check_group_leader = -1;
        }
        else
        {
            for (uint32_t lg_id : LogGroupIds())
            {
                RefreshLeader(lg_id, 500);
            }
        }

        std::unique_lock lk(check_leader_mutex_);
        check_leader_cv_.wait_for(lk,
                                  std::chrono::seconds(RefreshThreshold),
                                  [this] {
                                      return request_check_group_leader_ !=
                                                 -1 ||
                                             check_leader_terminate_;
                                  });
        if (request_check_group_leader_ != -1)
        {
            request_check_group_leader = request_check_group_leader_;
            request_check_group_leader_ = -1;
        }
        if (check_leader_terminate_)
        {
            break;
        }
    }
}

void LogAgent::UpdateLeaderCache(uint32_t lg_id, uint32_t node_id)
{
    std::lock_guard<txservice::RcuDomain> read_section(
        txservice::RcuDefaultDomain());
    const LogAgentConfig *config = config_.load(std::memory_order_acquire);
    if (config == nullptr)
    {
        return;
    }
    auto group_it = config->groups_.find(lg_id);
    if (group_it != config->groups_.end())
    {
        group_it->second.leader_.store(node_id, std::memory_order_release);
    }
}

std::optional<uint32_t> LogAgent::LogNodeByAddress(uint32_t log_group_id,
                                                   const std::string &address)
{
    const size_t colon_pos = address.rfind(':');
    if (colon_pos == std::string::npos || colon_pos == 0 ||
        colon_pos + 1 == address.size())
    {
        return std::nullopt;
    }
    const std::string host = address.substr(0, colon_pos);
    uint32_t port = 0;
    for (size_t i = colon_pos + 1; i < address.size(); ++i)
    {
        const char c = address[i];
        if (c < '0' || c > '9')
        {
            return std::nullopt;
        }
        port = port * 10 + static_cast<uint32_t>(c - '0');
        if (port > UINT16_MAX)
        {
            return std::nullopt;
        }
    }

    std::lock_guard<txservice::RcuDomain> read_section(
        txservice::RcuDefaultDomain());
    const LogAgentConfig *config = config_.load(std::memory_order_acquire);
    if (config == nullptr)
    {
        return std::nullopt;
    }
    auto group_it = config->groups_.find(log_group_id);
    if (group_it == config->groups_.end())
    {
        return std::nullopt;
    }
    for (uint32_t node_id : group_it->second.nodes_)
    {
        const LogAgentConfig::Node &node = config->nodes_.at(node_id);
        if (node.host_ == host && node.port_ == port)
        {
            return node_id;
        }
    }
    return std::nullopt;
}

bool LogAgent::UpdateLogGroupConfig(std::vector<std::string> &ips,
                                    std::vector<uint16_t> &ports,
                                    uint32_t log_group_id)
{
    std::lock_guard<std::mutex> lk(config_mutex_);
    const LogAgentConfig *current = config_.load(std::memory_order_relaxed);
    if (current == nullptr ||
        current->groups_.find(log_group_id) == current->groups_.end())
    {
        LOG(ERROR) << "Log group id " << log_group_id << " not found";
        return false;
    }

    // The group's members by node id: a known address keeps its id, a new one
    // gets the lowest id no node has, and a channel.
    std::unordered_map<uint32_t, LogAgentConfig::Node> new_nodes;
    std::vector<uint32_t> members;
    uint32_t next_node_id = 0;
    for (uint32_t i = 0; i < ips.size(); ++i)
    {
        bool known = false;
        for (const auto &[node_id, node] : current->nodes_)
        {
            if (node.host_ == ips[i] && node.port_ == ports[i])
            {
                members.push_back(node_id);
                known = true;
                break;
            }
        }
        if (known)
        {
            continue;
        }
        while (current->nodes_.find(next_node_id) != current->nodes_.end() ||
               new_nodes.find(next_node_id) != new_nodes.end())
        {
            ++next_node_id;
        }
        std::shared_ptr<brpc::Channel> channel = NewChannel(ips[i], ports[i]);
        if (channel == nullptr)
        {
            return false;
        }
        LogAgentConfig::Node &node =
            new_nodes.try_emplace(next_node_id).first->second;
        node.host_ = ips[i];
        node.port_ = ports[i];
        node.channel_ = std::move(channel);
        members.push_back(next_node_id);
    }
    std::sort(members.begin(), members.end());

    // A known member whose channel could not be created before gets another
    // try, so that a failure to create it is not permanent.
    std::unordered_map<uint32_t, std::shared_ptr<brpc::Channel>> repaired;
    for (uint32_t node_id : members)
    {
        auto node_it = current->nodes_.find(node_id);
        if (node_it != current->nodes_.end() &&
            node_it->second.channel_ == nullptr)
        {
            std::shared_ptr<brpc::Channel> channel =
                NewChannel(node_it->second.host_, node_it->second.port_);
            if (channel != nullptr)
            {
                repaired.try_emplace(node_id, std::move(channel));
            }
        }
    }

    // Init lists a group's nodes in layout order: compare as sets.
    std::vector<uint32_t> current_members =
        current->groups_.at(log_group_id).nodes_;
    std::sort(current_members.begin(), current_members.end());
    const bool members_changed = members != current_members;
    if (!members_changed && repaired.empty())
    {
        // No change in log group config
        return true;
    }

    auto fresh = std::make_unique<LogAgentConfig>(*current);
    for (auto &[node_id, channel] : repaired)
    {
        fresh->nodes_.at(node_id).channel_ = std::move(channel);
    }
    if (members_changed)
    {
        fresh->groups_.at(log_group_id).nodes_ = std::move(members);
        for (auto &[node_id, node] : new_nodes)
        {
            fresh->nodes_.try_emplace(node_id, std::move(node));
        }
        // A node that left this group may still serve another one: drop
        // only the nodes no group lists any more.
        std::unordered_set<uint32_t> listed;
        for (const auto &[group_id, group] : fresh->groups_)
        {
            listed.insert(group.nodes_.begin(), group.nodes_.end());
        }
        for (auto it = fresh->nodes_.begin(); it != fresh->nodes_.end();)
        {
            it = listed.count(it->first) == 0 ? fresh->nodes_.erase(it) : ++it;
        }

        std::string log_group_name = "lg" + std::to_string(log_group_id);
        std::string log_group_conf = "";
        for (uint32_t i = 0; i < ips.size(); ++i)
        {
            log_group_conf += ips[i] + ":" + std::to_string(ports[i]) + ":0,";
        }
        log_group_conf.pop_back();
        if (braft::rtb::update_configuration(log_group_name, log_group_conf) !=
            0)
        {
            // update conf should never fail unless log group is empty.
            assert(false);
            LOG(ERROR) << "Fail to register in the routing table the log group "
                       << log_group_conf;
        }
    }

    ReplaceConfigLocked(std::move(fresh));
    return true;
}
}  // namespace txlog
