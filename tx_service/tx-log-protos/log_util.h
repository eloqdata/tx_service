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

#include <butil/iobuf.h>
#include <butil/logging.h>
#include <gflags/gflags_declare.h>

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "log_group_layout.h"

DECLARE_uint32(txlog_group_count);
DECLARE_bool(txlog_route_by_node_group);
DECLARE_string(txlog_node_zones);
DECLARE_string(txlog_leader_zone);

namespace txlog
{
/**
 * @brief First byte of a WriteLogBundle attachment, which the log group's
 * leader proposes as is, so also of the bundle's raft entry.
 *
 * Every other raft entry is a serialized, non-empty LogRequest, whose first
 * byte is a protobuf field tag, (field number << 3) | wire type, with field
 * numbers from 1: never 0.
 */
inline constexpr char kWriteLogBundleEntryMarker = '\0';

/**
 * @brief Appends the head of a WriteLogBundle attachment: the marker, then the
 * record count as a protobuf varint32. The records follow it, each a varint32
 * byte length and a serialized LogRequest (protobuf's delimited format).
 *
 * @param[in,out] attachment The attachment, still empty.
 * @param record_count Number of records that will follow.
 */
inline void AppendWriteLogBundleHead(butil::IOBuf *attachment,
                                     uint32_t record_count)
{
    char head[6];  // the marker and at most five varint bytes
    size_t len = 0;
    head[len++] = kWriteLogBundleEntryMarker;
    while (record_count >= 0x80)
    {
        head[len++] = static_cast<char>((record_count & 0x7f) | 0x80);
        record_count >>= 7;
    }
    head[len++] = static_cast<char>(record_count);
    attachment->append(head, len);
}

/**
 * @brief Cuts a protobuf varint32 off the front of a buffer.
 * @param[in,out] buf The buffer; loses the varint's bytes.
 * @param[out] value The decoded value.
 * @return false if buf does not start with a complete varint of at most five
 * bytes.
 */
inline bool CutVarint32(butil::IOBuf *buf, uint32_t *value)
{
    uint32_t result = 0;
    for (int shift = 0; shift < 35; shift += 7)
    {
        char byte = 0;
        if (!buf->cut1(&byte))
        {
            return false;
        }
        result |= static_cast<uint32_t>(byte & 0x7f) << shift;
        if ((byte & 0x80) == 0)
        {
            *value = result;
            return true;
        }
    }
    return false;
}

/**
 * @brief Cuts the next length-delimited record (a varint32 byte length, then
 * that many bytes) off the front of a bundle.
 *
 * Works on the IOBuf directly instead of a CodedInputStream over
 * IOBufAsZeroCopyInputStream: butil's IOBufAsZeroCopyInputStream::Skip
 * reports failure when a skip ends exactly at the end of the buffer's last
 * block, which made a bundle's last record look truncated.
 *
 * @param[in,out] buf The rest of the bundle; loses the record.
 * @param[out] record Receives the record's bytes (shared blocks, no copy).
 * @return false if buf does not start with a complete record.
 */
inline bool CutDelimitedRecord(butil::IOBuf *buf, butil::IOBuf *record)
{
    uint32_t size = 0;
    return CutVarint32(buf, &size) && buf->cutn(record, size) == size;
}

/**
 * @brief Cuts the head (marker and record count) off a WriteLogBundle
 * attachment or raft entry.
 *
 * @param[in,out] buf The attachment; loses the head, keeps the records.
 * @param[out] record_count The record count the head declares.
 * @return false if buf does not start with the marker and a complete varint.
 */
inline bool CutWriteLogBundleHead(butil::IOBuf *buf, uint32_t *record_count)
{
    char marker = 1;
    return buf->cut1(&marker) && marker == kWriteLogBundleEntryMarker &&
           CutVarint32(buf, record_count);
}

/**
 * @brief Checks a WriteLogBundle attachment: the head, then exactly the
 * declared number of complete records and nothing after them.
 *
 * The leader proposes the attachment unchanged as a raft entry, so this check
 * is what keeps anything but a bundle from being replicated: an attachment
 * without the marker would be applied as whatever LogRequest it parses as.
 * Walking the lengths shares blocks and parses no record.
 *
 * @param attachment The attachment as received.
 * @param[out] record_count The declared record count, when the head is valid.
 * @return true if the attachment is a well-formed bundle.
 */
inline bool CheckWriteLogBundle(const butil::IOBuf &attachment,
                                uint32_t *record_count)
{
    butil::IOBuf rest = attachment;  // shares the blocks
    *record_count = 0;
    if (!CutWriteLogBundleHead(&rest, record_count))
    {
        return false;
    }
    butil::IOBuf record;
    for (uint32_t i = 0; i < *record_count; ++i)
    {
        if (!CutDelimitedRecord(&rest, &record))
        {
            return false;
        }
        record.clear();
    }
    return rest.empty();
}

class LogUtil
{
public:
    static const uint16_t replication_cardinality = 3;

    LogUtil()
    {
    }

    struct RaftGroupConfig
    {
        explicit RaftGroupConfig(std::string group_name,
                                 std::string group_conf,
                                 std::vector<uint32_t> group_nodes,
                                 std::vector<uint32_t> leader_zone_nodes = {})
        {
            group_name_ = std::move(group_name);
            group_conf_ = std::move(group_conf);
            group_nodes_ = std::move(group_nodes);
            leader_zone_nodes_ = std::move(leader_zone_nodes);
        }

        std::string group_name_;
        std::string group_conf_;
        std::vector<uint32_t> group_nodes_;
        /**
         * The log group's log nodes that are in the leader zone
         * (--txlog_leader_zone, or else the tx nodes' zone); empty if the
         * cluster has no leader zone.
         */
        std::vector<uint32_t> leader_zone_nodes_;
    };

    /**
     * @brief Splits a log node list, "host:port,host:port,...".
     *
     * Blanks around an entry, its host and its port are dropped: a tx node
     * finds out whether it hosts a log server by comparing its own address
     * with the entries, and every process must build the same raft peers from
     * the list. Blank entries, as after a trailing comma, are skipped.
     *
     * @param list The list.
     * @param[out] ips Receives the hosts, in node id order.
     * @param[out] ports Receives the ports, parallel to ips.
     * @return An error message naming the first entry that is not a host and a
     * port; empty on success.
     */
    static std::string ParseLogNodes(const std::string &list,
                                     std::vector<std::string> *ips,
                                     std::vector<uint16_t> *ports)
    {
        auto trim = [](const std::string &text)
        {
            const char *blanks = " \t\r\n";
            const size_t first = text.find_first_not_of(blanks);
            return first == std::string::npos
                       ? std::string()
                       : text.substr(first,
                                     text.find_last_not_of(blanks) - first + 1);
        };
        ips->clear();
        ports->clear();
        size_t begin = 0;
        while (begin <= list.size())
        {
            const size_t end = std::min(list.find(',', begin), list.size());
            const std::string entry = trim(list.substr(begin, end - begin));
            begin = end + 1;
            if (entry.empty())
            {
                continue;
            }
            const size_t colon = entry.find(':');
            const std::string host = trim(entry.substr(0, colon));
            const std::string port =
                colon == std::string::npos ? "" : trim(entry.substr(colon + 1));
            const bool is_number =
                !port.empty() && port.size() <= 5 &&
                port.find_first_not_of("0123456789") == std::string::npos;
            const int port_number = is_number ? std::stoi(port) : 0;
            if (host.empty() || port_number < 1 || port_number > UINT16_MAX)
            {
                return "the log node \"" + entry + "\" is not host:port";
            }
            ips->push_back(host);
            ports->push_back(static_cast<uint16_t>(port_number));
        }
        return "";
    }

    /**
     * @brief Records, for each cc node group, the address where the built-in
     * log server of the cc node group's preferred leader listens: that tx
     * node's host and tx port + 2.
     *
     * Data Substrate calls this once at startup, before it creates the log
     * server or the log agent; both then compute the layout with it
     * (TxLogNodes). A log server outside a tx process (launch_sv) never sets
     * it.
     *
     * @param addresses Host and port per cc node group, indexed by cc node
     * group id; an empty host for a cc node group without a known tx node.
     */
    static void SetNodeGroupLogAddresses(
        std::vector<std::pair<std::string, uint16_t>> addresses)
    {
        std::lock_guard<std::mutex> lock(NodeGroupLogAddressMutex());
        NodeGroupLogAddressStore() = std::move(addresses);
    }

    /**
     * @brief Matches the given log nodes against the cc node groups: for each
     * cc node group, the log node that is the built-in log server of the cc
     * node group's preferred leader.
     *
     * The cc node groups are not a parameter. They come from the table that
     * SetNodeGroupLogAddresses() recorded at startup: for each cc node group,
     * the address where the built-in log server of its preferred leader
     * listens (that tx node's host and tx port + 2). A log node in the list
     * is that log server when it has exactly this address, compared as
     * written.
     *
     * @param ip_list Hosts of the log nodes to search, in log node id order.
     * @param port_list Their ports, parallel to ip_list.
     * @return One element per cc node group, indexed by cc node group id: the
     * position in ip_list of the built-in log server of that cc node group's
     * preferred leader, or UINT32_MAX if the list has none. Empty when no
     * table was recorded.
     */
    static std::vector<uint32_t> TxLogNodes(
        const std::vector<std::string> &ip_list,
        const std::vector<uint16_t> &port_list)
    {
        std::lock_guard<std::mutex> lock(NodeGroupLogAddressMutex());
        const auto &addresses = NodeGroupLogAddressStore();
        std::vector<uint32_t> nodes(addresses.size(), UINT32_MAX);
        for (size_t ng = 0; ng < addresses.size(); ++ng)
        {
            for (size_t node = 0; node < ip_list.size(); ++node)
            {
                if (!addresses[ng].first.empty() &&
                    ip_list[node] == addresses[ng].first &&
                    port_list.at(node) == addresses[ng].second)
                {
                    nodes[ng] = static_cast<uint32_t>(node);
                    break;
                }
            }
        }
        return nodes;
    }

    /**
     * @brief The cc node group whose preferred leader has its built-in log
     * server at the given address (see TxLogNodes).
     * @param ip A log node's host, compared as written.
     * @param port The log node's port.
     * @return The cc node group's id; UINT32_MAX if there is no such cc node
     * group.
     */
    static uint32_t NodeGroupOfLogNode(const std::string &ip, uint16_t port)
    {
        // The list holds this one log node, so the cc node group it is
        // matched to gets element 0, the log node's position in the list.
        const std::vector<uint32_t> nodes = TxLogNodes({ip}, {port});
        const auto it = std::find(nodes.begin(), nodes.end(), 0);
        return it == nodes.end() ? UINT32_MAX
                                 : static_cast<uint32_t>(it - nodes.begin());
    }

    /**
     * @brief Where the log server in a tx node's process listens, given where
     * the tx node receives log replays: the ports are its tx port + 2 and + 3.
     * @param replay_port The port of the tx node's log replay service.
     * @return The port of the log server, whether or not the tx node runs one.
     */
    static uint16_t LogPortOfReplayPort(uint16_t replay_port)
    {
        return replay_port - 1;
    }

    /**
     * @brief Get log group configuration from the log service ip/port list
     * return a pair of a map of log group raft config and the log group
     * replicate number
     *
     * The groups follow ComputeLogGroupLayout (log_group_layout.h) with
     * --txlog_group_count groups, and at least (and by default) one every
     * replica-num nodes: log service nodes n0,n1,n2,n3 and replica num 3 give
     * (n0,n1,n2) and (n3,n0,n1), so n0 and n1 belong to two log groups.
     * --txlog_group_count equal to the node count starts a group on every
     * node (the ring layout), so each node leads one group. Each group lists
     * its designated leader first, which makes it the preferred leader
     * (LogInstance::IsPreferLeader). In a tx process, with
     * --txlog_route_by_node_group, group g prefers tx node g's log server
     * (TxLogNodes); --txlog_node_zones and --txlog_leader_zone move leaders
     * into a zone (the tx nodes' zone when no leader zone is named).
     *
     * Both the log agent and the log service call this, so the flags decide
     * the layout for both sides of a process at once. An invalid combination
     * stops the process: every node would otherwise compute other groups.
     *
     * @param ip_list log service node addresses, in node id order
     * @param port_list log service node ports, parallel to ip_list
     * @param start_log_group_id id of the first group; later groups count up
     * @param log_group_replica_num replicas per group, capped at the node count
     * @return the group configs keyed by group id, and the replica count used
     */
    static std::pair<std::unordered_map<uint32_t, RaftGroupConfig>, uint32_t>
    GenerateLogRaftGroupConfig(
        const std::vector<std::string> &ip_list,
        const std::vector<uint16_t> &port_list,
        const uint32_t start_log_group_id,
        uint32_t log_group_replica_num = replication_cardinality)
    {
        if (log_group_replica_num > ip_list.size())
        {
            log_group_replica_num = ip_list.size();
        }

        std::vector<LogGroupPlacement> placements;
        std::string layout_warning;
        const std::string layout_err =
            ComputeLogGroupLayout(static_cast<uint32_t>(ip_list.size()),
                                  log_group_replica_num,
                                  FLAGS_txlog_group_count,
                                  SplitLogNodeZones(FLAGS_txlog_node_zones),
                                  FLAGS_txlog_leader_zone,
                                  TxLogNodes(ip_list, port_list),
                                  FLAGS_txlog_route_by_node_group,
                                  &placements,
                                  &layout_warning);
        if (!layout_err.empty())
        {
            LOG(FATAL) << "Invalid log group layout (--txlog_group_count, "
                          "--txlog_node_zones, --txlog_leader_zone): "
                       << layout_err;
        }
        if (!layout_warning.empty())
        {
            LOG(WARNING) << "Log group layout: " << layout_warning;
        }
        if (FLAGS_txlog_group_count != 0 && !placements.empty() &&
            placements.size() != FLAGS_txlog_group_count)
        {
            LOG(WARNING) << "--txlog_group_count " << FLAGS_txlog_group_count
                         << " is below ceil(log nodes / replicas); using "
                         << placements.size()
                         << " log groups so that every log node has one";
        }

        std::unordered_map<uint32_t, RaftGroupConfig> log_raft_group_config;
        // the format of log_group_conf is like:
        // `ip1:port1:0,ip2:port2:0,ip3:port3:0` given log group cardinality
        // is 3, designated leader first. A node in several groups keeps one
        // ip:port:0 peer id in all of them; braft tells the replicas apart by
        // group id.
        std::string log_group_conf;
        // id of log group. It's different from node_group_id, which is for cc
        // node raft group.
        uint32_t log_group_id = start_log_group_id;
        for (const LogGroupPlacement &placement : placements)
        {
            log_group_conf.clear();
            for (size_t idx = 0; idx < placement.nodes.size(); ++idx)
            {
                const uint32_t nid = placement.nodes[idx];
                if (idx != 0)
                {
                    log_group_conf.append(",");
                }

                log_group_conf.append(ip_list.at(nid));
                log_group_conf.append(":");
                log_group_conf.append(std::to_string(port_list.at(nid)));
                log_group_conf.append(":0");
            }

            // Registers all log groups in the routing table. The routing table
            // is singleton. Assumes for now that the routing table is
            // thread-safe and different threads may update the leader of a log
            // group concurrently.
            std::string log_group_name("lg");
            log_group_name.append(std::to_string(log_group_id));

            log_raft_group_config.try_emplace(log_group_id,
                                              log_group_name,
                                              log_group_conf,
                                              placement.nodes,
                                              placement.leader_zone_nodes);

            ++log_group_id;
        }

        return std::make_pair(std::move(log_raft_group_config),
                              log_group_replica_num);
    }

private:
    /** @brief Guards NodeGroupLogAddressStore(). */
    static std::mutex &NodeGroupLogAddressMutex()
    {
        static std::mutex mutex;
        return mutex;
    }

    /**
     * @brief The addresses SetNodeGroupLogAddresses() recorded.
     *
     * Allocated once and never freed: a static vector's destructor could run
     * at exit while another thread still reads it.
     */
    static std::vector<std::pair<std::string, uint16_t>> &
    NodeGroupLogAddressStore()
    {
        static auto *const addresses =
            new std::vector<std::pair<std::string, uint16_t>>();
        return *addresses;
    }

public:
    static void DumpLogRaftGroupConfig(
        std::pair<std::unordered_map<uint32_t, RaftGroupConfig>, uint32_t>
            &config)
    {
        DLOG(INFO) << "Dump LogRaftGroupConfig: ";
        for (const auto &[log_group_id, raft_group_config] : config.first)
        {
            std::string group_nodes;
            for (const auto &node : raft_group_config.group_nodes_)
            {
                group_nodes.append(std::to_string(node));
                group_nodes.append(":");
            }
            DLOG(INFO) << "log_group_id: " << log_group_id
                       << " ,group_name:  " << raft_group_config.group_name_
                       << " ,group_conf: " << raft_group_config.group_conf_
                       << " ,group_nodes: " << group_nodes;
        }
    }
};
}  // namespace txlog
