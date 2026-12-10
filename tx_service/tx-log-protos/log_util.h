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

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "log_group_layout.h"

DECLARE_uint32(txlog_group_count);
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
                                 std::vector<uint32_t> group_nodes)
        {
            group_name_ = std::move(group_name);
            group_conf_ = std::move(group_conf);
            group_nodes_ = std::move(group_nodes);
        }

        std::string group_name_;
        std::string group_conf_;
        std::vector<uint32_t> group_nodes_;
    };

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
     * (LogInstance::IsPreferLeader);
     * --txlog_node_zones and --txlog_leader_zone move that leader into a zone.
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
        const std::string layout_err =
            ComputeLogGroupLayout(static_cast<uint32_t>(ip_list.size()),
                                  log_group_replica_num,
                                  FLAGS_txlog_group_count,
                                  SplitLogNodeZones(FLAGS_txlog_node_zones),
                                  FLAGS_txlog_leader_zone,
                                  &placements);
        if (!layout_err.empty())
        {
            LOG(FATAL) << "Invalid log group layout (--txlog_group_count, "
                          "--txlog_node_zones, --txlog_leader_zone): "
                       << layout_err;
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

            log_raft_group_config.try_emplace(
                log_group_id, log_group_name, log_group_conf, placement.nodes);

            ++log_group_id;
        }

        return std::make_pair(std::move(log_raft_group_config),
                              log_group_replica_num);
    }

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
