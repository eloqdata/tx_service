/**
 *    Copyright (C) 2026 EloqData Inc.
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
/**
 * @file cluster_scale_log.h
 * @brief The new cluster config in a cluster scale transaction's prepare log.
 *
 * The record lists each cc node group's members by node id, and every node's
 * address once. Recovery rebuilds the config from it when a node fails while
 * the cluster is being scaled: a recovering node installs it if it has an
 * older one, and the coordinator's successor resumes the operation with it.
 */
#pragma once

#include <butil/logging.h>

#include <cstdint>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "log.pb.h"
#include "sharder.h"
#include "type.h"
#include "util.h"

namespace txservice
{
/**
 * @brief Writes a cluster config into a cluster scale log record.
 *
 * Every member's address is written, not only the tx nodes': a standby or a
 * voter-only node is the first member of no group.
 *
 * @param ng_configs The members of each cc node group, by group id.
 * @param[in,out] record The record; its config fields must be empty.
 */
inline void WriteClusterConfig(
    const std::unordered_map<NodeGroupId, std::vector<NodeConfig>> &ng_configs,
    ::txlog::ClusterScaleOpMessage &record)
{
    for (const auto &[ng_id, members] : ng_configs)
    {
        ::txlog::NodegroupConfig *ng_record = record.add_new_ng_configs();
        ng_record->set_ng_id(ng_id);
        for (const NodeConfig &member : members)
        {
            ng_record->add_member_nodes(member.node_id_);
            ng_record->add_is_candidate(member.IsCandidate());
        }
    }

    std::vector<NodeConfig> nodes;
    ExtractNodesConfigs(ng_configs, nodes);
    for (const NodeConfig &node : nodes)
    {
        ::txlog::NodeConfig *node_record = record.add_node_configs();
        node_record->set_node_id(node.node_id_);
        node_record->set_host_name(node.host_name_);
        node_record->set_port(node.port_);
    }
}

/**
 * @brief Reads the cluster config WriteClusterConfig() wrote.
 *
 * @param record The cluster scale log record.
 * @return The members of each cc node group, by group id. A member whose
 * address the record lacks, as records from older binaries do for standbys,
 * has an empty host and port 0; it is logged as an error.
 */
inline std::unordered_map<NodeGroupId, std::vector<NodeConfig>>
ReadClusterConfig(const ::txlog::ClusterScaleOpMessage &record)
{
    std::unordered_map<NodeId, std::pair<std::string, uint16_t>> addresses;
    for (const ::txlog::NodeConfig &node : record.node_configs())
    {
        addresses.try_emplace(node.node_id(),
                              node.host_name(),
                              static_cast<uint16_t>(node.port()));
    }

    std::unordered_map<NodeGroupId, std::vector<NodeConfig>> ng_configs;
    for (const ::txlog::NodegroupConfig &ng_record : record.new_ng_configs())
    {
        std::vector<NodeConfig> members;
        members.reserve(ng_record.member_nodes_size());
        for (int idx = 0; idx < ng_record.member_nodes_size(); ++idx)
        {
            const NodeId node_id = ng_record.member_nodes(idx);
            std::pair<std::string, uint16_t> address{"", 0};
            const auto address_it = addresses.find(node_id);
            if (address_it != addresses.end())
            {
                address = address_it->second;
            }
            else
            {
                LOG(ERROR) << "Cluster scale log: no address for node "
                           << node_id << " of node group " << ng_record.ng_id();
            }
            members.emplace_back(node_id,
                                 address.first,
                                 address.second,
                                 NodeConfig::RoleOfCandidate(
                                     members, ng_record.is_candidate(idx)));
        }
        ng_configs.try_emplace(ng_record.ng_id(), std::move(members));
    }
    return ng_configs;
}
}  // namespace txservice
