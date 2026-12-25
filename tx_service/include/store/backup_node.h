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
/**
 * @file The nodes of a node group when each has the data on its own disks.
 */
#pragma once

#include <cstdint>
#include <string>

namespace txservice
{
namespace store
{
/** @brief A node that keeps a copy of this node's data on its own disks. */
struct BackupNode
{
    uint32_t node_id_{0};
    std::string host_;         ///< Its address.
    std::string user_;         ///< The user to log in as; empty for the same.
    std::string store_paths_;  ///< Its SnapshotSyncDestPath().
};
}  // namespace store
}  // namespace txservice
