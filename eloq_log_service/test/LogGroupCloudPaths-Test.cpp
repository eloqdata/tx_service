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
 * @file
 * @brief The per-group object-storage paths of a RocksDB Cloud log state
 * (log_group_cloud_paths.h): a node that hosts one log group keeps its single
 * configured path unchanged; a node that hosts several needs one path per
 * group, and two groups never share a path or nest one inside the other.
 */

#include <catch2/catch_all.hpp>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

#include "log_group_cloud_paths.h"

namespace
{
using txlog::GroupCloudPaths;
using txlog::ResolveGroupCloudPaths;

/**
 * @brief Runs ResolveGroupCloudPaths and returns its error message.
 *
 * @param locations Object path (or OSS URL) setting.
 * @param archives Archive path setting.
 * @param start First log group id of the deployment.
 * @param group_count Log groups in the deployment.
 * @param hosted Groups with a replica on the node.
 * @param[out] paths Receives the resolved paths.
 * @return The error message; empty on success.
 */
std::string Resolve(const std::string &locations,
                    const std::string &archives,
                    uint32_t start,
                    uint32_t group_count,
                    const std::vector<uint32_t> &hosted,
                    std::unordered_map<uint32_t, GroupCloudPaths> *paths)
{
    return ResolveGroupCloudPaths(
        locations, archives, start, group_count, hosted, paths);
}
}  // namespace

TEST_CASE("A node hosting one group keeps its single path as configured",
          "[log-cloud-paths]")
{
    std::unordered_map<uint32_t, GroupCloudPaths> paths;
    // Three nodes, three replicas, default layout: one group per deployment.
    REQUIRE(Resolve("eloqkv_txlog", "eloqkv_txlog_archives", 0, 1, {0}, &paths)
                .empty());
    REQUIRE(paths.size() == 1);
    CHECK(paths.at(0).location == "eloqkv_txlog");
    CHECK(paths.at(0).archive_path == "eloqkv_txlog_archives");

    // A deployment whose node hosts only group 1 of two (six nodes, three
    // replicas), configured with that group's path alone.
    REQUIRE(Resolve("txlog_b", "", 0, 2, {1}, &paths).empty());
    CHECK(paths.at(1).location == "txlog_b");
    CHECK(paths.at(1).archive_path.empty());

    // The AttachLog path sets no object path at all.
    REQUIRE(Resolve("", "bucket_archives", 7, 1, {7}, &paths).empty());
    CHECK(paths.at(7).location.empty());
    CHECK(paths.at(7).archive_path == "bucket_archives");
}

TEST_CASE("A node hosting several groups needs one path per group",
          "[log-cloud-paths]")
{
    std::unordered_map<uint32_t, GroupCloudPaths> paths;
    std::string err =
        Resolve("txlog", "txlog_archives", 0, 3, {0, 1, 2}, &paths);
    CHECK(err.find("hosts replicas of 3 log groups") != std::string::npos);
    CHECK(paths.empty());

    // Four nodes, three replicas: n0 hosts (n0,n1,n2) and (n3,n0,n1).
    err = Resolve("txlog", "", 0, 2, {0, 1}, &paths);
    CHECK(!err.empty());
}

TEST_CASE("A per-group list gives each hosted group its own entry",
          "[log-cloud-paths]")
{
    std::unordered_map<uint32_t, GroupCloudPaths> paths;
    // Three nodes, three groups, each node hosting all three; first group id
    // 5. Blanks around entries are trimmed.
    REQUIRE(Resolve("txlog_g0, txlog_g1 ,txlog_g2",
                    "arch_g0,arch_g1,arch_g2",
                    5,
                    3,
                    {5, 6, 7},
                    &paths)
                .empty());
    REQUIRE(paths.size() == 3);
    CHECK(paths.at(5).location == "txlog_g0");
    CHECK(paths.at(6).location == "txlog_g1");
    CHECK(paths.at(7).location == "txlog_g2");
    CHECK(paths.at(5).archive_path == "arch_g0");
    CHECK(paths.at(6).archive_path == "arch_g1");
    CHECK(paths.at(7).archive_path == "arch_g2");

    // A node hosting a subset picks its groups' entries by id.
    REQUIRE(Resolve("p0,p1,p2", "", 0, 3, {1, 2}, &paths).empty());
    REQUIRE(paths.size() == 2);
    CHECK(paths.at(1).location == "p1");
    CHECK(paths.at(2).location == "p2");
    CHECK(paths.at(1).archive_path.empty());

    // OSS URLs work the same way.
    REQUIRE(Resolve("s3://b/txlog0,s3://b/txlog1", "", 0, 2, {0, 1}, &paths)
                .empty());
    CHECK(paths.at(0).location == "s3://b/txlog0");
    CHECK(paths.at(1).location == "s3://b/txlog1");

    // Default archive paths: one sibling per entry; a single path keeps the
    // default it always had.
    CHECK(txlog::DefaultArchivePaths("p0, p1") == "p0_archives,p1_archives");
    CHECK(txlog::DefaultArchivePaths("eloqkv_txlog") ==
          "eloqkv_txlog_archives");
    CHECK(txlog::DefaultArchivePaths("") == "_archives");
}

TEST_CASE("Malformed per-group lists are refused", "[log-cloud-paths]")
{
    std::unordered_map<uint32_t, GroupCloudPaths> paths;

    // Wrong entry counts.
    CHECK(Resolve("p0,p1", "", 0, 3, {0}, &paths).find("lists 2 entries") !=
          std::string::npos);
    CHECK(Resolve("p0,p1,p2", "a0,a1", 0, 3, {0}, &paths)
              .find("archive object path lists 2 entries") !=
          std::string::npos);

    // Per-group locations with one shared archive path would mix archives.
    CHECK(!Resolve("p0,p1", "shared_archives", 0, 2, {0}, &paths).empty());

    // Empty entries.
    CHECK(!Resolve("p0,,p2", "", 0, 3, {0}, &paths).empty());
    CHECK(!Resolve("p0,p1", "a0,", 0, 2, {0}, &paths).empty());

    // Shared and nested paths: listings are recursive.
    CHECK(!Resolve("p,p", "", 0, 2, {0}, &paths).empty());
    CHECK(!Resolve("p/,p", "", 0, 2, {0}, &paths).empty());
    CHECK(!Resolve("p,p/g1", "", 0, 2, {0}, &paths).empty());
    CHECK(!Resolve("p0,p1", "a,a/x", 0, 2, {0}, &paths).empty());
    // OSS URLs naming one location in different case are refused; their
    // scheme and an http(s) host are case-blind, the bucket and path are not.
    CHECK(!Resolve("S3://b/p,s3://b/p", "a0,a1", 0, 2, {0}, &paths).empty());
    CHECK(!Resolve("http://Host:9000/b/p,http://host:9000/b/p/x",
                   "a0,a1",
                   0,
                   2,
                   {0},
                   &paths)
               .empty());
    CHECK(paths.empty());

    // Siblings that share a name prefix are fine.
    CHECK(Resolve("p,p_g1", "", 0, 2, {0, 1}, &paths).empty());
    // Object paths differing only in case are different locations.
    CHECK(Resolve("s3://b/P,s3://b/p", "a0,a1", 0, 2, {0, 1}, &paths).empty());

    // A hosted group outside the deployment's id range.
    CHECK(!Resolve("p0,p1", "", 0, 2, {2}, &paths).empty());
}
