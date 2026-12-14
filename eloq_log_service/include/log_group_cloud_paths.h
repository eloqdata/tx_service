/**
 * @file log_group_cloud_paths.h
 * @brief Picks the object-storage paths of each log group a node hosts.
 *
 * A RocksDB Cloud log state keeps its DB under one object path (or OSS URL)
 * and moves old files to an archive path. Only a group's leader writes there,
 * so the replicas of one group share a path, but two groups must never share
 * one: their leaders run at the same time and would write different DBs over
 * each other's objects. A node that hosts replicas of several groups therefore
 * needs one path per group, given as a comma-separated list in group id order.
 * A single path stays valid for a node that hosts one group, which is every
 * deployment that works today.
 *
 * Kept free of RocksDB headers so the rules can be tested in every build.
 */
#pragma once

#include <cctype>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

namespace txlog
{
/** @brief Where one log group keeps its RocksDB Cloud DB and its archives. */
struct GroupCloudPaths
{
    std::string location;      ///< Object path, or OSS URL when one is set.
    std::string archive_path;  ///< Archive object path; empty disables it.
};

/**
 * @brief Splits a comma-separated path list and trims blanks around entries.
 *
 * @note A comma always separates entries, so an object path or URL can no
 * longer contain one.
 * @param list The setting as configured.
 * @return The entries in order; an empty setting gives one empty entry, so a
 * single path and an unset path both count as one entry.
 */
inline std::vector<std::string> SplitCloudPathList(const std::string &list)
{
    std::vector<std::string> entries;
    size_t begin = 0;
    while (true)
    {
        const size_t comma = list.find(',', begin);
        const size_t end = comma == std::string::npos ? list.size() : comma;
        size_t first = begin;
        size_t last = end;
        while (first < last && (list[first] == ' ' || list[first] == '\t'))
        {
            ++first;
        }
        while (last > first &&
               (list[last - 1] == ' ' || list[last - 1] == '\t'))
        {
            --last;
        }
        entries.emplace_back(list, first, last - first);
        if (comma == std::string::npos)
        {
            break;
        }
        begin = comma + 1;
    }
    return entries;
}

/**
 * @brief The default archive path of each entry of an object path list.
 *
 * Each entry gets its own "_archives" sibling, so a single path keeps the
 * default it always had and a list gets one archive path per group.
 *
 * @param object_paths A single object path or a comma-separated list.
 * @return The archive paths, comma-separated, in the same order.
 */
inline std::string DefaultArchivePaths(const std::string &object_paths)
{
    std::string defaults;
    for (const std::string &entry : SplitCloudPathList(object_paths))
    {
        if (!defaults.empty())
        {
            defaults.push_back(',');
        }
        defaults.append(entry).append("_archives");
    }
    return defaults;
}

/**
 * @brief The form two entries naming the same location share.
 *
 * Trailing slashes are dropped. In an OSS URL the scheme is case-blind
 * (ParseS3Url lowercases it), and so is an http(s) URL's host and port, so
 * those are lowercased; the bucket and object path are compared as written,
 * as object stores compare them.
 *
 * @param entry An object path or OSS URL.
 * @return Its comparable form.
 */
inline std::string CloudLocationIdentity(const std::string &entry)
{
    size_t len = entry.size();
    while (len > 0 && entry[len - 1] == '/')
    {
        --len;
    }
    std::string identity(entry, 0, len);
    const size_t scheme_end = identity.find("://");
    if (scheme_end == std::string::npos)
    {
        return identity;
    }
    size_t case_blind_end = scheme_end;
    std::string scheme(identity, 0, scheme_end);
    for (char &c : scheme)
    {
        c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    if (scheme == "http" || scheme == "https")
    {
        const size_t host_end = identity.find('/', scheme_end + 3);
        case_blind_end =
            host_end == std::string::npos ? identity.size() : host_end;
    }
    for (size_t i = 0; i < case_blind_end; ++i)
    {
        identity[i] = static_cast<char>(
            std::tolower(static_cast<unsigned char>(identity[i])));
    }
    return identity;
}

/**
 * @brief Checks that no entry of a path list equals or contains another.
 *
 * Object-store listings are recursive, so a DB at "p" would list, and could
 * purge, the objects of a DB stored under "p/x"; the paths must be siblings.
 * Entries are compared in their CloudLocationIdentity form.
 *
 * @param entries The paths, one per group.
 * @param what Name of the setting, for the error message.
 * @return An error message; empty when the paths are distinct siblings.
 */
inline std::string CheckDisjointCloudPaths(
    const std::vector<std::string> &entries, const std::string &what)
{
    std::vector<std::string> trimmed;
    trimmed.reserve(entries.size());
    for (const std::string &entry : entries)
    {
        trimmed.push_back(CloudLocationIdentity(entry));
    }
    for (size_t i = 0; i < trimmed.size(); ++i)
    {
        for (size_t j = 0; j < trimmed.size(); ++j)
        {
            if (i == j)
            {
                continue;
            }
            if (trimmed[i] == trimmed[j] ||
                trimmed[j].compare(
                    0, trimmed[i].size() + 1, trimmed[i] + "/") == 0)
            {
                return what + " entries \"" + entries[i] + "\" and \"" +
                       entries[j] +
                       "\" overlap; every log group needs its own path, and "
                       "no path may lie inside another";
            }
        }
    }
    return "";
}

/**
 * @brief Picks the object path and archive path of each group a node hosts.
 *
 * Rules, for the location (OSS URL if set, else object path) and the archive
 * path alike:
 * - one entry: every hosted group uses it, which is valid only when the node
 *   hosts one group (an empty archive path disables archiving and may be
 *   shared);
 * - a list: it must have one entry per log group of the deployment, entry i
 *   for group start_log_group_id + i, the same list on every node; entries
 *   must be distinct and none may lie inside another.
 * An archive path list goes with a location list: per-group locations with one
 * shared non-empty archive path would mix the groups' archives.
 *
 * @param locations The object path or OSS URL setting: one entry or a list.
 * @param archive_paths The archive path setting: one entry or a list.
 * @param start_log_group_id Id of the deployment's first log group.
 * @param group_count Number of log groups in the deployment.
 * @param hosted_group_ids The groups with a replica on this node.
 * @param[out] paths Receives the paths of each hosted group.
 * @return An error message; empty on success.
 */
inline std::string ResolveGroupCloudPaths(
    const std::string &locations,
    const std::string &archive_paths,
    uint32_t start_log_group_id,
    uint32_t group_count,
    const std::vector<uint32_t> &hosted_group_ids,
    std::unordered_map<uint32_t, GroupCloudPaths> *paths)
{
    paths->clear();
    const std::vector<std::string> location_list =
        SplitCloudPathList(locations);
    const std::vector<std::string> archive_list =
        SplitCloudPathList(archive_paths);
    const bool per_group_locations = location_list.size() > 1;
    const bool per_group_archives = archive_list.size() > 1;

    if (per_group_locations && location_list.size() != group_count)
    {
        return "the object path (or OSS URL) lists " +
               std::to_string(location_list.size()) +
               " entries, but the deployment has " +
               std::to_string(group_count) +
               " log groups; give one entry per log group, in group id order";
    }
    if (per_group_archives && archive_list.size() != group_count)
    {
        return "the archive object path lists " +
               std::to_string(archive_list.size()) +
               " entries, but the deployment has " +
               std::to_string(group_count) +
               " log groups; give one entry per log group, in group id order";
    }
    if (!per_group_locations && hosted_group_ids.size() > 1)
    {
        return "this node hosts replicas of " +
               std::to_string(hosted_group_ids.size()) +
               " log groups, but the object path (or OSS URL) names one "
               "location; two log groups cannot share one, so give one entry "
               "per log group, in group id order";
    }
    if (per_group_locations && !per_group_archives &&
        !archive_list.front().empty())
    {
        return "each log group has its own object path, but the archive "
               "object path names one location; give one archive path per log "
               "group, or leave it unset for <object path>_archives";
    }
    if (per_group_locations)
    {
        for (const std::string &entry : location_list)
        {
            if (entry.empty())
            {
                return "the object path (or OSS URL) list has an empty entry";
            }
        }
        std::string err =
            CheckDisjointCloudPaths(location_list, "object path (or OSS URL)");
        if (!err.empty())
        {
            return err;
        }
    }
    if (per_group_archives)
    {
        for (const std::string &entry : archive_list)
        {
            if (entry.empty())
            {
                return "the archive object path list has an empty entry";
            }
        }
        std::string err =
            CheckDisjointCloudPaths(archive_list, "archive object path");
        if (!err.empty())
        {
            return err;
        }
    }

    for (uint32_t group_id : hosted_group_ids)
    {
        if (group_id < start_log_group_id ||
            group_id - start_log_group_id >= group_count)
        {
            return "log group " + std::to_string(group_id) +
                   " is outside the deployment's " +
                   std::to_string(group_count) + " groups starting at " +
                   std::to_string(start_log_group_id);
        }
        const uint32_t idx = group_id - start_log_group_id;
        // A single entry is passed on exactly as configured.
        GroupCloudPaths group_paths;
        group_paths.location =
            per_group_locations ? location_list[idx] : locations;
        group_paths.archive_path =
            per_group_archives ? archive_list[idx] : archive_paths;
        paths->try_emplace(group_id, std::move(group_paths));
    }
    return "";
}
}  // namespace txlog
