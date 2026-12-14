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
 * Two entries name the same objects when they resolve to the same endpoint,
 * bucket and object path, however they are spelled (CloudLocation).
 *
 * Kept free of RocksDB headers so the rules can be tested in every build.
 */
#pragma once

#include <algorithm>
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

/** @brief The parts of an OSS URL (ParseS3Url). */
struct S3UrlComponents
{
    std::string protocol;  // "s3", "gs", "http", "https"
    std::string bucket_name;
    std::string object_path;
    std::string endpoint_url;  // derived from http/https URLs
    bool is_valid{false};
    std::string error_message;
};

/**
 * @brief Lower-cases a string.
 * @param s The string.
 * @return It in lower case.
 */
inline std::string to_lower_copy(std::string s)
{
    std::transform(s.begin(),
                   s.end(),
                   s.begin(),
                   [](unsigned char c) { return std::tolower(c); });
    return s;
}

// Parse OSS URL in format:
//   s3://{bucket_name}/{object_path}
//   gs://{bucket_name}/{object_path}
//   http://{host}:{port}/{bucket_name}/{object_path}
//   https://{host}:{port}/{bucket_name}/{object_path}
// Examples:
//   s3://my-bucket/my-path
//   gs://my-bucket/my-path
//   http://localhost:9000/my-bucket/my-path
//   https://s3.amazonaws.com/my-bucket/my-path
inline S3UrlComponents ParseS3Url(const std::string &s3_url)
{
    S3UrlComponents result;

    if (s3_url.empty())
    {
        result.error_message = "OSS URL is empty";
        return result;
    }

    // Find protocol separator
    size_t protocol_end = s3_url.find("://");
    if (protocol_end == std::string::npos)
    {
        result.error_message =
            "Invalid OSS URL format: missing '://' separator";
        return result;
    }

    result.protocol = to_lower_copy(s3_url.substr(0, protocol_end));

    // Validate protocol
    if (result.protocol != "s3" && result.protocol != "gs" &&
        result.protocol != "http" && result.protocol != "https")
    {
        result.error_message = "Invalid protocol '" + result.protocol +
                               "'. Must be one of: s3, gs, http, https";
        return result;
    }

    // Extract the part after protocol
    size_t path_start = protocol_end + 3;  // Skip "://"
    if (path_start >= s3_url.length())
    {
        result.error_message =
            "Invalid OSS URL format: no content after protocol";
        return result;
    }

    std::string remaining = s3_url.substr(path_start);

    // For http/https, extract the endpoint (host:port) and then the bucket/path
    // Format: http(s)://{host}:{port}/{bucket_name}/{object_path}
    if (result.protocol == "http" || result.protocol == "https")
    {
        // Find the first slash after the host:port
        size_t first_slash = remaining.find('/');
        if (first_slash == std::string::npos)
        {
            result.error_message =
                "Invalid OSS URL format: missing bucket and object path";
            return result;
        }

        // Store the full endpoint URL including protocol
        result.endpoint_url =
            result.protocol + "://" + remaining.substr(0, first_slash);
        remaining = remaining.substr(first_slash + 1);
    }

    // Now extract bucket_name and object_path from remaining
    // Format: {bucket_name}/{object_path}
    size_t first_slash = remaining.find('/');
    if (first_slash == std::string::npos)
    {
        result.error_message =
            "Invalid OSS URL format: missing object path (format: "
            "{bucket_name}/{object_path})";
        return result;
    }

    result.bucket_name = remaining.substr(0, first_slash);
    result.object_path = remaining.substr(first_slash + 1);

    if (result.bucket_name.empty())
    {
        result.error_message = "Bucket name cannot be empty";
        return result;
    }

    if (result.object_path.empty())
    {
        result.error_message = "Object path cannot be empty";
        return result;
    }

    result.is_valid = true;
    return result;
}

/**
 * @brief An object path without the slashes that change nothing.
 *
 * Object stores and their SDKs read "a//b" as "a/b" and drop leading and
 * trailing slashes, so "/a/", "a" and "a//" name the same objects.
 *
 * @param path An object path as configured.
 * @return The path with runs of slashes collapsed and no leading or trailing
 * slash; empty for the bucket's root.
 */
inline std::string NormalizeObjectPath(const std::string &path)
{
    std::string normal;
    for (char c : path)
    {
        if (c == '/' && (normal.empty() || normal.back() == '/'))
        {
            continue;
        }
        normal.push_back(c);
    }
    if (!normal.empty() && normal.back() == '/')
    {
        normal.pop_back();
    }
    return normal;
}

/**
 * @brief Where an object path or OSS URL puts a log group's objects.
 *
 * The log state stores a group's DB at an endpoint, in a bucket, under an
 * object path; two entries that agree on all three name the same objects.
 */
struct CloudLocation
{
    /**
     * The endpoint and bucket. Empty for an object path, which lives in the
     * bucket the bucket settings name, the same for every group.
     */
    std::string store;
    std::string path;  ///< NormalizeObjectPath form; empty is the root.
};

/**
 * @brief Resolves an object path or OSS URL to where it puts objects.
 *
 * An OSS URL names its bucket and, for http(s), its endpoint (host and port,
 * whose case does not matter). s3:// and gs:// both use the default endpoint
 * of the build's one cloud backend, so their scheme does not tell two of them
 * apart: s3://b/p and gs://b/p are the same objects.
 *
 * @param entry An object path, or an OSS URL when is_url.
 * @param is_url Whether entry is an OSS URL.
 * @param[out] location Receives where it puts objects.
 * @return An error for an invalid OSS URL; empty on success.
 */
inline std::string ResolveCloudLocation(const std::string &entry,
                                        bool is_url,
                                        CloudLocation *location)
{
    if (!is_url)
    {
        location->store.clear();
        location->path = NormalizeObjectPath(entry);
        return "";
    }
    const S3UrlComponents url = ParseS3Url(entry);
    if (!url.is_valid)
    {
        return "\"" + entry + "\": " + url.error_message;
    }
    std::string endpoint;
    const size_t scheme_end = url.endpoint_url.find("://");
    if (scheme_end != std::string::npos)
    {
        endpoint = to_lower_copy(url.endpoint_url.substr(scheme_end + 3));
    }
    location->store = endpoint + "/" + url.bucket_name;
    location->path = NormalizeObjectPath(url.object_path);
    return "";
}

/**
 * @brief Whether two locations share objects: the same endpoint and bucket,
 * and one path equal to or inside the other (the root holds every path).
 *
 * @param a One location.
 * @param b The other.
 * @return true if a DB at one would list, and could purge, the other's
 * objects; object-store listings are recursive.
 */
inline bool CloudLocationsOverlap(const CloudLocation &a,
                                  const CloudLocation &b)
{
    if (a.store != b.store)
    {
        return false;
    }
    auto holds = [](const std::string &outer, const std::string &inner)
    {
        return outer.empty() || inner == outer ||
               inner.compare(0, outer.size() + 1, outer + "/") == 0;
    };
    return holds(a.path, b.path) || holds(b.path, a.path);
}

/**
 * @brief Checks that no two groups' locations share objects.
 *
 * @param entries The entries as configured, one per group, for the message.
 * @param locations Where each entry puts objects, in the same order.
 * @param what Name of the setting, for the error message.
 * @return An error message; empty when no two locations overlap.
 */
inline std::string CheckDisjointCloudPaths(
    const std::vector<std::string> &entries,
    const std::vector<CloudLocation> &locations,
    const std::string &what)
{
    for (size_t i = 0; i < locations.size(); ++i)
    {
        for (size_t j = i + 1; j < locations.size(); ++j)
        {
            if (CloudLocationsOverlap(locations[i], locations[j]))
            {
                return what + " entries \"" + entries[i] + "\" and \"" +
                       entries[j] +
                       "\" name the same objects or one lies inside the "
                       "other; every log group needs its own path";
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
 *   for group start_log_group_id + i, the same list on every node; no two
 *   entries may share objects (CloudLocationsOverlap). A group's archive path
 *   lives in the bucket of its location.
 * An archive path list goes with a location list: per-group locations with one
 * shared non-empty archive path would mix the groups' archives.
 *
 * @param locations The object path or OSS URL setting: one entry or a list.
 * @param locations_are_urls Whether locations are OSS URLs.
 * @param archive_paths The archive path setting: one entry or a list.
 * @param start_log_group_id Id of the deployment's first log group.
 * @param group_count Number of log groups in the deployment.
 * @param hosted_group_ids The groups with a replica on this node.
 * @param[out] paths Receives the paths of each hosted group.
 * @return An error message; empty on success.
 */
inline std::string ResolveGroupCloudPaths(
    const std::string &locations,
    bool locations_are_urls,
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
    // Where each location entry puts objects; a single entry serves every
    // group's archive path as its bucket.
    std::vector<CloudLocation> location_ids(location_list.size());
    for (size_t i = 0; i < location_list.size(); ++i)
    {
        if (per_group_locations && location_list[i].empty())
        {
            return "the object path (or OSS URL) list has an empty entry";
        }
        if (per_group_locations || per_group_archives)
        {
            std::string err = ResolveCloudLocation(
                location_list[i], locations_are_urls, &location_ids[i]);
            if (!err.empty())
            {
                return "the OSS URL " + err;
            }
        }
    }
    if (per_group_locations)
    {
        std::string err = CheckDisjointCloudPaths(
            location_list, location_ids, "object path (or OSS URL)");
        if (!err.empty())
        {
            return err;
        }
    }
    if (per_group_archives)
    {
        std::vector<CloudLocation> archive_ids(archive_list.size());
        for (size_t i = 0; i < archive_list.size(); ++i)
        {
            if (archive_list[i].empty())
            {
                return "the archive object path list has an empty entry";
            }
            archive_ids[i].store =
                location_ids[per_group_locations ? i : 0].store;
            archive_ids[i].path = NormalizeObjectPath(archive_list[i]);
        }
        std::string err = CheckDisjointCloudPaths(
            archive_list, archive_ids, "archive object path");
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
