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
 * @brief Whether this build's cloud backend uses an http(s) OSS URL's
 * endpoint.
 *
 * The S3 backend sends requests to it; the GCS backend ignores it and always
 * uses Google Cloud Storage, so there an endpoint does not tell two locations
 * apart.
 */
#if defined(LOG_STATE_TYPE_RKDB_GCS)
inline constexpr bool kCloudBackendUsesEndpoint = false;
#else
inline constexpr bool kCloudBackendUsesEndpoint = true;
#endif

/**
 * @brief Resolves an object path or OSS URL to where it puts objects.
 *
 * An OSS URL names its bucket and, for http(s), its endpoint: host and port,
 * case-blind, with the scheme's default port (80 for http, 443 for https)
 * the same as none. s3:// and gs:// both use the default endpoint of the
 * build's one cloud backend, so their scheme does not tell two of them apart:
 * s3://b/p and gs://b/p are the same objects.
 *
 * @param entry An object path, or an OSS URL when is_url.
 * @param is_url Whether entry is an OSS URL.
 * @param[out] location Receives where it puts objects.
 * @param uses_endpoint Whether the backend uses an http(s) endpoint
 * (kCloudBackendUsesEndpoint); without it the endpoint is ignored.
 * @return An error for an invalid OSS URL; empty on success.
 */
inline std::string ResolveCloudLocation(
    const std::string &entry,
    bool is_url,
    CloudLocation *location,
    bool uses_endpoint = kCloudBackendUsesEndpoint)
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
    if (uses_endpoint && scheme_end != std::string::npos)
    {
        endpoint = to_lower_copy(url.endpoint_url.substr(scheme_end + 3));
        const std::string default_port =
            url.protocol == "https" ? ":443" : ":80";
        if (endpoint.size() > default_port.size() &&
            endpoint.compare(endpoint.size() - default_port.size(),
                             default_port.size(),
                             default_port) == 0)
        {
            endpoint.resize(endpoint.size() - default_port.size());
        }
    }
    location->store = endpoint + "/" + url.bucket_name;
    location->path = NormalizeObjectPath(url.object_path);
    return "";
}

/**
 * @brief Whether one location holds the other's objects: the same endpoint
 * and bucket, and the inner path equal to or inside the outer one (the root
 * holds every path).
 *
 * @param outer The location that would list the objects.
 * @param inner The location whose objects it would list.
 * @return true if a listing of outer, which is recursive in object stores,
 * returns inner's objects.
 */
inline bool CloudLocationHolds(const CloudLocation &outer,
                               const CloudLocation &inner)
{
    return outer.store == inner.store &&
           (outer.path.empty() || inner.path == outer.path ||
            inner.path.compare(0, outer.path.size() + 1, outer.path + "/") ==
                0);
}

/**
 * @brief Whether two locations share objects either way.
 *
 * @param a One location.
 * @param b The other.
 * @return true if either holds the other's objects.
 */
inline bool CloudLocationsOverlap(const CloudLocation &a,
                                  const CloudLocation &b)
{
    return CloudLocationHolds(a, b) || CloudLocationHolds(b, a);
}

/** @brief One location a configuration gives a log group, for checking. */
struct NamedCloudLocation
{
    std::string label;    ///< How the configuration names it, for messages.
    CloudLocation where;  ///< Where it puts objects.
    size_t group;         ///< Index of the log group it belongs to.
    bool archive;         ///< Whether it is the group's archive path.
};

/**
 * @brief Checks that the log groups' live and archive locations cannot touch
 * each other's objects.
 *
 * Object-store listings are recursive, and a group's archive purger deletes
 * every object under its archive path whose name starts with a timestamp and
 * an underscore; a live DB under it, e.g. "archives/1_g1/000123.sst", would
 * be deleted. So locations of different groups may not overlap at all, and a
 * group's archive path may not equal or hold its own live path. A group's
 * live path may hold its own archive path: an attached server's DB has
 * always sat at its bucket's root, next to its archive path.
 *
 * @param named Every live and archive location of the configuration,
 * archive defaults included.
 * @return An error naming two clashing locations; empty if none clash.
 */
inline std::string CheckCloudLocations(
    const std::vector<NamedCloudLocation> &named)
{
    for (size_t i = 0; i < named.size(); ++i)
    {
        for (size_t j = i + 1; j < named.size(); ++j)
        {
            const NamedCloudLocation &a = named[i];
            const NamedCloudLocation &b = named[j];
            if (a.group != b.group)
            {
                if (CloudLocationsOverlap(a.where, b.where))
                {
                    return a.label + " and " + b.label +
                           ", of different log groups, name the same "
                           "objects or one lies inside the other; every log "
                           "group needs paths of its own";
                }
            }
            else if (a.archive != b.archive)
            {
                const NamedCloudLocation &archive = a.archive ? a : b;
                const NamedCloudLocation &live = a.archive ? b : a;
                if (CloudLocationHolds(archive.where, live.where))
                {
                    return archive.label + " holds " + live.label +
                           " of the same log group; its archive purger would "
                           "delete the live files";
                }
            }
        }
    }
    return "";
}

/**
 * @brief Picks the object path and archive path of each group a node hosts.
 *
 * Rules, for the location (OSS URL if set, else object path) and the archive
 * path alike (entries are trimmed of surrounding blanks and used trimmed):
 * - one entry: every hosted group uses it, which is valid only when the node
 *   hosts one group (an empty archive path disables archiving and may be
 *   shared);
 * - a list: it must have one entry per log group of the deployment, entry i
 *   for group start_log_group_id + i, the same list on every node.
 * The live and archive locations, archive defaults included, must not touch
 * each other's objects (CheckCloudLocations); a group's archive path lives in
 * the bucket of its location.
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
 * @param uses_endpoint Whether the backend uses an http(s) endpoint
 * (kCloudBackendUsesEndpoint).
 * @return An error message; empty on success.
 */
inline std::string ResolveGroupCloudPaths(
    const std::string &locations,
    bool locations_are_urls,
    const std::string &archive_paths,
    uint32_t start_log_group_id,
    uint32_t group_count,
    const std::vector<uint32_t> &hosted_group_ids,
    std::unordered_map<uint32_t, GroupCloudPaths> *paths,
    bool uses_endpoint = kCloudBackendUsesEndpoint)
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
    // A single location belongs to the one group this node hosts.
    size_t single_group = 0;
    if (!per_group_locations && hosted_group_ids.size() == 1 &&
        hosted_group_ids[0] >= start_log_group_id &&
        hosted_group_ids[0] - start_log_group_id < group_count)
    {
        single_group = hosted_group_ids[0] - start_log_group_id;
    }
    const std::string location_kind =
        locations_are_urls ? "OSS URL" : "object path";

    // Every live and archive location this configuration names. The caller
    // has filled in the default archive paths, so they are checked too.
    std::vector<NamedCloudLocation> named;
    std::vector<CloudLocation> location_ids(location_list.size());
    for (size_t i = 0; i < location_list.size(); ++i)
    {
        if (per_group_locations && location_list[i].empty())
        {
            return "the object path (or OSS URL) list has an empty entry";
        }
        std::string err = ResolveCloudLocation(location_list[i],
                                               locations_are_urls,
                                               &location_ids[i],
                                               uses_endpoint);
        if (!err.empty())
        {
            return "the OSS URL " + err;
        }
        named.push_back({location_kind + " \"" + location_list[i] + "\"",
                         location_ids[i],
                         per_group_locations ? i : single_group,
                         false});
    }
    for (size_t i = 0; i < archive_list.size(); ++i)
    {
        if (per_group_archives && archive_list[i].empty())
        {
            return "the archive object path list has an empty entry";
        }
        if (archive_list[i].empty())
        {
            continue;  // archiving disabled
        }
        CloudLocation where;
        where.store = location_ids[per_group_locations ? i : 0].store;
        where.path = NormalizeObjectPath(archive_list[i]);
        named.push_back({"archive path \"" + archive_list[i] + "\"",
                         where,
                         per_group_archives ? i : single_group,
                         true});
    }
    std::string err = CheckCloudLocations(named);
    if (!err.empty())
    {
        return err;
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
        // Every entry is passed on as validated, without surrounding blanks;
        // a single entry is the list's only one.
        GroupCloudPaths group_paths;
        group_paths.location = location_list[per_group_locations ? idx : 0];
        group_paths.archive_path = archive_list[per_group_archives ? idx : 0];
        paths->try_emplace(group_id, std::move(group_paths));
    }
    return "";
}
}  // namespace txlog
