#pragma once

#include "log_utils.h"

#if defined(LOG_STATE_TYPE_RKDB_CLOUD)
#include <string>

#include "log_group_cloud_paths.h"
#include "rocksdb/cloud/cloud_file_system.h"

namespace txlog
{
/**
 * @brief Validates a comma-separated list of OSS URLs, one per log group.
 *
 * Each group's log state parses its own URL when it opens; this checks them
 * all up front and gives their object paths, from which the default archive
 * paths are derived.
 *
 * @param oss_urls One URL or a comma-separated list.
 * @param[out] object_paths The URLs' object paths, comma-separated, in order.
 * @return An error naming the first invalid URL; empty on success.
 */
inline std::string ObjectPathsOfOssUrls(const std::string &oss_urls,
                                        std::string *object_paths)
{
    object_paths->clear();
    for (const std::string &url : SplitCloudPathList(oss_urls))
    {
        S3UrlComponents components = ParseS3Url(url);
        if (!components.is_valid)
        {
            return "\"" + url + "\": " + components.error_message;
        }
        if (!object_paths->empty())
        {
            object_paths->push_back(',');
        }
        object_paths->append(components.object_path);
    }
    return "";
}

struct RocksDBCloudConfig
{
    RocksDBCloudConfig() = default;

    std::string aws_access_key_id_{""};
    std::string aws_secret_key_{""};
    std::string bucket_name_{""};
    std::string bucket_prefix_{""};
    std::string object_path_{""};
    std::string region_{""};
    std::string endpoint_url_{""};
    std::string oss_url_{""};  // Object Storage Service URL-based configuration
                               // (supports s3://, gs://, http://, https://)
    uint64_t sst_file_cache_size_;
    int sst_file_cache_num_shard_bits_{5};
    uint32_t db_ready_timeout_us_;
    uint32_t db_file_deletion_delay_;
    uint32_t log_retention_days_;
    uint32_t log_purger_starting_hour_;
    uint32_t log_purger_starting_minute_;
    uint32_t log_purger_starting_second_;

    // Archive configuration - uses same bucket as active data, different object
    // path
    std::string archive_object_path_{
        ""};  // Defaults to object_path_ + "_archives"
    uint32_t archive_move_interval_seconds_{600};  // Default: 10 minutes

    // Returns true if OSS URL configuration is being used
    bool IsOssUrlConfigured() const
    {
        return !oss_url_.empty();
    }
};

inline rocksdb::Status NewCloudFileSystem(
    const rocksdb::CloudFileSystemOptions &cfs_options,
    rocksdb::CloudFileSystem **cfs)
{
#if defined(LOG_STATE_TYPE_RKDB_S3)
    // AWS s3 file system
    auto status = rocksdb::CloudFileSystemEnv::NewAwsFileSystem(
        rocksdb::FileSystem::Default(), cfs_options, nullptr, cfs);
#elif defined(LOG_STATE_TYPE_RKDB_GCS)
    // Google cloud storage file system
    auto status = rocksdb::CloudFileSystemEnv::NewGcpFileSystem(
        rocksdb::FileSystem::Default(), cfs_options, nullptr, cfs);
#else
    auto status = rocksdb::Status::InvalidArgument(
        "No cloud backend selected: define LOG_STATE_TYPE_RKDB_S3 or "
        "LOG_STATE_TYPE_RKDB_GCS");
#endif
    return status;
};

}  // namespace txlog
#endif
