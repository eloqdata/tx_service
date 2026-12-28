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
#include "eloq_store_config.h"

#include <sys/stat.h>

#include <algorithm>
#include <bit>
#include <cassert>
#include <cctype>
#include <cerrno>
#include <cstring>
#include <filesystem>
#include <iomanip>
#include <limits>
#include <regex>
#include <sstream>
#include <system_error>
#include <unordered_set>

#include "gflags/gflags.h"
#include "glog/logging.h"

namespace
{
/**
 * EloqStore's own defaults, for flags that must not differ from them. Defined
 * before the flags, which copy from it when the program starts.
 */
const ::eloqstore::KvOptions kEloqStoreDefaults{};
}  // namespace

DEFINE_uint32(eloq_store_worker_num, 1, "EloqStore server worker num.");

DEFINE_string(eloq_store_data_path_list,
              "",
              "EloqStore local store paths in format "
              "path1,path2,...[,pathN][:weight1,weight2,...,weightN]. "
              "Weights are optional.");
DEFINE_uint32(eloq_store_open_files_limit,
              400000,
              "EloqStore maximum open files.");
DEFINE_string(eloq_store_cloud_store_path,
              "",
              "EloqStore cloud store path (disable cloud store if empty)");
DEFINE_string(eloq_store_cloud_provider,
              "aws",
              "EloqStore cloud provider implementation.");
DEFINE_string(eloq_store_cloud_endpoint,
              "",
              "Optional override for the EloqStore cloud endpoint URL.");
DEFINE_string(eloq_store_cloud_region,
              "us-east-1",
              "EloqStore cloud provider region.");
DEFINE_string(eloq_store_cloud_access_key,
              "",
              "EloqStore cloud provider access key.");
DEFINE_string(eloq_store_cloud_secret_key,
              "",
              "EloqStore cloud provider secret key.");
DEFINE_bool(eloq_store_cloud_verify_ssl,
            false,
            "EloqStore cloud provider verify TLS certificates.");
DEFINE_uint32(eloq_store_data_page_restart_interval,
              16,
              "EloqStore data page restart interval.");
DEFINE_uint32(eloq_store_index_page_restart_interval,
              16,
              "EloqStore index page restart interval.");
DEFINE_uint32(eloq_store_init_page_count,
              1 << 15,
              "EloqStore initial page count.");
DEFINE_bool(eloq_store_skip_verify_checksum,
            false,
            "EloqStore skip verify checksum.");
DEFINE_string(eloq_store_buffer_pool_size,
              "128MB",
              "EloqStore index buffer pool size.");
DEFINE_string(eloq_store_root_meta_cache_size,
              "1GB",
              "EloqStore RootMeta mappings cache size (global).");
DEFINE_string(eloq_store_non_page_io_batch_size,
              "1MB",
              "EloqStore batch size for non-page direct IO in bytes.");
DEFINE_uint32(eloq_store_manifest_limit, 8 << 20, "EloqStore manifest limit.");
DEFINE_uint32(eloq_store_io_queue_size,
              4096,
              "EloqStore io queue size per shard.");
DEFINE_uint32(eloq_store_max_inflight_write,
              64 << 10,
              "EloqStore max inflight write.");
DEFINE_uint32(eloq_store_max_write_batch_pages,
              32,
              "Deprecated, has no effect: eloq_store_disk_rate_limit_iops "
              "paces the writes.");
DEFINE_uint64(eloq_store_disk_rate_limit_iops,
              kEloqStoreDefaults.disk_rate_limit_iops,
              "I/O operations per second that EloqStore sends to each disk; 0 "
              "for no limit. Every store path counts as a disk. Set it a "
              "little below what the disk can do, so that I/O waits in "
              "EloqStore, where reads go first, and not in the disk.");
DEFINE_uint64(eloq_store_disk_rate_limit_mbps,
              kEloqStoreDefaults.disk_rate_limit_mbps,
              "MB per second that EloqStore sends to each disk; 0 for no "
              "limit.");
DEFINE_uint32(eloq_store_rate_bg_ratio,
              kEloqStoreDefaults.rate_bg_ratio,
              "Percentage of the disk limits (1 to 99) for writes. Reads of "
              "clients get the rest, and what writes leave unused. Reads of "
              "compaction and garbage collection use what the reads of "
              "clients leave, and at least a tenth of the clients' share. "
              "Writes never get more than their share.");
DEFINE_uint64(eloq_store_disk_write_limit_mbps,
              kEloqStoreDefaults.disk_write_limit_mbps,
              "MB per second that EloqStore writes to each disk at most, "
              "instead of eloq_store_rate_bg_ratio; 0 for that percentage. "
              "For disks that hold up reads once more is written to them. "
              "What is over the limit waits in EloqStore.");
DEFINE_uint32(eloq_store_max_write_tasks_per_disk,
              1,
              "How many checkpoint batches, compactions and clean-ups each "
              "EloqStore worker runs for one disk at a time. The others wait "
              "in line, so that each has the worker's share of the disk for "
              "itself and ends early. 0 for no limit, which is the default "
              "with a cloud store or without any disk limit.");
DEFINE_bool(eloq_store_pace_checkpoints,
            true,
            "EloqStore spreads the writes of a checkpoint evenly over the "
            "time until the next one, as far as the disk limits allow. If off, "
            "a checkpoint writes as fast as they allow until it is done. Needs "
            "a disk limit.");
DEFINE_uint64(
    eloq_store_max_processing_time_us,
    20,
    "How many microseconds EloqStore spends in one go on checkpoint "
    "writes and garbage collection on a worker thread before other "
    "work of the thread gets its turn. It always finishes the step it "
    "is in. Reads are not limited. EloqStore's own flag "
    "max_processing_time_microseconds wins when it is set.");
DEFINE_uint32(eloq_store_rate_limit_burst_ms,
              kEloqStoreDefaults.rate_limit_burst_ms,
              "How many milliseconds' worth of the disk limits can be saved "
              "up while there is little I/O and then be used at once.");
DEFINE_string(eloq_store_rate_limit_io_unit,
              "4KB",
              "A write, or a read of several pages, counts as one operation "
              "per this many bytes; at least 4KB.");
DEFINE_uint32(eloq_store_max_inflight_io,
              kEloqStoreDefaults.max_inflight_io,
              "The most I/O commands that a shard has in the disk's queue at "
              "a time; 0 for no limit.");
DEFINE_uint32(eloq_store_coroutine_stack_size,
              32 * 1024,
              "EloqStore coroutine stack size.");
DEFINE_uint32(eloq_store_num_retained_archives,
              100,
              "EloqStore num retained archives.");
DEFINE_uint32(eloq_store_archive_interval_secs,
              0,
              "EloqStore archive interval secs.");
DEFINE_uint32(eloq_store_max_archive_tasks,
              256,
              "EloqStore max archive tasks.");
DEFINE_uint32(eloq_store_file_amplify_factor,
              2,
              "EloqStore file amplify factor.");
DEFINE_string(eloq_store_local_space_limit,
              "1TB",
              "EloqStore local space limit.");
DEFINE_uint32(eloq_store_reserve_space_ratio,
              100,
              "EloqStore reserve space ratio.");
DEFINE_bool(eloq_store_prewarm_cloud_cache,
            true,
            "EloqStore prewarm cloud cache during startup.");
DEFINE_uint32(eloq_store_prewarm_task_count,
              3,
              "EloqStore prewarm task count per shard.");
DEFINE_uint32(eloq_store_auto_reopen_pending_time_sec,
              10,
              "How long a read that needs newer data than EloqStore has waits "
              "before EloqStore reloads the partition, in seconds.");
DEFINE_bool(eloq_store_reuse_local_files,
            true,
            "EloqStore reuse local files in cloud mode");
DEFINE_uint32(eloq_store_data_page_size, 1 << 12, "EloqStore data page size.");
DEFINE_uint32(eloq_store_pages_per_file_shift,
              11,
              "EloqStore pages per file shift.");
DEFINE_uint32(eloq_store_overflow_pointers, 16, "EloqStore overflow pointers.");
DEFINE_bool(eloq_store_data_append_mode, true, "EloqStore data append mode.");
DEFINE_bool(eloq_store_kv_separation,
            false,
            "EloqStore keeps the values of partitions created from now on in "
            "files of their own, apart from the keys. Experimental; needs "
            "append mode.");
DEFINE_string(eloq_store_value_file_size,
              "8MB",
              "EloqStore size of a value file (eloq_store_kv_separation): a "
              "power of two times the data page size. Must not change once "
              "there is such data.");
DEFINE_bool(eloq_store_key_log,
            true,
            "EloqStore logs the changes to the key pages of such data "
            "(eloq_store_kv_separation), instead of writing the changed pages "
            "at every checkpoint. Has no effect without "
            "eloq_store_kv_separation. Saves little unless the page cache "
            "(eloq_store_buffer_pool_size) is several times as large as the "
            "key pages. May be turned on and off for existing data.");
DEFINE_string(eloq_store_key_log_limit,
              "0",
              "EloqStore size of a partition's log (eloq_store_key_log) above "
              "which its key pages are written; 0 for the size of the pages.");
DEFINE_uint32(eloq_store_max_compact_concurrency,
              1,
              "EloqStore maximum number of compaction rounds a shard runs at "
              "a time, for each disk if eloq_store_max_write_tasks_per_disk is "
              "set; 0 for no limit.");
DEFINE_uint32(eloq_store_max_compact_value_files,
              16,
              "EloqStore maximum number of value files a compaction round "
              "collects if key page changes are logged (eloq_store_key_log); "
              "0 for no limit. A partition's writes wait for its round.");
DEFINE_string(eloq_store_write_buffer_size,
              "256KB",
              "EloqStore append-mode write buffer size: writes go to the disk "
              "in chunks of this size. With large buffers there are few of "
              "them (eloq_store_write_buffer_ratio), and write tasks that "
              "find none free write single pages instead.");
DEFINE_double(
    eloq_store_write_buffer_ratio,
    0.05,
    "EloqStore ratio of buffer pool reserved for append-mode write buffers.");
DEFINE_bool(eloq_store_enable_compression,
            false,
            "EloqStore enable compression.");
DEFINE_uint32(eloq_store_max_cloud_concurrency,
              20,
              "EloqStore max request concurrency to object storage per core");
DEFINE_uint32(eloq_store_cloud_request_threads,
              1,
              "EloqStore cloud request thread number");
DEFINE_uint32(eloq_store_max_global_request_batch,
              1000,
              "EloqStore maximum number of requests processed in one global "
              "batch.");
DEFINE_uint32(eloq_store_max_write_concurrency,
              0,
              "EloqStore maximum number of concurrent write tasks per shard; "
              "0 keeps legacy unlimited behavior and is rewritten to "
              "max_cloud_concurrency in cloud mode.");
DEFINE_uint32(eloq_store_standby_max_concurrency,
              100,
              "EloqStore maximum number of concurrent standby rsync/ssh jobs.");
DEFINE_uint32(eloq_store_direct_io_buffer_pool_size,
              16,
              "EloqStore maximum number of cached DirectIO buffers per shard.");
DEFINE_bool(
    eloq_store_cloud_auto_credentials,
    true,
    "EloqStore automatically retrieves cloud credentials from the "
    "environment or instance metadata instead of explicit access/secret "
    "keys.");

namespace EloqDS
{
inline bool CheckCommandLineFlagIsDefault(const char *name)
{
    gflags::CommandLineFlagInfo flag_info;

    bool flag_found = gflags::GetCommandLineFlagInfo(name, &flag_info);
    // Make sure the flag is declared.
    assert(flag_found);
    (void) flag_found;

    // Return `true` if the flag has the default value and has not been set
    // explicitly from the cmdline or via SetCommandLineOption
    return flag_info.is_default;
}

inline bool is_number(const std::string &str)
{
    // regular expression for matching number format
    std::regex pattern("^[0-9]+$");
    return std::regex_match(str, pattern);
}

inline std::string_view remove_last_two(const std::string_view &str)
{
    if (str.length() <= 2)
    {
        return "";
    }
    return std::string_view(str.data(), str.size() - 2);
}

inline std::string_view get_last_two(const std::string_view &str)
{
    if (str.length() <= 2)
    {
        return "";
    }
    return std::string_view(str.data() + str.size() - 2, 2);
}

inline uint64_t unit_num(const std::string_view &unit_str)
{
    if (unit_str == "KB" || unit_str == "kb")
    {
        return 1024;
    }
    if (unit_str == "MB" || unit_str == "mb")
    {
        return 1024 * 1024L;
    }
    else if (unit_str == "GB" || unit_str == "gb")
    {
        return 1024 * 1024 * 1024L;
    }
    else if (unit_str == "TB" || unit_str == "tb")
    {
        return 1024 * 1024 * 1024 * 1024L;
    }

    return 1L;
}

inline bool ends_with(const std::string_view &str,
                      const std::string_view &suffix)
{
    if (str.size() < suffix.size())
    {
        return false;
    }
    if (str.compare(str.size() - suffix.size(), suffix.size(), suffix) != 0)
    {
        return false;
    }

    return true;
}

inline bool is_valid_size(const std::string_view &size_str_v)
{
    bool is_right_end =
        ends_with(size_str_v, "KB") || ends_with(size_str_v, "kb") ||
        ends_with(size_str_v, "MB") || ends_with(size_str_v, "mb") ||
        ends_with(size_str_v, "GB") || ends_with(size_str_v, "gb") ||
        ends_with(size_str_v, "TB") || ends_with(size_str_v, "tb");

    if (!is_right_end)
    {
        return false;
    }

    std::string num_str;
    num_str = remove_last_two(size_str_v);

    if (!is_number(num_str))
    {
        return false;
    }

    return true;
}

inline uint64_t parse_size(const std::string &size_str)
{
    std::string_view size_str_v(size_str);
    if (!is_valid_size(size_str_v))
    {
        LOG(FATAL) << "Invalid size format: " << size_str;
        return 0;
    }
    std::string_view unit_str = get_last_two(size_str_v);
    uint64_t unit = unit_num(unit_str);
    std::string_view num_str = remove_last_two(size_str_v);
    uint64_t num = std::stoull(std::string(num_str));
    return num * unit;
}

inline std::string HumanReadableBytes(uint64_t bytes)
{
    static constexpr const char *kSuffixes[] = {
        "B", "KB", "MB", "GB", "TB", "PB", "EB"};
    constexpr size_t suffix_count = sizeof(kSuffixes) / sizeof(kSuffixes[0]);
    double value = static_cast<double>(bytes);
    size_t index = 0;
    while (value >= 1024.0 && index + 1 < suffix_count)
    {
        value /= 1024.0;
        ++index;
    }
    std::ostringstream oss;
    oss << std::fixed
        << std::setprecision((value >= 10.0 || index == 0) ? 0 : 2) << value
        << kSuffixes[index];
    return oss.str();
}

inline std::filesystem::path ResolveExistingPath(
    const std::filesystem::path &raw_path)
{
    std::error_code ec;
    std::filesystem::path candidate = std::filesystem::absolute(raw_path, ec);
    if (ec)
    {
        candidate = raw_path;
    }
    while (!candidate.empty())
    {
        bool exists = std::filesystem::exists(candidate, ec);
        if (!ec && exists)
        {
            return candidate;
        }
        if (ec)
        {
            break;
        }
        std::filesystem::path parent = candidate.parent_path();
        if (parent == candidate)
        {
            break;
        }
        candidate = parent;
    }
    return {};
}

struct DiskCapacitySummary
{
    uint64_t total_capacity_bytes = 0;
    uint64_t usable_capacity_bytes = 0;
};

inline DiskCapacitySummary CalculateAutoLocalSpaceLimit(
    const std::vector<std::string> &storage_paths, double ratio)
{
    DiskCapacitySummary summary;
    std::unordered_set<dev_t> visited_devices;
    for (const auto &path_str : storage_paths)
    {
        if (path_str.empty())
        {
            continue;
        }
        std::filesystem::path requested_path(path_str);
        std::filesystem::path existing_path =
            ResolveExistingPath(requested_path);
        if (existing_path.empty())
        {
            LOG(WARNING) << "Unable to resolve path '" << path_str
                         << "' when calculating eloq_store_local_space_limit";
            continue;
        }
        struct stat path_stat
        {
        };
        if (::stat(existing_path.c_str(), &path_stat) != 0)
        {
            LOG(WARNING) << "stat failed for path '" << existing_path.string()
                         << "' when calculating eloq_store_local_space_limit: "
                         << std::strerror(errno);
            continue;
        }
        if (!visited_devices.emplace(path_stat.st_dev).second)
        {
            continue;
        }
        std::error_code ec;
        auto space_info = std::filesystem::space(existing_path, ec);
        if (ec)
        {
            LOG(WARNING) << "Failed to query filesystem space for path '"
                         << existing_path.string()
                         << "' when calculating eloq_store_local_space_limit: "
                         << ec.message();
            continue;
        }
        summary.total_capacity_bytes += space_info.capacity;
    }
    if (summary.total_capacity_bytes == 0 || ratio <= 0.0)
    {
        summary.usable_capacity_bytes = 0;
        return summary;
    }
    long double scaled_capacity =
        static_cast<long double>(summary.total_capacity_bytes) * ratio;
    if (scaled_capacity <= 0)
    {
        summary.usable_capacity_bytes = 0;
    }
    else if (scaled_capacity >=
             static_cast<long double>(std::numeric_limits<uint64_t>::max()))
    {
        summary.usable_capacity_bytes = std::numeric_limits<uint64_t>::max();
    }
    else
    {
        summary.usable_capacity_bytes = static_cast<uint64_t>(scaled_capacity);
    }
    return summary;
}

EloqStoreConfig::EloqStoreConfig(const INIReader &config_reader,
                                 const std::string_view base_data_path,
                                 uint32_t &node_memory_mb,
                                 uint32_t core_number,
                                 bool standalone)
{
    eloqstore_configs_.num_threads =
        !CheckCommandLineFlagIsDefault("eloq_store_worker_num")
            ? FLAGS_eloq_store_worker_num
            : config_reader.GetInteger("store",
                                       "eloq_store_worker_num",
                                       FLAGS_eloq_store_worker_num);
    eloqstore_configs_.num_threads =
        std::max(eloqstore_configs_.num_threads, uint16_t(1));

    std::string storage_path_list =
        !CheckCommandLineFlagIsDefault("eloq_store_data_path_list")
            ? FLAGS_eloq_store_data_path_list
            : config_reader.GetString("store",
                                      "eloq_store_data_path_list",
                                      FLAGS_eloq_store_data_path_list);
    if (storage_path_list.empty())
    {
        eloqstore_configs_.store_path.emplace_back()
            .append(base_data_path)
            .append("/eloqstore_data");
        if (!std::filesystem::exists(eloqstore_configs_.store_path.back()))
        {
            std::filesystem::create_directories(
                eloqstore_configs_.store_path.back());
        }
        storage_path_list = eloqstore_configs_.store_path.back();
        GFLAGS_NAMESPACE::SetCommandLineOption("eloq_store_data_path_list",
                                               storage_path_list.c_str());
    }
    if (!storage_path_list.empty())
    {
        std::string error_message;
        if (!::eloqstore::ParseStorePathListWithWeights(
                storage_path_list,
                eloqstore_configs_.store_path,
                eloqstore_configs_.store_path_weights,
                &error_message))
        {
            LOG(FATAL) << "Invalid eloq_store_data_path_list: "
                       << storage_path_list << ", error: " << error_message;
        }
        GFLAGS_NAMESPACE::SetCommandLineOption("eloq_store_data_path_list",
                                               storage_path_list.c_str());
    }

    eloqstore_configs_.fd_limit =
        !CheckCommandLineFlagIsDefault("eloq_store_open_files_limit")
            ? FLAGS_eloq_store_open_files_limit
            : config_reader.GetInteger("store",
                                       "eloq_store_open_files_limit",
                                       FLAGS_eloq_store_open_files_limit);

    eloqstore_configs_.cloud_store_path =
        !CheckCommandLineFlagIsDefault("eloq_store_cloud_store_path")
            ? FLAGS_eloq_store_cloud_store_path
            : config_reader.GetString("store",
                                      "eloq_store_cloud_store_path",
                                      FLAGS_eloq_store_cloud_store_path);
    eloqstore_configs_.cloud_provider =
        !CheckCommandLineFlagIsDefault("eloq_store_cloud_provider")
            ? FLAGS_eloq_store_cloud_provider
            : config_reader.GetString("store",
                                      "eloq_store_cloud_provider",
                                      FLAGS_eloq_store_cloud_provider);
    eloqstore_configs_.cloud_endpoint =
        !CheckCommandLineFlagIsDefault("eloq_store_cloud_endpoint")
            ? FLAGS_eloq_store_cloud_endpoint
            : config_reader.GetString("store",
                                      "eloq_store_cloud_endpoint",
                                      FLAGS_eloq_store_cloud_endpoint);
    eloqstore_configs_.cloud_region =
        !CheckCommandLineFlagIsDefault("eloq_store_cloud_region")
            ? FLAGS_eloq_store_cloud_region
            : config_reader.GetString("store",
                                      "eloq_store_cloud_region",
                                      FLAGS_eloq_store_cloud_region);
    eloqstore_configs_.cloud_access_key =
        !CheckCommandLineFlagIsDefault("eloq_store_cloud_access_key")
            ? FLAGS_eloq_store_cloud_access_key
            : config_reader.GetString("store",
                                      "eloq_store_cloud_access_key",
                                      FLAGS_eloq_store_cloud_access_key);
    eloqstore_configs_.cloud_secret_key =
        !CheckCommandLineFlagIsDefault("eloq_store_cloud_secret_key")
            ? FLAGS_eloq_store_cloud_secret_key
            : config_reader.GetString("store",
                                      "eloq_store_cloud_secret_key",
                                      FLAGS_eloq_store_cloud_secret_key);
    eloqstore_configs_.cloud_verify_ssl =
        !CheckCommandLineFlagIsDefault("eloq_store_cloud_verify_ssl")
            ? FLAGS_eloq_store_cloud_verify_ssl
            : config_reader.GetBoolean("store",
                                       "eloq_store_cloud_verify_ssl",
                                       FLAGS_eloq_store_cloud_verify_ssl);
    LOG_IF(INFO, !eloqstore_configs_.cloud_store_path.empty())
        << "EloqStore cloud store enabled";
    eloqstore_configs_.data_page_restart_interval =
        !CheckCommandLineFlagIsDefault("eloq_store_data_page_restart_interval")
            ? FLAGS_eloq_store_data_page_restart_interval
            : config_reader.GetInteger(
                  "store",
                  "eloq_store_data_page_restart_interval",
                  FLAGS_eloq_store_data_page_restart_interval);
    eloqstore_configs_.index_page_restart_interval =
        !CheckCommandLineFlagIsDefault("eloq_store_index_page_restart_interval")
            ? FLAGS_eloq_store_index_page_restart_interval
            : config_reader.GetInteger(
                  "store",
                  "eloq_store_index_page_restart_interval",
                  FLAGS_eloq_store_index_page_restart_interval);
    eloqstore_configs_.init_page_count =
        !CheckCommandLineFlagIsDefault("eloq_store_init_page_count")
            ? FLAGS_eloq_store_init_page_count
            : config_reader.GetInteger("store",
                                       "eloq_store_init_page_count",
                                       FLAGS_eloq_store_init_page_count);
    eloqstore_configs_.skip_verify_checksum =
        !CheckCommandLineFlagIsDefault("eloq_store_skip_verify_checksum")
            ? FLAGS_eloq_store_skip_verify_checksum
            : config_reader.GetBoolean("store",
                                       "eloq_store_skip_verify_checksum",
                                       FLAGS_eloq_store_skip_verify_checksum);
    std::string root_meta_cache_size_str;
    if (CheckCommandLineFlagIsDefault("eloq_store_root_meta_cache_size"))
    {
        if (config_reader.HasValue("store", "eloq_store_root_meta_cache_size"))
        {
            root_meta_cache_size_str =
                config_reader.GetString("store",
                                        "eloq_store_root_meta_cache_size",
                                        FLAGS_eloq_store_root_meta_cache_size);
        }
        else
        {
            root_meta_cache_size_str =
                std::to_string(node_memory_mb / 20) + "MB";
            LOG(INFO) << "config is automatically set: "
                      << "eloq_store_root_meta_cache_size="
                      << root_meta_cache_size_str
                      << ", available memory=" << node_memory_mb << "MB";
        }
    }
    else
    {
        root_meta_cache_size_str = FLAGS_eloq_store_root_meta_cache_size;
    }
    uint64_t root_meta_cache_size = parse_size(root_meta_cache_size_str);
    if (root_meta_cache_size / (1024 * 1024) > node_memory_mb)
    {
        LOG(FATAL) << "root meta cache size (" << root_meta_cache_size
                   << ") exceeds node memory mb";
    }
    node_memory_mb -= root_meta_cache_size / (1024 * 1024);
    eloqstore_configs_.root_meta_cache_size = root_meta_cache_size;
    std::string buffer_pool_size_str;
    if (CheckCommandLineFlagIsDefault("eloq_store_buffer_pool_size"))
    {
        if (config_reader.HasValue("store", "eloq_store_buffer_pool_size"))
        {
            buffer_pool_size_str =
                config_reader.GetString("store",
                                        "eloq_store_buffer_pool_size",
                                        FLAGS_eloq_store_buffer_pool_size);
        }
        else
        {
            buffer_pool_size_str =
                std::to_string(standalone ? node_memory_mb
                                          : node_memory_mb / 10 * 3) +
                "MB";
            LOG(INFO) << "config is automatically set: "
                      << "eloq_store_buffer_pool_size=" << buffer_pool_size_str
                      << ", available memory=" << node_memory_mb << "MB";
        }
    }
    else
    {
        buffer_pool_size_str = FLAGS_eloq_store_buffer_pool_size;
    }
    uint64_t buffer_pool_size = parse_size(buffer_pool_size_str);
    if (buffer_pool_size / (1024 * 1024) > node_memory_mb)
    {
        LOG(FATAL) << "buffer pool size (" << buffer_pool_size
                   << ") exceeds node memory mb";
    }
    node_memory_mb -= buffer_pool_size / (1024 * 1024);
    eloqstore_configs_.buffer_pool_size =
        buffer_pool_size / eloqstore_configs_.num_threads;

    std::string non_page_io_batch_size_str =
        !CheckCommandLineFlagIsDefault("eloq_store_non_page_io_batch_size")
            ? FLAGS_eloq_store_non_page_io_batch_size
            : config_reader.GetString("store",
                                      "eloq_store_non_page_io_batch_size",
                                      FLAGS_eloq_store_non_page_io_batch_size);
    if (!non_page_io_batch_size_str.empty())
    {
        eloqstore_configs_.non_page_io_batch_size =
            parse_size(non_page_io_batch_size_str);
    }

    eloqstore_configs_.manifest_limit =
        !CheckCommandLineFlagIsDefault("eloq_store_manifest_limit")
            ? FLAGS_eloq_store_manifest_limit
            : config_reader.GetInteger("store",
                                       "eloq_store_manifest_limit",
                                       FLAGS_eloq_store_manifest_limit);
    eloqstore_configs_.io_queue_size =
        !CheckCommandLineFlagIsDefault("eloq_store_io_queue_size")
            ? FLAGS_eloq_store_io_queue_size
            : config_reader.GetInteger("store",
                                       "eloq_store_io_queue_size",
                                       FLAGS_eloq_store_io_queue_size);
    eloqstore_configs_.io_queue_size /= eloqstore_configs_.num_threads;
    eloqstore_configs_.max_inflight_write =
        !CheckCommandLineFlagIsDefault("eloq_store_max_inflight_write")
            ? FLAGS_eloq_store_max_inflight_write
            : config_reader.GetInteger("store",
                                       "eloq_store_max_inflight_write",
                                       FLAGS_eloq_store_max_inflight_write);
    eloqstore_configs_.max_inflight_write /= eloqstore_configs_.num_threads;
    eloqstore_configs_.max_write_batch_pages =
        !CheckCommandLineFlagIsDefault("eloq_store_max_write_batch_pages")
            ? FLAGS_eloq_store_max_write_batch_pages
            : config_reader.GetInteger("store",
                                       "eloq_store_max_write_batch_pages",
                                       FLAGS_eloq_store_max_write_batch_pages);
    eloqstore_configs_.disk_rate_limit_iops =
        !CheckCommandLineFlagIsDefault("eloq_store_disk_rate_limit_iops")
            ? FLAGS_eloq_store_disk_rate_limit_iops
            : config_reader.GetInteger("store",
                                       "eloq_store_disk_rate_limit_iops",
                                       FLAGS_eloq_store_disk_rate_limit_iops);
    eloqstore_configs_.disk_rate_limit_mbps =
        !CheckCommandLineFlagIsDefault("eloq_store_disk_rate_limit_mbps")
            ? FLAGS_eloq_store_disk_rate_limit_mbps
            : config_reader.GetInteger("store",
                                       "eloq_store_disk_rate_limit_mbps",
                                       FLAGS_eloq_store_disk_rate_limit_mbps);
    eloqstore_configs_.rate_bg_ratio =
        !CheckCommandLineFlagIsDefault("eloq_store_rate_bg_ratio")
            ? FLAGS_eloq_store_rate_bg_ratio
            : config_reader.GetInteger("store",
                                       "eloq_store_rate_bg_ratio",
                                       FLAGS_eloq_store_rate_bg_ratio);
    eloqstore_configs_.disk_write_limit_mbps =
        !CheckCommandLineFlagIsDefault("eloq_store_disk_write_limit_mbps")
            ? FLAGS_eloq_store_disk_write_limit_mbps
            : config_reader.GetInteger("store",
                                       "eloq_store_disk_write_limit_mbps",
                                       FLAGS_eloq_store_disk_write_limit_mbps);
    pace_checkpoints_ =
        !CheckCommandLineFlagIsDefault("eloq_store_pace_checkpoints")
            ? FLAGS_eloq_store_pace_checkpoints
            : config_reader.GetBoolean("store",
                                       "eloq_store_pace_checkpoints",
                                       FLAGS_eloq_store_pace_checkpoints);
    const uint64_t max_processing_time_us =
        !CheckCommandLineFlagIsDefault("eloq_store_max_processing_time_us")
            ? FLAGS_eloq_store_max_processing_time_us
            : config_reader.GetInteger("store",
                                       "eloq_store_max_processing_time_us",
                                       FLAGS_eloq_store_max_processing_time_us);
    // EloqStore reads this limit from a flag of its own. Changing only the
    // flag's default keeps a value given on the command line.
    LOG_IF(ERROR,
           gflags::SetCommandLineOptionWithMode(
               "max_processing_time_microseconds",
               std::to_string(max_processing_time_us).c_str(),
               gflags::SET_FLAGS_DEFAULT)
               .empty())
        << "Failed to set EloqStore's max_processing_time_microseconds to "
        << max_processing_time_us;
    eloqstore_configs_.rate_limit_burst_ms =
        !CheckCommandLineFlagIsDefault("eloq_store_rate_limit_burst_ms")
            ? FLAGS_eloq_store_rate_limit_burst_ms
            : config_reader.GetInteger("store",
                                       "eloq_store_rate_limit_burst_ms",
                                       FLAGS_eloq_store_rate_limit_burst_ms);
    const std::string rate_limit_io_unit_str =
        !CheckCommandLineFlagIsDefault("eloq_store_rate_limit_io_unit")
            ? FLAGS_eloq_store_rate_limit_io_unit
            : config_reader.GetString("store",
                                      "eloq_store_rate_limit_io_unit",
                                      FLAGS_eloq_store_rate_limit_io_unit);
    eloqstore_configs_.rate_limit_io_unit =
        static_cast<uint32_t>(parse_size(rate_limit_io_unit_str));
    eloqstore_configs_.max_inflight_io =
        !CheckCommandLineFlagIsDefault("eloq_store_max_inflight_io")
            ? FLAGS_eloq_store_max_inflight_io
            : config_reader.GetInteger("store",
                                       "eloq_store_max_inflight_io",
                                       FLAGS_eloq_store_max_inflight_io);
    eloqstore_configs_.coroutine_stack_size =
        !CheckCommandLineFlagIsDefault("eloq_store_coroutine_stack_size")
            ? FLAGS_eloq_store_coroutine_stack_size
            : config_reader.GetInteger("store",
                                       "eloq_store_coroutine_stack_size",
                                       FLAGS_eloq_store_coroutine_stack_size);
    eloqstore_configs_.num_retained_archives =
        !CheckCommandLineFlagIsDefault("eloq_store_num_retained_archives")
            ? FLAGS_eloq_store_num_retained_archives
            : config_reader.GetInteger("store",
                                       "eloq_store_num_retained_archives",
                                       FLAGS_eloq_store_num_retained_archives);
    eloqstore_configs_.archive_interval_secs =
        !CheckCommandLineFlagIsDefault("eloq_store_archive_interval_secs")
            ? FLAGS_eloq_store_archive_interval_secs
            : config_reader.GetInteger("store",
                                       "eloq_store_archive_interval_secs",
                                       FLAGS_eloq_store_archive_interval_secs);
    eloqstore_configs_.max_archive_tasks =
        !CheckCommandLineFlagIsDefault("eloq_store_max_archive_tasks")
            ? FLAGS_eloq_store_max_archive_tasks
            : config_reader.GetInteger("store",
                                       "eloq_store_max_archive_tasks",
                                       FLAGS_eloq_store_max_archive_tasks);
    eloqstore_configs_.file_amplify_factor =
        !CheckCommandLineFlagIsDefault("eloq_store_file_amplify_factor")
            ? FLAGS_eloq_store_file_amplify_factor
            : config_reader.GetInteger("store",
                                       "eloq_store_file_amplify_factor",
                                       FLAGS_eloq_store_file_amplify_factor);
    uint64_t auto_local_space_limit = 0;
    std::string local_space_limit;
    if (!CheckCommandLineFlagIsDefault("eloq_store_local_space_limit"))
    {
        local_space_limit = FLAGS_eloq_store_local_space_limit;
    }
    else if (config_reader.HasValue("store", "eloq_store_local_space_limit"))
    {
        local_space_limit =
            config_reader.GetString("store",
                                    "eloq_store_local_space_limit",
                                    FLAGS_eloq_store_local_space_limit);
    }
    else
    {
        constexpr double kAutoLocalSpaceRatio = 0.8;
        DiskCapacitySummary disk_summary = CalculateAutoLocalSpaceLimit(
            eloqstore_configs_.store_path, kAutoLocalSpaceRatio);
        if (disk_summary.usable_capacity_bytes > 0)
        {
            auto_local_space_limit = disk_summary.usable_capacity_bytes;
            LOG(INFO) << "config is automatically set: "
                      << "eloq_store_local_space_limit="
                      << HumanReadableBytes(auto_local_space_limit) << " ("
                      << static_cast<int>(kAutoLocalSpaceRatio * 100)
                      << "% of total storage capacity "
                      << HumanReadableBytes(disk_summary.total_capacity_bytes)
                      << ")";
        }
        else
        {
            LOG(WARNING)
                << "Failed to derive eloq_store_local_space_limit from "
                << "eloq_store_data_path_list; falling back to default value "
                << FLAGS_eloq_store_local_space_limit;
            local_space_limit = FLAGS_eloq_store_local_space_limit;
        }
    }
    if (auto_local_space_limit > 0)
    {
        eloqstore_configs_.local_space_limit = auto_local_space_limit;
    }
    else
    {
        eloqstore_configs_.local_space_limit = parse_size(local_space_limit);
    }
    eloqstore_configs_.reserve_space_ratio =
        !CheckCommandLineFlagIsDefault("eloq_store_reserve_space_ratio")
            ? FLAGS_eloq_store_reserve_space_ratio
            : config_reader.GetInteger("store",
                                       "eloq_store_reserve_space_ratio",
                                       FLAGS_eloq_store_reserve_space_ratio);
    eloqstore_configs_.prewarm_cloud_cache =
        !CheckCommandLineFlagIsDefault("eloq_store_prewarm_cloud_cache")
            ? FLAGS_eloq_store_prewarm_cloud_cache
            : config_reader.GetBoolean("store",
                                       "eloq_store_prewarm_cloud_cache",
                                       FLAGS_eloq_store_prewarm_cloud_cache);
    eloqstore_configs_.prewarm_task_count =
        !CheckCommandLineFlagIsDefault("eloq_store_prewarm_task_count")
            ? FLAGS_eloq_store_prewarm_task_count
            : config_reader.GetInteger("store",
                                       "eloq_store_prewarm_task_count",
                                       FLAGS_eloq_store_prewarm_task_count);
    eloqstore_configs_.auto_reopen_pending_time_us =
        static_cast<uint64_t>(
            !CheckCommandLineFlagIsDefault(
                "eloq_store_auto_reopen_pending_time_sec")
                ? FLAGS_eloq_store_auto_reopen_pending_time_sec
                : config_reader.GetInteger(
                      "store",
                      "auto_reopen_pending_time_sec",
                      FLAGS_eloq_store_auto_reopen_pending_time_sec)) *
        1'000'000;
    eloqstore_configs_.allow_reuse_local_caches =
        !CheckCommandLineFlagIsDefault("eloq_store_reuse_local_files")
            ? FLAGS_eloq_store_reuse_local_files
            : config_reader.GetBoolean("store",
                                       "eloq_store_reuse_local_files",
                                       FLAGS_eloq_store_reuse_local_files);
    eloqstore_configs_.standby_master_addr.clear();
    eloqstore_configs_.enable_local_standby = false;
    eloqstore_configs_.data_page_size =
        !CheckCommandLineFlagIsDefault("eloq_store_data_page_size")
            ? FLAGS_eloq_store_data_page_size
            : config_reader.GetInteger("store",
                                       "eloq_store_data_page_size",
                                       FLAGS_eloq_store_data_page_size);
    eloqstore_configs_.pages_per_file_shift =
        !CheckCommandLineFlagIsDefault("eloq_store_pages_per_file_shift")
            ? FLAGS_eloq_store_pages_per_file_shift
            : config_reader.GetInteger("store",
                                       "eloq_store_pages_per_file_shift",
                                       FLAGS_eloq_store_pages_per_file_shift);
    eloqstore_configs_.overflow_pointers =
        !CheckCommandLineFlagIsDefault("eloq_store_overflow_pointers")
            ? FLAGS_eloq_store_overflow_pointers
            : config_reader.GetInteger("store",
                                       "eloq_store_overflow_pointers",
                                       FLAGS_eloq_store_overflow_pointers);
    eloqstore_configs_.data_append_mode =
        !CheckCommandLineFlagIsDefault("eloq_store_data_append_mode")
            ? FLAGS_eloq_store_data_append_mode
            : config_reader.GetBoolean("store",
                                       "eloq_store_data_append_mode",
                                       FLAGS_eloq_store_data_append_mode);
    eloqstore_configs_.kv_separation =
        !CheckCommandLineFlagIsDefault("eloq_store_kv_separation")
            ? FLAGS_eloq_store_kv_separation
            : config_reader.GetBoolean("store",
                                       "eloq_store_kv_separation",
                                       FLAGS_eloq_store_kv_separation);
    const std::string value_file_size_str =
        !CheckCommandLineFlagIsDefault("eloq_store_value_file_size")
            ? FLAGS_eloq_store_value_file_size
            : config_reader.GetString("store",
                                      "eloq_store_value_file_size",
                                      FLAGS_eloq_store_value_file_size);
    const uint64_t value_file_pages =
        parse_size(value_file_size_str) / eloqstore_configs_.data_page_size;
    if (!std::has_single_bit(value_file_pages) ||
        value_file_pages * eloqstore_configs_.data_page_size !=
            parse_size(value_file_size_str))
    {
        LOG(FATAL) << "eloq_store_value_file_size (" << value_file_size_str
                   << ") is not a power of two times the data page size ("
                   << eloqstore_configs_.data_page_size << ")";
    }
    eloqstore_configs_.value_pages_per_file_shift =
        std::countr_zero(value_file_pages);
    // On by default, but EloqStore refuses it without the separation.
    eloqstore_configs_.key_log =
        eloqstore_configs_.kv_separation &&
        (!CheckCommandLineFlagIsDefault("eloq_store_key_log")
             ? FLAGS_eloq_store_key_log
             : config_reader.GetBoolean(
                   "store", "eloq_store_key_log", FLAGS_eloq_store_key_log));
    const std::string key_log_limit_str =
        !CheckCommandLineFlagIsDefault("eloq_store_key_log_limit")
            ? FLAGS_eloq_store_key_log_limit
            : config_reader.GetString("store",
                                      "eloq_store_key_log_limit",
                                      FLAGS_eloq_store_key_log_limit);
    eloqstore_configs_.key_log_limit =
        key_log_limit_str == "0" ? 0 : parse_size(key_log_limit_str);
    LOG_IF(INFO, eloqstore_configs_.key_log)
        << "EloqStore logs key page changes; limit of a partition's log: "
        << (eloqstore_configs_.key_log_limit == 0 ? "size of its pages"
                                                  : key_log_limit_str);
    // Without a disk limit one task may not keep a disk busy, and with a cloud
    // store it mostly waits for uploads.
    const bool one_task_suffices =
        eloqstore_configs_.cloud_store_path.empty() &&
        (eloqstore_configs_.disk_rate_limit_iops != 0 ||
         eloqstore_configs_.disk_rate_limit_mbps != 0 ||
         eloqstore_configs_.disk_write_limit_mbps != 0);
    eloqstore_configs_.max_write_tasks_per_disk =
        !CheckCommandLineFlagIsDefault("eloq_store_max_write_tasks_per_disk")
            ? FLAGS_eloq_store_max_write_tasks_per_disk
            : config_reader.GetInteger(
                  "store",
                  "eloq_store_max_write_tasks_per_disk",
                  one_task_suffices ? FLAGS_eloq_store_max_write_tasks_per_disk
                                    : 0);
    eloqstore_configs_.max_compact_concurrency =
        !CheckCommandLineFlagIsDefault("eloq_store_max_compact_concurrency")
            ? FLAGS_eloq_store_max_compact_concurrency
            : config_reader.GetInteger(
                  "store",
                  "eloq_store_max_compact_concurrency",
                  FLAGS_eloq_store_max_compact_concurrency);
    eloqstore_configs_.max_compact_value_files =
        !CheckCommandLineFlagIsDefault("eloq_store_max_compact_value_files")
            ? FLAGS_eloq_store_max_compact_value_files
            : config_reader.GetInteger(
                  "store",
                  "eloq_store_max_compact_value_files",
                  FLAGS_eloq_store_max_compact_value_files);
    LOG_IF(INFO, eloqstore_configs_.kv_separation)
        << "EloqStore keeps keys and values apart in new partitions; value "
           "files of "
        << value_file_size_str;
    std::string write_buffer_size_str =
        !CheckCommandLineFlagIsDefault("eloq_store_write_buffer_size")
            ? FLAGS_eloq_store_write_buffer_size
            : config_reader.GetString("store",
                                      "eloq_store_write_buffer_size",
                                      FLAGS_eloq_store_write_buffer_size);
    eloqstore_configs_.write_buffer_size = parse_size(write_buffer_size_str);
    eloqstore_configs_.write_buffer_ratio =
        !CheckCommandLineFlagIsDefault("eloq_store_write_buffer_ratio")
            ? FLAGS_eloq_store_write_buffer_ratio
            : config_reader.GetReal("store",
                                    "eloq_store_write_buffer_ratio",
                                    FLAGS_eloq_store_write_buffer_ratio);
    eloqstore_configs_.enable_compression =
        !CheckCommandLineFlagIsDefault("eloq_store_enable_compression")
            ? FLAGS_eloq_store_enable_compression
            : config_reader.GetBoolean("store",
                                       "eloq_store_enable_compression",
                                       FLAGS_eloq_store_enable_compression);
    eloqstore_configs_.max_cloud_concurrency =
        !CheckCommandLineFlagIsDefault("eloq_store_max_cloud_concurrency")
            ? FLAGS_eloq_store_max_cloud_concurrency
            : config_reader.GetInteger("store",
                                       "eloq_store_max_cloud_concurrency",
                                       FLAGS_eloq_store_max_cloud_concurrency);
    eloqstore_configs_.cloud_request_threads =
        !CheckCommandLineFlagIsDefault("eloq_store_cloud_request_threads")
            ? FLAGS_eloq_store_cloud_request_threads
            : config_reader.GetInteger("store",
                                       "eloq_store_cloud_request_threads",
                                       FLAGS_eloq_store_cloud_request_threads);
    eloqstore_configs_.max_global_request_batch =
        !CheckCommandLineFlagIsDefault("eloq_store_max_global_request_batch")
            ? FLAGS_eloq_store_max_global_request_batch
            : config_reader.GetInteger(
                  "store",
                  "eloq_store_max_global_request_batch",
                  FLAGS_eloq_store_max_global_request_batch);
    eloqstore_configs_.max_write_concurrency =
        !CheckCommandLineFlagIsDefault("eloq_store_max_write_concurrency")
            ? FLAGS_eloq_store_max_write_concurrency
            : config_reader.GetInteger("store",
                                       "eloq_store_max_write_concurrency",
                                       FLAGS_eloq_store_max_write_concurrency);
    eloqstore_configs_.standby_max_concurrency =
        !CheckCommandLineFlagIsDefault("eloq_store_standby_max_concurrency")
            ? FLAGS_eloq_store_standby_max_concurrency
            : config_reader.GetInteger(
                  "store",
                  "eloq_store_standby_max_concurrency",
                  FLAGS_eloq_store_standby_max_concurrency);
    eloqstore_configs_.direct_io_buffer_pool_size =
        !CheckCommandLineFlagIsDefault("eloq_store_direct_io_buffer_pool_size")
            ? FLAGS_eloq_store_direct_io_buffer_pool_size
            : config_reader.GetInteger(
                  "store",
                  "eloq_store_direct_io_buffer_pool_size",
                  FLAGS_eloq_store_direct_io_buffer_pool_size);
    if (!eloqstore_configs_.cloud_store_path.empty())
    {
        if (CheckCommandLineFlagIsDefault("eloq_store_cloud_request_threads"))
        {
            if (config_reader.HasValue("store",
                                       "eloq_store_cloud_request_threads"))
            {
                eloqstore_configs_.cloud_request_threads =
                    config_reader.GetInteger(
                        "store", "eloq_store_cloud_request_threads", 0);
            }
            else
            {
                eloqstore_configs_.cloud_request_threads =
                    std::max<size_t>(1, core_number / 4);
            }
        }
        else
        {
            eloqstore_configs_.cloud_request_threads =
                FLAGS_eloq_store_cloud_request_threads;
        }
    }
    eloqstore_configs_.cloud_auto_credentials =
        !CheckCommandLineFlagIsDefault("eloq_store_cloud_auto_credentials")
            ? FLAGS_eloq_store_cloud_auto_credentials
            : config_reader.GetBoolean("store",
                                       "eloq_store_cloud_auto_credentials",
                                       FLAGS_eloq_store_cloud_auto_credentials);
}

}  // namespace EloqDS
