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

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>

#include "data_store.h"

namespace EloqDS
{

enum class DataStoreFactoryType
{
    ROCKSDB_FACTORY = 0,
    ROCKSDB_CLOUD_FACTORY = 2,
    ELOQSTORE_FACTORY = 3,
};

class DataStoreFactory
{
public:
    virtual ~DataStoreFactory() = default;

    virtual std::unique_ptr<DataStore> CreateDataStore(
        bool create_if_missing,
        uint32_t shard_id,
        DataStoreService *data_store_service,
        bool start_db = true,
        int64_t term = 0) = 0;

    /**
     * @brief Finds the largest leader term that a data shard's existing data
     * was written in. Changes nothing in the data.
     *
     * A store that puts terms in its files cannot be opened at a smaller one,
     * so whoever hands out terms starts from here: the data may come from an
     * earlier cluster, whose terms the present one does not know.
     *
     * @param shard_id The data shard.
     * @param[out] term The term; 0 when there is no data, or when the store
     * keeps no terms.
     * @return Whether the term could be read.
     */
    virtual bool LargestTerm(uint32_t shard_id, int64_t &term)
    {
        (void) shard_id;
        term = 0;
        return true;
    }

    virtual DataStoreFactoryType DataStoreType() const = 0;

    /**
     * @brief Get storage path for the data store
     * @return Storage path string, empty if not applicable
     */
    virtual std::string GetStoragePath() const = 0;

    /**
     * @brief Get S3 bucket name (with prefix) for constructing S3 URLs
     * @return S3 bucket name with prefix, empty if not applicable
     */
    virtual std::string GetS3BucketName() const = 0;

    /**
     * @brief Get S3 object path for constructing S3 URLs
     * @return S3 object path, empty if not applicable
     */
    virtual std::string GetS3ObjectPath() const = 0;

    /**
     * @brief Get S3 region
     * @return S3 region, empty if not applicable
     */
    virtual std::string GetS3Region() const = 0;

    /**
     * @brief Get S3 endpoint URL (for custom endpoints like MinIO)
     * @return S3 endpoint URL, empty if using default AWS endpoint
     */
    virtual std::string GetS3EndpointUrl() const = 0;

    /**
     * @brief Get AWS access key ID for S3 authentication
     * @return AWS access key ID, empty if not applicable or using default
     * credentials
     */
    virtual std::string GetAwsAccessKeyId() const = 0;

    /**
     * @brief Get AWS secret key for S3 authentication
     * @return AWS secret key, empty if not applicable or using default
     * credentials
     */
    virtual std::string GetAwsSecretKey() const = 0;

    /**
     * @brief Get SST file cache size limit in bytes
     * @return Cache size limit in bytes, 0 if not applicable
     */
    virtual uint64_t GetSstFileCacheSize() const = 0;

    /**
     * @brief Check if OSS URL configuration is being used (instead of legacy
     * config)
     * @return true if oss_url is configured, false otherwise
     */
    virtual bool IsOssUrlConfigured() const
    {
        return false;
    }

    /**
     * @brief Check if the data store is in cloud mode.
     * @return true if the data store is in cloud mode, false otherwise
     */
    virtual bool IsCloudMode() const = 0;

    /**
     * @brief Tells the data stores of this node that a checkpoint starts, so
     * that they can spread its writes over the time they may take. See
     * txservice::store::DataStoreHandler::BeginCheckpoint().
     * @param id Number of the checkpoint, larger than that of any before.
     * @param unsaved_keys Keys that the checkpoint has to write.
     * @param saved_keys Keys that were saved since the last call.
     * @param time How long the writes may take; 0 for as fast as possible.
     */
    virtual void BeginCheckpoint(uint64_t id,
                                 uint64_t unsaved_keys,
                                 uint64_t saved_keys,
                                 std::chrono::microseconds time)
    {
        (void) id;
        (void) unsaved_keys;
        (void) saved_keys;
        (void) time;
    }

    /**
     * @brief Gives a checkpoint that has started less time.
     * @param id The number of the last checkpoint.
     * @param time How long its writes may take, counted from its start.
     */
    virtual void SetCheckpointTime(uint64_t id, std::chrono::microseconds time)
    {
        (void) id;
        (void) time;
    }

    /**
     * @brief Tells that all checkpoints that have started are written.
     * @param id The number of the last one.
     */
    virtual void EndCheckpoint(uint64_t id)
    {
        (void) id;
    }

    /**
     * @brief Lets the data stores write as fast as possible until the next
     * checkpoint starts.
     */
    virtual void HurryCheckpoint()
    {
    }

    /**
     * @brief The disk that the data stores of this node keep a partition on.
     * What waits for one disk does not hold up what is written to another.
     * @param partition_id The partition.
     * @return A number for the disk; the same for all if that is not known.
     */
    virtual uint32_t DiskOfPartition(int32_t partition_id)
    {
        (void) partition_id;
        return 0;
    }
};

}  // namespace EloqDS
