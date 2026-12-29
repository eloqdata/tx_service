#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "eloq_data_store_service/data_store_factory.h"
#include "mem_data_store.h"

namespace EloqDS
{
/**
 * @brief What the data stores of this process were told about checkpoints.
 */
struct CheckpointCalls
{
    /** One call of BeginCheckpoint(). */
    struct Begun
    {
        uint64_t id_{0};
        uint64_t unsaved_keys_{0};
        uint64_t saved_keys_{0};
        std::chrono::microseconds time_{0};
    };

    std::vector<Begun> begun_;
    std::vector<Begun> set_times_;  ///< Calls of SetCheckpointTime().
    uint64_t ended_{0};             ///< The last id given to EndCheckpoint().
    size_t hurried_{0};             ///< Calls of HurryCheckpoint().
};

class MemDataStoreFactory : public DataStoreFactory
{
public:
    /**
     * @brief The calls so far, of all factories together.
     * @return A copy.
     */
    static CheckpointCalls Calls()
    {
        std::lock_guard<std::mutex> lk(calls_mux_);
        return calls_;
    }

    void BeginCheckpoint(uint64_t id,
                         uint64_t unsaved_keys,
                         uint64_t saved_keys,
                         std::chrono::microseconds time) override
    {
        std::lock_guard<std::mutex> lk(calls_mux_);
        calls_.begun_.push_back({id, unsaved_keys, saved_keys, time});
    }

    void SetCheckpointTime(uint64_t id, std::chrono::microseconds time) override
    {
        std::lock_guard<std::mutex> lk(calls_mux_);
        calls_.set_times_.push_back({id, 0, 0, time});
    }

    void EndCheckpoint(uint64_t id) override
    {
        std::lock_guard<std::mutex> lk(calls_mux_);
        calls_.ended_ = id;
    }

    void HurryCheckpoint() override
    {
        std::lock_guard<std::mutex> lk(calls_mux_);
        ++calls_.hurried_;
    }

    explicit MemDataStoreFactory(bool fail_flush_data = false)
        : fail_flush_data_(fail_flush_data)
    {
    }

    std::unique_ptr<DataStore> CreateDataStore(
        bool /*create_if_missing*/,
        uint32_t shard_id,
        DataStoreService *data_store_service,
        bool start_db = true,
        int64_t term = 0) override
    {
        auto ds = std::make_unique<MemDataStore>(
            shard_id, data_store_service, fail_flush_data_);
        // Surface startup failures immediately (mirrors
        // RocksDBDataStoreFactory) instead of returning a half-initialized
        // store that fails later in request paths.
        if (!ds->Initialize())
        {
            return nullptr;
        }
        if (start_db)
        {
#ifdef DATA_STORE_TYPE_ELOQDSS_ELOQSTORE
            if (!ds->StartDB(term, shard_id))
            {
                return nullptr;
            }
#else
            if (!ds->StartDB(term))
            {
                return nullptr;
            }
#endif
        }
        return ds;
    }

    DataStoreFactoryType DataStoreType() const override
    {
        // This in-memory factory reports ROCKSDB_FACTORY because the only
        // consumers branch on `!= ELOQSTORE_FACTORY` (a few FlushData /
        // range-persist gates in data_store_service_client.cpp); those paths
        // are no-ops or unused for MemDataStore, so any non-ELOQSTORE value
        // works. A dedicated enumerator would be cleaner but requires changing
        // the production DataStoreFactoryType; left as a follow-up.
        return DataStoreFactoryType::ROCKSDB_FACTORY;
    }

    std::string GetStoragePath() const override
    {
        return "";
    }
    std::string GetS3BucketName() const override
    {
        return "";
    }
    std::string GetS3ObjectPath() const override
    {
        return "";
    }
    std::string GetS3Region() const override
    {
        return "";
    }
    std::string GetS3EndpointUrl() const override
    {
        return "";
    }
    std::string GetAwsAccessKeyId() const override
    {
        return "";
    }
    std::string GetAwsSecretKey() const override
    {
        return "";
    }
    uint64_t GetSstFileCacheSize() const override
    {
        return 0;
    }
    bool IsCloudMode() const override
    {
        return false;
    }

private:
    static inline std::mutex calls_mux_;   ///< Guards calls_.
    static inline CheckpointCalls calls_;  ///< See Calls().
    const bool fail_flush_data_{false};
};
}  // namespace EloqDS
