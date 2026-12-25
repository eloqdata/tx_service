/**
 * @file BucketMapping-Test.cpp
 * @brief The bucket decides a key's core and its data store partition, for the
 * bucket count of this build (ELOQ_BUCKET_COUNT) and any number of cores.
 */
#include <catch2/catch_test_macros.hpp>
#include <cstddef>
#include <cstdint>
#include <vector>

#include "sharder.h"
#include "type.h"

namespace
{
using txservice::Sharder;
using txservice::total_hash_partitions;
using txservice::total_range_buckets;

/** The number of Redis slots; a key's slot is the low bits of its hash. */
constexpr uint32_t kSlots = 16384;
}  // namespace

TEST_CASE("a bucket is one partition and holds whole slots", "[bucket]")
{
    std::vector<uint32_t> slots(total_range_buckets, 0);
    // Key hashes have 16 bits.
    for (uint32_t hash = 0; hash <= UINT16_MAX; ++hash)
    {
        const uint16_t bucket = Sharder::MapKeyHashToBucketId(hash);
        REQUIRE(bucket < total_range_buckets);
        REQUIRE(bucket == Sharder::MapKeyHashToBucketId(hash % kSlots));
        const int32_t partition = Sharder::MapKeyHashToHashPartitionId(hash);
        REQUIRE(partition == Sharder::MapBucketIdToHashPartitionId(bucket));
        REQUIRE(Sharder::MapHashPartitionIdToBucketId(partition) == bucket);
        slots[bucket] += hash < kSlots ? 1 : 0;
    }
    for (uint32_t count : slots)
    {
        REQUIRE(count == kSlots / total_range_buckets);
    }
}

TEST_CASE("a core's keys are in the partitions its checkpoint writes",
          "[bucket]")
{
    // DataSyncForHashPartition: core c writes partitions c, c + cores, ...
    for (size_t cores = 1; cores <= 64; ++cores)
    {
        for (uint32_t hash = 0; hash < kSlots; ++hash)
        {
            const size_t core = Sharder::MapKeyHashToBucketId(hash) % cores;
            const size_t partition =
                Sharder::MapKeyHashToHashPartitionId(hash) %
                total_hash_partitions;
            REQUIRE(partition % cores == core);
        }
    }
}
