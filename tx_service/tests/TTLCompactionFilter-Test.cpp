/**
 *    Copyright (C) 2026 EloqData Inc.
 *
 *    This program is free software: you can redistribute it and/or modify
 *    it under either of the following two licenses:
 *    1. GNU Affero General Public License, version 3, as published by the Free
 *    Software Foundation.
 *    2. GNU General Public License as published by the Free Software
 *    Foundation; version 2 of the License.
 *
 *    This program is distributed in the hope that it will be useful,
 *    but WITHOUT ANY WARRANTY; without even the implied warranty of
 *    MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the GNU Affero
 *    General Public License or GNU General Public License for more details.
 */

// clang-format off
#include <atomic>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <string>

#include <catch2/catch_all.hpp>
// clang-format on

#include "eloq_data_store_service/rocksdb_data_store_common.h"

namespace
{

constexpr uint64_t kExpiryClock = 100;

std::string MakeValue(uint64_t encoded_ts, uint64_t expiration_ts)
{
    std::string value(sizeof(uint64_t) * 2, '\0');
    std::memcpy(value.data(), &encoded_ts, sizeof(encoded_ts));
    std::memcpy(
        value.data() + sizeof(uint64_t), &expiration_ts, sizeof(expiration_ts));
    return value;
}

bool ShouldFilter(const std::string &value, uint64_t expiry_clock)
{
    EloqDS::TTLCompactionFilter filter(expiry_clock);
    return filter.Filter(
        0, rocksdb::Slice("key"), rocksdb::Slice(value), nullptr, nullptr);
}

}  // namespace

TEST_CASE(
    "TTL compaction filter reads the TTL marker from the encoded "
    "timestamp",
    "[rocksdb][ttl]")
{
    SECTION("expired TTL value is removed")
    {
        const std::string value = MakeValue(EloqDS::MSB | 42, 1);
        REQUIRE(ShouldFilter(value, kExpiryClock));
    }

    SECTION("unexpired TTL value is retained")
    {
        const std::string value =
            MakeValue(EloqDS::MSB | 42, std::numeric_limits<uint64_t>::max());
        REQUIRE_FALSE(ShouldFilter(value, kExpiryClock));
    }

    SECTION("value without TTL is retained")
    {
        const std::string value(sizeof(uint64_t), '\0');
        REQUIRE_FALSE(ShouldFilter(value, kExpiryClock));
    }

    SECTION("a value expires when the clock reaches its TTL")
    {
        const std::string value = MakeValue(EloqDS::MSB | 42, kExpiryClock);
        REQUIRE_FALSE(ShouldFilter(value, kExpiryClock - 1));
        REQUIRE(ShouldFilter(value, kExpiryClock));
    }

    SECTION("nothing expires at clock 0")
    {
        const std::string value = MakeValue(EloqDS::MSB | 42, 1);
        REQUIRE_FALSE(ShouldFilter(value, 0));
    }
}

TEST_CASE("A compaction expires values by the database's clock",
          "[rocksdb][ttl]")
{
    const auto clock = std::make_shared<std::atomic<uint64_t>>(0);
    EloqDS::TTLCompactionFilterFactory factory(clock);
    // Long expired by the machine's clock.
    const std::string value = MakeValue(EloqDS::MSB | 42, 100);
    const auto filters = [&value](rocksdb::CompactionFilter &filter)
    {
        return filter.Filter(
            0, rocksdb::Slice("key"), rocksdb::Slice(value), nullptr, nullptr);
    };

    const auto before = factory.CreateCompactionFilter({});
    REQUIRE_FALSE(filters(*before));
    clock->store(100);
    const auto after = factory.CreateCompactionFilter({});
    REQUIRE(filters(*after));
    // A running compaction keeps the clock it started with.
    REQUIRE_FALSE(filters(*before));
}
