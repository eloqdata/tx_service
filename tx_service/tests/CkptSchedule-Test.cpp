/**
 *    Copyright (C) 2025 EloqData Inc.
 *
 *    This program is free software: you can redistribute it and/or modify
 *    it under either of the following two licenses:
 *    1. GNU Affero General Public License, version 3, as published by the Free
 *    Software Foundation.
 *    2. GNU General Public License as published by the Free Software
 *    Foundation; version 2 of the License.
 */
#include <algorithm>
#include <catch2/catch_all.hpp>
#include <cmath>
#include <cstdint>
#include <vector>

#include "ckpt_schedule.h"

namespace txservice
{
namespace
{
constexpr uint64_t kSecond = 1'000'000;

/**
 * One shard under a load of SETs with evenly spread keys, and a data store that
 * writes what a checkpoint found within the time that it is given.
 */
struct Node
{
    static constexpr double kKeyBytes = 1000;
    /** Keys that fit into memory, 1 GB. */
    static constexpr double kFit = 1e6;
    /** Keys that may be unsaved when the memory is full. */
    static constexpr double kMayBeUnsaved = 1e5;

    /**
     * @param all_keys How many keys there are.
     * @param interval_s The longest time between two checkpoints, in seconds.
     */
    Node(double all_keys, uint64_t interval_s)
        : all_keys_(all_keys), schedule_(interval_s * kSecond, 5 * kSecond)
    {
        schedule_.Begin(now_us_);
    }

    /**
     * @brief Lets time pass.
     * @param seconds How much.
     * @param sets SETs per second.
     */
    void Run(double seconds, double sets)
    {
        constexpr double kTick = 0.1;
        highest_unsaved_ = 0;
        highest_rate_ = 0;
        lowest_rate_ = 1e18;
        saved_ = 0;
        checkpoints_ = 0;
        for (int tick = 0; tick < std::lround(seconds / kTick); ++tick)
        {
            now_us_ += std::lround(kTick * kSecond);
            // A SET to a saved key makes it unsaved; one to a key that is not
            // in memory also needs room there.
            const double unsaved = waiting_ + writing_;
            const double became = sets * kTick * (1 - unsaved / all_keys_);
            waiting_ += became;
            became_unsaved_ += became;
            in_memory_ = std::min(
                {in_memory_ + sets * kTick * (1 - in_memory_ / all_keys_),
                 all_keys_,
                 kFit});
            const double left_s =
                (static_cast<double>(begin_us_ + schedule_.WriteTimeUs()) -
                 now_us_) /
                kSecond;
            const double saves =
                left_s < kTick ? writing_ : writing_ * kTick / left_s;
            writing_ -= saves;
            saved_ += saves;
            if (left_s > 1)
            {
                highest_rate_ = std::max(highest_rate_, saves / kTick);
                lowest_rate_ = std::min(lowest_rate_, saves / kTick);
            }
            if (tick % 10 == 0)
            {
                Sample();
            }
            highest_unsaved_ = std::max(highest_unsaved_, waiting_ + writing_);
        }
    }

    /** Once a second: as the checkpointer does. */
    void Sample()
    {
        auto round = [](double number) -> uint64_t
        { return std::llround(number); };
        schedule_.Sample(now_us_,
                         {{.memory_limit_ = round(kFit * kKeyBytes),
                           .memory_used_ = round(in_memory_ * kKeyBytes),
                           .unsaved_limit_ = round(kMayBeUnsaved * kKeyBytes),
                           .keys_ = round(in_memory_),
                           .unsaved_ = round(waiting_ + writing_),
                           .became_unsaved_ = round(became_unsaved_)}});
        if (schedule_.Due(now_us_))
        {
            last_time_s_ = double(now_us_ - begin_us_) / kSecond;
            schedule_.Begin(now_us_);
            begin_us_ = now_us_;
            writing_ += waiting_;
            waiting_ = 0;
            ++checkpoints_;
        }
    }

    double all_keys_;
    CkptSchedule schedule_;
    uint64_t now_us_{100 * kSecond};
    uint64_t begin_us_{now_us_};
    double in_memory_{0};
    double waiting_{0};  ///< Unsaved keys that the next checkpoint finds.
    double writing_{0};  ///< Unsaved keys of the running checkpoint.
    double became_unsaved_{0};

    // Since the last Run() began:
    double highest_unsaved_{0};
    double highest_rate_{0};  ///< The most that was saved per second.
    double lowest_rate_{0};   ///< The least while a checkpoint was written.
    double saved_{0};
    int checkpoints_{0};
    double last_time_s_{0};  ///< Between the last two checkpoints.
};
}  // namespace

TEST_CASE("Keys are saved as fast as new ones change when memory is full",
          "[ckpt-schedule]")
{
    // Ten times as many keys as fit. At 5000 per second the unsaved keys take
    // 20 s to fill what they may.
    Node node(10 * Node::kFit, 60);
    node.Run(600, 5000);
    REQUIRE(node.in_memory_ > 0.99 * Node::kFit);
    node.Run(300, 5000);
    REQUIRE(node.highest_unsaved_ < 1.15 * Node::kMayBeUnsaved);
    REQUIRE(node.last_time_s_ > 17);
    REQUIRE(node.last_time_s_ < 23);
    // 5000 per second become unsaved, less those that already are.
    REQUIRE(node.saved_ / 300 > 4700);
    REQUIRE(node.saved_ / 300 < 5100);
    REQUIRE(node.highest_rate_ < 1.2 * 5000);
    REQUIRE(node.lowest_rate_ > 0.8 * 5000);

    SECTION("a higher load shortens the running checkpoint")
    {
        node.Run(60, 15'000);
        REQUIRE(node.highest_unsaved_ < 1.6 * Node::kMayBeUnsaved);
        node.Run(60, 15'000);
        REQUIRE(node.highest_unsaved_ < 1.15 * Node::kMayBeUnsaved);
        REQUIRE(node.last_time_s_ < 8.5);
    }
    SECTION("a lower load makes them longer again")
    {
        node.Run(120, 1000);
        REQUIRE(node.last_time_s_ > 59);
        REQUIRE(node.last_time_s_ < 61.5);
    }
}

TEST_CASE("Only the interval counts while all keys fit into memory",
          "[ckpt-schedule]")
{
    // Half of the memory is free, and every key changes every 25 s.
    Node node(0.5 * Node::kFit, 60);
    node.Run(600, 20'000);
    node.Run(300, 20'000);
    REQUIRE(node.last_time_s_ > 59);
    REQUIRE(node.last_time_s_ < 61.5);
    REQUIRE(node.checkpoints_ == 5);
    // The repeated changes of a key are not saved one by one.
    REQUIRE(node.saved_ / 300 < 0.45 * 20'000);
}

TEST_CASE("Unsaved keys do not wait for the memory to fill up",
          "[ckpt-schedule]")
{
    // New keys only: the memory is full after 50 s.
    Node node(1000 * Node::kFit, 60);
    node.Run(50, 20'000);
    REQUIRE(node.in_memory_ > 0.9 * Node::kFit);
    REQUIRE(node.highest_unsaved_ < 3 * Node::kMayBeUnsaved);
    node.Run(60, 20'000);
    node.Run(60, 20'000);
    REQUIRE(node.highest_unsaved_ < 1.3 * Node::kMayBeUnsaved);
}

TEST_CASE(
    "A load that starts between two checkpoints does not wait for the "
    "next",
    "[ckpt-schedule]")
{
    Node node(10 * Node::kFit, 600);
    node.in_memory_ = Node::kFit;
    node.Run(620, 0);
    REQUIRE(node.checkpoints_ == 1);
    // At 10000 per second they fill what they may in 10 s.
    node.Run(30, 10'000);
    REQUIRE(node.checkpoints_ >= 2);
    REQUIRE(node.highest_unsaved_ < 1.7 * Node::kMayBeUnsaved);
}

TEST_CASE("The shard with the least time decides", "[ckpt-schedule]")
{
    CkptSchedule schedule(60 * kSecond, 5 * kSecond);
    uint64_t now = kSecond;
    schedule.Begin(now);
    auto shard = [](uint64_t became)
    {
        return UnsavedKeys{.memory_limit_ = 1'000'000,
                           .memory_used_ = 1'000'000,
                           .unsaved_limit_ = 100'000,
                           .keys_ = 1000,
                           .unsaved_ = std::min<uint64_t>(became, 500),
                           .became_unsaved_ = became};
    };
    // The second one may have 100 unsaved keys and gets 10 per second.
    bool earlier = false;
    for (int second = 0; second <= 100; ++second)
    {
        now += kSecond;
        const uint64_t became = second * 10;
        const bool moved = schedule.Sample(now, {shard(0), shard(became)});
        earlier = earlier || moved;
        if (schedule.Due(now))
        {
            schedule.Begin(now);
        }
    }
    REQUIRE(earlier);
    REQUIRE(schedule.TimeUs() > 9 * kSecond);
    REQUIRE(schedule.TimeUs() < 11 * kSecond);
    REQUIRE(schedule.WriteTimeUs() < schedule.TimeUs());
    REQUIRE(schedule.WriteTimeUs() > 8 * kSecond);
}

TEST_CASE("A checkpoint knows how many keys were saved since the last one",
          "[ckpt-schedule]")
{
    CkptSchedule schedule(60 * kSecond, 5 * kSecond);
    schedule.Begin(kSecond);
    REQUIRE(schedule.Unsaved() == 0);
    REQUIRE(schedule.Saved() == 0);
    UnsavedKeys shard{.memory_limit_ = 1'000'000,
                      .memory_used_ = 500'000,
                      .unsaved_limit_ = 100'000,
                      .keys_ = 1000,
                      .unsaved_ = 100,
                      .became_unsaved_ = 100};
    schedule.Sample(2 * kSecond, {shard, shard});
    schedule.Begin(2 * kSecond);
    REQUIRE(schedule.Unsaved() == 200);
    REQUIRE(schedule.Saved() == 0);
    // Another 50 changed, and 70 of the 150 were saved.
    shard.became_unsaved_ += 50;
    shard.unsaved_ = 80;
    schedule.Sample(3 * kSecond, {shard, shard});
    schedule.Begin(3 * kSecond);
    REQUIRE(schedule.Unsaved() == 160);
    REQUIRE(schedule.Saved() == 140);
}

TEST_CASE("Checkpoints keep a shortest time", "[ckpt-schedule]")
{
    // The unsaved keys fill what they may within a second.
    Node node(100 * Node::kFit, 60);
    node.in_memory_ = Node::kFit;
    node.Run(120, 150'000);
    REQUIRE(node.last_time_s_ >= 5);
    REQUIRE(node.last_time_s_ < 6.5);
}
}  // namespace txservice
