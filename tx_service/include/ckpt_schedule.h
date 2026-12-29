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
#pragma once

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <vector>

namespace txservice
{
/**
 * What a shard knows of its unsaved keys: those that changed since they were
 * last written to the data store.
 */
struct UnsavedKeys
{
    uint64_t memory_limit_{0};  ///< Bytes that the shard's entries may take.
    uint64_t memory_used_{0};   ///< Bytes that they take.
    /** Bytes that unsaved keys may take when the memory is full. */
    uint64_t unsaved_limit_{0};
    uint64_t keys_{0};     ///< Keys in memory.
    uint64_t unsaved_{0};  ///< Unsaved ones among them.
    /** How often a saved or new key became unsaved since the node started. */
    uint64_t became_unsaved_{0};
};

/**
 * @brief Decides when the next checkpoint starts, which is also how long the
 * writes of the running one may take.
 *
 * Unsaved keys cannot be evicted. A checkpoint that may take as long as it
 * takes for the memory they are allowed to fill up again writes them at the
 * rate at which new ones appear, so their number neither grows nor does the
 * data store write more than it has to. A key that changes again before it is
 * saved is written once, so the time is as long as possible:
 *
 * - at most the interval, which bounds the age of an unsaved key: one that
 *   changes right after a checkpoint started waits for the next and is saved
 *   by its end, after two intervals;
 * - as long as memory is free and does not fill up, unsaved keys may take that
 *   too. If all keys fit into memory, only the interval counts.
 *
 * Each shard has memory of its own, so the shard with the least time decides.
 * The time of a running checkpoint only gets shorter: the writes would
 * otherwise go up and down with every change of the load.
 *
 * Not thread-safe. All times are in microseconds, of any clock that does not go
 * back.
 */
class CkptSchedule
{
public:
    /**
     * @param interval_us The longest time between two checkpoints.
     * @param min_time_us The shortest time between two checkpoints.
     */
    CkptSchedule(uint64_t interval_us, uint64_t min_time_us)
        : interval_us_(interval_us),
          min_time_us_(std::min(min_time_us, interval_us))
    {
    }

    /**
     * @brief Takes what the shards say now, to be called about once a second.
     * @param now_us The time.
     * @param shards The shards, always in the same order.
     * @return True if the next checkpoint starts clearly earlier than planned,
     * so that the running one has to be written faster.
     */
    bool Sample(uint64_t now_us, const std::vector<UnsavedKeys> &shards)
    {
        const bool first = shards_.size() != shards.size();
        if (first)
        {
            shards_.assign(shards.size(), Shard());
        }
        const double elapsed_us = first ? 0 : now_us - sampled_us_;
        const double weight = 1 - std::exp(-elapsed_us / kAverageUs);
        double left_us = interval_us_;
        for (size_t i = 0; i < shards.size(); ++i)
        {
            Shard &shard = shards_[i];
            const UnsavedKeys &now = shards[i];
            if (first)
            {
                shard.at_begin_ = now;
            }
            else if (elapsed_us > 0)
            {
                const double new_keys =
                    now.became_unsaved_ - shard.now_.became_unsaved_;
                const double new_bytes = static_cast<double>(now.memory_used_) -
                                         shard.now_.memory_used_;
                shard.new_per_us_ +=
                    weight * (new_keys / elapsed_us - shard.new_per_us_);
                shard.growth_per_us_ +=
                    weight * (new_bytes / elapsed_us - shard.growth_per_us_);
            }
            shard.now_ = now;
            left_us = std::min(left_us, TimeLeft(shard));
        }
        sampled_us_ = now_us;

        const uint64_t next_us = std::max(
            now_us + static_cast<uint64_t>(left_us), begin_us_ + min_time_us_);
        if (next_us >= next_us_ ||
            next_us_ - next_us < kLeastChange * (next_us_ - now_us))
        {
            return false;
        }
        next_us_ = next_us;
        return true;
    }

    /**
     * @brief A checkpoint starts, whether due or not. Sample() should have been
     * called just before.
     * @param now_us The time.
     */
    void Begin(uint64_t now_us)
    {
        saved_ = 0;
        unsaved_ = 0;
        double left_us = interval_us_;
        for (Shard &shard : shards_)
        {
            const uint64_t before = shard.at_begin_.unsaved_ +
                                    shard.now_.became_unsaved_ -
                                    shard.at_begin_.became_unsaved_;
            saved_ += before - std::min(before, shard.now_.unsaved_);
            unsaved_ += shard.now_.unsaved_;
            shard.at_begin_ = shard.now_;
            left_us = std::min(left_us, TimeLeft(shard));
        }
        begin_us_ = now_us;
        next_us_ =
            now_us + std::max(static_cast<uint64_t>(left_us), min_time_us_);
    }

    /**
     * @brief Whether the next checkpoint should start.
     * @param now_us The time.
     */
    bool Due(uint64_t now_us) const
    {
        return now_us >= next_us_;
    }

    /**
     * @brief The time from the start of the last checkpoint to that of the
     * next.
     */
    uint64_t TimeUs() const
    {
        return next_us_ - begin_us_;
    }

    /**
     * @brief How long the writes of the last checkpoint may take from its
     * start: a little less than TimeUs(), so that they are done when the next
     * one starts.
     */
    uint64_t WriteTimeUs() const
    {
        return TimeUs() - std::min(TimeUs() / 10, kSpareUs);
    }

    /** @brief The unsaved keys when the last checkpoint started. */
    uint64_t Unsaved() const
    {
        return unsaved_;
    }

    /**
     * @brief The keys that were saved between the starts of the last two
     * checkpoints.
     */
    uint64_t Saved() const
    {
        return saved_;
    }

private:
    /** Rates are averages over about this time. */
    static constexpr double kAverageUs = 10e6;
    /**
     * Free memory counts as far as it is still free after this time, if the
     * used memory keeps growing as it does. Longer than unsaved keys take to be
     * written once memory gets short.
     */
    static constexpr double kFreeUs = 600e6;
    /** Smaller changes of the time that is left are ignored. */
    static constexpr double kLeastChange = 0.1;
    /** See WriteTimeUs(). */
    static constexpr uint64_t kSpareUs = 1'000'000;

    /** What is known of a shard. */
    struct Shard
    {
        UnsavedKeys at_begin_;     ///< When the last checkpoint started.
        UnsavedKeys now_;          ///< The latest.
        double new_per_us_{0};     ///< Keys that become unsaved.
        double growth_per_us_{0};  ///< Bytes by which the used memory grows.
    };

    /**
     * @brief How long it takes until the keys that became unsaved since the
     * last checkpoint started fill the memory that unsaved keys may take. The
     * checkpoint itself saves the others.
     * @param shard The shard.
     * @return The time, at most the interval.
     */
    double TimeLeft(const Shard &shard) const
    {
        const UnsavedKeys &now = shard.now_;
        if (now.keys_ == 0 || now.memory_used_ == 0 || shard.new_per_us_ <= 0)
        {
            return interval_us_;
        }
        const double free = static_cast<double>(now.memory_limit_) -
                            now.memory_used_ -
                            kFreeUs * std::max(shard.growth_per_us_, 0.0);
        const double allowed = now.unsaved_limit_ + std::max(free, 0.0);
        const double allowed_keys = allowed * now.keys_ / now.memory_used_;
        const double new_keys =
            now.became_unsaved_ - shard.at_begin_.became_unsaved_;
        return std::clamp((allowed_keys - new_keys) / shard.new_per_us_,
                          0.0,
                          static_cast<double>(interval_us_));
    }

    const uint64_t interval_us_;
    const uint64_t min_time_us_;
    std::vector<Shard> shards_;
    uint64_t sampled_us_{0};  ///< When Sample() was last called.
    uint64_t begin_us_{0};    ///< When the last checkpoint started.
    uint64_t next_us_{0};     ///< When the next one starts.
    uint64_t unsaved_{0};     ///< See Unsaved().
    uint64_t saved_{0};       ///< See Saved().
};
}  // namespace txservice
