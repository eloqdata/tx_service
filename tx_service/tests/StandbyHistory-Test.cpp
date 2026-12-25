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
#include <catch2/catch_all.hpp>
#include <cstdint>
#include <map>
#include <memory>
#include <numeric>
#include <set>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "cc/cc_shard.h"
#include "cc/local_cc_shards.h"
#include "remote/cc_message_pool.h"
#include "remote/cc_stream_sender.h"
#include "standby.h"
#include "standby_forward_batch.h"

namespace txservice
{
// Inspects the retained batches and their accounting together, and replaces the
// sender of the shard.
class StandbyHistoryTestPeer
{
public:
    /** @return The sequence ids of the retained writes. */
    static std::vector<uint64_t> Sequences(const CcShard &shard)
    {
        std::vector<uint64_t> sequences;
        for (const RetainedStandbyBatch &batch :
             shard.retained_standby_batches_)
        {
            for (const remote::CcMessage &msg : Writes(batch.data_))
            {
                sequences.push_back(
                    msg.key_obj_standby_forward_req().forward_seq_id());
            }
        }
        return sequences;
    }

    /** @return The writes of a message that carries a batch. */
    static std::vector<remote::CcMessage> Writes(const butil::IOBuf &message)
    {
        StandbyForwardBatch::Header header;
        REQUIRE(StandbyForwardBatch::ReadHeader(message, &header));
        std::vector<remote::CcMessage> writes;
        const std::string data = message.to_string();
        StandbyForwardBatch::ForEachWrite(
            data,
            [&writes](std::string_view write)
            {
                REQUIRE(writes.emplace_back().ParseFromArray(
                    write.data(), static_cast<int>(write.size())));
            });
        REQUIRE(writes.size() == header.write_cnt_);
        for (const remote::CcMessage &msg : writes)
        {
            REQUIRE(msg.key_obj_standby_forward_req().forward_seq_grp() ==
                    header.seq_grp_);
        }
        return writes;
    }

    static size_t RetainedBatches(const CcShard &shard)
    {
        return shard.retained_standby_batches_.size();
    }

    static uint64_t MemoryUsage(const CcShard &shard)
    {
        return shard.total_standby_buffer_memory_usage_;
    }

    static remote::CcMessage Message(const CcShard &shard, uint64_t sequence)
    {
        for (const RetainedStandbyBatch &batch :
             shard.retained_standby_batches_)
        {
            if (batch.first_seq_id_ <= sequence &&
                sequence <= batch.last_seq_id_)
            {
                return Writes(batch.data_).at(sequence - batch.first_seq_id_);
            }
        }
        return {};
    }

    /** @return Whether the batches are in order, and their memory is counted.
     */
    static bool Consistent(const CcShard &shard)
    {
        uint64_t memory_usage = 0;
        uint64_t last_seq_id = 0;
        for (const RetainedStandbyBatch &batch :
             shard.retained_standby_batches_)
        {
            const std::vector<remote::CcMessage> writes = Writes(batch.data_);
            if (batch.first_seq_id_ <= last_seq_id ||
                batch.last_seq_id_ - batch.first_seq_id_ + 1 != writes.size())
            {
                return false;
            }
            last_seq_id = batch.last_seq_id_;
            memory_usage += batch.MemorySize();
        }
        return memory_usage == MemoryUsage(shard);
    }

    static void SetMemoryLimit(CcShard &shard, uint64_t limit)
    {
        shard.standby_buffer_memory_limit_ = limit;
    }

    static std::pair<uint64_t, int64_t> Subscriber(const CcShard &shard,
                                                   uint32_t node_id)
    {
        return shard.subscribed_standby_nodes_.at(node_id);
    }

    static void SetSender(CcShard &shard, remote::CcStreamSender *sender)
    {
        shard.stream_sender_ = sender;
    }

    /** @return Whether the shard is to run ResendFailedForwardMessages(). */
    static bool ResendScheduled(const CcShard &shard)
    {
        return shard.retry_fwd_msg_cc_->InUse();
    }
};

namespace
{
struct HistoryFixture
{
    HistoryFixture()
        : shards(0,
                 0,
                 config,
                 factories,
                 nullptr,
                 &node_groups,
                 1,
                 nullptr,
                 nullptr,
                 false)
    {
    }

    CcShard &Shard()
    {
        return *shards.GetCcShard(0);
    }

    void Forward(size_t count, size_t bytes = 1024 * 1024)
    {
        // A write of the default size is a full batch, so it is sent and
        // retained at once.
        for (size_t i = 0; i < count; ++i)
        {
            std::unique_ptr<StandbyForwardEntry> entry =
                Shard().NewStandbyForwardEntry();
            REQUIRE(entry->Request().cmd_list_size() == 0);
            entry->Request().set_key("key");
            entry->Request().add_cmd_list(std::string(bytes, 'x'));
            Shard().ForwardStandbyMessage(entry.release());
        }
    }

    const std::map<std::string, uint32_t> config{
        {"core_num", 1},
        {"node_memory_limit_mb", 1024},
        {"range_slice_memory_limit_percent", 1},
        {"realtime_sampling", 0},
        {"range_split_worker_num", 1},
        {"enable_shard_heap_defragment", 0}};
    CatalogFactory *factories[NUM_EXTERNAL_ENGINES]{};
    std::unordered_map<uint32_t, std::vector<NodeConfig>> node_groups{
        {0, {NodeConfig(0, "127.0.0.1", 0)}}};
    LocalCcShards shards;
};

void RequireHistory(CcShard &shard, const std::vector<uint64_t> &expected)
{
    REQUIRE(StandbyHistoryTestPeer::Sequences(shard) == expected);
    REQUIRE(StandbyHistoryTestPeer::Consistent(shard));
    for (uint64_t sequence : expected)
    {
        const remote::CcMessage message =
            StandbyHistoryTestPeer::Message(shard, sequence);
        const auto &request = message.key_obj_standby_forward_req();
        REQUIRE(request.forward_seq_id() == sequence);
        REQUIRE(request.forward_seq_grp() == shard.core_id_);
        REQUIRE(request.cmd_list_size() == 1);
        REQUIRE(request.cmd_list(0) == std::string(1024 * 1024, 'x'));
    }
    if (expected.empty())
    {
        REQUIRE(StandbyHistoryTestPeer::MemoryUsage(shard) == 0);
    }
}

/** @brief A sender that records the batches instead of sending them. */
class RecordingSender : public remote::CcStreamSender
{
public:
    using CcStreamSender::CcStreamSender;

    bool SendStandbyBatchToNode(uint32_t dest_node_id,
                                const butil::IOBuf &batch) override
    {
        if (full_streams_.contains(dest_node_id))
        {
            ++refused_cnt_;
            return false;
        }
        std::vector<uint64_t> &sequences =
            sent_.try_emplace(dest_node_id).first->second.emplace_back();
        for (const remote::CcMessage &msg :
             StandbyHistoryTestPeer::Writes(batch))
        {
            sequences.push_back(
                msg.key_obj_standby_forward_req().forward_seq_id());
        }
        return true;
    }

    /**
     * @brief Returns and forgets the messages a node was sent.
     * @return The sequence ids in each message.
     */
    std::vector<std::vector<uint64_t>> Take(uint32_t node_id)
    {
        return std::exchange(sent_.try_emplace(node_id).first->second, {});
    }

    std::set<uint32_t> full_streams_;  ///< Nodes whose stream takes nothing.
    size_t refused_cnt_{0};            ///< Batches such streams refused.

private:
    /** The sequence ids of each message, by node. */
    std::map<uint32_t, std::vector<std::vector<uint64_t>>> sent_;
};

/** @brief A shard that sends its batches to a RecordingSender. */
struct SendingFixture : public HistoryFixture
{
    SendingFixture()
    {
        StandbyHistoryTestPeer::SetSender(Shard(), &sender_);
    }

    remote::CcMessagePool msg_pool_;     ///< For the sender.
    RecordingSender sender_{msg_pool_};  ///< Records what the shard sends.
};

/** @return The numbers from first to last. */
std::vector<uint64_t> Range(uint64_t first, uint64_t last)
{
    std::vector<uint64_t> numbers(last - first + 1);
    std::iota(numbers.begin(), numbers.end(), first);
    return numbers;
}

using Messages = std::vector<std::vector<uint64_t>>;
constexpr size_t kSmall = 16;  ///< The size of a small write in bytes.
}  // namespace

TEST_CASE("Cancelling the final standby candidate releases its history",
          "[standby-history][memory]")
{
    HistoryFixture fixture;
    auto &shard = fixture.Shard();
    shard.AddCandidateStandby(1, 1);
    fixture.Forward(3);
    RequireHistory(shard, {1, 2, 3});
    REQUIRE(StandbyHistoryTestPeer::MemoryUsage(shard) >= 3 * 1024 * 1024);

    shard.RemoveCandidateStandby(1);
    RequireHistory(shard, {});
    REQUIRE(shard.GetCandidateStandbys().empty());

    // No retry, further write, or unsubscribe is needed to reclaim the data.
    shard.RemoveCandidateStandby(1);
    RequireHistory(shard, {});
}

TEST_CASE("Candidate cancellation retains other consumers' history",
          "[standby-history]")
{
    HistoryFixture fixture;
    auto &shard = fixture.Shard();
    shard.AddCandidateStandby(1, 1);
    shard.AddCandidateStandby(2, 3);
    fixture.Forward(4);

    shard.AddSubscribedStandby(3, 2, 5);
    shard.RemoveCandidateStandby(1);
    RequireHistory(shard, {2, 3, 4});
    shard.RemoveSubscribedStandby(3);
    RequireHistory(shard, {3, 4});
    shard.AddSubscribedStandby(3, 4, 6);
    shard.RemoveCandidateStandby(2);
    RequireHistory(shard, {4});
    REQUIRE(StandbyHistoryTestPeer::Subscriber(shard, 3).first == 3);

    shard.RemoveSubscribedStandby(3);
    RequireHistory(shard, {});
}

TEST_CASE("Candidate promotion protects the subscriber's bootstrap history",
          "[standby-history]")
{
    HistoryFixture fixture;
    auto &shard = fixture.Shard();
    shard.AddCandidateStandby(1, 1);
    fixture.Forward(4);

    shard.PromoteCandidateStandby(1, 2, 5);
    REQUIRE(shard.GetCandidateStandbys().empty());
    REQUIRE(shard.GetSubscribedStandbys() == std::vector<uint32_t>{1});
    RequireHistory(shard, {2, 3, 4});
    REQUIRE(StandbyHistoryTestPeer::Subscriber(shard, 1) ==
            std::make_pair(uint64_t{1}, int64_t{5}));

    // A renewed subscription may advance the watermark, but a stale term
    // must retain the existing subscriber state and its still-needed history.
    shard.AddCandidateStandby(1, 2);
    shard.PromoteCandidateStandby(1, 3, 6);
    RequireHistory(shard, {3, 4});
    shard.AddCandidateStandby(1, 3);
    shard.PromoteCandidateStandby(1, 4, 5);
    RequireHistory(shard, {3, 4});
    REQUIRE(StandbyHistoryTestPeer::Subscriber(shard, 1) ==
            std::make_pair(uint64_t{2}, int64_t{6}));
}

TEST_CASE("History cap eviction collects abandoned candidate messages",
          "[standby-history][memory]")
{
    HistoryFixture fixture;
    auto &shard = fixture.Shard();
    constexpr uint64_t image_size = 1024 * 1024;
    StandbyHistoryTestPeer::SetMemoryLimit(shard, 2 * image_size + 1024);
    shard.AddCandidateStandby(1, 1);
    fixture.Forward(2, image_size);
    RequireHistory(shard, {1, 2});

    fixture.Forward(1, image_size);
    REQUIRE(shard.GetCandidateStandbys().empty());
    RequireHistory(shard, {});
}

TEST_CASE("History cap eviction retains a later candidate's messages",
          "[standby-history]")
{
    HistoryFixture fixture;
    auto &shard = fixture.Shard();
    constexpr uint64_t image_size = 1024 * 1024;
    StandbyHistoryTestPeer::SetMemoryLimit(shard, 2 * image_size + 1024);
    shard.AddCandidateStandby(1, 1);
    shard.AddCandidateStandby(2, 3);
    fixture.Forward(3, image_size);

    REQUIRE(shard.GetCandidateStandbys() == std::vector<uint32_t>{2});
    RequireHistory(shard, {3});
    shard.RemoveCandidateStandby(2);
    RequireHistory(shard, {});
}

TEST_CASE("A batch is told from other messages and frees large memory",
          "[standby-batch][memory]")
{
    StandbyForwardBatch batch;
    REQUIRE(batch.Empty());

    StandbyForwardEntry entry;
    entry.Request().set_key("key");
    butil::IOBuf message;
    StandbyForwardBatch::Header header;
    REQUIRE_FALSE(StandbyForwardBatch::ReadHeader(message, &header));
    message.append(entry.Message().SerializeAsString());
    message.append(std::string(64, '\0'));
    REQUIRE_FALSE(StandbyForwardBatch::ReadHeader(message, &header));

    entry.Request().set_forward_seq_grp(7);
    for (uint64_t seq_id : {41, 42})
    {
        entry.Request().set_forward_seq_id(seq_id);
        batch.Append(entry.Message());
    }
    REQUIRE(batch.FirstSequenceId() == 41);
    REQUIRE(batch.LastSequenceId() == 42);
    REQUIRE_FALSE(batch.Full());
    message.clear();
    message.append(batch.Data());
    REQUIRE(StandbyForwardBatch::ReadHeader(message, &header));
    REQUIRE(header.seq_grp_ == 7);
    REQUIRE(StandbyHistoryTestPeer::Writes(message).size() == 2);

    entry.Request().set_forward_seq_id(43);
    entry.Request().add_cmd_list(std::string(1024 * 1024, 'x'));
    batch.Append(entry.Message());
    REQUIRE(batch.Full());
    batch.Clear();
    REQUIRE(batch.Empty());
    REQUIRE(batch.Data().capacity() < 1024);
}

TEST_CASE("The writes of a round are sent as one message", "[standby-batch]")
{
    SendingFixture fixture;
    auto &shard = fixture.Shard();
    shard.AddSubscribedStandby(1, 1, 5);
    fixture.Forward(3, kSmall);
    REQUIRE(fixture.sender_.Take(1).empty());
    shard.FlushStandbyMessages();
    REQUIRE(fixture.sender_.Take(1) == Messages{{1, 2, 3}});
    shard.FlushStandbyMessages();
    REQUIRE(fixture.sender_.Take(1).empty());

    // A full batch does not wait for the end of the round.
    const uint64_t max_writes = StandbyForwardBatch::kMaxWrites;
    fixture.Forward(max_writes + 1, kSmall);
    REQUIRE(fixture.sender_.Take(1) == Messages{Range(4, 3 + max_writes)});
    shard.FlushStandbyMessages();
    REQUIRE(fixture.sender_.Take(1) == Messages{{4 + max_writes}});
    RequireHistory(shard, {});
    REQUIRE_FALSE(StandbyHistoryTestPeer::ResendScheduled(shard));
}

TEST_CASE("The backlog of a full stream is resent in order, in large batches",
          "[standby-batch]")
{
    SendingFixture fixture;
    auto &shard = fixture.Shard();
    shard.AddSubscribedStandby(1, 1, 5);
    fixture.sender_.full_streams_.insert(1);
    for (size_t round = 0; round < 150; ++round)
    {
        fixture.Forward(2, kSmall);
        shard.FlushStandbyMessages();
    }
    REQUIRE(StandbyHistoryTestPeer::ResendScheduled(shard));
    REQUIRE(StandbyHistoryTestPeer::RetainedBatches(shard) == 2);
    REQUIRE(StandbyHistoryTestPeer::Consistent(shard));
    REQUIRE_FALSE(shard.ResendFailedForwardMessages());
    REQUIRE(StandbyHistoryTestPeer::Subscriber(shard, 1).first == 0);
    // Once a batch is retained, the ones after it are not tried any more.
    const size_t refused_cnt = fixture.sender_.refused_cnt_;
    fixture.Forward(1, kSmall);
    shard.FlushStandbyMessages();
    REQUIRE(fixture.sender_.refused_cnt_ == refused_cnt);

    fixture.sender_.full_streams_.clear();
    REQUIRE(shard.ResendFailedForwardMessages());
    REQUIRE(fixture.sender_.Take(1) ==
            Messages{Range(1, 128), Range(129, 256), Range(257, 301)});
    RequireHistory(shard, {});
}

TEST_CASE("A long backlog is resent in several steps", "[standby-batch]")
{
    SendingFixture fixture;
    auto &shard = fixture.Shard();
    shard.AddSubscribedStandby(1, 1, 5);
    fixture.sender_.full_streams_.insert(1);
    fixture.Forward(3000, kSmall);
    fixture.sender_.full_streams_.clear();

    size_t steps = 1;
    while (!shard.ResendFailedForwardMessages())
    {
        ++steps;
        fixture.Forward(1, kSmall);  // New writes meanwhile.
    }
    REQUIRE(steps == 3);
    std::vector<uint64_t> received;
    for (const std::vector<uint64_t> &message : fixture.sender_.Take(1))
    {
        received.insert(received.end(), message.begin(), message.end());
    }
    REQUIRE(received == Range(1, 3002));
    RequireHistory(shard, {});
}

TEST_CASE("A standby that is behind does not hold up another",
          "[standby-batch]")
{
    SendingFixture fixture;
    auto &shard = fixture.Shard();
    shard.AddSubscribedStandby(1, 1, 5);
    shard.AddSubscribedStandby(2, 1, 6);
    fixture.sender_.full_streams_.insert(1);
    for (size_t round = 0; round < 3; ++round)
    {
        fixture.Forward(2, kSmall);
        shard.FlushStandbyMessages();
    }
    REQUIRE(fixture.sender_.Take(2) == Messages{{1, 2}, {3, 4}, {5, 6}});
    REQUIRE(StandbyHistoryTestPeer::Sequences(shard) == Range(1, 6));

    fixture.sender_.full_streams_.clear();
    REQUIRE(shard.ResendFailedForwardMessages());
    REQUIRE(fixture.sender_.Take(1) == Messages{{1, 2}, {3, 4}, {5, 6}});
    REQUIRE(fixture.sender_.Take(2).empty());
    RequireHistory(shard, {});
}

TEST_CASE("A promoted candidate gets the writes since its start sequence",
          "[standby-batch]")
{
    SendingFixture fixture;
    auto &shard = fixture.Shard();
    shard.AddSubscribedStandby(1, 1, 5);
    fixture.Forward(2, kSmall);
    // The candidate starts in the middle of the batch being collected.
    shard.AddCandidateStandby(2, shard.GetNextForwardSequnceId());
    fixture.Forward(1, kSmall);
    shard.FlushStandbyMessages();
    REQUIRE(StandbyHistoryTestPeer::Sequences(shard) == Range(1, 3));
    REQUIRE_FALSE(StandbyHistoryTestPeer::ResendScheduled(shard));

    // It gets them without waiting for another write.
    shard.PromoteCandidateStandby(2, 3, 6);
    REQUIRE(StandbyHistoryTestPeer::ResendScheduled(shard));
    REQUIRE(shard.ResendFailedForwardMessages());
    REQUIRE(fixture.sender_.Take(2) == Messages{{1, 2, 3}});
    REQUIRE(fixture.sender_.Take(1) == Messages{{1, 2, 3}});
    RequireHistory(shard, {});

    // A standby that subscribes after the collected writes does not get them.
    fixture.Forward(1, kSmall);
    shard.AddSubscribedStandby(3, 5, 7);
    fixture.Forward(1, kSmall);
    shard.FlushStandbyMessages();
    REQUIRE(fixture.sender_.Take(1) == Messages{{4, 5}});
    REQUIRE(fixture.sender_.Take(2) == Messages{{4, 5}});
    // The batch holds an earlier write, which the standby discards.
    REQUIRE(fixture.sender_.Take(3) == Messages{{4, 5}});
}

TEST_CASE("Resetting the sequence drops what was not sent", "[standby-batch]")
{
    SendingFixture fixture;
    auto &shard = fixture.Shard();
    shard.AddSubscribedStandby(1, 1, 5);
    fixture.sender_.full_streams_.insert(1);
    fixture.Forward(200, kSmall);
    fixture.sender_.full_streams_.clear();

    shard.ResetStandbySequence();
    REQUIRE_FALSE(shard.HasSubscribedStandby());
    RequireHistory(shard, {});
    shard.AddSubscribedStandby(1, 1, 6);
    REQUIRE(shard.ResendFailedForwardMessages());
    fixture.Forward(1, kSmall);
    shard.FlushStandbyMessages();
    REQUIRE(fixture.sender_.Take(1) == Messages{{1}});
}

TEST_CASE("An out-of-sync standby is sent nothing and holds no memory",
          "[standby-batch][memory]")
{
    SendingFixture fixture;
    auto &shard = fixture.Shard();
    shard.AddSubscribedStandby(1, 1, 5);
    // What NotifyStandbyOutOfSync() leaves behind.
    shard.AddSubscribedStandby(1, 0, 6);
    REQUIRE(StandbyHistoryTestPeer::Subscriber(shard, 1).first == UINT64_MAX);
    fixture.Forward(200, kSmall);
    shard.FlushStandbyMessages();
    REQUIRE(fixture.sender_.Take(1).empty());
    RequireHistory(shard, {});
    REQUIRE(shard.ResendFailedForwardMessages());
}
}  // namespace txservice
