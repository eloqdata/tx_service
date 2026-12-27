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

/**
 * @file Commands that wait on a key until a write gives them something, such as
 * BLPOP, when their transaction stops waiting.
 *
 * The write that wakes a waiting command gives it the key's write lock at once,
 * but the command runs again only later on the shard. The transaction may
 * discard the command in between.
 */
#include <algorithm>
#include <array>
#include <catch2/catch_all.hpp>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#define protected public
#define private public
#include "cc/cc_entry.h"
#include "cc/cc_request.h"
#include "cc/cc_shard.h"
#include "cc/local_cc_shards.h"
#include "cc/object_cc_map.h"
#include "include/mock/mock_catalog_factory.h"
#include "sharder.h"
#include "tx_command.h"
#include "tx_key.h"
#include "tx_object.h"
#include "tx_service_common.h"
#undef private
#undef protected

namespace txservice
{
namespace
{
constexpr NodeGroupId kNodeGroup = 0;
constexpr int64_t kTerm = 5;  ///< The leader term of the node group.

/** The test's object type: a list, of which only the length matters. */
struct Queue : public TxObject
{
    void Serialize(std::vector<char> &buf, size_t &offset) const override
    {
        const char *image = reinterpret_cast<const char *>(&length_);
        buf.insert(buf.end(), image, image + sizeof(length_));
        offset += sizeof(length_);
    }

    void Serialize(std::string &str) const override
    {
        str.append(reinterpret_cast<const char *>(&length_), sizeof(length_));
    }

    void Deserialize(const char *buf, size_t &offset) override
    {
        std::copy_n(
            buf + offset, sizeof(length_), reinterpret_cast<char *>(&length_));
        offset += sizeof(length_);
    }

    TxRecord::Uptr DeserializeObject(const char *buf,
                                     size_t &offset) const override
    {
        auto obj = std::make_unique<Queue>();
        obj->Deserialize(buf, offset);
        return obj;
    }

    TxRecord::Uptr Clone() const override
    {
        auto obj = std::make_unique<Queue>();
        obj->length_ = length_;
        return obj;
    }

    void Copy(const TxRecord &rhs) override
    {
        length_ = static_cast<const Queue &>(rhs).length_;
    }

    std::string ToString() const override
    {
        return std::to_string(length_);
    }

    /** @return Whether a scan for objects of type @p type returns this one. */
    bool IsMatchType(int32_t type) const
    {
        return type < 0 || type == GetObjectType();
    }

    /** @return The object's type; there is only one. */
    int32_t GetObjectType() const
    {
        return 0;
    }

    int64_t length_{0};  ///< The number of elements.
};

/** Appends an element, waits for one, or discards a command that waits. */
struct QueueCommand : public TxCommand
{
    explicit QueueCommand(BlockOperation op) : op_(op)
    {
    }

    std::unique_ptr<TxCommand> Clone() override
    {
        return std::make_unique<QueueCommand>(op_);
    }

    bool IsReadOnly() const override
    {
        return op_ == BlockOperation::Discard;
    }

    bool ProceedOnNonExistentObject() const override
    {
        return op_ != BlockOperation::Discard;
    }

    bool ProceedOnExistentObject() const override
    {
        return true;
    }

    std::unique_ptr<TxRecord> CreateObject(const std::string *) const override
    {
        return std::make_unique<Queue>();
    }

    ExecResult ExecuteOn(const TxObject &object) override
    {
        if (op_ == BlockOperation::NoBlock)
        {
            return ExecResult::Write;
        }
        return static_cast<const Queue &>(object).length_ > 0
                   ? ExecResult::Read
                   : ExecResult::Block;
    }

    TxObject *CommitOn(TxObject *obj) override
    {
        ++static_cast<Queue *>(obj)->length_;
        return obj;
    }

    std::unique_ptr<TxCommandResult> CreateCommandResult() const override
    {
        return nullptr;
    }

    TxCommandResult *GetResult() override
    {
        return nullptr;
    }

    bool IsVolatile() override
    {
        return false;
    }

    void SetVolatile() override
    {
    }

    bool AblePopBlockRequest(TxObject *object) const override
    {
        return object != nullptr && static_cast<Queue *>(object)->length_ > 0;
    }

    BlockOperation GetBlockOperationType() override
    {
        return op_;
    }

    /** NoBlock to append, BlockLock to wait, or Discard. */
    BlockOperation op_;
};

using TestKey = CompositeKey<int>;
using QueueMap = ObjectCcMap<TestKey, Queue>;
using QueueEntry = CcEntry<TestKey, Queue, false, false>;

/** A leader's shard with a map that has one key. */
class LeaderShard
{
public:
    LeaderShard()
        : table_(
              std::string("queues"), TableType::Primary, TableEngine::EloqKv),
          schema_(table_, "", 1)
    {
        txservice_skip_kv = true;
        Sharder &sharder = Sharder::Instance();
        sharder.leader_term_cache_[kNodeGroup] = kTerm;
        sharder.standby_node_term_cache_ = -1;
        sharder.cc_nodes_init_ = true;
        shards_ = std::make_unique<LocalCcShards>(0,
                                                  kNodeGroup,
                                                  config_,
                                                  factories_.data(),
                                                  nullptr,
                                                  &nodes_,
                                                  1,
                                                  nullptr,
                                                  nullptr,
                                                  true);
        sharder.local_shards_ = shards_.get();
        shards_->BindThreadToFastMetaDataShard(0);
        CcShard &shard = *shards_->GetCcShard(0);
        shard.Init();
        map_ =
            std::make_unique<QueueMap>(&shard, kNodeGroup, table_, 1, &schema_);
    }

    ~LeaderShard()
    {
        map_ = nullptr;
        Sharder &sharder = Sharder::Instance();
        sharder.cc_nodes_init_ = false;
        sharder.local_shards_ = nullptr;
        sharder.leader_term_cache_[kNodeGroup] = -1;
        txservice_skip_kv = false;
    }

    /** @return The transaction that holds the key's write lock, 0 if none. */
    TxNumber WriteLockTx()
    {
        QueueEntry *cce = map_->FindEmplace(key_, false, false)->second;
        const NonBlockingLock *lock = cce->GetKeyLock();
        return lock != nullptr && lock->HasWriteLock() ? lock->WriteLockTx()
                                                       : 0;
    }

    /** A command sent to the key by a transaction of its own. */
    struct Sent
    {
        /**
         * @param node Where to send the command.
         * @param op See QueueCommand.
         * @param txn The transaction.
         */
        Sent(LeaderShard &node, BlockOperation op, TxNumber txn)
            : node_(node), tx_key_(&node.key_), cmd_(op)
        {
            hd_res_.Value().Reset();
            req_.Reset(&node.table_,
                       0,
                       &tx_key_,
                       0,
                       &cmd_,
                       nullptr,
                       txn,
                       kTerm,
                       LocalCcShards::ClockTs(),
                       &hd_res_,
                       CcProtocol::OccRead,
                       IsolationLevel::ReadCommitted,
                       /*commit=*/op == BlockOperation::NoBlock,
                       /*abort_if_oom=*/false);
        }

        /**
         * @brief Runs the command, or runs it again after it was woken.
         * @return Whether it has ended; false if it waits.
         */
        bool Run()
        {
            return node_.map_->Execute(req_);
        }

        LeaderShard &node_;
        TxKey tx_key_;
        QueueCommand cmd_;
        CcHandlerResult<ObjectCommandResult> hd_res_{nullptr};
        ApplyCc req_;
    };

private:
    MockCatalogFactory factory_;
    std::array<CatalogFactory *, 5> factories_{
        &factory_, &factory_, &factory_, &factory_, &factory_};
    std::unordered_map<uint32_t, std::vector<NodeConfig>> nodes_{
        {0, {NodeConfig(0, "127.0.0.1", 8600)}}};
    std::map<std::string, uint32_t> config_{
        {"node_memory_limit_mb", 128},
        {"range_slice_memory_limit_percent", 20},
        {"realtime_sampling", 0},
        {"range_split_worker_num", 1},
        {"core_num", 1},
        {"enable_key_cache", 0},
        {"enable_shard_heap_defragment", 0}};
    std::unique_ptr<LocalCcShards> shards_;
    TableName table_;
    MockTableSchema schema_;
    std::unique_ptr<QueueMap> map_;
    TestKey key_{7};
};
using Sent = LeaderShard::Sent;
}  // namespace

TEST_CASE("A discarded command that was already woken leaves no lock",
          "[blocked-command]")
{
    LeaderShard node;
    Sent waiting(node, BlockOperation::BlockLock, 1);
    REQUIRE_FALSE(waiting.Run());
    REQUIRE(node.WriteLockTx() == 0);

    // The write wakes the command, which holds the lock from now on.
    Sent write(node, BlockOperation::NoBlock, 2);
    REQUIRE(write.Run());
    REQUIRE(node.WriteLockTx() == 1);

    // Its transaction gives up before the command runs again.
    Sent discard(node, BlockOperation::Discard, 1);
    REQUIRE(discard.Run());
    REQUIRE_FALSE(waiting.hd_res_.IsFinished());

    REQUIRE(waiting.Run());
    REQUIRE(waiting.hd_res_.ErrorCode() == CcErrorCode::TASK_EXPIRED);
    REQUIRE(node.WriteLockTx() == 0);

    // The key can be used again.
    Sent next_write(node, BlockOperation::NoBlock, 3);
    REQUIRE(next_write.Run());
    REQUIRE_FALSE(next_write.hd_res_.IsError());
}

TEST_CASE("A discarded command that was already woken wakes the next one",
          "[blocked-command]")
{
    LeaderShard node;
    Sent first(node, BlockOperation::BlockLock, 1);
    Sent second(node, BlockOperation::BlockLock, 2);
    REQUIRE_FALSE(first.Run());
    REQUIRE_FALSE(second.Run());

    Sent write(node, BlockOperation::NoBlock, 3);
    REQUIRE(write.Run());
    REQUIRE(node.WriteLockTx() == 1);
    Sent discard(node, BlockOperation::Discard, 1);
    REQUIRE(discard.Run());

    // The element is still there, so the second command gets it.
    REQUIRE(first.Run());
    REQUIRE(first.hd_res_.IsError());
    REQUIRE(node.WriteLockTx() == 2);
    REQUIRE(second.Run());
    REQUIRE_FALSE(second.hd_res_.IsError());
    REQUIRE(second.hd_res_.Value().lock_acquired_ == LockType::WriteLock);
}

TEST_CASE("A discarded command that still waits is not woken",
          "[blocked-command]")
{
    LeaderShard node;
    Sent waiting(node, BlockOperation::BlockLock, 1);
    REQUIRE_FALSE(waiting.Run());
    Sent discard(node, BlockOperation::Discard, 1);
    REQUIRE(discard.Run());
    REQUIRE(waiting.hd_res_.ErrorCode() == CcErrorCode::TASK_EXPIRED);

    Sent write(node, BlockOperation::NoBlock, 2);
    REQUIRE(write.Run());
    REQUIRE(node.WriteLockTx() == 0);
}
}  // namespace txservice
