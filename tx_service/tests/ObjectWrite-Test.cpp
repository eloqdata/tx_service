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
 * @file Write commands that commit at once, with and without the key's lock.
 *
 * ObjectCcMap skips the lock if nobody else uses the entry. That must be a
 * shortcut only: the tests run the same random commands on two maps, one of
 * which has a watched key, so that its writes take the lock. The results, the
 * entries, the bookkeeping of the maps and the messages to a standby must be
 * the same after every command. Another test checks that a checkpoint scan,
 * which skips pages by that bookkeeping, finds what the commands changed.
 */
#include <algorithm>
#include <array>
#include <catch2/catch_all.hpp>
#include <cstdint>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <sstream>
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
#include "standby.h"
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
constexpr int64_t kTerm = 5;         ///< The leader term of the node group.
constexpr TxNumber kWatcher = 4711;  ///< The transaction that watches keys.

/** The test's object type: one integer, with an optional TTL. */
struct Register : public TxObject
{
    Register() = default;

    Register(int64_t value, uint64_t ttl) : value_(value), ttl_(ttl)
    {
    }

    bool HasTTL() const override
    {
        return ttl_ != UINT64_MAX;
    }

    uint64_t GetTTL() const override
    {
        return ttl_;
    }

    void Serialize(std::vector<char> &buf, size_t &offset) const override
    {
        std::string image;
        Serialize(image);
        buf.insert(buf.end(), image.begin(), image.end());
        offset += image.size();
    }

    void Serialize(std::string &str) const override
    {
        str.append(reinterpret_cast<const char *>(&value_), sizeof(value_));
        str.append(reinterpret_cast<const char *>(&ttl_), sizeof(ttl_));
    }

    void Deserialize(const char *buf, size_t &offset) override
    {
        std::copy_n(
            buf + offset, sizeof(value_), reinterpret_cast<char *>(&value_));
        offset += sizeof(value_);
        std::copy_n(
            buf + offset, sizeof(ttl_), reinterpret_cast<char *>(&ttl_));
        offset += sizeof(ttl_);
    }

    TxRecord::Uptr DeserializeObject(const char *buf,
                                     size_t &offset) const override
    {
        auto obj = std::make_unique<Register>();
        obj->Deserialize(buf, offset);
        return obj;
    }

    TxRecord::Uptr Clone() const override
    {
        return std::make_unique<Register>(value_, ttl_);
    }

    void Copy(const TxRecord &rhs) override
    {
        value_ = static_cast<const Register &>(rhs).value_;
        ttl_ = static_cast<const Register &>(rhs).ttl_;
    }

    std::string ToString() const override
    {
        return std::to_string(value_);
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

    int64_t value_{0};          ///< The register's value.
    uint64_t ttl_{UINT64_MAX};  ///< When it expires; UINT64_MAX for never.
};

/** The kinds of write commands, named after a Redis command of that kind. */
enum class Op : char
{
    Set,     ///< Replaces the object without looking at the old one.
    SetEx,   ///< Set with a TTL.
    Incr,    ///< Changes the object, or creates it.
    RPushX,  ///< Changes the object if it exists.
    SetNx,   ///< Creates the object if it does not exist.
    Expire,  ///< Sets the TTL of an existing object.
    Del,     ///< Deletes an existing object.
    LPop,    ///< Leaves an existing object empty, which deletes it.
    Refuse,  ///< Runs, but changes nothing, such as HINCRBY on a bad value.
};
constexpr int kOps = 9;  ///< The number of operations.

/** A command on a Register. */
struct RegisterCommand : public TxCommand
{
    RegisterCommand(Op op, int64_t operand, uint64_t ttl)
        : op_(op), operand_(operand), ttl_(ttl)
    {
    }

    /** @return Whether the command is one of @p ops. */
    bool Is(std::initializer_list<Op> ops) const
    {
        return std::find(ops.begin(), ops.end(), op_) != ops.end();
    }

    void Serialize(std::string &str) const override
    {
        str.push_back(static_cast<char>(op_));
        str.append(reinterpret_cast<const char *>(&operand_), sizeof(operand_));
        str.append(reinterpret_cast<const char *>(&ttl_), sizeof(ttl_));
    }

    void Deserialize(std::string_view image) override
    {
        op_ = static_cast<Op>(image[0]);
        std::copy_n(image.data() + 1,
                    sizeof(operand_),
                    reinterpret_cast<char *>(&operand_));
        std::copy_n(image.data() + 1 + sizeof(operand_),
                    sizeof(ttl_),
                    reinterpret_cast<char *>(&ttl_));
    }

    std::unique_ptr<TxCommand> Clone() override
    {
        return std::make_unique<RegisterCommand>(op_, operand_, ttl_);
    }

    bool IsReadOnly() const override
    {
        return false;
    }

    bool IsOverwrite() const override
    {
        return Is({Op::Set, Op::SetEx, Op::Del});
    }

    bool IgnoreOldValue() const override
    {
        return Is({Op::Set, Op::SetEx});
    }

    bool IsDelete() const override
    {
        return op_ == Op::Del;
    }

    bool WillSetTTL() const override
    {
        return Is({Op::SetEx, Op::Expire});
    }

    bool ProceedOnNonExistentObject() const override
    {
        return Is({Op::Set, Op::SetEx, Op::Incr, Op::SetNx, Op::Refuse});
    }

    bool ProceedOnExistentObject() const override
    {
        return op_ != Op::SetNx;
    }

    std::unique_ptr<TxRecord> CreateObject(const std::string *) const override
    {
        return std::make_unique<Register>();
    }

    ExecResult ExecuteOn(const TxObject &object) override
    {
        const auto &reg = static_cast<const Register &>(object);
        seen_ = std::to_string(reg.value_);
        recover_ = std::make_unique<RegisterCommand>(
            Op::SetEx, reg.value_, WillSetTTL() ? ttl_ : reg.ttl_);
        return Is({Op::Del, Op::LPop}) ? ExecResult::Delete
               : op_ == Op::Refuse     ? ExecResult::Fail
                                       : ExecResult::Write;
    }

    TxObject *CommitOn(TxObject *obj) override
    {
        auto *reg = static_cast<Register *>(obj);
        if (Is({Op::Del, Op::LPop}))
        {
            return nullptr;
        }
        if (op_ != Op::Expire)
        {
            reg->value_ =
                Is({Op::Incr, Op::RPushX}) ? reg->value_ + operand_ : operand_;
        }
        if (IsOverwrite() || WillSetTTL())
        {
            reg->ttl_ = WillSetTTL() ? ttl_ : UINT64_MAX;
        }
        return reg;
    }

    std::unique_ptr<TxCommand> RetireExpiredTTLObjectCommand() const override
    {
        return std::make_unique<RegisterCommand>(Op::Del, 0, UINT64_MAX);
    }

    TxCommand *RecoverTTLObjectCommand() override
    {
        return recover_.get();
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

    Op op_;                 ///< What to do.
    int64_t operand_;       ///< The value to set or add.
    uint64_t ttl_;          ///< The TTL of the commands that set one.
    std::string seen_{"-"}; /**< The value the command was executed on, or "-"
                               if it was not executed. */
    std::unique_ptr<RegisterCommand> recover_;  ///< The object's snapshot.
};

/** The mock table schema, able to parse RegisterCommand images. */
struct RegisterSchema : public MockTableSchema
{
    using MockTableSchema::MockTableSchema;

    std::unique_ptr<TxCommand> CreateTxCommand(
        std::string_view image) const override
    {
        auto cmd = std::make_unique<RegisterCommand>(Op::Set, 0, UINT64_MAX);
        cmd->Deserialize(image);
        return cmd;
    }
};

using TestKey = CompositeKey<int>;
using RegisterMap = ObjectCcMap<TestKey, Register>;
using RegisterEntry = CcEntry<TestKey, Register, false, false>;
using RegisterPage = CcPage<TestKey, Register, false, false>;

/** One command, as it is sent to a key. */
struct Step
{
    int key_;          ///< The key.
    Op op_;            ///< The command.
    int64_t operand_;  ///< The command's operand.
    uint64_t ttl_;     ///< The command's TTL.
    uint64_t tx_ts_;   ///< The transaction's timestamp.
    bool remote_;      ///< Whether it comes from another node, serialized.
};

/** A leader's shard with a standby and two maps, one with watched keys. */
class LeaderShard
{
public:
    LeaderShard()
        : table_(std::string("registers"),
                 TableType::Primary,
                 TableEngine::EloqKv),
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
        Shard().Init();
        free_ = std::make_unique<RegisterMap>(
            &Shard(), kNodeGroup, table_, 1, &schema_);
        watched_ = std::make_unique<RegisterMap>(
            &Shard(), kNodeGroup, table_, 1, &schema_);
    }

    ~LeaderShard()
    {
        free_ = nullptr;
        watched_ = nullptr;
        Sharder &sharder = Sharder::Instance();
        sharder.cc_nodes_init_ = false;
        sharder.local_shards_ = nullptr;
        sharder.leader_term_cache_[kNodeGroup] = -1;
        txservice_skip_kv = false;
    }

    CcShard &Shard()
    {
        return *shards_->GetCcShard(0);
    }

    /** @return The key's entry and page, created if missing. */
    static std::pair<RegisterEntry *, RegisterPage *> Entry(RegisterMap &map,
                                                            int key)
    {
        auto it = map.FindEmplace(TestKey(int(key)), false, false);
        REQUIRE(it->second != nullptr);
        return {it->second, it.GetPage()};
    }

    /** Has another transaction watch the key, as WATCH does. */
    void Watch(int key)
    {
        auto [cce, ccp] = Entry(*watched_, key);
        if (cce->GetKeyLock() == nullptr)
        {
            watched_->AcquireReadIntent(cce, ccp, kWatcher, kTerm);
        }
    }

    /**
     * @brief Runs a checkpoint scan.
     * @param map The map to scan.
     * @param last_ckpt_ts The timestamp of the last checkpoint.
     * @return The keys to save and whether each still has an object.
     */
    std::map<int, bool> Scan(RegisterMap &map, uint64_t last_ckpt_ts)
    {
        HashPartitionDataSyncScanCc req(table_,
                                        UINT64_MAX - 1,
                                        kNodeGroup,
                                        kTerm,
                                        /*scan_batch_size=*/1024,
                                        /*round_size=*/UINT64_MAX,
                                        ++last_txn_,
                                        /*include_persisted_data=*/false,
                                        last_ckpt_ts,
                                        nullptr);
        static_cast<CcMap &>(map).Execute(req);
        REQUIRE_FALSE(req.IsError());
        REQUIRE(req.IsDrained());
        std::map<int, bool> found;
        for (size_t i = 0; i < req.accumulated_scan_cnt_; ++i)
        {
            const FlushRecord &rec = req.DataSyncVec()[i];
            const TxKey key = rec.Key();
            REQUIRE(
                found
                    .try_emplace(std::get<0>(key.GetKey<TestKey>()->Tuple()),
                                 rec.payload_status_ == RecordStatus::Normal)
                    .second);
        }
        return found;
    }

    /** Marks the key's value as saved in the store. */
    static void Save(RegisterMap &map, int key)
    {
        RegisterEntry *cce = Entry(map, key).first;
        if (cce->PayloadStatus() != RecordStatus::Unknown)
        {
            const bool was_dirty = cce->IsDirty();
            cce->SetCkptTs(cce->CommitTs());
            map.OnEntryFlushed(was_dirty, cce->IsPersistent());
        }
    }

    /**
     * @brief Runs a command that commits at once.
     * @return All that the command's client, later commands, a checkpoint and
     * a standby can see of it.
     */
    std::string Run(RegisterMap &map, const Step &step)
    {
        const TestKey key(int(step.key_));
        const TxKey tx_key(&key);
        RegisterCommand cmd(step.op_, step.operand_, step.ttl_);
        std::string key_image;
        std::string cmd_image;
        key.Serialize(key_image);
        cmd.Serialize(cmd_image);

        CcHandlerResult<ObjectCommandResult> hd_res(nullptr);
        hd_res.Value().Reset();
        ApplyCc req(!step.remote_);
        const TxNumber txn = ++last_txn_;
        if (step.remote_)
        {
            req.Reset(&table_,
                      0,
                      &key_image,
                      0,
                      &cmd_image,
                      txn,
                      kTerm,
                      step.tx_ts_,
                      &hd_res,
                      CcProtocol::OccRead,
                      IsolationLevel::ReadCommitted,
                      /*commit=*/true,
                      /*abort_if_oom=*/false);
        }
        else
        {
            req.Reset(&table_,
                      0,
                      &tx_key,
                      0,
                      &cmd,
                      nullptr,
                      txn,
                      kTerm,
                      step.tx_ts_,
                      &hd_res,
                      CcProtocol::OccRead,
                      IsolationLevel::ReadCommitted,
                      /*commit=*/true,
                      /*abort_if_oom=*/false);
        }
        REQUIRE(map.Execute(req));
        REQUIRE(hd_res.IsFinished());
        REQUIRE_FALSE(hd_res.IsError());

        const ObjectCommandResult &result = hd_res.Value();
        auto [cce, ccp] = Entry(map, step.key_);
        // No lock is left behind, by either way.
        REQUIRE(result.lock_acquired_ == LockType::NoLock);
        const NonBlockingLock *lock = cce->GetKeyLock();
        REQUIRE((lock == nullptr ||
                 lock->write_lk_type_ ==
                     NonBlockingLock::WriteLockType::NoWritelock));
        REQUIRE_FALSE(Shard().lock_holding_txs_[kNodeGroup].contains(txn));

        std::ostringstream os;
        os << "result: status " << int(result.rec_status_) << ", version "
           << result.commit_ts_ << ", ttl " << result.ttl_ << ", expired "
           << result.ttl_expired_ << ", ttl reset " << result.ttl_reset_
           << ", modified " << result.object_modified_ << ", deleted "
           << result.object_deleted_ << ", snapshot "
           << Hex(result.recover_cmd_image_) << ", executed on "
           << static_cast<RegisterCommand *>(req.GetCommand())->seen_;
        os << "\nentry: status " << int(cce->PayloadStatus()) << ", version "
           << cce->CommitTs() << ", dirty " << cce->IsDirty() << ", saved "
           << cce->IsPersistent();
        if (cce->PayloadStatus() == RecordStatus::Normal)
        {
            os << ", value " << cce->payload_.cur_payload_->value_ << ", ttl "
               << cce->payload_.cur_payload_->ttl_;
        }
        else
        {
            os << ", object left " << (cce->payload_.cur_payload_ != nullptr);
        }
        os << "\nmap: objects " << map.NormalObjectSize() << ", unsaved up to "
           << map.last_dirty_commit_ts_ << ", page unsaved up to "
           << ccp->last_dirty_commit_ts_ << ", earliest TTL "
           << ccp->smallest_ttl_;
        for (const std::string &message : TakeStandbyMessages())
        {
            os << "\nstandby: " << message;
        }
        return os.str();
    }

    std::unique_ptr<RegisterMap> free_;     ///< Nobody else uses its keys.
    std::unique_ptr<RegisterMap> watched_;  ///< Watch() its keys before use.

private:
    static std::string Hex(std::string_view bytes)
    {
        std::ostringstream os;
        for (const unsigned char c : bytes)
        {
            os << std::hex << int(c) << ".";
        }
        return os.str();
    }

    /** @return The messages collected for the standby, which are dropped. */
    std::vector<std::string> TakeStandbyMessages()
    {
        std::vector<std::string> messages;
        if (Shard().pending_standby_batch_.Empty())
        {
            return messages;
        }
        butil::IOBuf batch;
        batch.append(Shard().pending_standby_batch_.Data());
        StandbyForwardBatch::Header header;
        REQUIRE(StandbyForwardBatch::ReadHeader(batch, &header));
        StandbyForwardBatch::ForEachWrite(
            batch.to_string(),
            [&messages](std::string_view write)
            {
                remote::CcMessage msg;
                REQUIRE(msg.ParseFromArray(write.data(),
                                           static_cast<int>(write.size())));
                auto *req = msg.mutable_key_obj_standby_forward_req();
                // These two are never the same for two commands.
                req->clear_forward_seq_id();
                req->clear_tx_number();
                messages.push_back(msg.ShortDebugString());
            });
        Shard().pending_standby_batch_.Clear();
        return messages;
    }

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
    RegisterSchema schema_;
    TxNumber last_txn_{100000};
};
}  // namespace

TEST_CASE("A write without the key's lock does the same as one with it",
          "[object-write]")
{
    const bool with_standby = GENERATE(false, true);
    LeaderShard node;
    if (with_standby)
    {
        node.Shard().AddSubscribedStandby(
            1, node.Shard().NextStandbyMessageSequence(), 1);
    }

    std::mt19937_64 rng(20261226);
    const auto pick = [&rng](int n) { return static_cast<int>(rng() % n); };
    // Transaction times ahead of the clock make the commit timestamps the same
    // in both maps.
    uint64_t tx_ts = LocalCcShards::ClockTs() + 3'600'000'000ULL;
    std::map<Op, int> modified;
    int expired = 0;
    for (int i = 0; i < 20000; ++i)
    {
        const uint64_t now_ms = LocalCcShards::ClockTsInMillseconds();
        const uint64_t ttl =
            pick(3) == 0 ? now_ms - 1000 : now_ms + 3'600'000 + pick(1000);
        tx_ts += 10;
        const Step step{pick(40),
                        static_cast<Op>(pick(kOps)),
                        pick(1000),
                        ttl,
                        tx_ts,
                        pick(4) == 0};
        node.Watch(step.key_);
        RegisterEntry *free_entry =
            LeaderShard::Entry(*node.free_, step.key_).first;
        REQUIRE(free_entry->GetKeyGapLockAndExtraData() == nullptr);

        const std::string without = node.Run(*node.free_, step);
        const std::string with = node.Run(*node.watched_, step);
        INFO("step " << i << ", key " << step.key_ << ", command "
                     << int(step.op_) << ", remote " << step.remote_);
        REQUIRE(without == with);
        REQUIRE(free_entry->GetKeyGapLockAndExtraData() == nullptr);

        if (without.find(", modified 1") != std::string::npos)
        {
            ++modified.try_emplace(step.op_, 0).first->second;
        }
        expired += without.find(", expired 1") != std::string::npos;
        REQUIRE(
            (without.find("standby: ") == std::string::npos || with_standby));
        if (pick(5) == 0)
        {
            const int key = pick(40);
            LeaderShard::Save(*node.free_, key);
            LeaderShard::Save(*node.watched_, key);
        }
    }
    // Every command but the one that changes nothing has changed something.
    REQUIRE(modified.size() == kOps - 1);
    REQUIRE(expired > 100);
}

TEST_CASE("A checkpoint scan finds every change since the last checkpoint",
          "[object-write][checkpoint]")
{
    // The scan yields by time; here it has to end in one go.
    const uint32_t yield_time = FLAGS_hash_partition_ckpt_scan_yield_time_us;
    FLAGS_hash_partition_ckpt_scan_yield_time_us = 60'000'000;
    const bool with_lock = GENERATE(false, true);
    CAPTURE(with_lock);
    LeaderShard node;
    // Without a data store a deleted object would count as saved at once.
    txservice_skip_kv = false;
    RegisterMap &map = with_lock ? *node.watched_ : *node.free_;
    constexpr int kKeys = 90;
    constexpr int kExpired = 3;   ///< A key whose object has expired.
    constexpr int kChanged = 80;  ///< A key on another page.
    if (with_lock)
    {
        node.Watch(kExpired);
        node.Watch(kChanged);
    }
    const uint64_t now_ms = LocalCcShards::ClockTsInMillseconds();
    uint64_t tx_ts = LocalCcShards::ClockTs() + 3'600'000'000ULL;
    for (int key = 0; key < kKeys; ++key)
    {
        const bool expires = key == kExpired;
        node.Run(map,
                 Step{key,
                      expires ? Op::SetEx : Op::Set,
                      key,
                      expires ? now_ms - 1000 : UINT64_MAX,
                      tx_ts += 10,
                      false});
    }
    RegisterPage *changed_page = LeaderShard::Entry(map, kChanged).second;
    REQUIRE(LeaderShard::Entry(map, kExpired).second != changed_page);
    REQUIRE(node.Scan(map, 0).size() == size_t(kKeys));
    for (int key = 0; key < kKeys; ++key)
    {
        LeaderShard::Save(map, key);
    }
    const uint64_t ckpt_ts = tx_ts;
    REQUIRE(node.Scan(map, ckpt_ts).empty());

    // A command that needs an object finds an expired one and removes it.
    node.Run(map, Step{kExpired, Op::RPushX, 1, 0, tx_ts += 10, false});
    REQUIRE(node.Scan(map, ckpt_ts) == std::map<int, bool>{{kExpired, false}});

    node.Run(map, Step{kChanged, Op::Incr, 1, 0, tx_ts += 10, false});
    REQUIRE(node.Scan(map, ckpt_ts) ==
            std::map<int, bool>{{kExpired, false}, {kChanged, true}});

    // The scan does not look at the keys of a page without a later change.
    changed_page->last_dirty_commit_ts_ = ckpt_ts;
    REQUIRE(node.Scan(map, ckpt_ts) == std::map<int, bool>{{kExpired, false}});
    FLAGS_hash_partition_ckpt_scan_yield_time_us = yield_time;
}

TEST_CASE("The records of a checkpoint scan stay in the core's checkpoint heap",
          "[object-write][checkpoint]")
{
    const uint32_t yield_time = FLAGS_hash_partition_ckpt_scan_yield_time_us;
    FLAGS_hash_partition_ckpt_scan_yield_time_us = 60'000'000;
    LeaderShard node;
    RegisterMap &map = *node.free_;
    constexpr int kKeys = 90;
    uint64_t tx_ts = LocalCcShards::ClockTs() + 3'600'000'000ULL;
    for (int key = 0; key < kKeys; ++key)
    {
        node.Run(map,
                 Step{key, Op::Set, key * 7, UINT64_MAX, tx_ts += 10, false});
    }

    // Some ten records end a round.
    constexpr uint64_t kRoundSize = 200;
    const TableName table(
        std::string("registers"), TableType::Primary, TableEngine::EloqKv);
    HashPartitionDataSyncScanCc scan(table,
                                     UINT64_MAX - 1,
                                     kNodeGroup,
                                     kTerm,
                                     /*scan_batch_size=*/1024,
                                     kRoundSize,
                                     /*txn=*/99,
                                     /*include_persisted_data=*/false,
                                     /*previous_ckpt_ts=*/0,
                                     nullptr);
    std::vector<FlushRecord> records;
    size_t rounds = 0;
    while (!scan.IsDrained())
    {
        scan.Reset();
        static_cast<CcMap &>(map).Execute(scan);
        REQUIRE_FALSE(scan.IsError());
        ++rounds;
        const uint64_t size = scan.accumulated_flush_data_size_;
        const size_t count = scan.accumulated_scan_cnt_;
        REQUIRE(scan.ExportedMemory() == size + count * sizeof(FlushRecord));
        if (!scan.IsDrained())
        {
            REQUIRE(scan.IsRoundFull());
            REQUIRE(size >= kRoundSize);
            // Without the last record the round was not full.
            REQUIRE(size - size / count < kRoundSize);
        }
        // The data sync worker takes the records over like this. The scan goes
        // on with empty ones.
        for (size_t i = 0; i < count; ++i)
        {
            records.push_back(std::move(scan.DataSyncVec()[i]));
        }
    }
    REQUIRE(rounds > 5);
    REQUIRE(records.size() == size_t(kKeys));

    std::set<int> keys;
    for (const FlushRecord &rec : records)
    {
        const TxKey tx_key = rec.Key();
        const TestKey &key = *tx_key.GetKey<TestKey>();
        const int id = std::get<0>(key.Tuple());
        keys.insert(id);
        const auto &value =
            static_cast<const BlobTxRecord *>(rec.Payload())->value_;
        Register reg;
        size_t offset = 0;
        reg.Deserialize(value.data(), offset);
        REQUIRE(reg.value_ == id * 7);
        REQUIRE(rec.partition_id_ ==
                Sharder::MapKeyHashToHashPartitionId(key.Hash()));
#if !defined(WITH_JEMALLOC) && !defined(__SANITIZE_ADDRESS__)
        mi_heap_t *heap = node.Shard().GetCkptHeap()->Heap();
        REQUIRE(mi_heap_check_owned(heap, &key));
        REQUIRE(mi_heap_check_owned(heap, value.data()));
#endif
    }
    REQUIRE(keys.size() == size_t(kKeys));
    // No round has left a lock on the key it stopped at.
    for (int key = 0; key < kKeys; ++key)
    {
        REQUIRE(LeaderShard::Entry(map, key).first->GetKeyLock() == nullptr);
    }
    FLAGS_hash_partition_ckpt_scan_yield_time_us = yield_time;

    // The core frees the written records a few at a time and marks their
    // entries as saved. If the term has changed, it only frees them. It looks
    // the map up by the table's name.
    auto &shard_maps = node.Shard().native_ccms_;
    shard_maps.try_emplace(table, std::move(node.free_));
    for (const int64_t term : {kTerm - 1, kTerm})
    {
        absl::flat_hash_map<size_t, std::vector<UpdateCceCkptTsCc::CkptTsEntry>>
            entries;
        std::vector<UpdateCceCkptTsCc::CkptTsEntry> &core_entries =
            entries.try_emplace(0).first->second;
        const size_t half = kKeys / 2;
        const size_t first = term == kTerm ? half : 0;
        for (size_t i = first; i < first + half; ++i)
        {
            FlushRecord &rec = records[i];
            core_entries.emplace_back(
                rec.cce_, rec.commit_ts_, rec.post_flush_size_, &rec);
        }
        UpdateCceCkptTsCc saved(kNodeGroup, term, table, entries);
        node.Shard().Enqueue(&saved);
        size_t slices = 0;
        while (!saved.IsFinished())
        {
            node.Shard().ProcessRequests();
            ++slices;
            const size_t freed =
                std::count_if(records.begin() + first,
                              records.begin() + first + half,
                              [](const FlushRecord &rec)
                              { return rec.Key().KeyPtr() == nullptr; });
            REQUIRE(
                freed ==
                std::min(half, slices * UpdateCceCkptTsCc::FREE_BATCH_SIZE));
        }
        REQUIRE(slices == 2);
        for (size_t i = first; i < first + half; ++i)
        {
            const auto *cce =
                static_cast<VersionedLruEntry<false, false> *>(records[i].cce_);
            REQUIRE(cce->IsPersistent() == (term == kTerm));
        }
    }
    node.free_.reset(
        static_cast<RegisterMap *>(shard_maps.at(table).release()));
    shard_maps.erase(table);
}
}  // namespace txservice
