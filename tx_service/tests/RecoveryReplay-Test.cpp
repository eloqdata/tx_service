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
 * @file Log replay of an object table while the recovering node flushes and
 * evicts.
 *
 * The log ships a key's records in any order. So a record may arrive after a
 * newer one of its key was applied, flushed and evicted, and must not bring
 * the older value back. The tests drive one shard by hand: records go straight
 * into an ObjectCcMap, and a stub store answers loads when told to.
 */
#include <algorithm>
#include <array>
#include <atomic>
#include <catch2/catch_all.hpp>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <ostream>
#include <random>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#define protected public
#define private public
#include "cc/cc_entry.h"
#include "cc/cc_req_misc.h"
#include "cc/cc_request.h"
#include "cc/cc_shard.h"
#include "cc/local_cc_shards.h"
#include "cc/object_cc_map.h"
#include "data_store_service_client.h"
#include "include/mock/mock_catalog_factory.h"
#include "sharder.h"
#include "tx_command.h"
#include "tx_key.h"
#include "tx_object.h"
#undef private
#undef protected

namespace txservice
{
namespace
{
constexpr NodeGroupId kNodeGroup = 0;
/** The candidate leader term of the recovering node. */
constexpr int64_t kTerm = 5;

/** The test's object type: one integer, with an optional TTL. */
struct Register : public TxObject
{
    Register() = default;

    explicit Register(int64_t value, uint64_t ttl = UINT64_MAX)
        : value_(value), ttl_(ttl)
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

/** What a logged command does to the register. */
enum class Op : char
{
    Set = 'S',     ///< Replaces the value; needs no previous version.
    Add = 'A',     ///< Adds to the value; a missing register counts as 0.
    Del = 'D',     ///< Deletes the register.
    Expire = 'E',  ///< Sets the TTL of an existing register.
};

/** A logged command on a Register. */
struct RegisterCommand : public TxCommand
{
    RegisterCommand(Op op, int64_t operand) : op_(op), operand_(operand)
    {
    }

    /** @return The command's image in the log. */
    std::string Image() const
    {
        std::string image(1, static_cast<char>(op_));
        image.append(reinterpret_cast<const char *>(&operand_),
                     sizeof(operand_));
        return image;
    }

    std::unique_ptr<TxCommand> Clone() override
    {
        return std::make_unique<RegisterCommand>(op_, operand_);
    }

    bool IsReadOnly() const override
    {
        return false;
    }

    bool IsOverwrite() const override
    {
        return op_ == Op::Set;
    }

    bool IsDelete() const override
    {
        return op_ == Op::Del;
    }

    bool WillSetTTL() const override
    {
        return op_ == Op::Expire;
    }

    uint64_t TTLToSet() const override
    {
        return op_ == Op::Expire ? static_cast<uint64_t>(operand_) : UINT64_MAX;
    }

    std::unique_ptr<TxRecord> CreateObject(const std::string *) const override
    {
        return std::make_unique<Register>();
    }

    TxObject *CommitOn(TxObject *obj) override
    {
        auto *reg = static_cast<Register *>(obj);
        if (op_ == Op::Del)
        {
            return nullptr;
        }
        if (op_ == Op::Expire)
        {
            reg->ttl_ = static_cast<uint64_t>(operand_);
            return reg;
        }
        reg->value_ = op_ == Op::Set ? operand_ : reg->value_ + operand_;
        if (op_ == Op::Set)
        {
            reg->ttl_ = UINT64_MAX;
        }
        return reg;
    }

    std::unique_ptr<TxCommandResult> CreateCommandResult() const override
    {
        return nullptr;
    }

    bool ProceedOnNonExistentObject() const override
    {
        return true;
    }

    bool ProceedOnExistentObject() const override
    {
        return true;
    }

    ExecResult ExecuteOn(const TxObject &) override
    {
        return ExecResult::Write;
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

    Op op_;            ///< What to do.
    int64_t operand_;  ///< The operand of all but Op::Del.
};

/** The mock table schema, able to parse RegisterCommand images. */
struct RegisterSchema : public MockTableSchema
{
    using MockTableSchema::MockTableSchema;

    std::unique_ptr<TxCommand> CreateTxCommand(
        std::string_view image) const override
    {
        int64_t operand = 0;
        std::copy_n(image.data() + 1,
                    sizeof(operand),
                    reinterpret_cast<char *>(&operand));
        return std::make_unique<RegisterCommand>(static_cast<Op>(image[0]),
                                                 operand);
    }
};

using TestKey = CompositeKey<int>;
using RegisterMap = ObjectCcMap<TestKey, Register>;
using RegisterEntry = CcEntry<TestKey, Register, false, false>;

/** @return The time in milliseconds, on the clock that TTLs use. */
uint64_t NowMs()
{
    return LocalCcShards::ClockTsInMillseconds();
}

/** One version of a register; no value means deleted. */
struct Version
{
    uint64_t ts_{1};                ///< Commit timestamp.
    std::optional<int64_t> value_;  ///< The value, if the register exists.
    uint64_t ttl_{UINT64_MAX};      ///< The register's TTL.

    /** @return The version as a client sees it: an expired one is deleted. */
    Version Seen() const
    {
        return ttl_ < NowMs() ? Version{ts_, std::nullopt} : *this;
    }

    bool operator==(const Version &) const = default;

    /** Prints the version in a failed check. */
    friend std::ostream &operator<<(std::ostream &os, const Version &version)
    {
        os << version.ts_ << ":";
        return version.value_.has_value() ? os << *version.value_
                                          : os << "deleted";
    }
};

/** How the stub store treats a write older than what it holds. */
enum class StoreRule
{
    KeepsNewest,  ///< Ignores it, as EloqStore does.
    LastWrite,    ///< Applies it, as RocksDB does.
};

/** A data store that answers a load only when CompleteLoads() asks it to. */
class LoadStore : public EloqDS::DataStoreServiceClient
{
public:
    using DataStoreServiceClient::DataStoreServiceClient;

    DataStoreOpStatus FetchRecord(FetchRecordCc *request,
                                  FetchSnapshotCc *snapshot = nullptr) override
    {
        REQUIRE(snapshot == nullptr);
        REQUIRE(request->cc_ng_term_ == kTerm);
        if (!request->tx_key_.IsOwner())
        {
            // The caller's key may be gone when the load completes.
            request->tx_key_ = request->tx_key_.Clone();
        }
        loads_.push_back(request);
        return DataStoreOpStatus::Success;
    }

    /** Writes a version, as a flush would. */
    void Write(int key, const Version &version)
    {
        auto [it, inserted] = versions_.try_emplace(key, version);
        if (!inserted &&
            (rule_ == StoreRule::LastWrite || version.ts_ >= it->second.ts_))
        {
            it->second = version;
        }
    }

    std::map<int, Version> versions_;     ///< The stored versions.
    std::vector<FetchRecordCc *> loads_;  ///< Loads not yet answered.
    StoreRule rule_{StoreRule::KeepsNewest};
};

/** A log record that updates one key. */
struct LogRecord
{
    int key_;               ///< The key.
    uint64_t obj_version_;  ///< The version it was applied on; 1 if unknown.
    uint64_t commit_ts_;    ///< The version it produced.
    /** Whether it does not depend on the version it was applied on. */
    bool ignore_previous_;
    Op op_;               ///< The command.
    int64_t operand_{0};  ///< The command's operand.
    /** The TTL of the version that the record was applied on. */
    uint64_t valid_scope_{UINT64_MAX};
};

/** A recovering node with one shard, driven by hand. */
class RecoveringShard
{
public:
    RecoveringShard()
        : table_(std::string("registers"),
                 TableType::Primary,
                 TableEngine::EloqKv),
          schema_(table_, "", 1)
    {
        Sharder &sharder = Sharder::Instance();
        sharder.leader_term_cache_[kNodeGroup] = -1;
        sharder.candidate_leader_term_cache_[kNodeGroup] = kTerm;
        sharder.standby_node_term_cache_ = -1;
        sharder.candidate_standby_node_term_cache_ = -1;
        sharder.standby_becoming_leader_term_cache_ = -1;
        sharder.cc_nodes_init_ = true;

        cluster_.Initialize("127.0.0.1", 8600);
        store_ = std::make_unique<LoadStore>(
            false, factories_.data(), cluster_, true);
        shards_ = std::make_unique<LocalCcShards>(0,
                                                  kNodeGroup,
                                                  config_,
                                                  factories_.data(),
                                                  nullptr,
                                                  &nodes_,
                                                  1,
                                                  store_.get(),
                                                  nullptr,
                                                  true);
        sharder.local_shards_ = shards_.get();
        shards_->BindThreadToFastMetaDataShard(0);
        Shard().Init();
        map_ = std::make_unique<RegisterMap>(
            &Shard(), kNodeGroup, table_, 1, &schema_);
    }

    ~RecoveringShard()
    {
        CompleteLoads();
        map_ = nullptr;
        Sharder &sharder = Sharder::Instance();
        sharder.cc_nodes_init_ = false;
        sharder.local_shards_ = nullptr;
        sharder.candidate_leader_term_cache_[kNodeGroup] = -1;
    }

    CcShard &Shard()
    {
        return *shards_->GetCcShard(0);
    }

    LoadStore &Store()
    {
        return *store_;
    }

    RegisterMap &Map()
    {
        return *map_;
    }

    /**
     * @brief Replays a record.
     * @return Whether the replay request finished, as opposed to waiting for
     * memory.
     */
    bool Replay(const LogRecord &record)
    {
        std::string blob;
        const auto append = [&blob](auto value)
        { blob.append(reinterpret_cast<const char *>(&value), sizeof(value)); };
        TestKey(int(record.key_)).Serialize(blob);
        append(record.obj_version_);
        append(record.valid_scope_);
        const std::string image =
            RegisterCommand(record.op_, record.operand_).Image();
        append(static_cast<uint32_t>(sizeof(uint8_t) + sizeof(uint16_t) +
                                     sizeof(uint32_t) + image.size()));
        append(static_cast<uint8_t>(record.ignore_previous_));
        append(static_cast<uint16_t>(1));
        append(static_cast<uint32_t>(image.size()));
        blob.append(image);

        on_fly_cnt_ = 1;
        request_.Reset(kNodeGroup,
                       kTerm,
                       table_.StringView(),
                       table_.Type(),
                       table_.Engine(),
                       blob,
                       record.commit_ts_,
                       /*txn=*/0,
                       mux_,
                       status_,
                       on_fly_cnt_,
                       recovery_error_);
        Map().Execute(request_);
        REQUIRE_FALSE(recovery_error_);
        return on_fly_cnt_ == 0;
    }

    /** Answers the loads in flight, newest first, up to @p max of them. */
    void CompleteLoads(size_t max = SIZE_MAX)
    {
        while (max-- > 0 && !store_->loads_.empty())
        {
            FetchRecordCc *load = store_->loads_.back();
            store_->loads_.pop_back();
            auto it = store_->versions_.find(KeyOf(load->tx_key_));
            const Version version =
                it == store_->versions_.end() ? Version{} : it->second;
            load->rec_ts_ = version.ts_;
            load->rec_status_ = version.value_.has_value()
                                    ? RecordStatus::Normal
                                    : RecordStatus::Deleted;
            load->rec_str_.clear();
            if (version.value_.has_value())
            {
                Register(*version.value_, version.ttl_)
                    .Serialize(load->rec_str_);
            }
            load->SetFinish(0);
            while (Shard().ProcessRequests() > 0)
            {
            }
        }
    }

    /** Flushes every entry a checkpoint would, and marks it flushed. */
    void Flush()
    {
        for (const auto &[key, cce] : Entries())
        {
            if (cce->HasBufferedCommandList() || !cce->NeedCkpt())
            {
                continue;
            }
            store_->Write(key, VersionOf(*cce));
            const bool was_dirty = cce->IsDirty();
            cce->SetCkptTs(cce->CommitTs());
            Map().OnEntryFlushed(was_dirty, cce->IsPersistent());
        }
    }

    /** Evicts every entry that can be evicted. */
    void Evict()
    {
        std::vector<LruPage *> pages;
        for (auto &[first_key, page] : Map().ccmp_)
        {
            pages.push_back(page.get());
        }
        for (LruPage *page : pages)
        {
            // Cleaning may merge pages, which removes one of them.
            const bool present = std::any_of(
                Map().ccmp_.begin(),
                Map().ccmp_.end(),
                [page](const auto &item) { return item.second.get() == page; });
            if (present)
            {
                Map().CleanPageAndReBalance(page);
            }
        }
    }

    /** @return The key's entry, or null if the key is not in memory. */
    RegisterEntry *Entry(int key)
    {
        auto it = Map().Find(TestKey(int(key)));
        return it == Map().End() ? nullptr : it->second;
    }

    /** @return The version an entry holds. */
    static Version VersionOf(const RegisterEntry &cce)
    {
        REQUIRE(cce.PayloadStatus() != RecordStatus::Unknown);
        Version version{cce.CommitTs(), std::nullopt};
        if (cce.PayloadStatus() == RecordStatus::Normal)
        {
            version.value_ = cce.payload_.cur_payload_->value_;
            version.ttl_ = cce.payload_.cur_payload_->ttl_;
        }
        return version;
    }

    /** @return What a client would read: memory first, then the store. */
    Version Read(int key)
    {
        const RegisterEntry *cce = Entry(key);
        if (cce != nullptr)
        {
            return VersionOf(*cce).Seen();
        }
        auto it = store_->versions_.find(key);
        return it == store_->versions_.end() ? Version{} : it->second.Seen();
    }

private:
    static int KeyOf(const TxKey &key)
    {
        return std::get<0>(key.GetKey<TestKey>()->Tuple());
    }

    std::vector<std::pair<int, RegisterEntry *>> Entries()
    {
        std::vector<std::pair<int, RegisterEntry *>> entries;
        for (auto &[first_key, page] : Map().ccmp_)
        {
            for (size_t idx = 0; idx < page->Size(); ++idx)
            {
                entries.emplace_back(std::get<0>(page->Key(idx)->Tuple()),
                                     page->Entry(idx));
            }
        }
        return entries;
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
    EloqDS::DataStoreServiceClusterManager cluster_;
    std::unique_ptr<LoadStore> store_;
    std::unique_ptr<LocalCcShards> shards_;
    TableName table_;
    RegisterSchema schema_;
    std::unique_ptr<RegisterMap> map_;

    ReplayLogCc request_;
    bthread::Mutex mux_;
    std::atomic<fault::RecoveryService::WaitingStatus> status_{
        fault::RecoveryService::WaitingStatus::Active};
    std::atomic<size_t> on_fly_cnt_{0};
    bool recovery_error_{false};
};

/** @return A record that sets the key without knowing its last version. */
LogRecord Set(int key, uint64_t commit_ts, int64_t value)
{
    return {key, 1, commit_ts, true, Op::Set, value};
}
}  // namespace

TEST_CASE("Replay applies an overwrite at once before anything is evicted",
          "[recovery-replay]")
{
    RecoveringShard node;
    REQUIRE(node.Replay(Set(1, 50, 5)));
    REQUIRE(node.Store().loads_.empty());
    REQUIRE(node.Read(1) == Version{50, 5});
    // An older record of a key in memory is skipped.
    REQUIRE(node.Replay(Set(1, 30, 3)));
    REQUIRE(node.Read(1) == Version{50, 5});
}

TEST_CASE("Replay does not bring back what an evicted newer version replaced",
          "[recovery-replay]")
{
    RecoveringShard node;
    REQUIRE(node.Replay(Set(1, 90, 9)));
    REQUIRE(node.Replay({2, 1, 90, true, Op::Del}));
    node.Flush();
    node.Evict();
    REQUIRE(node.Entry(1) == nullptr);
    REQUIRE(node.Entry(2) == nullptr);

    for (const int key : {1, 2})
    {
        REQUIRE(node.Replay(Set(key, 50, 5)));
        // The command waits for the load, unapplied, and cannot be flushed.
        REQUIRE(node.Entry(key)->PayloadStatus() == RecordStatus::Unknown);
    }
    REQUIRE(node.Store().loads_.size() == 2);
    node.Flush();
    REQUIRE(node.Store().versions_.at(1) == Version{90, 9});

    node.CompleteLoads();
    REQUIRE(node.Read(1) == Version{90, 9});
    REQUIRE(node.Read(2) == Version{90, std::nullopt});
    for (const int key : {1, 2})
    {
        // Nothing new to flush, and evictable again.
        REQUIRE_FALSE(node.Entry(key)->NeedCkpt());
        REQUIRE(node.Entry(key)->IsFree());
    }
}

TEST_CASE("Replay applies newer commands on the loaded version",
          "[recovery-replay]")
{
    RecoveringShard node;
    for (const int key : {1, 2, 3})
    {
        REQUIRE(node.Replay(Set(key, 50, 5)));
    }
    node.Flush();
    node.Evict();

    // An overwrite that does not know the version it replaced.
    REQUIRE(node.Replay(Set(1, 90, 9)));
    // Two increments, the later one first.
    REQUIRE(node.Replay({2, 70, 90, false, Op::Add, 20}));
    REQUIRE(node.Replay({2, 50, 70, false, Op::Add, 10}));
    // An increment under a record that has expired since.
    REQUIRE(node.Replay({3, 50, 70, false, Op::Add, 10}));
    REQUIRE(node.Replay({3, 70, 90, false, Op::Add, 20, /*valid_scope=*/1}));
    REQUIRE(node.Store().loads_.size() == 3);

    node.CompleteLoads();
    REQUIRE(node.Read(1) == Version{90, 9});
    REQUIRE(node.Read(2) == Version{90, 35});
    REQUIRE(node.Read(3) == Version{90, std::nullopt});
    REQUIRE(node.Entry(1)->NeedCkpt());
    REQUIRE(node.Shard().buffered_cmd_cnt_ == 0);
}

TEST_CASE("A standby's memory becomes the leader's", "[recovery-replay]")
{
    RecoveringShard node;
    // In the data store and evicted.
    for (const int key : {3, 4})
    {
        REQUIRE(node.Replay(Set(key, 50, 5)));
    }
    node.Flush();
    node.Evict();
    // In memory: one version up to the last checkpoint, one after it.
    REQUIRE(node.Replay(Set(1, 60, 6)));
    REQUIRE(node.Replay(Set(2, 70, 7)));
    node.CompleteLoads();
    // Commands that wait: for the key's version in the store, and for an older
    // command, too.
    REQUIRE(node.Replay({3, 50, 70, false, Op::Add, 10}));
    REQUIRE(node.Replay({4, 60, 80, false, Op::Add, 20}));
    REQUIRE(node.Store().loads_.size() == 2);
    REQUIRE(node.Shard().buffered_cmd_cnt_ == 2);
    REQUIRE(node.Map().entries_removed_);

    node.Shard().GiveUpRecordLoads(kNodeGroup, /*keep_entries=*/true);
    EscalateStandbyCcmCc escalate(1, /*last_ckpt_ts=*/60);
    REQUIRE(static_cast<CcMap &>(node.Map()).Execute(escalate));

    REQUIRE_FALSE(node.Entry(1)->NeedCkpt());
    REQUIRE(node.Entry(2)->NeedCkpt());
    REQUIRE(node.Shard().buffered_cmd_cnt_ == 0);
    REQUIRE_FALSE(node.Map().entries_removed_);
    for (const int key : {3, 4})
    {
        REQUIRE_FALSE(node.Entry(key)->HasBufferedCommandList());
        REQUIRE(node.Entry(key)->GetKeyLock() == nullptr);
    }
    // The answers to the standby's loads change nothing.
    node.CompleteLoads();
    REQUIRE(node.Entry(3)->PayloadStatus() == RecordStatus::Unknown);

    // The log ships every write after the checkpoint, whether the memory has
    // it or not.
    REQUIRE(node.Replay(Set(2, 70, 7)));
    REQUIRE(node.Replay(Set(2, 90, 9)));
    REQUIRE(node.Replay({3, 50, 70, false, Op::Add, 10}));
    REQUIRE(node.Replay({4, 60, 80, false, Op::Add, 20}));
    REQUIRE(node.Replay({4, 50, 60, false, Op::Add, 10}));
    node.CompleteLoads();
    REQUIRE(node.Read(1) == Version{60, 6});
    REQUIRE(node.Read(2) == Version{90, 9});
    REQUIRE(node.Read(3) == Version{70, 15});
    REQUIRE(node.Read(4) == Version{80, 35});
    REQUIRE(node.Shard().buffered_cmd_cnt_ == 0);
}

TEST_CASE("Replay of an expired record leaves the entry evictable",
          "[recovery-replay]")
{
    RecoveringShard node;
    REQUIRE(node.Replay({1, 1, 50, true, Op::Set, 5, /*valid_scope=*/1}));
    REQUIRE(node.Read(1) == Version{50, std::nullopt});
    REQUIRE(node.Entry(1)->GetKeyLock() == nullptr);
    node.Flush();
    node.Evict();
    REQUIRE(node.Entry(1) == nullptr);

    // Once evicted, the expired record's delete still wins over older ones,
    // and an older expired record does not delete a newer version.
    REQUIRE(node.Replay(Set(1, 30, 3)));
    node.CompleteLoads();
    REQUIRE(node.Read(1) == Version{50, std::nullopt});

    REQUIRE(node.Replay(Set(1, 90, 9)));
    node.Flush();
    node.Evict();
    REQUIRE(node.Replay({1, 1, 60, true, Op::Set, 6, /*valid_scope=*/1}));
    node.CompleteLoads();
    REQUIRE(node.Read(1) == Version{90, 9});
}

TEST_CASE("The TTL that a transaction's commands leave on their object",
          "[recovery-replay]")
{
    const auto commands = [](std::initializer_list<std::pair<Op, int64_t>> list)
    {
        std::vector<std::unique_ptr<TxCommand>> cmds;
        for (const auto &[op, operand] : list)
        {
            cmds.push_back(std::make_unique<RegisterCommand>(op, operand));
        }
        return cmds;
    };
    REQUIRE(TxnCmd::TTLAfter({}) == UINT64_MAX);
    REQUIRE(TxnCmd::TTLAfter(commands({{Op::Add, 1}})) == UINT64_MAX);
    REQUIRE(TxnCmd::TTLAfter(commands({{Op::Expire, 7}, {Op::Add, 1}})) == 7);
    REQUIRE(TxnCmd::TTLAfter(commands({{Op::Expire, 7}, {Op::Expire, 9}})) ==
            9);
    // The overwrite removes the TTL.
    REQUIRE(TxnCmd::TTLAfter(commands({{Op::Expire, 7}, {Op::Set, 1}})) ==
            UINT64_MAX);
    REQUIRE(TxnCmd(1, 2, false, 5, commands({{Op::Expire, 7}})).valid_scope_ ==
            5);
    REQUIRE(TxnCmd(1, 2, false, UINT64_MAX, commands({{Op::Expire, 7}}))
                .valid_scope_ == 7);
}

TEST_CASE("A record that sets a TTL which has passed is a delete",
          "[recovery-replay]")
{
    RecoveringShard node;
    if (GENERATE(false, true))
    {
        // From here on a record waits for the key's stored version.
        REQUIRE(node.Replay(Set(9, 50, 5)));
        node.Flush();
        node.Evict();
    }
    // A standby whose memory trails the last checkpoint takes over: the replay
    // starts before the checkpoint. By then the store held version 70, expired,
    // and has dropped it: the version that the TTL was set on will not turn up
    // any more.
    REQUIRE(node.Replay({1, 50, 70, false, Op::Expire, 1}));
    node.CompleteLoads();
    REQUIRE(node.Read(1) == Version{70, std::nullopt});
    REQUIRE(node.Shard().buffered_cmd_cnt_ == 0);
    REQUIRE(node.Entry(1)->GetKeyLock() == nullptr);
    REQUIRE(node.Replay(Set(1, 50, 5)));
    REQUIRE(node.Read(1) == Version{70, std::nullopt});

    // A TTL still to come is applied like any command.
    const uint64_t later = NowMs() + 3600 * 1000;
    REQUIRE(node.Replay({2, 50, 70, false, Op::Expire, int64_t(later)}));
    node.CompleteLoads();
    REQUIRE(node.Shard().buffered_cmd_cnt_ == 1);
    REQUIRE(node.Replay(Set(2, 50, 5)));
    REQUIRE(node.Read(2) == Version{70, 5, later});
}

TEST_CASE("An expired key loads as it is stored and does not come back",
          "[recovery-replay]")
{
    RecoveringShard node;
    // From here on a record waits for the key's stored version.
    REQUIRE(node.Replay(Set(9, 50, 5)));
    node.Flush();
    node.Evict();

    // The old leader flushed the key with a TTL that has passed since. The
    // store keeps it while the node recovers.
    node.Store().Write(1, Version{70, 5, 1});
    REQUIRE(node.Replay({1, 50, 70, false, Op::Expire, 1}));
    node.CompleteLoads();
    REQUIRE(node.Read(1) == Version{70, std::nullopt});
    REQUIRE(node.Entry(1)->PayloadStatus() == RecordStatus::Normal);
    REQUIRE(node.Shard().buffered_cmd_cnt_ == 0);
    // Nothing to flush: the entry can go at once.
    REQUIRE_FALSE(node.Entry(1)->NeedCkpt());
    node.Evict();
    REQUIRE(node.Entry(1) == nullptr);

    REQUIRE(node.Replay(Set(1, 50, 5)));
    node.CompleteLoads();
    REQUIRE(node.Read(1) == Version{70, std::nullopt});

    // A key that expires in memory is flushed with its TTL.
    REQUIRE(node.Replay(Set(2, 50, 5)));
    node.CompleteLoads();
    node.Entry(2)->payload_.cur_payload_->ttl_ = 1;
    REQUIRE(node.Read(2) == Version{50, std::nullopt});
    node.Flush();
    REQUIRE(node.Store().versions_.at(2) == Version{50, 5, 1});
}

TEST_CASE("A load replaces an older version that replay applied meanwhile",
          "[recovery-replay]")
{
    RecoveringShard node;
    // An earlier recovery, which did not finish, deleted the key at 90.
    node.Store().Write(1, Version{90, std::nullopt});
    REQUIRE(node.Replay({1, 30, 40, false, Op::Add, 10}));
    REQUIRE(node.Store().loads_.size() == 1);
    REQUIRE(node.Replay(Set(1, 50, 5)));
    REQUIRE(node.Read(1) == Version{50, 5});
    const int64_t dirty = node.Map().dirty_data_key_count_;

    node.CompleteLoads();
    REQUIRE(node.Read(1) == Version{90, std::nullopt});
    REQUIRE(node.Entry(1)->payload_.cur_payload_ == nullptr);
    REQUIRE(node.Entry(1)->IsFree());
    REQUIRE(node.Map().dirty_data_key_count_ == dirty - 1);
    REQUIRE(node.Map().NormalObjectSize() == 0);
}

TEST_CASE(
    "Replay in any order, with flushes and evictions, ends at the "
    "newest version",
    "[recovery-replay]")
{
    const StoreRule rule =
        GENERATE(StoreRule::KeepsNewest, StoreRule::LastWrite);
    const uint32_t seed = GENERATE(range(0u, 60u));
    CAPTURE(static_cast<int>(rule), seed);
    std::mt19937 rng(seed);
    const auto chance = [&rng](int percent)
    { return static_cast<int>(rng() % 100) < percent; };

    constexpr int kKeys = 40;
    constexpr int kRecordsPerKey = 12;
    std::map<int, Version> newest;
    std::map<int, std::vector<Version>> history;
    std::vector<LogRecord> log;
    uint64_t ts = 100;
    for (int n = 0; n < kKeys * kRecordsPerKey; ++n)
    {
        const int key = static_cast<int>(rng() % kKeys);
        Version &version = newest.try_emplace(key).first->second;
        ts += 1 + rng() % 5;
        LogRecord record{key, version.ts_, ts, false, Op::Add};
        record.operand_ = static_cast<int64_t>(rng() % 1000);
        if (chance(40))
        {
            record.op_ = Op::Set;
            record.ignore_previous_ = true;
        }
        else if (version.value_.has_value() && chance(30))
        {
            record.op_ = Op::Del;
        }
        else if (version.value_.has_value() && chance(20))
        {
            // The TTL has passed by the time of the replay.
            record.op_ = Op::Expire;
            record.operand_ = 1;
        }
        else
        {
            // On a missing key a command ignores the previous version.
            record.ignore_previous_ = !version.value_.has_value();
        }
        if (record.ignore_previous_ && chance(50))
        {
            // The old leader had evicted the previous version.
            record.obj_version_ = 1;
        }
        if (record.op_ != Op::Del && chance(5))
        {
            // The key's TTL has passed by the time of the replay.
            record.valid_scope_ = 1;
        }

        const int64_t base =
            record.ignore_previous_ ? 0 : version.value_.value_or(0);
        version.ts_ = ts;
        version.value_ = record.op_ == Op::Set      ? record.operand_
                         : record.op_ == Op::Add    ? base + record.operand_
                         : record.op_ == Op::Expire ? version.value_
                                                    : std::optional<int64_t>();
        log.push_back(record);
        Version &written =
            history.try_emplace(key).first->second.emplace_back(version);
        if (record.op_ == Op::Expire || record.valid_scope_ == 1)
        {
            // Every later record sees the key as deleted.
            written.ttl_ = 1;
            version.value_.reset();
        }
    }

    std::map<int, Version> stored;
    // Sometimes the old leader finished a checkpoint, and the replay starts
    // after it. Or before it: a standby takes over that has not received all
    // writes of the checkpoint.
    uint64_t ckpt_ts = 0;
    uint64_t replay_after = 0;
    if (GENERATE(false, true))
    {
        // Often near the end, so that it covers the last write of many keys.
        const uint64_t span = chance(50) ? 200 : ts - 100;
        ckpt_ts = ts - 1 - rng() % span;
        replay_after = chance(50) ? ckpt_ts - rng() % (ckpt_ts - 98) : ckpt_ts;
    }
    std::erase_if(log,
                  [replay_after](const LogRecord &record)
                  { return record.commit_ts_ <= replay_after; });
    for (const auto &[key, versions] : history)
    {
        const auto covered = std::find_if(versions.rbegin(),
                                          versions.rend(),
                                          [ckpt_ts](const Version &version)
                                          { return version.ts_ <= ckpt_ts; });
        // Once the log has recorded the checkpoint, the store may drop a key
        // that had expired by then.
        const bool dropped =
            covered != versions.rend() && covered->ttl_ < NowMs() && chance(50);
        for (const Version &version : versions)
        {
            // It died in the next one, which had stored some of the keys.
            if (version.ts_ <= ckpt_ts ? !dropped : ckpt_ts > 0 && chance(20))
            {
                stored.insert_or_assign(key, version);
            }
        }
    }
    std::shuffle(log.begin(), log.end(), rng);

    const int flush_percent = static_cast<int>(rng() % 30);
    const auto replay = [&](RecoveringShard &node, size_t records)
    {
        node.Store().rule_ = rule;
        for (size_t idx = 0; idx < records; ++idx)
        {
            REQUIRE(node.Replay(log[idx]));
            if (chance(30))
            {
                node.CompleteLoads(1 + rng() % 4);
            }
            if (chance(flush_percent))
            {
                node.Flush();
            }
            if (chance(flush_percent))
            {
                node.Evict();
            }
        }
        node.CompleteLoads();
    };

    if (GENERATE(false, true))
    {
        // An earlier recovery got halfway: the next leader finds what it
        // flushed, and replays the log from the start.
        RecoveringShard node;
        node.Store().versions_ = stored;
        replay(node, log.size() / 2);
        stored = node.Store().versions_;
        std::shuffle(log.begin(), log.end(), rng);
    }

    RecoveringShard node;
    node.Store().versions_ = stored;
    replay(node, log.size());
    for (const auto &[key, version] : newest)
    {
        if (version.ts_ <= ckpt_ts)
        {
            // The store may have dropped it, with its timestamp.
            REQUIRE(node.Read(key).value_ == version.value_);
            continue;
        }
        CAPTURE(key);
        REQUIRE(node.Read(key) == version);
    }
    REQUIRE(node.Shard().buffered_cmd_cnt_ == 0);

    // The first checkpoint after the recovery leaves the store complete.
    node.Flush();
    for (const auto &[key, version] : newest)
    {
        CAPTURE(key);
        if (version.ts_ > ckpt_ts)
        {
            REQUIRE(node.Store().versions_.at(key).Seen() == version);
        }
    }
}

TEST_CASE("A reused replay request starts at the first key of its record",
          "[recovery-replay]")
{
    bthread::Mutex mux;
    std::atomic<fault::RecoveryService::WaitingStatus> status{
        fault::RecoveryService::WaitingStatus::Active};
    std::atomic<size_t> on_fly_cnt{0};
    bool recovery_error = false;
    ReplayLogCc request;
    const auto reset = [&]
    {
        request.Reset(kNodeGroup,
                      kTerm,
                      "registers",
                      TableType::Primary,
                      TableEngine::EloqKv,
                      "blob",
                      /*commit_ts=*/100,
                      /*txn=*/0,
                      mux,
                      status,
                      on_fly_cnt,
                      recovery_error);
    };
    reset();
    // It waited for memory at a later key, then finished on that core.
    request.SetOffset(3);
    reset();
    REQUIRE(request.Offset() == 0);
}

TEST_CASE("The term of a recovering node", "[recovery-replay]")
{
    RecoveringShard node;
    Sharder &sharder = Sharder::Instance();
    REQUIRE(sharder.LeaderOrCandidateTerm(kNodeGroup) == kTerm);
    REQUIRE(sharder.CheckLeaderOrCandidateTerm(kNodeGroup, kTerm));
    REQUIRE_FALSE(sharder.CheckLeaderOrCandidateTerm(kNodeGroup, kTerm - 1));
    REQUIRE_FALSE(sharder.CheckLeaderTerm(kNodeGroup, kTerm));

    // The recovery ends: the leader term is set before the candidate term is
    // cleared.
    sharder.leader_term_cache_[kNodeGroup] = kTerm;
    REQUIRE(sharder.CheckLeaderOrCandidateTerm(kNodeGroup, kTerm));
    sharder.candidate_leader_term_cache_[kNodeGroup] = -1;
    REQUIRE(sharder.CheckLeaderOrCandidateTerm(kNodeGroup, kTerm));
    sharder.leader_term_cache_[kNodeGroup] = -1;
    REQUIRE(sharder.LeaderOrCandidateTerm(kNodeGroup) == -1);
    REQUIRE_FALSE(sharder.CheckLeaderOrCandidateTerm(kNodeGroup, -1));
    sharder.candidate_leader_term_cache_[kNodeGroup] = kTerm;
}
}  // namespace txservice
