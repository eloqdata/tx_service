/**
 *    Copyright (C) 2026 EloqData Inc.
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
 * @file
 * @brief Tests for range splits under concurrent writes: rejecting a split on a
 * core that does not have the range, loading a range's size before the split
 * installs the range, replaying a splitting range's new keys, and an
 * acquire-all's acknowledgement and probe.
 *
 * Two shards of one node group run without a TxService: a test enqueues a
 * request and then runs each shard's queue until it is empty.
 */
// brpc before Catch2, whose CHECK macro would replace glog's in brpc's
// inline functions.
#include <brpc/channel.h>
#include <brpc/server.h>
#include <brpc/stream.h>
#include <bthread/mutex.h>

#include <atomic>
#include <catch2/catch_all.hpp>
#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <vector>

#define protected public
#define private public
#include "cc_handler_result.h"
#include "cc_req_misc.h"
#include "cc_request.h"
#include "cc_shard.h"
#include "eloq_string_key_record.h"
#include "fault/log_replay_service.h"
#include "include/mock/mock_catalog_factory.h"
#include "include/mock/mock_data_store_handler.h"
#include "local_cc_shards.h"
#include "range_record.h"
#include "remote/cc_stream_receiver.h"
#include "remote/remote_cc_request.h"
#include "sharder.h"
#include "template_cc_map.h"
#include "tx_key.h"
#include "tx_record.h"
#include "type.h"

namespace txservice
{
namespace
{
using Key = CompositeKey<int>;
/**
 * @brief The data tables' record type. It reports its encoded size, so a
 * write changes a range's size by a known amount; CompositeRecord reports 0.
 */
using Rec = EloqStringRecord;
using Map = TemplateCcMap<Key, Rec, true, true>;

/**
 * @brief A record holding the given bytes.
 *
 * @param bytes The record's encoded value; its length is the record's size.
 * @return The record.
 */
Rec Value(std::string_view bytes)
{
    Rec rec;
    rec.SetEncodedBlob(reinterpret_cast<const unsigned char *>(bytes.data()),
                       bytes.size());
    return rec;
}

constexpr NodeGroupId kNg = 0;
constexpr int64_t kTerm = 5;

/**
 * @brief The mock catalog factory, with the range entries and infinity keys
 * a range-partitioned table of Key needs.
 */
class RangeCatalogFactory : public MockCatalogFactory
{
public:
    std::unique_ptr<TableRangeEntry> CreateTableRange(
        TxKey start_key,
        uint64_t version_ts,
        int64_t partition_id,
        std::unique_ptr<StoreRange> slices = nullptr) override
    {
        return std::make_unique<TemplateTableRangeEntry<Key>>(
            start_key.GetKey<Key>(), version_ts, partition_id);
    }

    TxKey NegativeInfKey() const override
    {
        return TxKey(Key::NegativeInfinity());
    }

    TxKey PositiveInfKey() const override
    {
        return TxKey(Key::PositiveInfinity());
    }
};

/**
 * @brief Two shards of node group kNg, leader at kTerm, owning every bucket,
 * with a recording data store. Built on first use and leaked, so that it
 * outlives every test case.
 */
struct Fixture
{
    Fixture()
        : catalog_factory{&factory, &factory, &factory, &factory, &factory},
          shards(0,
                 kNg,
                 tx_cnf,
                 catalog_factory,
                 nullptr,
                 &ng_configs,
                 1,
                 &store,
                 nullptr,
                 true)
    {
        shards.BindThreadToFastMetaDataShard(0);
        shards.GetCcShard(0)->Init();
        shards.GetCcShard(1)->Init();
        Sharder::Instance(
            0, &ng_configs, 0, nullptr, nullptr, &shards, nullptr, &raft_path);
        // The lightweight shard tests wire the state they use instead of
        // running Sharder::Init().
        Sharder &sharder = Sharder::Instance();
        sharder.node_id_ = 0;
        sharder.native_ng_ = kNg;
        sharder.local_shards_ = &shards;
        sharder.cc_nodes_init_.store(true);
        sharder.ng_leader_cache_[kNg].store(0);
        sharder.ng_leader_term_cache_[kNg] = kTerm;
        sharder.leader_term_cache_[kNg].store(kTerm);
        sharder.candidate_leader_term_cache_[kNg].store(-1);
        sharder.standby_node_term_cache_.store(-1);
        sharder.candidate_standby_node_term_cache_.store(-1);
        shards.InitRangeBuckets(kNg, std::set<NodeGroupId>{kNg}, 1);
    }

    /**
     * @brief Installs an empty cc map of a table on a shard.
     *
     * @param core The shard.
     * @param table The table.
     * @return The map.
     */
    Map *InstallMap(uint16_t core, const TableName &table)
    {
        CcShard *shard = shards.GetCcShard(core);
        auto it = shard->native_ccms_
                      .try_emplace(table,
                                   std::make_unique<Map>(
                                       shard, kNg, table, 1, nullptr, true))
                      .first;
        return static_cast<Map *>(it->second.get());
    }

    /**
     * @brief Runs a shard's queued requests until its queue is empty.
     *
     * @param core The shard.
     */
    void RunQueue(uint16_t core)
    {
        for (int round = 0; round < 100; ++round)
        {
            if (shards.GetCcShard(core)->ProcessRequests() == 0)
            {
                return;
            }
        }
        FAIL("shard " << core << " kept finding requests");
    }

    /** @brief Runs both shards' queues until neither has a request. */
    void RunQueues()
    {
        for (int round = 0; round < 100; ++round)
        {
            if (shards.GetCcShard(0)->ProcessRequests() +
                    shards.GetCcShard(1)->ProcessRequests() ==
                0)
            {
                return;
            }
        }
        FAIL("the shards kept finding requests");
    }

    /**
     * @brief Installs a range-partitioned table's ranges on the node.
     *
     * @param data_table The table (Primary).
     * @param starts Start keys after the first range's (negative infinity),
     * ascending.
     * @param ids The ranges' ids, the first range's first.
     */
    void InstallRanges(const TableName &data_table,
                       const std::vector<int> &starts,
                       const std::vector<int32_t> &ids)
    {
        REQUIRE(ids.size() == starts.size() + 1);
        std::vector<InitRangeEntry> ranges;
        ranges.emplace_back(TxKey(Key::NegativeInfinity()), ids[0], 1);
        for (size_t idx = 0; idx < starts.size(); ++idx)
        {
            ranges.emplace_back(TxKey(std::make_unique<Key>(int{starts[idx]})),
                                ids[idx + 1],
                                1);
        }
        shards.InitTableRanges(RangeTable(data_table), ranges, kNg);
    }

    /**
     * @brief The range table of a data table.
     *
     * @param data_table The table.
     * @return Its range table's name.
     */
    static TableName RangeTable(const TableName &data_table)
    {
        return TableName(data_table.StringView(),
                         TableType::RangePartition,
                         data_table.Engine());
    }

    std::unordered_map<uint32_t, std::vector<NodeConfig>> ng_configs{
        {kNg, {NodeConfig(0, "127.0.0.1", 8600)}}};
    std::map<std::string, uint32_t> tx_cnf{
        {"node_memory_limit_mb", 1000},
        {"enable_key_cache", 0},
        {"reltime_sampling", 0},
        {"range_split_worker_num", 1},
        {"range_slice_memory_limit_percent", 20},
        {"core_num", 2},
        {"realtime_sampling", 0},
        {"checkpointer_interval", 10},
        {"checkpointer_delay_seconds", 0},
        {"checkpointer_min_ckpt_request_interval", 5},
        {"enable_shard_heap_defragment", 0},
        {"node_log_limit_mb", 1000},
        {"collect_active_tx_ts_interval_seconds", 2},
        {"rep_group_cnt", 1},
    };
    RangeCatalogFactory factory;
    CatalogFactory *catalog_factory[5];
    RecordingDataStoreHandler store;
    LocalCcShards shards;
    std::string raft_path;
};

Fixture &F()
{
    static Fixture *fixture = new Fixture();
    return *fixture;
}

/**
 * @brief A table name of the test engine.
 *
 * @param name The table's name.
 * @param type Its type.
 * @return The name.
 */
TableName Table(const char *name, TableType type)
{
    return TableName(std::string(name), type, TableEngine::EloqSql);
}

/**
 * @brief Whether a map holds an entry for a key.
 *
 * @param map The map.
 * @param key The key.
 * @return True if it does.
 */
bool HasEntry(Map *map, const Key &key)
{
    return map->Find(key)->second != nullptr;
}

/**
 * @brief Runs an acquire-all of a key's write lock on both shards, as a
 * range split's AcquireAllOp sends it to this node.
 *
 * @param table The range table.
 * @param key The range's start key.
 * @param txn The split's tx.
 * @param[out] res Receives the result.
 */
void AcquireAll(const TableName &table,
                const Key &key,
                TxNumber txn,
                CcHandlerResult<AcquireAllResult> &res)
{
    TxKey tx_key(&key);
    AcquireAllCc req;
    req.Reset(&table,
              &tx_key,
              kNg,
              txn,
              kTerm,
              false,
              &res,
              2,
              CcProtocol::Locking,
              CcOperation::Write);
    F().shards.GetCcShard(0)->Enqueue(0, &req);
    F().RunQueues();
    REQUIRE(res.IsFinished());
}

TEST_CASE("an acquire-all on a range entry a core lacks fails and creates none",
          "[RangeSplitWrite]")
{
    const TableName table = Table("rsw_acquire", TableType::RangePartition);
    Map *core0 = F().InstallMap(0, table);
    Map *core1 = F().InstallMap(1, table);
    const Key range_start(100);

    // No core has the range entry yet.
    CcHandlerResult<AcquireAllResult> rejected(nullptr);
    AcquireAll(table, range_start, 1001, rejected);
    CHECK(rejected.IsError());
    CHECK(rejected.ErrorCode() == CcErrorCode::RANGE_NOT_INSTALLED);
    CHECK_FALSE(HasEntry(core0, range_start));
    CHECK_FALSE(HasEntry(core1, range_start));

    // With the entry on every core, the acquire-all takes the lock.
    bool emplaced = false;
    core0->FindEmplace(range_start, &emplaced, false, false);
    REQUIRE(emplaced);
    core1->FindEmplace(range_start, &emplaced, false, false);
    REQUIRE(emplaced);
    CcHandlerResult<AcquireAllResult> granted(nullptr);
    AcquireAll(table, range_start, 1002, granted);
    CHECK_FALSE(granted.IsError());
    for (Map *map : {core0, core1})
    {
        NonBlockingLock *lock = map->Find(range_start)->second->GetKeyLock();
        REQUIRE(lock != nullptr);
        CHECK(lock->SearchLock(1002) == LockType::WriteLock);
    }
}

TEST_CASE("a post-write-all on a range entry a core lacks creates none",
          "[RangeSplitWrite]")
{
    const TableName table = Table("rsw_post_write", TableType::RangePartition);
    Map *core0 = F().InstallMap(0, table);
    Map *core1 = F().InstallMap(1, table);
    const Key range_start(200);
    TxKey tx_key(&range_start);
    Rec rec = Value("v");

    CcHandlerResult<PostProcessResult> res(nullptr);
    PostWriteAllCc req;
    req.Reset(&table,
              &tx_key,
              kNg,
              2001,
              50,
              &rec,
              OperationType::Update,
              &res,
              PostWriteType::Commit,
              kTerm,
              false);
    F().shards.GetCcShard(0)->Enqueue(0, &req);
    F().RunQueues();
    REQUIRE(res.IsFinished());
    CHECK_FALSE(res.IsError());
    CHECK_FALSE(HasEntry(core0, range_start));
    CHECK_FALSE(HasEntry(core1, range_start));
}

TEST_CASE("a range size counts as loading once a load has started",
          "[RangeSplitWrite]")
{
    const TableName table = Table("rsw_load_started", TableType::Primary);
    Map *map = F().InstallMap(0, table);
    constexpr uint32_t kRange = 7;

    CHECK_FALSE(map->RangeSizeLoadStarted(kRange));
    map->range_sizes_.try_emplace(
        kRange,
        std::make_tuple(
            static_cast<int32_t>(RangeSizeStatus::kNotInitialized), 0, false));
    CHECK_FALSE(map->RangeSizeLoadStarted(kRange));
    std::get<0>(map->range_sizes_.find(kRange)->second) =
        static_cast<int32_t>(RangeSizeStatus::kLoading);
    CHECK(map->RangeSizeLoadStarted(kRange));
    map->InitRangeSize(kRange, 300);
    CHECK(map->RangeSizeLoadStarted(kRange));
    CHECK(std::get<0>(map->range_sizes_.find(kRange)->second) == 300);
}

/**
 * @brief The range size a map counts for a range.
 *
 * @param map The map.
 * @param range The range id.
 * @return The size, or a RangeSizeStatus value while it is not known.
 */
int32_t RangeSize(Map *map, uint32_t range)
{
    auto it = map->range_sizes_.find(range);
    REQUIRE(it != map->range_sizes_.end());
    return std::get<0>(it->second);
}

/**
 * @brief The size change a map holds back for a range while the range's size
 * is loading or the range is splitting.
 *
 * @param map The map.
 * @param range The range id.
 * @return The held-back change.
 */
int32_t RangeDelta(Map *map, uint32_t range)
{
    auto it = map->range_sizes_.find(range);
    REQUIRE(it != map->range_sizes_.end());
    return std::get<1>(it->second);
}

/**
 * @brief Starts a range's size load on shard 0 as the first write to the
 * range there does, and runs the shard.
 *
 * @param map The data table's map on shard 0.
 * @param range The range id.
 * @param delta The write's size change.
 */
void FirstWrite(Map *map, uint32_t range, int32_t delta)
{
    map->UpdateRangeSize(range, delta, false);
    F().RunQueue(0);
}

TEST_CASE("a write reads its range's size by the range's start key",
          "[RangeSplitWrite]")
{
    RecordingDataStoreHandler &store = F().store;
    const TableName table = Table("rsw_read_size", TableType::Primary);
    Map *map = F().InstallMap(0, table);
    constexpr uint32_t kRange = 6;
    F().InstallRanges(table, {100}, {3, static_cast<int32_t>(kRange)});
    const size_t range_fetches = store.range_fetches_.size();
    const size_t size_fetches = store.size_fetches_.size();

    // The node has the range, so the size load reads the size.
    FirstWrite(map, kRange, 10);
    CHECK(store.range_fetches_.size() == range_fetches);
    REQUIRE(store.size_fetches_.size() == size_fetches + 1);
    FetchTableRangeSizeCc *size = store.size_fetches_.back();
    CHECK(size->partition_id_ == static_cast<int32_t>(kRange));
    REQUIRE(size->start_key_.KeyPtr() != nullptr);
    CHECK(*size->start_key_.GetKey<Key>() == Key(100));
    CHECK(RangeSize(map, kRange) ==
          static_cast<int32_t>(RangeSizeStatus::kLoading));

    size->store_range_size_ = 500;
    size->SetFinish(0);
    F().RunQueue(0);

    // The write's delta counted meanwhile is merged with the loaded size.
    CHECK(RangeSize(map, kRange) == 510);
    CHECK(map->RangeSizeLoadStarted(kRange));
}

TEST_CASE(
    "a write whose range the node lacks takes the size from the table's "
    "range load",
    "[RangeSplitWrite]")
{
    RecordingDataStoreHandler &store = F().store;
    const TableName table = Table("rsw_load_ranges", TableType::Primary);
    Map *map = F().InstallMap(0, table);
    constexpr uint32_t kRange = 7;
    const size_t range_fetches = store.range_fetches_.size();
    const size_t size_fetches = store.size_fetches_.size();

    // The node does not have the range yet, so the size load loads the
    // table's ranges.
    FirstWrite(map, kRange, 10);
    REQUIRE(store.range_fetches_.size() == range_fetches + 1);
    CHECK(RangeSize(map, kRange) ==
          static_cast<int32_t>(RangeSizeStatus::kLoading));

    // The data store has the new range, with its size.
    FetchTableRangesCc *ranges = store.range_fetches_.back();
    ranges->ranges_vec_.emplace_back(TxKey(Key::NegativeInfinity()), 3, 1, 40);
    ranges->ranges_vec_.emplace_back(TxKey(std::make_unique<Key>(100)),
                                     static_cast<int32_t>(kRange),
                                     1,
                                     500);
    ranges->SetFinish(0);
    F().RunQueue(0);

    // The size comes from the loaded range, without a size read, and the
    // write's delta counted meanwhile is merged with it.
    CHECK(store.size_fetches_.size() == size_fetches);
    CHECK(RangeSize(map, kRange) == 510);
    CHECK(map->RangeSizeLoadStarted(kRange));
}

TEST_CASE("a failed or empty range load leaves the size for a later write",
          "[RangeSplitWrite]")
{
    RecordingDataStoreHandler &store = F().store;

    SECTION("The table's ranges cannot be read")
    {
        const TableName table = Table("rsw_load_fails", TableType::Primary);
        Map *map = F().InstallMap(0, table);
        FirstWrite(map, 8, 10);
        store.range_fetches_.back()->SetFinish(
            static_cast<int>(CcErrorCode::DATA_STORE_ERR));
        F().RunQueue(0);
        CHECK(RangeSize(map, 8) ==
              static_cast<int32_t>(RangeSizeStatus::kNotInitialized));
        CHECK_FALSE(map->RangeSizeLoadStarted(8));
    }
    SECTION("The data store does not have the range either")
    {
        const TableName table = Table("rsw_load_missing", TableType::Primary);
        Map *map = F().InstallMap(0, table);
        const size_t size_fetches = store.size_fetches_.size();
        FirstWrite(map, 9, 10);
        FetchTableRangesCc *ranges = store.range_fetches_.back();
        ranges->ranges_vec_.emplace_back(TxKey(Key::NegativeInfinity()), 3, 1);
        ranges->SetFinish(0);
        F().RunQueue(0);
        CHECK(store.size_fetches_.size() == size_fetches);
        CHECK(RangeSize(map, 9) ==
              static_cast<int32_t>(RangeSizeStatus::kNotInitialized));
    }
}

/** The value every replayed insert writes. */
constexpr std::string_view kReplayValue = "value";
/** The size change of replaying one insert of a new key: the key reports 0. */
constexpr int32_t kInsertSize = static_cast<int32_t>(kReplayValue.size());

/**
 * @brief A data log record of inserted keys, as a tx writes it.
 *
 * @param keys The keys, each with value kReplayValue.
 * @return The log blob.
 */
std::string InsertBlob(const std::vector<int> &keys)
{
    std::string blob;
    for (int k : keys)
    {
        Key(int{k}).Serialize(blob);
        blob.push_back(static_cast<char>(OperationType::Insert));
        Value(kReplayValue).Serialize(blob);
    }
    return blob;
}

/**
 * @brief Replays a data log record on the node, as the recovery service
 * does for a log group's record, starting on shard 0.
 *
 * @param table The data table.
 * @param blob The record.
 * @param commit_ts The tx's commit ts.
 */
void Replay(const TableName &table, const std::string &blob, uint64_t commit_ts)
{
    bthread::Mutex mux;
    std::atomic<fault::RecoveryService::WaitingStatus> status{
        fault::RecoveryService::WaitingStatus::Active};
    std::atomic<size_t> on_fly_cnt{1};
    bool recovery_error = false;
    ReplayLogCc req;
    req.Reset(kNg,
              kTerm,
              table.StringView(),
              table.Type(),
              table.Engine(),
              blob,
              commit_ts,
              3001,
              mux,
              status,
              on_fly_cnt,
              recovery_error);
    F().shards.GetCcShard(0)->Enqueue(0, &req);
    F().RunQueues();
    REQUIRE(on_fly_cnt.load() == 0);
    REQUIRE_FALSE(recovery_error);
}

/**
 * @brief The commit ts of a key's entry in a map.
 *
 * @param map The map.
 * @param key The key.
 * @return The commit ts, or 0 if the map has no entry.
 */
uint64_t CommitTs(Map *map, int key)
{
    auto *cce = map->Find(Key(int{key}))->second;
    return cce == nullptr ? 0 : cce->CommitTs();
}

TEST_CASE(
    "replay writes a splitting range's new key on both cores, counting it "
    "toward the new range",
    "[RangeSplitWrite]")
{
    // Range 2 (core 0) splits at key 100 into range 3 (core 1). While it
    // splits, writers write range 3's keys to both cores, but the log holds
    // each key once.
    const TableName table = Table("rsw_replay", TableType::Primary);
    constexpr uint64_t kDirtyTs = 50;
    // Catch runs the body once per section; set the node up once.
    static Map *const core0 = F().InstallMap(0, table);
    static Map *const core1 = F().InstallMap(1, table);
    static const bool set_up = [&]()
    {
        F().InstallRanges(table, {}, {2});
        const Key split_key(100);
        std::vector<TxKey> new_starts;
        new_starts.emplace_back(&split_key);
        F().shards.UploadNewRangeInfo<Key>(Fixture::RangeTable(table),
                                           kNg,
                                           *Key::NegativeInfinity(),
                                           new_starts,
                                           {3},
                                           kDirtyTs);
        core0->InitRangeSize(2, 0, true, true);
        core1->InitRangeSize(3, 0, true, true);
        return true;
    }();
    REQUIRE(set_up);

    // Sections run one after another on the same maps: compare each range's
    // size and held-back change with their values before the replay.
    const int32_t old_size = RangeSize(core0, 2);
    const int32_t old_delta = RangeDelta(core0, 2);
    const int32_t new_size = RangeSize(core1, 3);
    const int32_t new_delta = RangeDelta(core1, 3);

    SECTION("A key of the new range committed after the split began")
    {
        Replay(table, InsertBlob({150}), kDirtyTs + 10);
        CHECK(CommitTs(core0, 150) == kDirtyTs + 10);
        CHECK(CommitTs(core1, 150) == kDirtyTs + 10);
        // The old range's copy counts toward no range, the new range's copy
        // toward the new range, held back while the range splits.
        CHECK(RangeSize(core0, 2) == old_size);
        CHECK(RangeDelta(core0, 2) == old_delta);
        CHECK(core0->range_sizes_.count(3) == 0);
        CHECK(RangeSize(core1, 3) == new_size);
        CHECK(RangeDelta(core1, 3) == new_delta + kInsertSize);
    }
    SECTION("A key of the new range committed before the split began")
    {
        // Not written while the range was dirty: only its range's core, and
        // it counts toward that range's size.
        Replay(table, InsertBlob({160}), kDirtyTs - 10);
        CHECK(CommitTs(core0, 160) == kDirtyTs - 10);
        CHECK(CommitTs(core1, 160) == 0);
        CHECK(RangeSize(core0, 2) == old_size + kInsertSize);
        CHECK(RangeDelta(core0, 2) == old_delta);
        CHECK(RangeSize(core1, 3) == new_size);
        CHECK(RangeDelta(core1, 3) == new_delta);
    }
    SECTION("A key that stays in the old range")
    {
        // Written while the range was dirty: its change is held back.
        Replay(table, InsertBlob({50}), kDirtyTs + 10);
        CHECK(CommitTs(core0, 50) == kDirtyTs + 10);
        CHECK(CommitTs(core1, 50) == 0);
        CHECK(RangeSize(core0, 2) == old_size);
        CHECK(RangeDelta(core0, 2) == old_delta + kInsertSize);
        CHECK(RangeSize(core1, 3) == new_size);
        CHECK(RangeDelta(core1, 3) == new_delta);
    }
}
/**
 * @brief A request that only carries a tx number, for taking a key lock
 * directly; the lock reads only Txn() off it.
 */
struct StubCcRequest : public CcRequestBase
{
    explicit StubCcRequest(TxNumber txn)
    {
        tx_number_ = txn;
        proto_ = CcProtocol::Locking;
        isolation_level_ = IsolationLevel::RepeatableRead;
    }

    bool Execute(CcShard &) override
    {
        return false;
    }
};

TEST_CASE(
    "a probe answers Granted when the transaction holds the lock asked "
    "for",
    "[RangeSplitWrite]")
{
    using remote::RemoteBlockReqCheckCc;
    const TableName table = Table("rsw_probe", TableType::RangePartition);
    Map *map = F().InstallMap(0, table);
    const Key range_start(300);
    bool emplaced = false;
    auto it = map->FindEmplace(range_start, &emplaced, false, false);
    REQUIRE(emplaced);
    NonBlockingLock &lock = it->second->GetOrCreateKeyLock(
        F().shards.GetCcShard(0), map, it.GetPage());
    // Tx 4001 holds the lock and tx 4002 waits for it. Static, because they
    // stay in the lock after the test.
    static StubCcRequest holder(4001);
    static StubCcRequest waiter(4002);
    REQUIRE(lock.AcquireLock(&holder,
                             CcProtocol::Locking,
                             LockType::WriteLock) == LockOpStatus::Successful);
    REQUIRE(lock.AcquireLock(&waiter,
                             CcProtocol::Locking,
                             LockType::WriteLock) == LockOpStatus::Blocked);
    lock.InsertBlockingQueue(&waiter, LockType::WriteLock);

    // One core's view.
    CHECK(RemoteBlockReqCheckCc::ProbeLock(lock, 4002, LockType::WriteLock) ==
          AckStatus::BlockQueue);
    CHECK(RemoteBlockReqCheckCc::ProbeLock(lock, 4001, LockType::WriteLock) ==
          AckStatus::Granted);
    // A write lock also covers a read.
    CHECK(RemoteBlockReqCheckCc::ProbeLock(lock, 4001, LockType::ReadLock) ==
          AckStatus::Granted);
    // A transaction that neither waits nor holds a lock.
    CHECK(RemoteBlockReqCheckCc::ProbeLock(lock, 4003, LockType::WriteLock) ==
          AckStatus::Finished);

    // A weaker lock than the one asked for is not granted: tx 4004 holds a
    // read lock on another key.
    auto read_it = map->FindEmplace(Key(301), &emplaced, false, false);
    REQUIRE(emplaced);
    NonBlockingLock &read_locked = read_it->second->GetOrCreateKeyLock(
        F().shards.GetCcShard(0), map, read_it.GetPage());
    static StubCcRequest reader(4004);
    REQUIRE(read_locked.AcquireLock(
                &reader, CcProtocol::Locking, LockType::ReadLock) ==
            LockOpStatus::Successful);
    CHECK(RemoteBlockReqCheckCc::ProbeLock(
              read_locked, 4004, LockType::ReadLock) == AckStatus::Granted);
    CHECK(RemoteBlockReqCheckCc::ProbeLock(
              read_locked, 4004, LockType::WriteLock) == AckStatus::Finished);

    // A write intent covers a read but not a write lock: tx 4005 holds a
    // write intent on a third key.
    auto intent_it = map->FindEmplace(Key(302), &emplaced, false, false);
    REQUIRE(emplaced);
    NonBlockingLock &intent_locked = intent_it->second->GetOrCreateKeyLock(
        F().shards.GetCcShard(0), map, intent_it.GetPage());
    static StubCcRequest intender(4005);
    REQUIRE(intent_locked.AcquireLock(
                &intender, CcProtocol::Locking, LockType::WriteIntent) ==
            LockOpStatus::Successful);
    CHECK(RemoteBlockReqCheckCc::ProbeLock(
              intent_locked, 4005, LockType::ReadLock) == AckStatus::Granted);
    CHECK(RemoteBlockReqCheckCc::ProbeLock(
              intent_locked, 4005, LockType::WriteLock) == AckStatus::Finished);

    // The answer over all cores.
    CHECK(RemoteBlockReqCheckCc::ProbeAnswer(true, true, true) ==
          AckStatus::ErrorTerm);
    CHECK(RemoteBlockReqCheckCc::ProbeAnswer(false, false, false) ==
          AckStatus::BlockQueue);
    CHECK(RemoteBlockReqCheckCc::ProbeAnswer(false, true, true) ==
          AckStatus::Granted);
    // A core found the request neither waiting nor holding the lock, or found
    // the lock gone.
    CHECK(RemoteBlockReqCheckCc::ProbeAnswer(false, true, false) ==
          AckStatus::Finished);
}

TEST_CASE(
    "a Granted probe reports the lock's validation ts and the key's "
    "commit ts",
    "[RangeSplitWrite]")
{
    using remote::RemoteBlockReqCheckCc;
    const TableName table = Table("rsw_probe_ts", TableType::RangePartition);
    Map *map = F().InstallMap(0, table);
    CcShard &ccs = *F().shards.GetCcShard(0);
    bool emplaced = false;

    // Tx 4006 holds the write lock on a key committed at ts 500. The grant
    // took a ts ahead of the shard's clock.
    auto it = map->FindEmplace(Key(310), &emplaced, false, false);
    REQUIRE(emplaced);
    it->second->SetCommitTsPayloadStatus(500, RecordStatus::Normal);
    NonBlockingLock &lock =
        it->second->GetOrCreateKeyLock(&ccs, map, it.GetPage());
    static StubCcRequest holder(4006);
    REQUIRE(lock.AcquireLock(&holder,
                             CcProtocol::Locking,
                             LockType::WriteLock) == LockOpStatus::Successful);
    const uint64_t lock_ts = ccs.Now() + 1000000;
    lock.SetWLockTs(lock_ts);
    {
        const auto [vali_ts, commit_ts] = RemoteBlockReqCheckCc::GrantedTs(
            ccs, *it->second->GetKeyGapLockAndExtraData());
        CHECK(vali_ts >= lock_ts);
        CHECK(vali_ts >= ccs.LastReadTs());
        CHECK(commit_ts == 500);
    }

    // Tx 4007 holds the write lock on a key with no committed version, and
    // no grant ts is set on its lock.
    auto new_it = map->FindEmplace(Key(311), &emplaced, false, false);
    REQUIRE(emplaced);
    NonBlockingLock &new_lock =
        new_it->second->GetOrCreateKeyLock(&ccs, map, new_it.GetPage());
    static StubCcRequest inserter(4007);
    REQUIRE(new_lock.AcquireLock(
                &inserter, CcProtocol::Locking, LockType::WriteLock) ==
            LockOpStatus::Successful);
    const uint64_t before = ccs.Now();
    {
        const auto [vali_ts, commit_ts] = RemoteBlockReqCheckCc::GrantedTs(
            ccs, *new_it->second->GetKeyGapLockAndExtraData());
        CHECK(vali_ts >= before);
        CHECK(vali_ts >= ccs.LastReadTs());
        CHECK(commit_ts == 0);
    }
}

/**
 * @brief An acquire-all's result as AcquireAllOp sets it up for a request sent
 * to another node: not yet acknowledged, and, like the op's post lambda,
 * lowering the op's acknowledgement count if it fails before it is
 * acknowledged.
 */
struct RemoteAcquireAllResult
{
    RemoteAcquireAllResult()
    {
        res.Value().Reset();
        res.Value().remote_ack_cnt_ = &ack_cnt;
        res.post_lambda_ = [this](CcHandlerResult<AcquireAllResult> *hres)
        {
            if (hres->IsError() && hres->Value().node_term_ < 0)
            {
                ack_cnt.fetch_sub(1, std::memory_order_relaxed);
            }
        };
    }

    /** The op's count of unacknowledged remote requests: this one. */
    std::atomic<int32_t> ack_cnt{1};
    /** The request's result. */
    CcHandlerResult<AcquireAllResult> res{nullptr};
};

/**
 * @brief A remote node's acknowledgement of an acquire-all that waits on
 * core 1 of the node.
 *
 * @param err The error the request failed with on another core, NO_ERROR if
 * none.
 * @param vali_ts The validation ts of the cores granted on their first run.
 * @return The message.
 */
remote::AcquireAllResponse Ack(CcErrorCode err, uint64_t vali_ts = 0)
{
    remote::AcquireAllResponse resp;
    resp.set_is_ack(true);
    resp.set_error_code(static_cast<int>(err));
    resp.set_vali_ts(vali_ts);
    resp.set_node_term(kTerm);
    remote::CceAddr_msg *addr = resp.add_ack_cce_addr();
    addr->set_cce_lock_ptr(0x1000);
    addr->set_term(kTerm);
    addr->set_core_id(1);
    addr->set_node_group_id(kNg);
    return resp;
}

/**
 * @brief A remote node's response to an acquire-all.
 *
 * @param err The request's error, NO_ERROR if it was granted on every core.
 * @param vali_ts The validation ts of a granted request.
 * @return The message.
 */
remote::AcquireAllResponse Response(CcErrorCode err, uint64_t vali_ts)
{
    remote::AcquireAllResponse resp;
    resp.set_is_ack(false);
    resp.set_error_code(static_cast<int>(err));
    resp.set_node_term(kTerm);
    resp.set_vali_ts(vali_ts);
    return resp;
}

TEST_CASE(
    "an acquire-all that failed on one core and waits on another finishes "
    "only with its failure",
    "[RangeSplitWrite]")
{
    RemoteAcquireAllResult remote;
    CcHandlerResult<AcquireAllResult> &res = remote.res;

    // Core 0 failed and core 1 is waiting. The acknowledgement acknowledges
    // the request and carries the error, but does not finish it.
    remote::ApplyAcquireAllResponse(res, Ack(CcErrorCode::RANGE_NOT_INSTALLED));
    CHECK(remote.ack_cnt.load() == 0);
    CHECK_FALSE(res.IsFinished());
    CHECK(res.Value().ack_err_ == CcErrorCode::RANGE_NOT_INSTALLED);
    REQUIRE(res.Value().blocked_remote_cce_addr_.size() == 1);
    CHECK(res.Value().blocked_remote_cce_addr_.at(0).CoreId() == 1);

    SECTION("A probe while core 1 still waits keeps the tx waiting")
    {
        remote::ApplyAcquireAllBlockCheckStatus(res, AckStatus::BlockQueue, 0);
        CHECK_FALSE(res.IsFinished());
    }
    SECTION("A probe that finds core 1 granted finishes it with the error")
    {
        remote::ApplyAcquireAllBlockCheckStatus(res, AckStatus::Granted, 77);
        REQUIRE(res.IsFinished());
        CHECK(res.ErrorCode() == CcErrorCode::RANGE_NOT_INSTALLED);
        CHECK(remote.ack_cnt.load() == 0);
    }
    SECTION("A probe that finds it finished keeps the error")
    {
        remote::ApplyAcquireAllBlockCheckStatus(res, AckStatus::Finished, 0);
        REQUIRE(res.IsFinished());
        CHECK(res.ErrorCode() == CcErrorCode::RANGE_NOT_INSTALLED);
    }
    SECTION("The response finishes it with the rejection")
    {
        remote::ApplyAcquireAllResponse(
            res, Response(CcErrorCode::RANGE_NOT_INSTALLED, 0));
        REQUIRE(res.IsFinished());
        CHECK(res.ErrorCode() == CcErrorCode::RANGE_NOT_INSTALLED);
        // Acknowledged once, by the acknowledgement.
        CHECK(remote.ack_cnt.load() == 0);
    }
}

TEST_CASE("an acquire-all that waits on a node without failing is unchanged",
          "[RangeSplitWrite]")
{
    RemoteAcquireAllResult remote;
    CcHandlerResult<AcquireAllResult> &res = remote.res;

    remote::ApplyAcquireAllResponse(res, Ack(CcErrorCode::NO_ERROR));
    CHECK(remote.ack_cnt.load() == 0);
    CHECK_FALSE(res.IsFinished());
    CHECK(res.Value().ack_err_ == CcErrorCode::NO_ERROR);

    SECTION("A probe that finds the waiting core granted finishes it")
    {
        remote::ApplyAcquireAllBlockCheckStatus(res, AckStatus::Granted, 77);
        REQUIRE(res.IsFinished());
        CHECK_FALSE(res.IsError());
        CHECK(res.Value().last_vali_ts_ == 77);
    }
    SECTION("The response finishes it")
    {
        remote::ApplyAcquireAllResponse(res,
                                        Response(CcErrorCode::NO_ERROR, 88));
        REQUIRE(res.IsFinished());
        CHECK_FALSE(res.IsError());
        CHECK(res.Value().last_vali_ts_ == 88);
    }
    SECTION("A failure on its response, without an acknowledgement first")
    {
        RemoteAcquireAllResult unacked;
        remote::ApplyAcquireAllResponse(
            unacked.res, Response(CcErrorCode::RANGE_NOT_INSTALLED, 0));
        REQUIRE(unacked.res.IsFinished());
        CHECK(unacked.res.ErrorCode() == CcErrorCode::RANGE_NOT_INSTALLED);
        // The response acknowledges it (through the op's post lambda).
        CHECK(unacked.ack_cnt.load() == 0);
    }
    SECTION("A probe that finds it neither waiting nor granted finishes it")
    {
        remote::ApplyAcquireAllBlockCheckStatus(res, AckStatus::Finished, 0);
        REQUIRE(res.IsFinished());
        CHECK(res.ErrorCode() == CcErrorCode::REQUEST_LOST);
    }
    SECTION("A probe after the node's term changed finishes it")
    {
        remote::ApplyAcquireAllBlockCheckStatus(res, AckStatus::ErrorTerm, 0);
        REQUIRE(res.IsFinished());
        CHECK(res.ErrorCode() == CcErrorCode::NG_TERM_CHANGED);
    }
}

TEST_CASE(
    "a Granted probe answer keeps the validation ts of the cores granted at "
    "once",
    "[RangeSplitWrite]")
{
    RemoteAcquireAllResult remote;
    CcHandlerResult<AcquireAllResult> &res = remote.res;

    // Core 0 was granted at once with ts 99; core 1 waits.
    remote::ApplyAcquireAllResponse(res, Ack(CcErrorCode::NO_ERROR, 99));
    CHECK_FALSE(res.IsFinished());

    SECTION("A lower ts from the probe of core 1")
    {
        remote::ApplyAcquireAllBlockCheckStatus(res, AckStatus::Granted, 77);
        REQUIRE(res.IsFinished());
        CHECK_FALSE(res.IsError());
        CHECK(res.Value().last_vali_ts_ == 99);
    }
    SECTION("A higher ts from the probe of core 1")
    {
        remote::ApplyAcquireAllBlockCheckStatus(res, AckStatus::Granted, 120);
        REQUIRE(res.IsFinished());
        CHECK(res.Value().last_vali_ts_ == 120);
    }
    SECTION("The response, which covers every core")
    {
        remote::ApplyAcquireAllResponse(res,
                                        Response(CcErrorCode::NO_ERROR, 130));
        REQUIRE(res.IsFinished());
        CHECK(res.Value().last_vali_ts_ == 130);
    }
}

TEST_CASE(
    "a Granted probe answer finishes a write lock with the probe's "
    "timestamps",
    "[RangeSplitWrite]")
{
    // Two acquisitions sent to other nodes, A and B, counted as remote as
    // LocalCcHandler::AcquireWrite counts them.
    CcHandlerResult<std::vector<AcquireKeyResult>> result(nullptr);
    result.Value().resize(2);
    result.Value().at(0).Reset();
    result.Value().at(1).Reset();
    result.SetRefCnt(2);
    result.IncreaseRemoteRef();
    result.IncreaseRemoteRef();

    // A was granted after it waited and its response has not arrived.
    AcquireKeyResult &a = result.Value().at(0);
    remote::ApplyAcquireBlockCheckStatus(a, result, AckStatus::Granted, 55, 44);
    CHECK(a.IsRemoteHdResultSet(std::memory_order_acquire));
    CHECK(a.last_vali_ts_ == 55);
    CHECK(a.commit_ts_ == 44);
    CHECK_FALSE(result.IsFinished());
    CHECK(result.RemoteRefCnt() == 1);

    // B's response finishes the result, without an error.
    result.Value().at(1).SetRemoteHdResult(true, std::memory_order_release);
    result.SetRemoteFinished();
    REQUIRE(result.IsFinished());
    CHECK_FALSE(result.IsError());
    CHECK(result.RemoteRefCnt() == 0);
}

TEST_CASE(
    "a Granted probe answer for a key with no committed version reports its "
    "validation ts as the commit ts",
    "[RangeSplitWrite]")
{
    CcHandlerResult<std::vector<AcquireKeyResult>> result(nullptr);
    result.Value().resize(1);
    AcquireKeyResult &slot = result.Value().at(0);
    slot.Reset();
    result.IncreaseRemoteRef();

    remote::ApplyAcquireBlockCheckStatus(
        slot, result, AckStatus::Granted, 66, 0);
    REQUIRE(result.IsFinished());
    CHECK_FALSE(result.IsError());
    CHECK(slot.last_vali_ts_ == 66);
    // A commit ts of 0 would read as a failed acquire.
    CHECK(slot.commit_ts_ == 66);
}

TEST_CASE("a Granted probe answer for a read finishes it as lost",
          "[RangeSplitWrite]")
{
    // A probe reply cannot stand in for a read's response, which carries the
    // record.
    CcHandlerResult<ReadKeyResult> result(nullptr);

    remote::ApplyReadBlockCheckStatus(result, AckStatus::BlockQueue);
    CHECK_FALSE(result.IsFinished());

    remote::ApplyReadBlockCheckStatus(result, AckStatus::Granted);
    REQUIRE(result.IsFinished());
    CHECK(result.ErrorCode() == CcErrorCode::REQUEST_LOST);
}
}  // namespace
}  // namespace txservice
