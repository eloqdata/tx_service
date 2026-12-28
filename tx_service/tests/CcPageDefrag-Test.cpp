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
 */
#include <array>
#include <catch2/catch_all.hpp>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <set>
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
#include "cc/template_cc_map.h"
#include "eloq_string_key_record.h"
#include "include/mock/mock_catalog_factory.h"
#include "mimalloc.h"
#include "sharder.h"
#include "tx_key.h"
#include "tx_record.h"
#undef private
#undef protected

namespace txservice
{
using MovedKey = CompositeKey<std::string, char>;

/** A page is moved only if its key in the map asks for it. */
template <>
bool MovedKey::NeedsDefrag(mi_heap_t *)
{
    return true;
}

namespace
{
// Force the real iterator's key-relocation branch without depending on the
// allocator's current page occupancy, and count every temporary key lifetime.
class DefragTestKey : public CompositeKey<int>
{
public:
    DefragTestKey()
    {
        ++live_count_;
    }

    explicit DefragTestKey(int value) : CompositeKey<int>(std::move(value))
    {
        ++live_count_;
    }

    DefragTestKey(const DefragTestKey &other) : CompositeKey<int>(other)
    {
        ++live_count_;
    }

    DefragTestKey(DefragTestKey &&other) noexcept
        : CompositeKey<int>(std::move(other))
    {
        ++live_count_;
    }

    DefragTestKey &operator=(const DefragTestKey &) = default;
    DefragTestKey &operator=(DefragTestKey &&) noexcept = default;

    ~DefragTestKey()
    {
        --live_count_;
    }

    bool NeedsDefrag(mi_heap_t *)
    {
        return true;
    }

    static const TxKeyInterface *TxKeyImpl()
    {
        static const TxKeyInterface interface{DefragTestKey{}};
        return &interface;
    }

    static inline size_t live_count_{0};
};

using TestRecord = CompositeRecord<int>;
template <bool Versioned, typename KeyT = DefragTestKey>
class TestMap : public TemplateCcMap<KeyT, TestRecord, Versioned, false>
{
    using BaseMap = TemplateCcMap<KeyT, TestRecord, Versioned, false>;

public:
    using BaseMap::DEFRAGED;
    using BaseMap::Iterator;
};

// Retain the production string key's copy/move semantics while forcing the
// relocation branch independently of allocator page occupancy.
class DefragStringKey : public EloqStringKey
{
public:
    using EloqStringKey::EloqStringKey;

    bool NeedsDefrag(mi_heap_t *)
    {
        return true;
    }

    static const TxKeyInterface *TxKeyImpl()
    {
        static const TxKeyInterface interface{DefragStringKey{}};
        return &interface;
    }
};
}  // namespace

TEMPLATE_TEST_CASE_SIG("Page key defragmentation releases temporary owners",
                       "[cc-page][defrag]",
                       ((bool Versioned), Versioned),
                       true,
                       false)
{
    using TestPage = CcPage<DefragTestKey, TestRecord, Versioned, false>;
    using TestEntry = CcEntry<DefragTestKey, TestRecord, Versioned, false>;
    REQUIRE(DefragTestKey::live_count_ == 0);
    {
        TestPage page(nullptr, nullptr, nullptr);
        for (int value = 1; value <= 3; ++value)
        {
            page.keys_.emplace_back(value);
            auto entry = std::make_unique<TestEntry>();
            entry->payload_.cur_payload_ = std::make_unique<TestRecord>(value);
            entry->SetCommitTsPayloadStatus(2, RecordStatus::Normal);
            entry->SetCkptTs(2);
            page.entries_.emplace_back(std::move(entry));
        }

        // Repeatedly relocate first, middle and last vector elements. Each
        // completed relocation must leave exactly the three page-owned keys.
        for (size_t round = 0; round < 8; ++round)
        {
            for (size_t index = 0; index < page.keys_.size(); ++index)
            {
                typename TestMap<Versioned>::Iterator it(&page, index, nullptr);
                REQUIRE(it.DefragCurrentIfNecessary(mi_heap_get_default()) ==
                        TestMap<Versioned>::DEFRAGED);
                REQUIRE(DefragTestKey::live_count_ == page.keys_.size());
                REQUIRE(page.keys_.size() == 3);
                REQUIRE(page.entries_.size() == 3);
                for (size_t pos = 0; pos < page.keys_.size(); ++pos)
                {
                    REQUIRE(std::get<0>(page.keys_[pos].Tuple()) ==
                            static_cast<int>(pos + 1));
                    REQUIRE(std::get<0>(page.entries_[pos]
                                            ->payload_.cur_payload_->Tuple()) ==
                            static_cast<int>(pos + 1));
                }
            }
        }
    }
    REQUIRE(DefragTestKey::live_count_ == 0);
}

TEMPLATE_TEST_CASE_SIG("Page key defragmentation refreshes full-page storage",
                       "[cc-page][defrag]",
                       ((bool Versioned), Versioned),
                       true,
                       false)
{
    using TestPage = CcPage<DefragStringKey, TestRecord, Versioned, false>;
    using TestEntry = CcEntry<DefragStringKey, TestRecord, Versioned, false>;
    TestPage page(nullptr, nullptr, nullptr);
    std::vector<std::string> expected;
    for (size_t index = 0; index < TestPage::split_threshold_; ++index)
    {
        expected.push_back(std::to_string(100 + index) + std::string(128, 'x'));
        page.keys_.emplace_back(std::string_view(expected.back()));
        auto entry = std::make_unique<TestEntry>();
        entry->payload_.cur_payload_ =
            std::make_unique<TestRecord>(static_cast<int>(index));
        entry->SetCommitTsPayloadStatus(2, RecordStatus::Normal);
        entry->SetCkptTs(2);
        page.entries_.emplace_back(std::move(entry));
    }
    REQUIRE(page.Full());
    const auto *page_keys = page.keys_.data();
    const size_t capacity = page.keys_.capacity();

    for (size_t index : {size_t{0}, expected.size() / 2, expected.size() - 1})
    {
        const uintptr_t old_buffer =
            reinterpret_cast<uintptr_t>(page.keys_[index].Data());
        typename TestMap<Versioned, DefragStringKey>::Iterator it(
            &page, index, nullptr);
        REQUIRE(it.DefragCurrentIfNecessary(mi_heap_get_default()) ==
                TestMap<Versioned, DefragStringKey>::DEFRAGED);
        REQUIRE(reinterpret_cast<uintptr_t>(page.keys_[index].Data()) !=
                old_buffer);
        REQUIRE(page.keys_.data() == page_keys);
        REQUIRE(page.keys_.capacity() == capacity);
        REQUIRE(page.keys_.size() == expected.size());
        REQUIRE(it->first == &page.keys_[index]);
        for (size_t pos = 0; pos < expected.size(); ++pos)
        {
            REQUIRE(page.keys_[pos].StringView() == expected[pos]);
            REQUIRE(std::get<0>(
                        page.entries_[pos]->payload_.cur_payload_->Tuple()) ==
                    static_cast<int>(pos));
        }
    }
}

TEST_CASE("Heap defragmentation keeps the attributes of a moved page",
          "[cc-page][defrag]")
{
    using Map = TemplateCcMap<MovedKey, TestRecord, true, false>;
    using Page = CcPage<MovedKey, TestRecord, true, false>;
    constexpr NodeGroupId kNodeGroup = 0;
    constexpr int64_t kTerm = 5;
    constexpr size_t kKeys = 200;

    // A leader's shard with one table.
    MockCatalogFactory factory;
    std::array<CatalogFactory *, 5> factories{
        &factory, &factory, &factory, &factory, &factory};
    std::unordered_map<uint32_t, std::vector<NodeConfig>> nodes{
        {0, {NodeConfig(0, "127.0.0.1", 8600)}}};
    const std::map<std::string, uint32_t> config{
        {"node_memory_limit_mb", 256},
        {"range_slice_memory_limit_percent", 20},
        {"realtime_sampling", 0},
        {"range_split_worker_num", 1},
        {"core_num", 1},
        {"enable_key_cache", 0},
        {"enable_shard_heap_defragment", 0}};
    Sharder &sharder = Sharder::Instance();
    sharder.leader_term_cache_[kNodeGroup] = kTerm;
    sharder.standby_node_term_cache_ = -1;
    sharder.cc_nodes_init_ = true;
    LocalCcShards shards(0,
                         kNodeGroup,
                         config,
                         factories.data(),
                         nullptr,
                         &nodes,
                         1,
                         nullptr,
                         nullptr,
                         true);
    sharder.local_shards_ = &shards;
    shards.BindThreadToFastMetaDataShard(0);
    CcShard &shard = *shards.GetCcShard(0);
    shard.Init();
    const TableName table(
        std::string("moved"), TableType::Primary, TableEngine::EloqKv);
    MockTableSchema schema(table, "", 1);
    auto map =
        std::make_unique<Map>(&shard, kNodeGroup, table, 1, &schema, true);

    // Keys that no checkpoint has saved.
    std::set<std::string> unsaved;
    for (size_t i = 0; i < kKeys; ++i)
    {
        const std::string text =
            std::to_string(1000 + i) + std::string(64, 'k');
        auto it =
            map->FindEmplace(MovedKey(std::string(text), 'k'), true, false);
        auto *cce = it->second;
        const bool was_dirty = cce->IsDirty();
        cce->SetCommitTsPayloadStatus(1000 + i, RecordStatus::Deleted);
        map->OnCommittedUpdate(cce, was_dirty);
        it.GetPage()->last_dirty_commit_ts_ = 1000 + i;
        unsaved.insert(text);
    }

    struct Attributes
    {
        Page *address_;
        uint64_t last_access_ts_;
        uint64_t last_dirty_commit_ts_;
        uint64_t smallest_ttl_;
        bool large_obj_page_;
    };
    std::map<std::string, Attributes> before;
    for (auto &[key, page] : map->ccmp_)
    {
        page->smallest_ttl_ = 7 + before.size();
        page->large_obj_page_ = before.size() % 2 == 0;
        before.try_emplace(std::get<0>(page->FirstKey().Tuple()),
                           page.get(),
                           page->last_access_ts_,
                           page->last_dirty_commit_ts_,
                           page->smallest_ttl_,
                           page->large_obj_page_);
    }
    REQUIRE(before.size() > 1);

    // A page is moved out of an allocator block only if the block has much free
    // space and is not the latest one. So fill the free space of all blocks and
    // start new ones, then free most of it.
    std::vector<void *> filler(4000);
    for (void *&block : filler)
    {
        block = ::operator new(sizeof(Page));
    }
    for (size_t i = 0; i < filler.size(); ++i)
    {
        if (i % 10 != 0)
        {
            ::operator delete(filler[i]);
            filler[i] = nullptr;
        }
    }

    CcMap &cc_map = *map;
    DefragShardHeapCc defrag(nullptr, kKeys);
    while (!defrag.PausePos().second)
    {
        cc_map.Execute(defrag);
        // The request queues itself for its next turn.
        CcRequestBase *queued = nullptr;
        while (shard.low_priority_cc_queue_.try_dequeue(queued))
        {
            shard.low_priority_cc_queue_size_.fetch_sub(1);
        }
    }
    for (void *block : filler)
    {
        ::operator delete(block);
    }

    // The next checkpoint still finds all of the keys.
    HashPartitionDataSyncScanCc scan(table,
                                     UINT64_MAX - 1,
                                     kNodeGroup,
                                     kTerm,
                                     /*scan_batch_size=*/1024,
                                     /*txn=*/99,
                                     /*include_persisted_data=*/false,
                                     /*previous_ckpt_ts=*/0,
                                     nullptr);
    std::set<std::string> found;
    while (!scan.IsDrained() && !scan.IsError())
    {
        cc_map.Execute(scan);
        CcRequestBase *queued = nullptr;
        while (shard.low_priority_cc_queue_.try_dequeue(queued))
        {
            shard.low_priority_cc_queue_size_.fetch_sub(1);
        }
    }
    REQUIRE_FALSE(scan.IsError());
    for (size_t i = 0; i < scan.accumulated_scan_cnt_; ++i)
    {
        const TxKey key = scan.DataSyncVec()[i].Key();
        found.insert(std::get<0>(key.GetKey<MovedKey>()->Tuple()));
    }
    REQUIRE(found == unsaved);

    REQUIRE(map->ccmp_.size() == before.size());
    for (auto &[key, page] : map->ccmp_)
    {
        const Attributes &old =
            before.at(std::get<0>(page->FirstKey().Tuple()));
        REQUIRE(page.get() != old.address_);
        REQUIRE(page->last_access_ts_ == old.last_access_ts_);
        REQUIRE(page->last_dirty_commit_ts_ == old.last_dirty_commit_ts_);
        REQUIRE(page->smallest_ttl_ == old.smallest_ttl_);
        REQUIRE(page->large_obj_page_ == old.large_obj_page_);
    }

    map = nullptr;
    sharder.cc_nodes_init_ = false;
    sharder.local_shards_ = nullptr;
    sharder.leader_term_cache_[kNodeGroup] = -1;
}
}  // namespace txservice
