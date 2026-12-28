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
 * @file The scans of a checkpoint over a table in memory.
 *
 * They look only at the entries that their page has marked for it
 * (CcPage::ckpt_marks_). The marks have to move with the entries when pages
 * split, merge, lend entries to each other, lose evicted entries or are
 * replaced by the defragmentation.
 */
#include <algorithm>
#include <array>
#include <atomic>
#include <catch2/catch_all.hpp>
#include <cstdint>
#include <map>
#include <memory>
#include <random>
#include <set>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#define protected public
#define private public
#include "cc/cc_entry.h"
#include "cc/cc_request.h"
#include "cc/cc_shard.h"
#include "cc/entry_bitmap.h"
#include "cc/local_cc_shards.h"
#include "cc/range_slice.h"
#include "cc/template_cc_map.h"
#include "include/mock/mock_catalog_factory.h"
#include "sharder.h"
#include "tx_key.h"
#include "tx_record.h"
#include "tx_service_common.h"
#include "tx_start_ts_collector.h"
#undef private
#undef protected

namespace txservice
{
using Key = CompositeKey<std::string, char>;

/** The defragmentation moves a page only if the page's key asks for it. */
template <>
bool Key::NeedsDefrag(mi_heap_t *)
{
    return true;
}

namespace
{
constexpr NodeGroupId kNodeGroup = 0;
constexpr int64_t kTerm = 5;  ///< The leader term of the node group.
/** More than any table here has keys and pages. */
constexpr size_t kScanBatch = 5000;

/** @return The key with a text. */
Key MakeKey(const std::string &text)
{
    return Key(std::string(text), 'k');
}

/** @return A key's text. */
std::string KeyText(const Key &key)
{
    return std::get<0>(key.Tuple());
}

/** A value that also works in a table without versions. */
struct Value : public CompositeRecord<int>
{
    using CompositeRecord<int>::CompositeRecord;

    /** @brief Not used; the table needs it to compile. */
    TxRecord::Uptr DeserializeObject(const char *buf, size_t &offset) const
    {
        auto value = std::make_unique<Value>();
        value->Deserialize(buf, offset);
        return value;
    }
};

/**
 * A leader's shard with one table, partitioned by the keys' hash or by ranges.
 */
template <bool Versioned, bool Ranged = false>
class ScannedTable
{
public:
    using Map = TemplateCcMap<Key, Value, Versioned, Ranged>;
    using Entry = CcEntry<Key, Value, Versioned, Ranged>;
    using Page = CcPage<Key, Value, Versioned, Ranged>;

    ScannedTable()
        : table_(
              std::string("scanned"), TableType::Primary, TableEngine::EloqKv),
          schema_(table_, "", 1)
    {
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
        map_ = std::make_unique<Map>(
            &Shard(), kNodeGroup, table_, 1, &schema_, true);
        yield_time_ = FLAGS_hash_partition_ckpt_scan_yield_time_us;
        batch_size_ = FLAGS_hash_partition_data_sync_scan_batch_size;
        // A scan ends in one go.
        FLAGS_hash_partition_ckpt_scan_yield_time_us = 60'000'000;
        FLAGS_hash_partition_data_sync_scan_batch_size = kScanBatch - 1;
    }

    ~ScannedTable()
    {
        FLAGS_hash_partition_ckpt_scan_yield_time_us = yield_time_;
        FLAGS_hash_partition_data_sync_scan_batch_size = batch_size_;
        map_ = nullptr;
        Sharder &sharder = Sharder::Instance();
        sharder.cc_nodes_init_ = false;
        sharder.local_shards_ = nullptr;
        sharder.leader_term_cache_[kNodeGroup] = -1;
    }

    CcShard &Shard()
    {
        return *shards_->GetCcShard(0);
    }

    /** @return The key's text; long enough to be stored outside of the key. */
    static std::string Text(int key)
    {
        std::string text = std::to_string(1'000'000 + key);
        return text + std::string(64, 'k');
    }

    /** Writes a new version of the key. */
    void Write(int key)
    {
        const std::string text = Text(key);
        auto it = map_->FindEmplace(MakeKey(text), true, false);
        Entry *cce = it->second;
        cce->payload_.SetCurrentPayload(nullptr);
        cce->payload_.cur_payload_ = nullptr;
        const bool was_dirty = cce->IsDirty();
        cce->SetCommitTsPayloadStatus(++now_, RecordStatus::Deleted);
        map_->OnCommittedUpdate(cce, was_dirty);
        it.GetPage()->MarkForCkpt(cce);
        if constexpr (Ranged)
        {
            cce->entry_info_.SetDataStoreSize(1);
        }
        unsaved_.insert(key);
    }

    /** The key's value has reached the store. */
    void Save(int key)
    {
        const std::string text = Text(key);
        Entry *cce = map_->Find(MakeKey(text))->second;
        const bool was_dirty = cce->IsDirty();
        cce->SetCkptTs(cce->CommitTs());
        cce->ClearBeingCkpt();
        map_->OnFlushed(cce, was_dirty);
        unsaved_.erase(key);
    }

    /**
     * @brief Evicts all saved keys of a random page.
     * @return True if the page had other keys too and was merged with a
     * neighbor.
     */
    template <typename Rng>
    bool Evict(Rng &rng)
    {
        std::vector<Page *> pages = Pages();
        if (pages.empty())
        {
            return false;
        }
        Page *page = pages[rng() % pages.size()];
        const bool stays = std::ranges::any_of(
            page->entries_, [](const auto &cce) { return cce->IsDirty(); });
        map_->CleanPageAndReBalance(page);
        return stays && Pages().size() < pages.size();
    }

    /**
     * @brief Moves keys, entries and pages to other places in memory.
     * @return How many pages were moved.
     */
    size_t Defragment()
    {
        std::map<std::string, Page *> before;
        for (Page *page : Pages())
        {
            before.try_emplace(KeyText(page->FirstKey()), page);
        }
        // The defragmentation moves a page only out of a memory block that has
        // much free space and is not the allocator's latest one. So fill the
        // free space of all blocks and start new ones, then free most of it.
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
        DefragShardHeapCc req(nullptr, 1'000'000);
        while (!req.PausePos().second)
        {
            RunTurn(req);
        }
        for (void *block : filler)
        {
            ::operator delete(block);
        }
        size_t moved = 0;
        for (Page *page : Pages())
        {
            moved += before.at(KeyText(page->FirstKey())) != page;
        }
        return moved;
    }

    /**
     * @brief Runs a checkpoint scan and checks that it finds the unsaved keys,
     * each of them once.
     * @return How many keys the scan has hashed.
     */
    size_t Scan()
    {
        for (Page *page : Pages())
        {
            REQUIRE(page->UnsavedEntriesMarked());
        }
        size_t hashed = 0;
        HashPartitionDataSyncScanCc req(table_,
                                        UINT64_MAX - 1,
                                        kNodeGroup,
                                        kTerm,
                                        kScanBatch,
                                        /*round_size=*/UINT64_MAX,
                                        /*txn=*/99,
                                        /*include_persisted_data=*/false,
                                        [&hashed](size_t)
                                        {
                                            ++hashed;
                                            return true;
                                        });
        static_cast<CcMap &>(*map_).Execute(req);
        REQUIRE_FALSE(req.IsError());
        REQUIRE(req.IsDrained());
        std::set<std::string> found;
        for (size_t i = 0; i < req.accumulated_scan_cnt_; ++i)
        {
            const TxKey key = req.DataSyncVec()[i].Key();
            REQUIRE(found.insert(KeyText(*key.template GetKey<Key>())).second);
        }
        std::set<std::string> expected;
        for (const int key : unsaved_)
        {
            expected.insert(Text(key));
        }
        REQUIRE(found == expected);
        return hashed;
    }

    /**
     * @brief Runs the two scans of a checkpoint over a range, the one for the
     * changed sizes of its slices and the one for the data. Checks that both
     * find the unsaved keys, each of them once.
     * @param range The range, which has all keys.
     */
    void ScanRange(TemplateStoreRange<Key> &range)
    {
        const TxKey start = range.RangeStartTxKey();
        const TxKey end = range.RangeEndTxKey();
        ScanSliceDeltaSizeCcForRangePartition sizes(table_,
                                                    UINT64_MAX - 1,
                                                    kNodeGroup,
                                                    kTerm,
                                                    /*txn=*/99,
                                                    start,
                                                    end,
                                                    &range,
                                                    /*is_dirty=*/false,
                                                    /*schema_version=*/0);
        while (!sizes.finished_)
        {
            RunTurn(sizes);
        }
        REQUIRE_FALSE(sizes.IsError());
        // Every unsaved key deletes one byte from the store.
        std::map<StoreSlice *, int64_t> expected_sizes;
        std::set<std::string> expected;
        for (const int key : unsaved_)
        {
            expected.insert(Text(key));
            const Key slice_key = MakeKey(Text(key));
            --expected_sizes.try_emplace(range.FindSlice(slice_key), 0)
                  .first->second;
        }
        std::map<StoreSlice *, int64_t> found_sizes;
        std::map<TxKey, int64_t> to_scan;
        for (auto &[slice_start, delta] : sizes.SliceDeltaSize())
        {
            StoreSlice *slice = range.FindSlice(slice_start);
            slice->SetPostCkptSize(100);
            REQUIRE(found_sizes.try_emplace(slice, delta).second);
            to_scan.try_emplace(std::move(slice_start), delta);
        }
        REQUIRE(found_sizes == expected_sizes);
        if (to_scan.empty())
        {
            return;
        }

        RangePartitionDataSyncScanCc data(table_,
                                          UINT64_MAX - 1,
                                          kNodeGroup,
                                          kTerm,
                                          /*scan_batch_size=*/64,
                                          /*txn=*/99,
                                          &start,
                                          &end,
                                          /*export_base_table_item=*/false,
                                          /*export_base_table_item_only=*/false,
                                          &range,
                                          &to_scan);
        std::set<std::string> found;
        while (true)
        {
            while (!data.finished_)
            {
                RunTurn(data);
            }
            REQUIRE_FALSE(data.IsError());
            for (size_t i = 0; i < data.accumulated_scan_cnt_; ++i)
            {
                const TxKey key = data.DataSyncVec()[i].Key();
                REQUIRE(
                    found.insert(KeyText(*key.template GetKey<Key>())).second);
            }
            if (data.IsDrained())
            {
                break;
            }
            data.DataSyncVec().clear();
            data.Reset();
        }
        REQUIRE(found == expected);
    }

    /**
     * @brief Runs one turn of a request. A request that wants another turn
     * queues itself; it is taken out of the queue again.
     */
    template <typename Request>
    void RunTurn(Request &req)
    {
        static_cast<CcMap &>(*map_).Execute(req);
        CcRequestBase *queued = nullptr;
        while (Shard().low_priority_cc_queue_.try_dequeue(queued))
        {
            Shard().low_priority_cc_queue_size_.fetch_sub(1);
        }
    }

    /** @return The table's pages. */
    std::vector<Page *> Pages()
    {
        std::vector<Page *> pages;
        for (auto &[key, page] : map_->ccmp_)
        {
            pages.push_back(page.get());
        }
        return pages;
    }

    /** @return How many entries are marked for the next scan. */
    size_t Marked()
    {
        size_t marked = 0;
        for (const Page *page : Pages())
        {
            for (size_t idx = 0; idx < page->Size(); ++idx)
            {
                marked += page->ckpt_marks_.Test(idx);
            }
        }
        return marked;
    }

    /** @return The shards, for the ranges. */
    LocalCcShards &Shards()
    {
        return *shards_;
    }

    std::unique_ptr<Map> map_;
    std::set<int> unsaved_;  ///< The keys with a value that is not saved.

private:
    MockCatalogFactory factory_;
    std::array<CatalogFactory *, 5> factories_{
        &factory_, &factory_, &factory_, &factory_, &factory_};
    std::unordered_map<uint32_t, std::vector<NodeConfig>> nodes_{
        {0, {NodeConfig(0, "127.0.0.1", 8600)}}};
    std::map<std::string, uint32_t> config_{
        {"node_memory_limit_mb", 256},
        {"range_slice_memory_limit_percent", 20},
        {"realtime_sampling", 0},
        {"range_split_worker_num", 1},
        {"core_num", 1},
        {"enable_key_cache", 0},
        {"enable_shard_heap_defragment", 0}};
    std::unique_ptr<LocalCcShards> shards_;
    TableName table_;
    MockTableSchema schema_;
    uint64_t now_{1000};  ///< The latest commit timestamp.
    uint32_t yield_time_{0};
    uint32_t batch_size_{0};
};
}  // namespace

TEST_CASE("An entry bitmap follows the entries of its page",
          "[checkpoint-scan]")
{
    // The model is one bool per entry of two neighboring pages.
    std::mt19937_64 rng(20261228);
    const auto check = [](const EntryBitmap &bits, const std::vector<bool> &all)
    {
        bool same = true;
        size_t next = EntryBitmap::kCapacity;
        for (size_t pos = EntryBitmap::kCapacity; pos-- > 0;)
        {
            const bool set = pos < all.size() && all[pos];
            next = set ? pos : next;
            same = same && bits.Test(pos) == set && bits.Next(pos) == next;
        }
        REQUIRE(same);
        REQUIRE(bits.Next(EntryBitmap::kCapacity) == EntryBitmap::kCapacity);
    };
    EntryBitmap bits[2];
    std::vector<bool> all[2];
    for (int step = 0; step < 100000; ++step)
    {
        const size_t i = rng() % 2;
        std::vector<bool> &model = all[i];
        const size_t pos = rng() % (model.size() + 1);
        const bool value = rng() % 2 == 0;
        // Mostly inserts, so that the pages are often full.
        const size_t op = rng() % 16;
        if (op < 8 && model.size() < EntryBitmap::kCapacity)
        {
            bits[i].Insert(pos, value);
            model.insert(model.begin() + pos, value);
        }
        else if (op < 11 && pos < model.size())
        {
            bits[i].Remove(pos);
            model.erase(model.begin() + pos);
        }
        else if (op < 13 && pos < model.size())
        {
            value ? bits[i].Set(pos) : bits[i].Clear(pos);
            model[pos] = value;
        }
        else if (op == 13 && step % 50 == 0)
        {
            bits[i].SetFirst(model.size());
            std::fill(model.begin(), model.end(), true);
        }
        else if (op == 14 && step % 4 == 0)
        {
            // Entries move from the end of the first page to the second one.
            const size_t from = rng() % (all[0].size() + 1);
            const size_t moved = all[0].size() - from;
            if (moved + all[1].size() <= EntryBitmap::kCapacity)
            {
                bits[1].Prepend(bits[0].TakeFrom(from), moved);
                all[1].insert(
                    all[1].begin(), all[0].begin() + from, all[0].end());
                all[0].resize(from);
            }
        }
        else if (op == 15 && step % 4 == 0)
        {
            // Entries move from the start of the second page to the first one.
            const size_t moved = rng() % (all[1].size() + 1);
            if (moved + all[0].size() <= EntryBitmap::kCapacity)
            {
                bits[0].Append(bits[1].TakeFirst(moved), all[0].size());
                all[0].insert(
                    all[0].end(), all[1].begin(), all[1].begin() + moved);
                all[1].erase(all[1].begin(), all[1].begin() + moved);
            }
        }
        check(bits[0], all[0]);
        check(bits[1], all[1]);
    }
}

TEMPLATE_TEST_CASE_SIG(
    "A checkpoint scan finds the unsaved keys wherever their pages went",
    "[checkpoint-scan]",
    ((bool Versioned), Versioned),
    false,
    true)
{
    ScannedTable<Versioned> table;
    std::mt19937_64 rng(20261228);
    constexpr int kKeys = 1000;
    size_t moved = 0;
    size_t merged = 0;
    size_t most_pages = 0;
    for (int round = 0; round < 300; ++round)
    {
        // Some rounds mostly write, others mostly save and evict.
        const bool grow = round / 25 % 2 == 0;
        for (int i = 0; i < 100; ++i)
        {
            const int key = static_cast<int>(rng() % kKeys);
            if (rng() % 10 < (grow ? 8 : 1))
            {
                table.Write(key);
            }
            else if (table.unsaved_.contains(key))
            {
                table.Save(key);
            }
        }
        for (int i = 0; i < (grow ? 1 : 20); ++i)
        {
            merged += table.Evict(rng);
        }
        if (round % 10 == 0)
        {
            moved += table.Defragment();
        }
        // Only the unsaved keys are worth a hash.
        REQUIRE(table.Scan() == table.unsaved_.size());
        // The scan has cleared the marks of the saved keys.
        REQUIRE(table.Marked() == table.unsaved_.size());
        most_pages = std::max(most_pages, table.Pages().size());
    }
    REQUIRE(moved > 0);
    // The pages did split and merge.
    REQUIRE(most_pages > 15);
    REQUIRE(merged > 50);
}

TEST_CASE("The scans of a range find the unsaved keys in all slices",
          "[checkpoint-scan][range]")
{
    ScannedTable<true, true> table;
    using Table = ScannedTable<true, true>;
    constexpr int kKeys = 1000;
    TemplateStoreRange<Key> range(Key::NegativeInfinity(),
                                  Key::PositiveInfinity(),
                                  0,
                                  kNodeGroup,
                                  table.Shards(),
                                  false);
    // Slices start and end anywhere on a page. Some are smaller than a page,
    // others have several.
    std::vector<SliceInitInfo> slices;
    slices.emplace_back(TxKey(), 0, SliceStatus::PartiallyCached);
    for (const int first : {5, 12, 90, 300, 310, 320, 640, 999})
    {
        slices.emplace_back(
            TxKey(std::make_unique<Key>(MakeKey(Table::Text(first)))),
            0,
            SliceStatus::PartiallyCached);
    }
    range.InitSlices(std::move(slices));

    std::mt19937_64 rng(20261228);
    size_t moved = 0;
    for (int round = 0; round < 300; ++round)
    {
        // The unsaved keys are many or few, and all over the range or close
        // together.
        const int writes = round % 3 == 0 ? 100 : static_cast<int>(rng() % 4);
        const int width = round % 2 == 0 ? kKeys : 40;
        const int first = static_cast<int>(rng() % (kKeys - width + 1));
        for (int i = 0; i < writes; ++i)
        {
            table.Write(first + static_cast<int>(rng() % width));
        }
        const std::set<int> unsaved = table.unsaved_;
        for (const int key : unsaved)
        {
            if (rng() % 4 != 0)
            {
                table.Save(key);
            }
        }
        if (round % 10 == 0)
        {
            moved += table.Defragment();
        }
        table.ScanRange(range);
        REQUIRE(table.Marked() == table.unsaved_.size());
    }

    REQUIRE(moved > 0);

    const std::set<int> unsaved = table.unsaved_;
    for (const int key : unsaved)
    {
        table.Save(key);
    }
    table.ScanRange(range);
    REQUIRE(table.Marked() == 0);

    // While an index is created, the scan has to notice that keys were written
    // since the index exists, even if all of them are saved.
    const TxKey start = range.RangeStartTxKey();
    const TxKey end = range.RangeEndTxKey();
    const TableName name(
        std::string("scanned"), TableType::Primary, TableEngine::EloqKv);
    for (const bool is_dirty : {false, true})
    {
        ScanSliceDeltaSizeCcForRangePartition sizes(name,
                                                    UINT64_MAX - 1,
                                                    kNodeGroup,
                                                    kTerm,
                                                    /*txn=*/99,
                                                    start,
                                                    end,
                                                    &range,
                                                    is_dirty,
                                                    /*schema_version=*/0);
        while (!sizes.finished_)
        {
            table.RunTurn(sizes);
        }
        REQUIRE(sizes.HasDmlSinceDdl() == is_dirty);
    }
}

TEST_CASE("Scans come back to a saved key until its old versions are dropped",
          "[checkpoint-scan][mvcc]")
{
    ScannedTable<true> table;
    for (int key = 0; key < 200; ++key)
    {
        table.Write(key);
        table.Save(key);
    }
    table.Scan();
    REQUIRE(table.Marked() == 0);

    // A transaction has read an older version of a saved key.
    const std::string text = ScannedTable<true>::Text(77);
    auto it = table.map_->Find(MakeKey(text));
    auto *cce = it->second;
    cce->AddArchiveRecord(nullptr, RecordStatus::Deleted, 3);
    it.GetPage()->MarkForCkpt(cce);

    // As long as the transaction runs, the version stays.
    std::atomic<uint64_t> &oldest_tx =
        TxStartTsCollector::Instance().min_start_ts_;
    const uint64_t before = oldest_tx.exchange(cce->CommitTs() - 1);
    REQUIRE(table.Scan() == 0);
    REQUIRE(cce->payload_.GetArchives() != nullptr);
    REQUIRE(table.Marked() == 1);

    oldest_tx = cce->CommitTs();
    REQUIRE(table.Scan() == 0);
    REQUIRE(cce->payload_.GetArchives() == nullptr);
    REQUIRE(table.Marked() == 0);
    oldest_tx = before;
}

TEST_CASE("A defragmented page keeps what it knows of its entries",
          "[checkpoint-scan][defrag]")
{
    ScannedTable<false> table;
    for (int key = 0; key < 200; ++key)
    {
        table.Write(key);
    }
    const auto before = table.Pages();
    struct Known
    {
        uint64_t smallest_ttl_;
        bool large_obj_page_;
    };
    std::map<std::string, Known> known;
    for (auto *page : before)
    {
        page->smallest_ttl_ = 7 + known.size();
        page->large_obj_page_ = known.size() % 2 == 0;
        known.try_emplace(KeyText(page->FirstKey()),
                          page->smallest_ttl_,
                          page->large_obj_page_);
    }
    REQUIRE(table.Defragment() == before.size());
    const auto after = table.Pages();
    REQUIRE(after.size() == before.size());
    for (auto *page : after)
    {
        const auto it = known.find(KeyText(page->FirstKey()));
        REQUIRE(it != known.end());
        REQUIRE(page->smallest_ttl_ == it->second.smallest_ttl_);
        REQUIRE(page->large_obj_page_ == it->second.large_obj_page_);
    }
    table.Scan();
}
}  // namespace txservice
