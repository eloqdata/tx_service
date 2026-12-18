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
 * @brief A data store handler for unit tests that records the asynchronous
 * range fetches a cc shard sends and lets the test complete them.
 *
 * Every other method does nothing and reports success; a test that needs one
 * of them overrides it.
 */
#pragma once

#include <functional>
#include <string>
#include <string_view>
#include <unordered_map>
#include <vector>

#include "store/data_store_handler.h"

namespace txservice
{
/**
 * @brief Records FetchTableRanges() and FetchTableRangeSize() calls instead of
 * reading a data store.
 *
 * The test completes a recorded fetch itself (filling the request and calling
 * its SetFinish()), as the data store's callback would.
 */
class RecordingDataStoreHandler : public store::DataStoreHandler
{
public:
    /// The table range fetches sent, in order.
    std::vector<FetchTableRangesCc *> range_fetches_;
    /// The range size fetches sent, in order.
    std::vector<FetchTableRangeSizeCc *> size_fetches_;

    bool Connect() override
    {
        return true;
    }

    bool PutAll(
        std::unordered_map<
            std::string_view,
            std::vector<std::unique_ptr<txservice::FlushTaskEntry>>> &,
        const std::function<void()> * = nullptr,
        const std::function<void()> * = nullptr,
        const std::function<void()> * = nullptr,
        const std::function<void(uint64_t, uint64_t)> * = nullptr) override
    {
        return true;
    }

    void UpsertTable(const TableSchema *,
                     const TableSchema *,
                     OperationType,
                     uint64_t,
                     NodeGroupId,
                     int64_t,
                     CcHandlerResult<Void> *,
                     const txservice::AlterTableInfo * = nullptr,
                     CcRequestBase * = nullptr,
                     CcShard * = nullptr,
                     CcErrorCode * = nullptr) override
    {
    }

    void FetchTableCatalog(const TableName &, FetchCatalogCc *) override
    {
    }

    void FetchTableRanges(FetchTableRangesCc *fetch_cc) override
    {
        range_fetches_.push_back(fetch_cc);
    }

    void FetchRangeSlices(FetchRangeSlicesReq *) override
    {
    }

    void FetchTableRangeSize(FetchTableRangeSizeCc *fetch_cc) override
    {
        size_fetches_.push_back(fetch_cc);
    }

    bool Read(const txservice::TableName &,
              const txservice::TxKey &,
              txservice::TxRecord &,
              bool &found,
              uint64_t &,
              const txservice::TableSchema *) override
    {
        found = false;
        return true;
    }

    bool FetchTable(const TableName &,
                    std::string &,
                    bool &found,
                    uint64_t &,
                    const std::function<void()> * = nullptr,
                    const std::function<void()> * = nullptr) override
    {
        found = false;
        return true;
    }

    void FetchCurrentTableStatistics(const TableName &,
                                     FetchTableStatisticsCc *) override
    {
    }

    void FetchTableStatistics(const TableName &,
                              FetchTableStatisticsCc *) override
    {
    }

    bool UpsertTableStatistics(
        const TableName &,
        const std::unordered_map<TableName,
                                 std::pair<uint64_t, std::vector<TxKey>>> &,
        uint64_t) override
    {
        return true;
    }

    bool DiscoverAllTableNames(txservice::TableEngine,
                               std::vector<std::string> &,
                               const std::function<void()> * = nullptr,
                               const std::function<void()> * = nullptr) override
    {
        return true;
    }

    bool UpsertDatabase(txservice::TableEngine,
                        std::string_view,
                        std::string_view,
                        const std::function<void()> * = nullptr,
                        const std::function<void()> * = nullptr) override
    {
        return true;
    }

    bool DropDatabase(txservice::TableEngine,
                      std::string_view,
                      const std::function<void()> * = nullptr,
                      const std::function<void()> * = nullptr) override
    {
        return true;
    }

    bool FetchDatabase(txservice::TableEngine,
                       std::string_view,
                       std::string &,
                       bool &found,
                       const std::function<void()> * = nullptr,
                       const std::function<void()> * = nullptr) override
    {
        found = false;
        return true;
    }

    bool FetchAllDatabase(txservice::TableEngine,
                          std::vector<std::string> &,
                          const std::function<void()> * = nullptr,
                          const std::function<void()> * = nullptr) override
    {
        return true;
    }

    bool DropKvTable(const std::string &) override
    {
        return true;
    }

    void DropKvTableAsync(const std::string &) override
    {
    }

    bool PutArchivesAll(
        std::unordered_map<
            std::string_view,
            std::vector<std::unique_ptr<txservice::FlushTaskEntry>>> &,
        const std::function<void()> * = nullptr,
        const std::function<void()> * = nullptr) override
    {
        return true;
    }

    bool CopyBaseToArchive(
        std::unordered_map<
            std::string_view,
            std::vector<std::unique_ptr<txservice::FlushTaskEntry>>> &,
        const std::function<void()> * = nullptr,
        const std::function<void()> * = nullptr) override
    {
        return true;
    }

    bool FetchVisibleArchive(const TableName &,
                             const txservice::KVCatalogInfo *,
                             const TxKey &,
                             const uint64_t,
                             TxRecord &,
                             RecordStatus &,
                             uint64_t &) override
    {
        return true;
    }

    bool FetchArchives(const txservice::TableName &,
                       const txservice::KVCatalogInfo *,
                       const txservice::TxKey &,
                       std::vector<txservice::VersionTxRecord> &,
                       uint64_t) override
    {
        return true;
    }

    bool DeleteOutOfRangeData(const txservice::TableName &,
                              int32_t,
                              const TxKey *,
                              const TableSchema *) override
    {
        return true;
    }

    std::string CreateKVCatalogInfo(const TableSchema *) const override
    {
        return std::string();
    }

    KVCatalogInfo::uptr DeserializeKVCatalogInfo(const std::string &,
                                                 size_t &) const override
    {
        return nullptr;
    }

    std::string CreateNewKVCatalogInfo(const txservice::TableName &,
                                       const txservice::TableSchema *,
                                       txservice::AlterTableInfo &) override
    {
        return std::string();
    }

    bool NeedCopyRange() const override
    {
        return false;
    }
};
}  // namespace txservice
