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
 * @file
 * @brief The framing of a WriteLogBundle (log_util.h): the head that
 * AppendWriteLogBundleHead writes and CutWriteLogBundleHead reads,
 * CutVarint32 and CutDelimitedRecord, and CheckWriteLogBundle, which the log
 * group's leader runs before it proposes an attachment as a raft entry.
 *
 * Bundles are built here the way LogAgent's WriteLogBundler builds them: the
 * head, then each record serialized length-delimited into an IOBuf of its
 * own and appended to the attachment, which shares the records' blocks. The
 * last record ends where the buffer's last block ends, the case that made
 * IOBufAsZeroCopyInputStream::Skip report a complete last record as
 * truncated.
 */
// clang-format off
#include "log_util.h"

#include <butil/iobuf.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/util/delimited_message_util.h>

#include <catch2/catch_all.hpp>
#include <cstdint>
#include <string>
#include <vector>

#include "log.pb.h"
// clang-format on

namespace
{
using txlog::AppendWriteLogBundleHead;
using txlog::CheckWriteLogBundle;
using txlog::CutDelimitedRecord;
using txlog::CutVarint32;
using txlog::CutWriteLogBundleHead;
using txlog::LogRequest;

/**
 * @brief A data-log record with a payload of a given size.
 * @param txn Its transaction number.
 * @param payload_bytes Size of its single node log.
 * @return The record.
 */
LogRequest MakeRecord(uint64_t txn, size_t payload_bytes)
{
    LogRequest request;
    auto *wlog = request.mutable_write_log_request();
    wlog->set_txn_number(txn);
    wlog->mutable_log_content()
        ->mutable_data_log()
        ->mutable_node_txn_logs()
        ->insert(
            {0, std::string(payload_bytes, static_cast<char>('a' + txn % 26))});
    return request;
}

/**
 * @brief Builds a bundle attachment as WriteLogBundler does.
 * @param records The records, in order.
 * @return The attachment.
 */
butil::IOBuf BuildAttachment(const std::vector<LogRequest> &records)
{
    butil::IOBuf attachment;
    AppendWriteLogBundleHead(&attachment,
                             static_cast<uint32_t>(records.size()));
    for (const LogRequest &record : records)
    {
        butil::IOBuf bytes;
        {
            butil::IOBufAsZeroCopyOutputStream out(&bytes);
            REQUIRE(google::protobuf::util::SerializeDelimitedToZeroCopyStream(
                record, &out));
        }
        attachment.append(bytes);
    }
    return attachment;
}

/**
 * @brief Encodes a value as a protobuf varint32.
 * @param value The value.
 * @return Its varint bytes.
 */
butil::IOBuf Varint(uint32_t value)
{
    butil::IOBuf buf;
    {
        butil::IOBufAsZeroCopyOutputStream stream(&buf);
        google::protobuf::io::CodedOutputStream coded(&stream);
        coded.WriteVarint32(value);
    }
    return buf;
}
}  // namespace

TEST_CASE("Every record of a bundle comes back, the last one included",
          "[LogBundleFraming]")
{
    // Sizes around the 8 KiB IOBuf block and far above it.
    const std::vector<size_t> sizes = {0, 1, 100, 8000, 8192, 9000, 70000, 3};
    std::vector<LogRequest> records;
    for (size_t i = 0; i < sizes.size(); ++i)
    {
        records.push_back(MakeRecord(i + 1, sizes[i]));
    }
    butil::IOBuf rest = BuildAttachment(records);
    uint32_t record_count = 0;
    REQUIRE(CheckWriteLogBundle(rest, &record_count));
    REQUIRE(record_count == records.size());
    REQUIRE(CutWriteLogBundleHead(&rest, &record_count));
    REQUIRE(record_count == records.size());

    for (size_t i = 0; i < records.size(); ++i)
    {
        INFO("record " << i);
        butil::IOBuf bytes;
        REQUIRE(CutDelimitedRecord(&rest, &bytes));
        LogRequest parsed;
        butil::IOBufAsZeroCopyInputStream stream(bytes);
        REQUIRE(parsed.ParseFromZeroCopyStream(&stream));
        REQUIRE(parsed.write_log_request().txn_number() == i + 1);
        REQUIRE(parsed.SerializeAsString() == records[i].SerializeAsString());
    }
    REQUIRE(rest.empty());
    butil::IOBuf none;
    REQUIRE_FALSE(CutDelimitedRecord(&rest, &none));
}

TEST_CASE("CutVarint32 reads one to five bytes and leaves the rest",
          "[LogBundleFraming]")
{
    const std::vector<uint32_t> values = {
        0, 1, 127, 128, 16383, 16384, 2097151, 2097152, UINT32_MAX};
    for (uint32_t value : values)
    {
        INFO("value " << value);
        butil::IOBuf buf = Varint(value);
        const size_t encoded = buf.size();
        buf.append("tail", 4);
        uint32_t decoded = 0;
        REQUIRE(CutVarint32(&buf, &decoded));
        REQUIRE(decoded == value);
        REQUIRE(encoded <= 5);
        REQUIRE(buf.to_string() == "tail");
    }
}

TEST_CASE("Malformed framing is refused", "[LogBundleFraming]")
{
    uint32_t value = 0;
    butil::IOBuf record;

    SECTION("an empty buffer has no varint and no record")
    {
        butil::IOBuf empty;
        REQUIRE_FALSE(CutVarint32(&empty, &value));
        REQUIRE_FALSE(CutDelimitedRecord(&empty, &record));
    }

    SECTION("a varint cut short")
    {
        butil::IOBuf buf;
        const char partial[] = {'\x80', '\x80'};
        buf.append(partial, sizeof(partial));
        REQUIRE_FALSE(CutVarint32(&buf, &value));
    }

    SECTION("a varint longer than five bytes")
    {
        butil::IOBuf buf;
        const char too_long[] = {
            '\x80', '\x80', '\x80', '\x80', '\x80', '\x01'};
        buf.append(too_long, sizeof(too_long));
        REQUIRE_FALSE(CutVarint32(&buf, &value));
    }

    SECTION("a length longer than the bytes that follow")
    {
        butil::IOBuf buf = Varint(10);
        buf.append("abc", 3);
        REQUIRE_FALSE(CutDelimitedRecord(&buf, &record));
    }
}

TEST_CASE("The bundle head is the marker and protobuf's varint32",
          "[LogBundleFraming]")
{
    const std::vector<uint32_t> counts = {
        0, 1, 127, 128, 16383, 16384, 2097152, UINT32_MAX};
    for (uint32_t count : counts)
    {
        INFO("count " << count);
        butil::IOBuf head;
        AppendWriteLogBundleHead(&head, count);
        butil::IOBuf expected;
        expected.push_back('\0');
        expected.append(Varint(count));
        REQUIRE(head.to_string() == expected.to_string());

        uint32_t decoded = 0;
        REQUIRE(CutWriteLogBundleHead(&head, &decoded));
        REQUIRE(decoded == count);
        REQUIRE(head.empty());
    }
}

TEST_CASE("Only a well-formed bundle may be proposed", "[LogBundleFraming]")
{
    const std::vector<LogRequest> records = {
        MakeRecord(1, 10), MakeRecord(2, 9000), MakeRecord(3, 0)};
    uint32_t record_count = 0;

    SECTION("a bundle and an empty bundle")
    {
        REQUIRE(CheckWriteLogBundle(BuildAttachment(records), &record_count));
        REQUIRE(record_count == 3);
        REQUIRE(CheckWriteLogBundle(BuildAttachment({}), &record_count));
        REQUIRE(record_count == 0);
    }

    SECTION("no marker: a plain LogRequest would be proposed as itself")
    {
        butil::IOBuf plain;
        {
            butil::IOBufAsZeroCopyOutputStream out(&plain);
            REQUIRE(records[0].SerializeToZeroCopyStream(&out));
        }
        REQUIRE_FALSE(CheckWriteLogBundle(plain, &record_count));
        REQUIRE_FALSE(CheckWriteLogBundle(butil::IOBuf(), &record_count));
    }

    SECTION("records without the head")
    {
        butil::IOBuf rest = BuildAttachment(records);
        REQUIRE(CutWriteLogBundleHead(&rest, &record_count));
        REQUIRE_FALSE(CheckWriteLogBundle(rest, &record_count));
    }

    SECTION("a count above or below the records present")
    {
        butil::IOBuf records_only = BuildAttachment(records);
        REQUIRE(CutWriteLogBundleHead(&records_only, &record_count));

        butil::IOBuf too_many;
        AppendWriteLogBundleHead(&too_many, 4);
        too_many.append(records_only);
        REQUIRE_FALSE(CheckWriteLogBundle(too_many, &record_count));

        butil::IOBuf too_few;
        AppendWriteLogBundleHead(&too_few, 2);
        too_few.append(records_only);
        REQUIRE_FALSE(CheckWriteLogBundle(too_few, &record_count));
    }

    SECTION("a last record cut short")
    {
        butil::IOBuf bundle = BuildAttachment(records);
        bundle.pop_back(1);
        REQUIRE_FALSE(CheckWriteLogBundle(bundle, &record_count));
    }
}

TEST_CASE("A batched WriteLogRequest stays in place when the vector grows",
          "[LogBundleFraming]")
{
    // LogInstance::on_apply batches pointers to the WriteLogRequests of the
    // requests it parsed into a std::vector that may outgrow its reserve
    // (kParsedLogRequestReserve). Growing moves each LogRequest; the move must
    // leave its WriteLogRequest where it is.
    std::vector<LogRequest> requests;
    requests.reserve(1);
    std::vector<const txlog::WriteLogRequest *> batched;
    for (uint64_t txn = 1; txn <= 100; ++txn)
    {
        requests.emplace_back(MakeRecord(txn, 10));
        batched.push_back(&requests.back().write_log_request());
    }
    REQUIRE(requests.capacity() > 1);  // it did grow, several times
    for (size_t i = 0; i < requests.size(); ++i)
    {
        INFO("request " << i);
        REQUIRE(&requests[i].write_log_request() == batched[i]);
        REQUIRE(batched[i]->txn_number() == i + 1);
    }
}
