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
 * The stream message that carries the writes which one shard of a primary
 * forwards to its standbys.
 *
 * The message holds, with integers in the machine's byte order:
 * - one byte 0, which tells it from the other messages of a CC stream: those
 *   are serialized protobuf messages, and none of them starts with 0
 * - uint32: the sequence group, i.e. the shard of the primary
 * - uint32: the number of writes
 * - for each write: its length as uint32, and a serialized CcMessage with a
 *   KeyObjectStandbyForwardRequest
 */
#pragma once

#include <butil/iobuf.h>

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <string>
#include <string_view>

#include "proto/cc_request.pb.h"

namespace txservice
{
/**
 * @brief Collects the writes that one shard forwards, as one stream message.
 *
 * The writes are numbered without a gap, in the order in which they are added.
 * Owned by one shard, and used on it alone.
 */
class StandbyForwardBatch
{
public:
    /**
     * A batch with this many writes is full. The standby applies a batch in
     * one go, so this bounds how long its other requests wait.
     */
    static constexpr uint32_t kMaxWrites = 128;
    /** A batch that has reached this many bytes is full. */
    static constexpr size_t kMaxBytes = 256 * 1024;
    /** The bytes in front of the first write. */
    static constexpr size_t kHeaderBytes = 1 + 2 * sizeof(uint32_t);

    /** @brief What a message says about itself before its writes. */
    struct Header
    {
        uint32_t seq_grp_{0};    ///< The sequence group of the writes.
        uint32_t write_cnt_{0};  ///< The number of writes.
    };

    /**
     * @brief Adds a write.
     * @param msg The write. Its request holds the sequence group, which is the
     * same for all writes, and the sequence id, one more than the last one's.
     */
    void Append(const remote::CcMessage &msg)
    {
        const remote::KeyObjectStandbyForwardRequest &req =
            msg.key_obj_standby_forward_req();
        assert(Empty() || req.forward_seq_id() == last_seq_id_ + 1);
        if (Empty())
        {
            const uint32_t seq_grp = req.forward_seq_grp();
            data_.assign(kHeaderBytes, '\0');
            std::memcpy(data_.data() + 1, &seq_grp, sizeof(seq_grp));
            first_seq_id_ = req.forward_seq_id();
        }
        last_seq_id_ = req.forward_seq_id();
        ++write_cnt_;
        std::memcpy(data_.data() + 1 + sizeof(uint32_t),
                    &write_cnt_,
                    sizeof(write_cnt_));

        const uint32_t length = static_cast<uint32_t>(msg.ByteSizeLong());
        const size_t pos = data_.size();
        data_.resize(pos + sizeof(length) + length);
        std::memcpy(data_.data() + pos, &length, sizeof(length));
        msg.SerializeWithCachedSizesToArray(
            reinterpret_cast<uint8_t *>(data_.data() + pos + sizeof(length)));
    }

    /** @brief Forgets the writes. Memory that a large write needed is freed. */
    void Clear()
    {
        write_cnt_ = 0;
        data_.clear();
        if (data_.capacity() > 2 * kMaxBytes)
        {
            data_.shrink_to_fit();
        }
    }

    /** @return Whether there is no write. */
    bool Empty() const
    {
        return write_cnt_ == 0;
    }

    /** @return Whether the batch must not grow any more. */
    bool Full() const
    {
        return write_cnt_ >= kMaxWrites || data_.size() >= kMaxBytes;
    }

    /** @return The sequence id of the first write; only if there is one. */
    uint64_t FirstSequenceId() const
    {
        return first_seq_id_;
    }

    /** @return The sequence id of the last write; only if there is one. */
    uint64_t LastSequenceId() const
    {
        return last_seq_id_;
    }

    /** @return The message to send; only if there is a write. */
    const std::string &Data() const
    {
        return data_;
    }

    /**
     * @brief Tells whether a message of a CC stream is a batch.
     * @param msg The message.
     * @param[out] header What the batch says about itself. Unchanged if the
     * message is not a batch.
     * @return true if it is one.
     */
    static bool ReadHeader(const butil::IOBuf &msg, Header *header)
    {
        char bytes[kHeaderBytes];
        if (msg.copy_to(bytes, kHeaderBytes) != kHeaderBytes || bytes[0] != 0)
        {
            return false;
        }
        std::memcpy(&header->seq_grp_, bytes + 1, sizeof(uint32_t));
        std::memcpy(&header->write_cnt_,
                    bytes + 1 + sizeof(uint32_t),
                    sizeof(uint32_t));
        return true;
    }

    /**
     * @brief Visits the writes of a batch in their order.
     * @param data The whole message, for which ReadHeader() returned true.
     * @param visit Called for each write with a std::string_view of its
     * serialized CcMessage, which points into data.
     */
    template <typename Visitor>
    static void ForEachWrite(std::string_view data, Visitor &&visit)
    {
        data.remove_prefix(kHeaderBytes);
        while (!data.empty())
        {
            uint32_t length;
            assert(data.size() >= sizeof(length));
            std::memcpy(&length, data.data(), sizeof(length));
            data.remove_prefix(sizeof(length));
            assert(data.size() >= length);
            visit(data.substr(0, length));
            data.remove_prefix(length);
        }
    }

private:
    std::string data_;          ///< The message so far.
    uint32_t write_cnt_{0};     ///< The number of writes in it.
    uint64_t first_seq_id_{0};  ///< The sequence id of the first write.
    uint64_t last_seq_id_{0};   ///< The sequence id of the last write.
};

/**
 * @brief A sent or unsent batch that a primary keeps because a standby still
 * needs it.
 */
struct RetainedStandbyBatch
{
    /**
     * @brief Copies a batch. The copy takes exactly the memory it needs, and
     * the streams it is sent on share it.
     * @param batch The batch; not empty.
     */
    explicit RetainedStandbyBatch(const StandbyForwardBatch &batch)
        : first_seq_id_(batch.FirstSequenceId()),
          last_seq_id_(batch.LastSequenceId())
    {
        const std::string &data = batch.Data();
        char *copy = new char[data.size()];
        std::memcpy(copy, data.data(), data.size());
        data_.append_user_data(copy,
                               data.size(),
                               [](void *ptr)
                               { delete[] static_cast<char *>(ptr); });
    }

    /** @return The memory it takes, in bytes. */
    size_t MemorySize() const
    {
        return sizeof(*this) + data_.size();
    }

    uint64_t first_seq_id_;  ///< The sequence id of the first write.
    uint64_t last_seq_id_;   ///< The sequence id of the last write.
    butil::IOBuf data_;      ///< The message to send.
};
}  // namespace txservice
