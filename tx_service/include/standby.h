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
#pragma once

#include <cstdint>
#include <map>
#include <memory>
#include <queue>
#include <utility>

#include "glog/logging.h"
#include "proto/cc_request.pb.h"
#include "sharder.h"
#include "tx_command.h"
#include "tx_id.h"
#include "type.h"

namespace txservice
{
struct ApplyCc;
/**
 * @brief A write of the primary while its commands are collected, before the
 * shard forwards it to the standbys (CcShard::ForwardStandbyMessage()).
 */
struct StandbyForwardEntry
{
    StandbyForwardEntry()
    {
        msg.set_type(remote::CcMessage::MessageType::
                         CcMessage_MessageType_KeyObjectStandbyForwardRequest);
        msg.mutable_key_obj_standby_forward_req()->set_out_of_sync(false);
    }

    void AddTxCommand(ApplyCc &cc_req);

    void AddOverWriteCommand(TxCommand *cmd);

    /**
     * @brief Empties the entry for another write. It keeps the memory of its
     * strings.
     */
    void Reset()
    {
        Request().Clear();
    }

    remote::KeyObjectStandbyForwardRequest &Request()
    {
        return *msg.mutable_key_obj_standby_forward_req();
    }

    const remote::CcMessage &Message() const
    {
        return msg;
    }

private:
    remote::CcMessage msg;
};

/**
 * @brief What a standby has received of the writes one core of its primary
 * forwards.
 *
 * The primary's core numbers the messages it forwards one by one. The standby
 * parses them on several cores, so they are handled out of order, and a broken
 * connection can lose messages the primary counts as sent. The group therefore
 * tracks which messages are missing: a consistent timestamp only holds once
 * every message up to its number was received.
 *
 * Owned by one shard of the standby, and used on it alone.
 */
struct StandbySequenceGroup
{
    /**
     * @brief How long a message may be overdue before it counts as lost, in
     * microseconds. Messages of one connection overtake each other only while
     * they wait to be parsed.
     */
    static constexpr uint64_t kLostMessageTimeoutUs = 10'000'000;

    /**
     * @brief Starts a new subscription, forgetting the previous one.
     * @param initial_seq_id The number of the first message it will send.
     */
    void Subscribe(uint64_t initial_seq_id);

    /**
     * @brief Ends the subscription: messages not received yet are rejected
     * from now on. What was received stays known.
     */
    void Unsubscribe();

    /**
     * @brief Notes that a message was received, once or again.
     * @param seq_id The message's number, not before the subscription's first.
     * @param now_us The current time in microseconds.
     */
    void OnReceived(uint64_t seq_id, uint64_t now_us);

    /**
     * @brief Notes a consistent timestamp of the primary. It holds at once, or
     * when the last message it needs is received.
     * @param seq_id The number of the last message forwarded when the
     * timestamp was taken: every write up to the timestamp was forwarded by
     * then.
     * @param consistent_ts The timestamp.
     * @param now_us The current time in microseconds.
     */
    void OnConsistentTs(uint64_t seq_id,
                        uint64_t consistent_ts,
                        uint64_t now_us);

    /**
     * @brief Tells whether a message was lost: one the primary has sent is
     * overdue for kLostMessageTimeoutUs, and none before it has come in
     * meanwhile. Reports a loss once per timeout.
     * @param now_us The current time in microseconds.
     */
    bool ReportLostMessage(uint64_t now_us);

    /** The number of the subscription's first message. */
    uint64_t initial_sequnce_id_{0};
    /** The largest number received + 1. */
    uint64_t next_expecting_standby_sequence_id_{0};
    /** Every message up to this number was received. */
    uint64_t last_consistent_standby_sequence_id_{0};
    /**
     * The messages missing below next_expecting_standby_sequence_id_, as
     * disjoint ranges: the first missing number to the last one.
     */
    std::map<uint64_t, uint64_t> missing_standby_seqeunce_ids_;
    /** The largest consistent timestamp that holds; 0 if none does yet. */
    uint64_t last_standby_consistent_ts_{0};
    /** Consistent timestamps that do not hold yet, each behind the message
     * number it needs. */
    std::queue<std::pair<uint64_t, uint64_t>> pending_standby_consistent_ts_;

    uint64_t finished_stanbdy_req_count_{0};
    bool subscribed_{false};

private:
    /**
     * @brief Recomputes last_consistent_standby_sequence_id_ and what follows
     * from it.
     * @param now_us The current time in microseconds.
     */
    void Advance(uint64_t now_us);

    /** Since when a message is overdue with none before it coming in, in
     * microseconds; 0 if none is overdue. */
    uint64_t overdue_since_us_{0};
};

void BrocastPrimaryCkptTs(NodeGroupId node_group_id,
                          int64_t node_group_term,
                          uint64_t primary_ckpt_ts,
                          bool has_data_store_write);

};  // namespace txservice
