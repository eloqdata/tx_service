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
#include "standby.h"

#include <algorithm>
#include <cassert>
#include <memory>

#include "cc_request.h"
#include "local_cc_shards.h"

namespace txservice
{
namespace
{
struct UpdateStandbyCkptRpcCtx
{
    brpc::Controller cntl;
    remote::UpdateStandbyCkptTsResponse resp;
    uint32_t node_id{0};
    uint64_t snapshot_ts{0};
};

class UpdateStandbyCkptDone : public google::protobuf::Closure
{
public:
    explicit UpdateStandbyCkptDone(std::shared_ptr<UpdateStandbyCkptRpcCtx> ctx)
        : ctx_(std::move(ctx))
    {
    }

    void Run() override
    {
        std::unique_ptr<UpdateStandbyCkptDone> self_guard(this);
        if (ctx_->cntl.Failed())
        {
            LOG(WARNING) << "UpdateStandbyCkptTs RPC failed for node "
                         << ctx_->node_id
                         << ", snapshot_ts=" << ctx_->snapshot_ts
                         << ", error=" << ctx_->cntl.ErrorText();
            return;
        }
        if (ctx_->resp.error())
        {
            LOG(WARNING) << "UpdateStandbyCkptTs RPC returned error for node "
                         << ctx_->node_id
                         << ", snapshot_ts=" << ctx_->snapshot_ts;
        }
    }

private:
    std::shared_ptr<UpdateStandbyCkptRpcCtx> ctx_;
};
}  // namespace

void StandbySequenceGroup::Subscribe(uint64_t initial_seq_id)
{
    Unsubscribe();
    initial_sequnce_id_ = initial_seq_id;
    next_expecting_standby_sequence_id_ = initial_seq_id;
    last_consistent_standby_sequence_id_ = initial_seq_id - 1;
    missing_standby_seqeunce_ids_.clear();
    pending_standby_consistent_ts_ = {};
    last_standby_consistent_ts_ = 0;
    overdue_since_us_ = 0;
    subscribed_ = true;
}

void StandbySequenceGroup::Unsubscribe()
{
    if (finished_stanbdy_req_count_ > 0)
    {
        Sharder::Instance().DecrInflightStandbyReqCount(
            finished_stanbdy_req_count_);
        finished_stanbdy_req_count_ = 0;
    }
    subscribed_ = false;
}

void StandbySequenceGroup::OnReceived(uint64_t seq_id, uint64_t now_us)
{
    assert(seq_id >= initial_sequnce_id_);
    if (seq_id >= next_expecting_standby_sequence_id_)
    {
        if (seq_id > next_expecting_standby_sequence_id_)
        {
            missing_standby_seqeunce_ids_.try_emplace(
                next_expecting_standby_sequence_id_, seq_id - 1);
        }
        next_expecting_standby_sequence_id_ = seq_id + 1;
    }
    else
    {
        // The last range that starts at or before the number.
        auto it = missing_standby_seqeunce_ids_.upper_bound(seq_id);
        if (it == missing_standby_seqeunce_ids_.begin() ||
            (--it)->second < seq_id)
        {
            // Received before.
            return;
        }
        const uint64_t first = it->first;
        const uint64_t last = it->second;
        missing_standby_seqeunce_ids_.erase(it);
        if (first < seq_id)
        {
            missing_standby_seqeunce_ids_.try_emplace(first, seq_id - 1);
        }
        if (seq_id < last)
        {
            missing_standby_seqeunce_ids_.try_emplace(seq_id + 1, last);
        }
    }
    Advance(now_us);
}

void StandbySequenceGroup::OnConsistentTs(uint64_t seq_id,
                                          uint64_t consistent_ts,
                                          uint64_t now_us)
{
    pending_standby_consistent_ts_.emplace(seq_id, consistent_ts);
    Advance(now_us);
}

void StandbySequenceGroup::Advance(uint64_t now_us)
{
    const uint64_t received_up_to =
        missing_standby_seqeunce_ids_.empty()
            ? next_expecting_standby_sequence_id_ - 1
            : missing_standby_seqeunce_ids_.begin()->first - 1;
    const bool advanced = received_up_to > last_consistent_standby_sequence_id_;
    last_consistent_standby_sequence_id_ = received_up_to;

    while (!pending_standby_consistent_ts_.empty() &&
           pending_standby_consistent_ts_.front().first <= received_up_to)
    {
        last_standby_consistent_ts_ =
            std::max(last_standby_consistent_ts_,
                     pending_standby_consistent_ts_.front().second);
        pending_standby_consistent_ts_.pop();
    }

    if (missing_standby_seqeunce_ids_.empty() &&
        pending_standby_consistent_ts_.empty())
    {
        overdue_since_us_ = 0;
    }
    else if (advanced || overdue_since_us_ == 0)
    {
        overdue_since_us_ = now_us;
    }
}

bool StandbySequenceGroup::ReportLostMessage(uint64_t now_us)
{
    if (overdue_since_us_ == 0 ||
        now_us <= overdue_since_us_ + kLostMessageTimeoutUs)
    {
        return false;
    }
    overdue_since_us_ = now_us;
    return true;
}

void StandbyForwardEntry::AddTxCommand(ApplyCc &cc_req)
{
    auto &req = Request();
    // Serialize the owner-side executed command, not the coordinator's
    // pre-ExecuteOn image. ExecuteOn may mutate the command in place (e.g.
    // eloqkv ZADD NX/XX/GT/LT filtering); the standby applies commands
    // commit-only and never re-runs ExecuteOn, so it must receive the
    // executed command. GetCommand() returns the executed command for both
    // local and remote ApplyCc.
    TxCommand *cmd = cc_req.GetCommand();
    assert(cmd != nullptr);
    cmd->Serialize(*req.add_cmd_list());

    if (cmd->IsOverwrite())
    {
        req.set_has_overwrite(true);
    }
}

void StandbyForwardEntry::AddOverWriteCommand(TxCommand *cmd)
{
    assert(cmd->IsOverwrite());
    auto &req = Request();
    req.set_has_overwrite(true);
    // Clear() keeps the replaced strings and their capacities inside protobuf.
    // They are no longer needed, and the entry may live as long as its
    // transaction.
    google::protobuf::RepeatedPtrField<std::string>{}.Swap(
        req.mutable_cmd_list());
    cmd->Serialize(*req.add_cmd_list());
}

void BrocastPrimaryCkptTs(NodeGroupId node_group_id,
                          int64_t node_group_term,
                          uint64_t primary_ckpt_ts,
                          bool has_data_store_write)
{
    DLOG(INFO) << "BrocastPrimaryCkptTs, ckpt ts " << primary_ckpt_ts;
    std::vector<uint32_t> subscribe_node_ids;
    WaitableCc get_subscribe_node_ids_cc;
    get_subscribe_node_ids_cc.Reset(
        [&subscribe_node_ids](CcShard &ccs)
        {
            subscribe_node_ids = ccs.GetSubscribedStandbys();
            return true;
        });

    Sharder::Instance().GetLocalCcShards()->EnqueueCcRequest(
        0, &get_subscribe_node_ids_cc);
    get_subscribe_node_ids_cc.Wait();

    if (!subscribe_node_ids.empty())
    {
        remote::UpdateStandbyCkptTsRequest update_standby_ckpt_ts_req;

        update_standby_ckpt_ts_req.set_ng_term(node_group_term);
        update_standby_ckpt_ts_req.set_node_group_id(node_group_id);
        update_standby_ckpt_ts_req.set_primary_succ_ckpt_ts(primary_ckpt_ts);
        update_standby_ckpt_ts_req.set_has_data_store_write(
            has_data_store_write);
        update_standby_ckpt_ts_req.set_log_ckpt_ts(
            Sharder::Instance().GetNodeGroupLogCkptTs(node_group_id));

        for (uint32_t node_id : subscribe_node_ids)
        {
            auto channel = Sharder::Instance().GetCcNodeServiceChannel(node_id);
            if (!channel)
            {
                continue;
            }
            remote::CcRpcService_Stub stub(channel.get());
            auto rpc_ctx = std::make_shared<UpdateStandbyCkptRpcCtx>();
            rpc_ctx->cntl.set_timeout_ms(300);
            rpc_ctx->node_id = node_id;
            rpc_ctx->snapshot_ts = primary_ckpt_ts;
            DLOG(INFO) << "send UpdateStandbyCkptTs to node " << node_id
                       << ", snapshot_ts " << primary_ckpt_ts;
            stub.UpdateStandbyCkptTs(&rpc_ctx->cntl,
                                     &update_standby_ckpt_ts_req,
                                     &rpc_ctx->resp,
                                     new UpdateStandbyCkptDone(rpc_ctx));
        }
    }
}

};  // namespace txservice
