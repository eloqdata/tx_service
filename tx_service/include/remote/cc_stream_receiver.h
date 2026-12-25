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

#include <brpc/stream.h>
#include <bthread/moodycamelqueue.h>

#include <condition_variable>
#include <memory>  // std::unique_ptr
#include <shared_mutex>
#include <unordered_set>

#include "cc_req_pool.h"
#include "proto/cc_request.pb.h"
#include "remote/cc_message_pool.h"
#include "tx_record.h"
#include "type.h"

namespace txservice
{
class LocalCcShards;
class CcHandlerResultBase;
template <typename T>
class CcHandlerResult;
struct AcquireKeyResult;
struct AcquireAllResult;
enum class AckStatus : unsigned char;

namespace remote
{
/**
 * @brief Applies the reply to a blocked-request probe to one slot of an
 * acquire result. Only CcStreamReceiver calls it; it is declared here so that
 * PayloadReservation-Test can call it without a remote node.
 * @param[in,out] slot The slot the probe asked about. A Granted answer fills
 * it as the response would.
 * @param hd_res The acquire result the slot belongs to.
 * @param status The remote node's answer.
 * @param vali_ts With Granted: the lock's validation ts, the sentinel the
 * transaction must commit after.
 * @param commit_ts With Granted: the key's commit ts, 0 if the key has no
 * committed version.
 */
void ApplyAcquireBlockCheckStatus(AcquireKeyResult &slot,
                                  CcHandlerResultBase &hd_res,
                                  AckStatus status,
                                  uint64_t vali_ts,
                                  uint64_t commit_ts);

/**
 * @brief Applies a remote node's acknowledgement of, or response to, an
 * acquire-all. Declared here so that tests can call it.
 *
 * An acknowledgement lists the cores where the request is waiting. If it
 * carries an error, the error is kept in AcquireAllResult::ack_err_ and the
 * request is not finished: it finishes when the response, or a probe, reports
 * that the waiting cores are done.
 *
 * @param hd_res The acquire-all's result.
 * @param resp The node's message.
 */
void ApplyAcquireAllResponse(CcHandlerResult<AcquireAllResult> &hd_res,
                             const AcquireAllResponse &resp);

/**
 * @brief Applies the reply to a blocked-request probe to a remote read's
 * result. Declared here so that tests can call it.
 * @param hd_res The read's result.
 * @param status The remote node's answer.
 */
void ApplyReadBlockCheckStatus(CcHandlerResultBase &hd_res, AckStatus status);

/**
 * @brief Applies the reply to a blocked-request probe to a remote
 * acquire-all's result. Declared here so that tests can call it.
 * @param hd_res The acquire-all's result.
 * @param status The remote node's answer.
 * @param vali_ts The probed cores' validation ts, for a Granted answer.
 */
void ApplyAcquireAllBlockCheckStatus(CcHandlerResult<AcquireAllResult> &hd_res,
                                     AckStatus status,
                                     uint64_t vali_ts);

class CcStreamReceiver : public brpc::StreamInputHandler, public CcStreamService
{
public:
    CcStreamReceiver(LocalCcShards &local_shards, CcMessagePool &msg_pool);
    ~CcStreamReceiver() = default;

    void Shutdown();

    void Connect(::google::protobuf::RpcController *controller,
                 const ConnectRequest *request,
                 ConnectResponse *response,
                 ::google::protobuf::Closure *done) override;

    int on_received_messages(brpc::StreamId stream_id,
                             butil::IOBuf *const messages[],
                             size_t size) override;

    void on_idle_timeout(brpc::StreamId stream) override;

    void on_closed(brpc::StreamId stream) override;

    std::unique_ptr<CcMessage> GetCcMsg();

    std::unique_ptr<ScanSliceResponse> GetScanSliceResp();
    void RecycleScanSliceResp(std::unique_ptr<ScanSliceResponse> scan_resp);

    void OnReceiveCcMsg(std::unique_ptr<CcMessage> msg);

    /**
     * @brief On a standby, applies the writes of a batch in their order.
     *
     * A write that has to wait, for memory for example, does so on its own;
     * the others go on.
     * @param ccs The shard that owns the batch's sequence group, and on which
     * this runs.
     * @param batch The message (StandbyForwardBatch). Its writes count as
     * inflight standby requests, each until it is applied or discarded.
     */
    void ApplyStandbyBatch(CcShard &ccs, const butil::IOBuf &batch);

    void PreProcessScanResp(std::unique_ptr<ScanSliceResponse> msg);

private:
    std::shared_mutex inbound_mux_;
    std::condition_variable_any inbound_cv_;
    std::unordered_map<brpc::StreamId, NodeId> inbound_streams_;
    std::unordered_set<brpc::StreamId> long_msg_inbound_streams_;
    LocalCcShards &local_shards_;

    // A pool of protobuf messages for remote cc requests. The stream service
    // receives a message, de-serializes it and dispatches it to local shards
    // for processing. The message is put back into the pool after the cc
    // request is processed.
    CcMessagePool &msg_pool_;
    moodycamel::ConcurrentQueue<std::unique_ptr<ScanSliceResponse>>
        scan_resp_pool_;
};
}  // namespace remote
}  // namespace txservice
