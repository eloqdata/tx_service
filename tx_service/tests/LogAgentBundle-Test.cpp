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
// clang-format off
// log_agent.h first: it includes braft and brpc in the order their logging
// setup needs, and include sorting would move it after Catch2.
#include "log_agent.h"

#include <brpc/server.h>
#include <butil/iobuf.h>
#include <gflags/gflags.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/util/delimited_message_util.h>
#include <unistd.h>

#include <atomic>
#include <catch2/catch_all.hpp>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "log.pb.h"
#include "port_util.h"
// clang-format on

DECLARE_bool(txlog_bundle_data_logs);
DECLARE_int32(txlog_bundle_max_inflight);
DECLARE_int32(txlog_bundle_max_records);
DECLARE_int32(txlog_bundle_max_bytes);

/**
 * @file
 * @brief The LogAgent side of data-log bundling (WriteLogBundler): which
 * records are bundled, the in-flight window, the bundle limits, and how a
 * bundle's answer reaches each record.
 *
 * A fake LogService on an in-process brpc server stands in for the log
 * group: it parses each WriteLogBundle's attachment the way the log service
 * does, records the transaction numbers of every bundle, and answers as the
 * test case asks, optionally holding a bundle until the test releases it.
 */

namespace
{
using txlog::LogRequest;
using txlog::LogResponse;

/** @brief Restores the bundling flags a test case changes. */
struct BundleFlagsGuard
{
    BundleFlagsGuard()
        : bundle_(FLAGS_txlog_bundle_data_logs),
          inflight_(FLAGS_txlog_bundle_max_inflight),
          records_(FLAGS_txlog_bundle_max_records),
          bytes_(FLAGS_txlog_bundle_max_bytes)
    {
        FLAGS_txlog_bundle_data_logs = true;
    }

    ~BundleFlagsGuard()
    {
        FLAGS_txlog_bundle_data_logs = bundle_;
        FLAGS_txlog_bundle_max_inflight = inflight_;
        FLAGS_txlog_bundle_max_records = records_;
        FLAGS_txlog_bundle_max_bytes = bytes_;
    }

    bool bundle_;   ///< Saved --txlog_bundle_data_logs.
    int inflight_;  ///< Saved --txlog_bundle_max_inflight.
    int records_;   ///< Saved --txlog_bundle_max_records.
    int bytes_;     ///< Saved --txlog_bundle_max_bytes.
};

/** @brief How FakeLogService answers a bundle. */
enum class BundleReply
{
    kPerRecord,   ///< Success, with each record's status.
    kNoOutcomes,  ///< Success, without per-record statuses.
    kNotLeader,   ///< NotLeader for the whole bundle.
    kRpcError,    ///< The RPC itself fails.
};

/**
 * @brief A log group that parses WriteLogBundle attachments and answers as
 * configured.
 *
 * A record whose transaction number is in fail_txns_ gets Fail in a
 * kPerRecord answer; every other record gets Success.
 */
class FakeLogService : public txlog::LogService
{
public:
    void WriteLogBundle(google::protobuf::RpcController *cntl_base,
                        const LogRequest *request,
                        LogResponse *response,
                        google::protobuf::Closure *done) override
    {
        auto *cntl = static_cast<brpc::Controller *>(cntl_base);
        std::vector<uint64_t> txns;
        bool framing_ok = true;
        {
            // Parsed with protobuf's own readers, not log_util.h's helpers,
            // so the documented format is checked independently: a 0 byte,
            // the record count as a varint32, then delimited LogRequests.
            butil::IOBufAsZeroCopyInputStream stream(
                cntl->request_attachment());
            google::protobuf::io::CodedInputStream coded(&stream);
            uint8_t marker = 1;
            uint32_t record_count = 0;
            framing_ok = coded.ReadRaw(&marker, 1) && marker == 0 &&
                         coded.ReadVarint32(&record_count);
            bool clean_eof = false;
            while (framing_ok)
            {
                LogRequest record;
                if (!google::protobuf::util::ParseDelimitedFromCodedStream(
                        &record, &coded, &clean_eof))
                {
                    framing_ok = clean_eof;
                    break;
                }
                txns.push_back(record.write_log_request().txn_number());
            }
            framing_ok = framing_ok && txns.size() == record_count;
        }
        framing_ok = framing_ok &&
                     request->write_log_bundle_request().log_group_id() == 0;

        std::function<void()> answer = [this, cntl, response, done, txns]()
        {
            brpc::ClosureGuard done_guard(done);
            switch (reply_)
            {
            case BundleReply::kPerRecord:
            {
                response->set_response_status(LogResponse::Success);
                auto *outcomes = response->mutable_write_log_bundle_response();
                for (uint64_t txn : txns)
                {
                    bool fail = false;
                    for (uint64_t f : fail_txns_)
                    {
                        fail = fail || f == txn;
                    }
                    outcomes->add_record_status(fail ? LogResponse::Fail
                                                     : LogResponse::Success);
                }
                break;
            }
            case BundleReply::kNoOutcomes:
                response->set_response_status(LogResponse::Success);
                break;
            case BundleReply::kNotLeader:
                response->set_response_status(LogResponse::NotLeader);
                break;
            case BundleReply::kRpcError:
                cntl->SetFailed(EINVAL, "fake bundle failure");
                break;
            }
        };

        std::lock_guard<std::mutex> lk(mu_);
        bundles_.push_back(txns);
        framing_ok_ = framing_ok_ && framing_ok;
        if (hold_)
        {
            held_.push_back(std::move(answer));
            return;
        }
        answer();
    }

    void WriteLog(google::protobuf::RpcController *,
                  const LogRequest *,
                  LogResponse *response,
                  google::protobuf::Closure *done) override
    {
        brpc::ClosureGuard done_guard(done);
        response->set_response_status(LogResponse::Success);
        singles_.fetch_add(1);
    }

    /** @return The transaction numbers of every bundle so far, in order. */
    std::vector<std::vector<uint64_t>> Bundles()
    {
        std::lock_guard<std::mutex> lk(mu_);
        return bundles_;
    }

    /** @return Whether every bundle's framing and header were consistent. */
    bool FramingOk()
    {
        std::lock_guard<std::mutex> lk(mu_);
        return framing_ok_;
    }

    /**
     * @brief Waits until the service has received a number of bundles.
     * @param count The number to wait for.
     * @return true if it arrived within 10 s.
     */
    bool WaitForBundles(size_t count)
    {
        for (int i = 0; i < 1000; ++i)
        {
            {
                std::lock_guard<std::mutex> lk(mu_);
                if (bundles_.size() >= count)
                {
                    return true;
                }
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return false;
    }

    /** @brief Answers the oldest held bundle. @return false if none is held. */
    bool ReleaseOne()
    {
        std::function<void()> answer;
        {
            std::lock_guard<std::mutex> lk(mu_);
            if (held_.empty())
            {
                return false;
            }
            answer = std::move(held_.front());
            held_.pop_front();
        }
        answer();
        return true;
    }

    BundleReply reply_{BundleReply::kPerRecord};  ///< How bundles are answered.
    std::vector<uint64_t> fail_txns_;  ///< Records answered Fail (kPerRecord).
    std::atomic<bool> hold_{false};    ///< Hold bundles until ReleaseOne().
    std::atomic<int> singles_{0};      ///< WriteLog RPCs received.

private:
    std::mutex mu_;  ///< Guards bundles_, framing_ok_ and held_.
    std::vector<std::vector<uint64_t>> bundles_;  ///< Txns of every bundle.
    bool framing_ok_{true};  ///< No bundle had bad framing or header.
    std::deque<std::function<void()>> held_;  ///< Answers not yet given.
};

/** @brief A closure that counts its runs. */
class CountingClosure : public google::protobuf::Closure
{
public:
    void Run() override
    {
        runs_.fetch_add(1);
    }

    std::atomic<int> runs_{0};  ///< How many times Run() was called.
};

/** @brief One record sent through LogAgent::WriteLog and its answer. */
struct Call
{
    brpc::Controller cntl;  ///< Reports a failed bundle.
    LogRequest request;     ///< The record.
    LogResponse response;   ///< The answer.
    CountingClosure done;   ///< Counts the completions.
};

/**
 * @brief Runs a FakeLogService and a LogAgent with one log group (lg0) of
 * one node, the fake service.
 */
class Fixture
{
public:
    Fixture()
    {
        auto [fd, port] = txservice::test::BindEphemeralPort();
        ::close(fd);
        REQUIRE(server_.AddService(&service_,
                                   brpc::SERVER_DOESNT_OWN_SERVICE) == 0);
        REQUIRE(server_.Start(port, nullptr) == 0);
        std::vector<std::string> ips{"127.0.0.1"};
        std::vector<uint16_t> ports{port};
        agent_.Init(ips, ports, 0, 1);
    }

    ~Fixture()
    {
        // A held request would keep Join() waiting: answer everything first,
        // including bundles the answers themselves send.
        service_.hold_ = false;
        while (service_.ReleaseOne())
        {
        }
        server_.Stop(0);
        server_.Join();
    }

    /**
     * @brief Sends one record to lg0.
     * @param txn Its transaction number.
     * @param data_log Whether it carries a data log (else a schema log).
     * @param retry Its write_log_request().retry().
     * @return The call; the fixture keeps it alive.
     */
    Call &Send(uint64_t txn, bool data_log = true, bool retry = false)
    {
        Call &call = Prepare(txn, data_log, retry);
        SendPrepared(call);
        return call;
    }

    /**
     * @brief Builds one record for lg0 without sending it. Not thread-safe.
     * @param txn Its transaction number.
     * @param data_log Whether it carries a data log (else a schema log).
     * @param retry Its write_log_request().retry().
     * @return The call; the fixture keeps it alive.
     */
    Call &Prepare(uint64_t txn, bool data_log = true, bool retry = false)
    {
        calls_.push_back(std::make_unique<Call>());
        Call &call = *calls_.back();
        auto *wlog = call.request.mutable_write_log_request();
        wlog->set_txn_number(txn);
        wlog->set_retry(retry);
        if (data_log)
        {
            wlog->mutable_log_content()
                ->mutable_data_log()
                ->mutable_node_txn_logs()
                ->insert({0, std::string(64, 'x')});
        }
        else
        {
            wlog->mutable_log_content()->mutable_schema_log();
        }
        return call;
    }

    /**
     * @brief Sends a prepared record to lg0; safe from several threads at
     * once, as TxProcessors on different workers call LogAgent::WriteLog.
     * @param call The call, from Prepare().
     */
    void SendPrepared(Call &call)
    {
        agent_.WriteLog(
            0, &call.cntl, &call.request, &call.response, &call.done);
    }

    /**
     * @brief Drops lg0's bundler from the agent's bundler map, as removing
     * the log group would, and has the replaced map deleted, as the tx
     * service's timer thread would: from then on only a bundler's bundles in
     * flight keep it alive.
     */
    void RemoveBundlers()
    {
        agent_.TEST_RemoveBundlers();
        txservice::RcuBarrier();
    }

    /**
     * @brief Drops lg0's bundler from the agent's bundler map and leaves the
     * replaced map retired: it holds the bundler until a thread polls.
     */
    void RemoveBundlersWithoutReclaiming()
    {
        agent_.TEST_RemoveBundlers();
    }

    /**
     * @brief A weak reference to lg0's bundler.
     * @return The reference; expired if the map has no bundler for lg0, or
     * once the bundler it was taken from is destroyed.
     */
    std::weak_ptr<const void> BundlerRef()
    {
        return agent_.TEST_BundlerRef(0);
    }

    /**
     * @brief Waits for a bundler to be destroyed. Its last reference may be
     * the one a completion on a brpc thread drops as it returns.
     * @param bundler The reference, from BundlerRef().
     * @return Whether it was destroyed within 5 s.
     */
    static bool Freed(const std::weak_ptr<const void> &bundler)
    {
        for (int i = 0; i < 500 && !bundler.expired(); ++i)
        {
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        return bundler.expired();
    }

    /** @return Whether every call sent so far completed exactly once. */
    bool AllDoneOnce()
    {
        for (int i = 0; i < 1000; ++i)
        {
            bool done = true;
            for (const auto &call : calls_)
            {
                done = done && call->done.runs_.load() >= 1;
            }
            if (done)
            {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        for (const auto &call : calls_)
        {
            if (call->done.runs_.load() != 1)
            {
                return false;
            }
        }
        return true;
    }

    FakeLogService service_;                    ///< The log group.
    std::vector<std::unique_ptr<Call>> calls_;  ///< Every record sent.

private:
    brpc::Server server_;
    txlog::LogAgent agent_;
};
}  // namespace

TEST_CASE(
    "A data log leaves at once in a bundle of its own when the window "
    "has room",
    "[LogAgentBundle]")
{
    BundleFlagsGuard flags;
    Fixture fx;

    Call &call = fx.Send(1);
    REQUIRE(fx.AllDoneOnce());
    REQUIRE_FALSE(call.cntl.Failed());
    REQUIRE(call.response.response_status() == LogResponse::Success);
    REQUIRE(fx.service_.Bundles() == std::vector<std::vector<uint64_t>>{{1}});
    REQUIRE(fx.service_.singles_.load() == 0);
    REQUIRE(fx.service_.FramingOk());
}

TEST_CASE(
    "Records sent while the window is full leave together, in order, "
    "when a bundle completes",
    "[LogAgentBundle]")
{
    BundleFlagsGuard flags;
    FLAGS_txlog_bundle_max_inflight = 1;
    Fixture fx;
    fx.service_.hold_ = true;

    fx.Send(1);
    REQUIRE(fx.service_.WaitForBundles(1));
    for (uint64_t txn = 2; txn <= 5; ++txn)
    {
        fx.Send(txn);
    }
    // The window is full: nothing more leaves until the first bundle is
    // answered.
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    REQUIRE(fx.service_.Bundles().size() == 1);

    REQUIRE(fx.service_.ReleaseOne());
    REQUIRE(fx.service_.WaitForBundles(2));
    REQUIRE(fx.service_.ReleaseOne());

    REQUIRE(fx.AllDoneOnce());
    REQUIRE(fx.service_.Bundles() ==
            std::vector<std::vector<uint64_t>>{{1}, {2, 3, 4, 5}});
    for (const auto &call : fx.calls_)
    {
        REQUIRE(call->response.response_status() == LogResponse::Success);
    }
    REQUIRE(fx.service_.FramingOk());
}

TEST_CASE("Each record gets the status of its own position in the bundle",
          "[LogAgentBundle]")
{
    BundleFlagsGuard flags;
    FLAGS_txlog_bundle_max_inflight = 1;
    Fixture fx;
    fx.service_.hold_ = true;
    fx.service_.fail_txns_ = {3, 5};

    fx.Send(1);
    REQUIRE(fx.service_.WaitForBundles(1));
    for (uint64_t txn = 2; txn <= 6; ++txn)
    {
        fx.Send(txn);
    }
    REQUIRE(fx.service_.ReleaseOne());
    REQUIRE(fx.service_.WaitForBundles(2));
    REQUIRE(fx.service_.ReleaseOne());
    REQUIRE(fx.AllDoneOnce());

    for (const auto &call : fx.calls_)
    {
        const uint64_t txn = call->request.write_log_request().txn_number();
        INFO("txn " << txn);
        REQUIRE(call->response.response_status() ==
                ((txn == 3 || txn == 5) ? LogResponse::Fail
                                        : LogResponse::Success));
    }
}

TEST_CASE("A bundle applied without per-record statuses answers Unknown",
          "[LogAgentBundle]")
{
    BundleFlagsGuard flags;
    Fixture fx;
    fx.service_.reply_ = BundleReply::kNoOutcomes;

    Call &call = fx.Send(1);
    REQUIRE(fx.AllDoneOnce());
    REQUIRE_FALSE(call.cntl.Failed());
    REQUIRE(call.response.response_status() == LogResponse::Unknown);
}

TEST_CASE(
    "NotLeader answers a retried record Unknown and a first attempt "
    "NotLeader",
    "[LogAgentBundle]")
{
    BundleFlagsGuard flags;
    FLAGS_txlog_bundle_max_inflight = 1;
    Fixture fx;
    fx.service_.reply_ = BundleReply::kNotLeader;
    fx.service_.hold_ = true;

    fx.Send(1);
    REQUIRE(fx.service_.WaitForBundles(1));
    Call &first = fx.Send(2, true, false);
    Call &retried = fx.Send(3, true, true);
    REQUIRE(fx.service_.ReleaseOne());
    REQUIRE(fx.service_.WaitForBundles(2));
    REQUIRE(fx.service_.ReleaseOne());
    REQUIRE(fx.AllDoneOnce());

    // A retried record's earlier attempt may have succeeded, so its outcome
    // is unknown, as LogInstance answers a retried WriteLog.
    REQUIRE(first.response.response_status() == LogResponse::NotLeader);
    REQUIRE(retried.response.response_status() == LogResponse::Unknown);
}

TEST_CASE("A failed bundle RPC fails every record in it", "[LogAgentBundle]")
{
    BundleFlagsGuard flags;
    FLAGS_txlog_bundle_max_inflight = 1;
    Fixture fx;
    fx.service_.reply_ = BundleReply::kRpcError;
    fx.service_.hold_ = true;

    fx.Send(1);
    REQUIRE(fx.service_.WaitForBundles(1));
    fx.Send(2);
    fx.Send(3);
    REQUIRE(fx.service_.ReleaseOne());
    REQUIRE(fx.service_.WaitForBundles(2));
    REQUIRE(fx.service_.ReleaseOne());
    REQUIRE(fx.AllDoneOnce());

    for (const auto &call : fx.calls_)
    {
        REQUIRE(call->cntl.Failed());
    }
}

TEST_CASE("The record and byte limits split the queue into several bundles",
          "[LogAgentBundle]")
{
    BundleFlagsGuard flags;
    FLAGS_txlog_bundle_max_inflight = 1;
    Fixture fx;
    fx.service_.hold_ = true;

    SECTION("record limit")
    {
        FLAGS_txlog_bundle_max_records = 2;
        fx.Send(1);
        REQUIRE(fx.service_.WaitForBundles(1));
        for (uint64_t txn = 2; txn <= 6; ++txn)
        {
            fx.Send(txn);
        }
        for (size_t n = 1; n <= 4; ++n)
        {
            REQUIRE(fx.service_.WaitForBundles(n));
            REQUIRE(fx.service_.ReleaseOne());
        }
        REQUIRE(fx.AllDoneOnce());
        REQUIRE(fx.service_.Bundles() ==
                std::vector<std::vector<uint64_t>>{{1}, {2, 3}, {4, 5}, {6}});
    }

    SECTION("a record larger than the byte limit leaves alone")
    {
        // Every record is larger than one byte.
        FLAGS_txlog_bundle_max_bytes = 1;
        fx.Send(1);
        REQUIRE(fx.service_.WaitForBundles(1));
        fx.Send(2);
        fx.Send(3);
        for (size_t n = 1; n <= 3; ++n)
        {
            REQUIRE(fx.service_.WaitForBundles(n));
            REQUIRE(fx.service_.ReleaseOne());
        }
        REQUIRE(fx.AllDoneOnce());
        REQUIRE(fx.service_.Bundles() ==
                std::vector<std::vector<uint64_t>>{{1}, {2}, {3}});
    }
    REQUIRE(fx.service_.FramingOk());
}

TEST_CASE("Only data logs are bundled, and only with bundling on",
          "[LogAgentBundle]")
{
    BundleFlagsGuard flags;
    Fixture fx;

    SECTION("a schema log goes as a single WriteLog")
    {
        Call &call = fx.Send(1, false);
        REQUIRE(fx.AllDoneOnce());
        REQUIRE(call.response.response_status() == LogResponse::Success);
        REQUIRE(fx.service_.singles_.load() == 1);
        REQUIRE(fx.service_.Bundles().empty());
    }

    SECTION("with bundling off a data log goes as a single WriteLog")
    {
        FLAGS_txlog_bundle_data_logs = false;
        Call &call = fx.Send(1);
        REQUIRE(fx.AllDoneOnce());
        REQUIRE(call.response.response_status() == LogResponse::Success);
        REQUIRE(fx.service_.singles_.load() == 1);
        REQUIRE(fx.service_.Bundles().empty());
    }
}

TEST_CASE("Records sent from many threads at once each leave exactly once",
          "[LogAgentBundle]")
{
    BundleFlagsGuard flags;
    // A narrow window and a small record limit, so that open queues are
    // sealed, wait for a slot and are reused while completions run.
    FLAGS_txlog_bundle_max_inflight = 2;
    FLAGS_txlog_bundle_max_records = 8;
    Fixture fx;

    constexpr uint64_t kThreads = 8;
    constexpr uint64_t kPerThread = 500;
    constexpr uint64_t kThreadBase = 1000000;  // txn = thread * base + i
    std::vector<std::vector<Call *>> per_thread(kThreads);
    for (uint64_t t = 0; t < kThreads; ++t)
    {
        for (uint64_t i = 1; i <= kPerThread; ++i)
        {
            per_thread[t].push_back(&fx.Prepare(t * kThreadBase + i));
        }
    }
    std::vector<std::thread> threads;
    for (uint64_t t = 0; t < kThreads; ++t)
    {
        threads.emplace_back(
            [&fx, &per_thread, t]()
            {
                for (Call *call : per_thread[t])
                {
                    fx.SendPrepared(*call);
                }
            });
    }
    for (std::thread &thread : threads)
    {
        thread.join();
    }

    REQUIRE(fx.AllDoneOnce());
    for (const auto &call : fx.calls_)
    {
        REQUIRE_FALSE(call->cntl.Failed());
        REQUIRE(call->response.response_status() == LogResponse::Success);
    }
    REQUIRE(fx.service_.FramingOk());

    std::unordered_map<uint64_t, int> seen;
    for (const std::vector<uint64_t> &bundle : fx.service_.Bundles())
    {
        REQUIRE(!bundle.empty());
        REQUIRE(bundle.size() <= 8);
        // Inside a bundle, each thread's records keep the order it sent them.
        std::unordered_map<uint64_t, uint64_t> last_of_thread;
        for (uint64_t txn : bundle)
        {
            ++seen.try_emplace(txn, 0).first->second;
            auto [last, inserted] =
                last_of_thread.try_emplace(txn / kThreadBase, txn);
            if (!inserted)
            {
                REQUIRE(txn > last->second);
                last->second = txn;
            }
        }
    }
    REQUIRE(seen.size() == kThreads * kPerThread);
    for (const auto &[txn, count] : seen)
    {
        INFO("txn " << txn);
        REQUIRE(count == 1);
    }
}

TEST_CASE(
    "A bundler dropped from the map still delivers its bundles and its "
    "queued records",
    "[LogAgentBundle]")
{
    BundleFlagsGuard flags;
    FLAGS_txlog_bundle_max_inflight = 1;
    Fixture fx;
    fx.service_.hold_ = true;

    // One bundle in flight and two records queued behind the window.
    fx.Send(1);
    REQUIRE(fx.service_.WaitForBundles(1));
    fx.Send(2);
    fx.Send(3);
    const std::weak_ptr<const void> bundler = fx.BundlerRef();
    REQUIRE_FALSE(bundler.expired());

    // The map no longer has the bundler; only its bundle in flight keeps it.
    fx.RemoveBundlers();
    REQUIRE(fx.BundlerRef().expired());
    REQUIRE_FALSE(bundler.expired());

    // Without a bundler a data log goes as a single WriteLog.
    Call &single = fx.Send(4);
    for (int i = 0; i < 1000 && single.done.runs_.load() == 0; ++i)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    REQUIRE(single.done.runs_.load() == 1);
    REQUIRE(fx.service_.singles_.load() == 1);
    REQUIRE(fx.service_.Bundles().size() == 1);

    // The dropped bundler completes its bundle and sends what it queued.
    REQUIRE(fx.service_.ReleaseOne());
    REQUIRE(fx.service_.WaitForBundles(2));
    REQUIRE(fx.service_.ReleaseOne());

    REQUIRE(fx.AllDoneOnce());
    REQUIRE(fx.service_.Bundles() ==
            std::vector<std::vector<uint64_t>>{{1}, {2, 3}});
    for (const auto &call : fx.calls_)
    {
        REQUIRE(call->response.response_status() == LogResponse::Success);
    }
    REQUIRE(fx.service_.FramingOk());

    // Its last bundle completed: nothing keeps the dropped bundler any more.
    REQUIRE(Fixture::Freed(bundler));
}

TEST_CASE("An idle bundler dropped from the map is freed by the polling thread",
          "[LogAgentBundle]")
{
    BundleFlagsGuard flags;
    Fixture fx;

    // The bundler has sent a bundle and is idle again.
    fx.Send(1);
    REQUIRE(fx.AllDoneOnce());
    const std::weak_ptr<const void> bundler = fx.BundlerRef();
    REQUIRE_FALSE(bundler.expired());

    // Dropped from the map. The replaced map is retired, not deleted: with
    // no thread polling, it goes on holding the bundler.
    fx.RemoveBundlersWithoutReclaiming();
    REQUIRE(fx.BundlerRef().expired());
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    REQUIRE_FALSE(bundler.expired());

    // A poll on another thread, as the tx service's timer thread runs it,
    // deletes the replaced map and with it the bundler nothing else holds.
    std::thread poller([] { txservice::RcuPoll(); });
    poller.join();
    REQUIRE(Fixture::Freed(bundler));
}
