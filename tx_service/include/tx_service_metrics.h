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
#include <cstddef>
#include <memory>

#include "meter.h"
#include "metrics.h"

namespace metrics
{
inline std::unique_ptr<metrics::Meter> kv_meter{nullptr};
inline const metrics::Name NAME_KV_FLUSH_ROWS_TOTAL{"kv_flush_rows_total"};
inline const metrics::Name NAME_KV_LOAD_SLICE_TOTAL{"kv_load_slice_total"};
inline const metrics::Name NAME_KV_LOAD_SLICE_DURATION{
    "kv_load_slice_duration"};
inline const metrics::Name NAME_KV_READ_TOTAL{"kv_read_total"};
inline const metrics::Name NAME_KV_READ_DURATION{"kv_read_duration"};

inline const metrics::Name NAME_MEMORY_LIMIT{"memory_limit"};
inline const metrics::Name NAME_CACHE_HIT_OR_MISS_TOTAL{
    "cache_hit_or_miss_total"};
inline const metrics::Name NAME_MEMORY_USAGE{"memory_usage"};
inline const metrics::Name NAME_RESIDENT_DATA_KEY_COUNT{
    "resident_data_key_count"};
inline const metrics::Name NAME_DIRTY_DATA_KEY_COUNT{"dirty_data_key_count"};

inline const metrics::Name NAME_FRAGMENT_RATIO{"memory_fragment_ratio"};

inline const metrics::Name NAME_BUSY_ROUND_DURATION{"busy_round_duration"};
inline const metrics::Name NAME_BUSY_ROUND_ACTIVE_TX_COUNT{
    "busy_round_active_tx_count"};
inline const metrics::Name NAME_BUSY_ROUND_PROCESSED_CC_REQUEST_COUNT{
    "busy_round_processed_cc_request_count"};
inline const metrics::Name NAME_EMPTY_ROUND_RATIO{"empty_round_ratio"};

inline const metrics::Name NAME_TX_DURATION{"tx_duration"};
inline const metrics::Name NAME_TX_PROCESSED_TOTAL{"tx_processed_total"};
/**
 * @brief Duration of a transaction's requests to other nodes, by "type". The
 * read, acquire_write, validate, post_process and scan_next series are
 * sampled (one transaction in collect_tx_duration_round). The write_log series
 * also carry a "log_group" label and time every log record, from its first
 * send to the transaction resuming after the last reply (retries included).
 */
inline const metrics::Name NAME_REMOTE_REQUEST_DURATION{
    "remote_request_duration"};
/**
 * @brief Requests to other nodes in flight, by "type". The write_log series
 * also carry a "log_group" label and count log records, each once from its
 * first send until the transaction is done with it; with log bundling, a
 * record waiting for its bundle counts too.
 */
inline const metrics::Name NAME_IN_FLIGHT_REMOTE_REQUEST_COUNT{
    "remote_request_in_flight_count"};
inline const metrics::Name NAME_STANDBY_LAGGING_MESGS{"standby_lagging_msgs"};
inline const metrics::Name NAME_MAX_STANDBY_LAG{"max_standby_lag"};
inline const metrics::Name NAME_STANDBY_OUT_OF_SYNC_COUNT{
    "standby_out_of_sync_count"};

inline const metrics::Name NAME_IS_CONTINUOUS_CHECKPOINT_FAILURES{
    "is_continuous_checkpoint_failures"};
inline const metrics::Name NAME_CHECKPOINT_ATTEMPT_INTERVAL_SECONDS{
    "checkpoint_attempt_interval_seconds"};
inline const metrics::Name NAME_CHECKPOINT_ADVANCE_INTERVAL_SECONDS{
    "checkpoint_advance_interval_seconds"};
inline const metrics::Name NAME_CHECKPOINT_FAILURES_TOTAL{
    "checkpoint_failures_total"};
/**
 * Concluded checkpoint cycles of this node (CkptCycle,
 * Checkpointer::ConcludedCkptCycles()): one per round whose every part, the
 * run's and each led node group's, has concluded. The count that ages requests
 * parked for memory; a round deduplicated into an earlier round's pending
 * flush adds to it when that flush lands.
 */
inline const metrics::Name NAME_CHECKPOINT_CYCLES_CONCLUDED_TOTAL{
    "checkpoint_cycles_concluded_total"};

// Checkpoint intervals are seconds-to-minutes operational signals. These
// buckets retain useful resolution at the low end without losing visibility
// into checkpoints delayed for up to one hour.
inline const metrics::HistogramBuckets CHECKPOINT_INTERVAL_SECONDS_BUCKETS{
    1, 2, 5, 10, 15, 30, 60, 120, 300, 600, 900, 1800, 3600};

/**
 * 1 while this node's cluster config map of a node group holds a paused
 * cluster gate (EloqDoc docs/cdc-change-stream.md §6.2), else 0; 0 once the
 * node stops leading the group, which drops the map. Its maximum over the
 * cluster is what a gate-age alert watches: no pause ends on its own.
 */
inline const metrics::Name NAME_CLUSTER_GATE_PAUSED{"cluster_gate_paused"};

inline const metrics::Name NAME_LEADER_CHANGES{"leader_changes_seen_total"};
inline const metrics::Name NAME_IS_LEADER{"is_leader"};

inline bool enable_memory_usage{false};
inline bool enable_cache_hit_rate{false};
inline bool enable_tx_metrics{false};
inline bool enable_remote_request_metrics{false};
inline bool enable_busy_round_metrics{false};
inline bool enable_kv_metrics{false};
inline bool enable_standby_metrics{false};
inline bool enable_eloqstore_metrics{false};

inline size_t collect_memory_usage_round{0};
inline size_t collect_tx_duration_round{0};
inline size_t busy_round_threshold{0};
inline size_t collect_standby_metrics_round{10000};
}  // namespace metrics
