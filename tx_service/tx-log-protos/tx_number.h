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
 * @file tx_number.h
 * @brief The fields of a transaction number.
 *
 * A transaction number is (global core id << 32) | identity:
 * - bits 0-31: the identity, a per-core counter that may wrap around;
 * - bits 32-41: the coordinator's core within its node;
 * - bits 42-62: the coordinator's node group;
 * - bit 63: the log group 0 pin. A pinned transaction writes its log to log
 *   group 0, whatever the rule that maps other transactions to log groups.
 *   Cluster-scale, data migration and cluster gate transactions are pinned:
 *   their progress lives in log group 0's state. A pinned transaction's
 *   identity is never 0 (CcShard::NewTx): when log group 0 holds only a node
 *   group's pinned transactions, as under node group routing, its reporting
 *   0 for that node group means the node group never committed one.
 *
 * Decode a node group or core only through these helpers: a plain shift
 * would read the pin as part of the node group. A transaction number is a tx
 * service concept, so the helpers are in namespace txservice; the header sits
 * in tx-log-protos because the log service, which decodes numbers too, builds
 * against that directory and not the tx service's headers.
 */
#pragma once

#include <cstdint>

namespace txservice
{
/** @brief Bit 63 of a transaction number: pinned to log group 0. */
inline constexpr uint64_t kTxNumberPinnedToLogGroup0 = uint64_t{1} << 63;

/**
 * @brief The pin bit as it appears in a global core id (the number's high
 * half).
 */
inline constexpr uint32_t kGlobalCoreIdPinnedToLogGroup0 = uint32_t{1} << 31;

/**
 * @brief The global core id of a transaction number, without the pin.
 *
 * @param tx_number The transaction number.
 * @return (node group << 10) | core.
 */
inline constexpr uint32_t TxNumberGlobalCoreId(uint64_t tx_number)
{
    return static_cast<uint32_t>(tx_number >> 32) &
           ~kGlobalCoreIdPinnedToLogGroup0;
}

/**
 * @brief The node group of a global core id, ignoring the pin.
 *
 * @param global_core_id A global core id, as TxId stores it.
 * @return The coordinator's node group.
 */
inline constexpr uint32_t GlobalCoreIdNodeGroup(uint32_t global_core_id)
{
    return (global_core_id & ~kGlobalCoreIdPinnedToLogGroup0) >> 10;
}

/**
 * @brief The coordinator's node group of a transaction number.
 *
 * @param tx_number The transaction number.
 * @return The node group id.
 */
inline constexpr uint32_t TxNumberNodeGroup(uint64_t tx_number)
{
    return TxNumberGlobalCoreId(tx_number) >> 10;
}

/**
 * @brief Whether a transaction number is pinned to log group 0.
 *
 * @param tx_number The transaction number.
 * @return true if bit 63 is set.
 */
inline constexpr bool TxNumberPinnedToLogGroup0(uint64_t tx_number)
{
    return (tx_number & kTxNumberPinnedToLogGroup0) != 0;
}

/**
 * @brief Whether one identity is at or after another, allowing for the
 * counter wrapping around from 4294967295 to 0.
 *
 * Identities that are in use span less than half the counter's range, so
 * the one less than half the range ahead, counting forward from the other,
 * is the later one. The log service tracks a node group's latest committed
 * identity with this rule, and a recovering leader combines the log groups'
 * reports with it.
 *
 * @param identity The identity to test.
 * @param other The identity it is compared with.
 * @return true if identity equals other or is less than half the counter's
 * range ahead of it.
 */
inline constexpr bool TxIdentityNotBefore(uint32_t identity, uint32_t other)
{
    return static_cast<uint32_t>(identity - other) < (UINT32_MAX >> 1);
}
}  // namespace txservice
