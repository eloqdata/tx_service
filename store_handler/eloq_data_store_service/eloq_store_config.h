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

#include "INIReader.h"
#include "kv_options.h"

namespace EloqDS
{

struct EloqStoreConfig
{
public:
    EloqStoreConfig() = default;
    EloqStoreConfig(const INIReader &config_reader,
                    const std::string_view base_data_path,
                    uint32_t &node_memory_mb,
                    uint32_t core_number,
                    bool standalone = false);

    EloqStoreConfig(const EloqStoreConfig &rhs) = delete;
    EloqStoreConfig(EloqStoreConfig &&rhs) = default;

    ::eloqstore::KvOptions eloqstore_configs_{};

    /**
     * Whether the store hears of checkpoints and spreads the writes of each
     * over the time until the next one (EloqStore::BeginCheckpoint()).
     */
    bool pace_checkpoints_{true};

    // Branch name passed to EloqStore::Start().  Populated from
    // FLAGS_eloq_dss_branch_name by the caller before the factory is
    // constructed.  Defaults to "main" so that code paths that never set this
    // field (e.g. unit tests) still work.
    std::string branch_name_{"main"};
};
}  // namespace EloqDS
