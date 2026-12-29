# 07 — Durability & Recovery

Data Substrate separates transaction durability from long-term data storage.
The log service makes committed transaction effects recoverable on the commit
path; the store handler receives checkpointed base data, metadata, and MVCC
archives later. Recovery rebuilds an NG's in-memory serving state by combining
the durable store boundary with every relevant log group.

This separation keeps storage I/O out of transaction commit while imposing a
strict rule: WAL can be discarded only after the corresponding state is known
to be durable in the store.

## Durability boundaries

With WAL enabled, a transaction reaches its durability decision through
`WriteToLogOp`. Its log record carries the transaction identity, commit
timestamp, serialized effects, and the terms of participating NGs. The log
service rejects a write whose participant term is stale, preventing a
transaction that crossed a leadership change from committing under obsolete
locks.

Ordinary data transactions write their effects to one selected log group.
Schema changes, range splits, cluster scaling, and bucket migration use staged
records because their effects span metadata and data lifecycles. Those stages
are recovery state, not a second execution history: replay uses them to decide
which incomplete operation must be resumed or completed. The cluster gate,
which pauses schema operations while a change data capture consumer copies the
data, writes one unstaged record per change, kept in log group 0's slot.

A transaction's record holds a blob per NG it writes. A key double-written
while its range splits or its bucket migrates goes into the blob of every NG it
is written to, once per NG: until that NG checkpoints the key, its blob is all
that NG's recovery has of it.

An uncertain log result is not treated as an abort. The coordinator preserves
write locks until the result can be established from the log service, because
clearing them early could expose a committed value as aborted.

The supported durability modes are composed from two independent boundaries:

- WAL controls whether committed in-memory changes can be replayed.
- The data store controls checkpointing, cold reads, snapshots, and bounded
  cache replacement.

Mode validation and backend selection belong to startup configuration; the
architecture invariant is that any enabled cache eviction requires a durable
store copy.

## Checkpointing

`Checkpointer` runs per node and advances each locally led NG independently,
when its schedule says so (below) or on request. It first computes a
safe timestamp that does not pass active transactions or outstanding write
locks: below each transaction's latest write-lock grant on a data table or
catalog entry (range, bucket and cluster-config write locks, intents and read
locks do not count). A DML transaction picks its commit timestamp after its
last write lock, and a schema operation commits above its catalog write lock,
so no transaction commits at or below a checkpoint timestamp once it is taken.
That is what makes the timestamp an NG reports to the log service a watermark
for change data capture. Data-sync tasks then scan dirty entries on their owner
shards, materialize base rows and archives, and flush them through
`DataStoreHandler`.

A scan looks only at entries that need it. Each page has one mark per entry
(`CcPage::ckpt_marks_`), and every commit has to set the entry's mark
(`CcPage::MarkForCkpt()`): an unsaved entry without a mark is never flushed. The
marks move with the entries when pages split, merge or lose evicted entries. A
flush does not clear them; the next scan does when it finds the entry saved,
without commands that wait for an older version and without old MVCC versions.
A page without a mark costs a scan one look at the page.

The scan of a hash-partitioned table goes from mark to mark. The two scans of a
range-partitioned table, for the changed sizes of its slices and for the data,
skip pages without a mark; the former skips none while an index is created,
since it also has to notice saved entries written since then. Tables without a
commit since the last checkpoint are not scanned at all. That is decided by
timestamps (`CcMap::last_dirty_commit_ts_`), and those of a standby's checkpoints
come from the primary's clock. So a scan of a hash-partitioned table first moves
the node's clock past the checkpoint timestamp: a write after the scan gets a
later timestamp even if the node becomes the leader.

For backends where batch writes are only staged, `PersistKV` is the durability
barrier. Entry checkpoint timestamps and the NG checkpoint watermark cannot be
published as durable until that barrier succeeds. A failed, skipped, or
non-truncatable task prevents the affected checkpoint round from advancing the
log-truncation boundary.

Entry checkpoint timestamps advance at the complete backend durability
boundary. Non-MVCC EloqStore flushes publish each write batch, since the store
makes it durable by itself; RocksDB backends wait for `PersistKV`, and MVCC also
waits for archive writes. A merged flush retains only the newest represented
term for each NG, so discarded lower-term writes cannot publish checkpoint
state. Split-child flushes update entries on their source range's owning shard.

Clean entries can be evicted after their checkpoint state is published. The NG
checkpoint timestamp and log-truncation boundary advance only after every
included task succeeds, independently of earlier entry-level progress.

The scans of a node share the memory for records that are copied and not yet
flushed (`ckpt_buffer_ratio` of the node's memory,
`LocalCcShards::DataSyncMemoryController`). Each data sync worker, one per core,
reserves 128 MB of it at a time, or a third of its even share if that is less,
and collects its batches in a flush buffer. The buffer is handed over to the
flush worker when it holds three reservations, when the worker cannot reserve
more, or when the worker has no task left; the unused part of the reservation is
returned at once. So a worker that waits for memory holds no records that nobody
flushes, and a full or cut-off buffer still holds about one reservation or more.
Freed memory goes to the waiting worker that holds the least. The scan continues
while earlier buffers of the same worker are being flushed. Buffers of different
workers are never flushed as one, because a task finishes only when its whole
flush has, and a core's next checkpoint starts only after its last one.

A scan of a hash-partitioned table allocates the keys and values it exports in
the core's checkpoint heap (`CcShard::GetCkptHeap()`), and the data sync worker
passes them on to the flush as they are. Each core has its own heap, because
only one thread at a time may allocate in one. The core also frees them, a few at
a time, in the request that marks their entries as saved (`UpdateCceCkptTsCc`).
Other threads could free them too, but the core's next allocation would then take
back everything they have freed in one go, which takes about 50 us per MB. The
memory is charged before it is allocated: a round of the scan exports at most 16 MB, or
one reservation if that is less, the worker charges this much before the round,
waiting if it must, and corrects the charge afterwards
(`DataSyncMemoryController::SettleCharge()`).

Freed memory stays in the process; the allocator does not return it to the kernel
(`KeepFreedMemory()` in `local_cc_shards.cpp`; the allocator's default is to
return it after 10 ms). The checkpoint heaps are filled and freed by every
checkpoint: if they went back to the kernel in between, a core would return up to
hundreds of MB in one call and fault all pages in again. So the process does not
shrink when data are deleted, and the checkpoint heaps take more than the flush
quota: a block of the allocator that is still partly in use stays with its core,
and the cores have their peaks at different times. A block that is completely
free can go to any core, so the peaks do not add up in full. With
`enable_heap_defragment` the allocator's default stays, because defragmentation
counts on freed memory being returned.

Flush quota represents resident scan buffers. A written batch releases quota
only after freeing the key and payload allocations it owns, and only a few
batches per core are written at a time, so that quota comes back steadily
([09-store-handler.md](09-store-handler.md#checkpoint-durability)); shared
metadata and deferred buffers remain charged until the round releases them.
This keeps admission accounting bounded by memory actually retained across
successful, failed, and deferred writes.

The same data-sync machinery also supports range splits, index construction,
bucket migration, snapshots, and shutdown flushing. Those callers can require
a flush without allowing log truncation; a task's origin and completion state
therefore matter to the shared durability boundary.

Range data-sync scan batches retain keys and payload references allocated on
the source shard. Reset only re-arms the scan request; after consuming a batch,
the caller returns its remaining references through
`LocalCcShards::ReleaseScanResultsAndWait`, which schedules release on that
source shard and waits for completion. Payloads already transferred to a flush
task keep independent ownership, and releasing scan references does not clear
entries' checkpoint state or substitute for successful flush completion.

## Leader recovery

A newly elected node starts as a candidate leader. It registers its term with
all log groups, which from then on refuse an older leader's checkpoints,
establishes the storage backend's leader lifecycle, initializes required
metadata, and requests replay from all log groups, which starts after the last
checkpoint that each has recorded. If it was a fully synchronized standby whose
cache holds every write up to that checkpoint, it may keep the cache
([standby_replication_protocol.md](standby_replication_protocol.md)); otherwise
it reconstructs state from the durable store plus the complete applicable log
history. If each node has a data store of its own, a node that never received a
complete copy does not lead.

The node asks each log group for replay once, at its leader start, with one
bounded attempt, and asks again only a group that has neither finished the
term's replay nor opened a replay stream a few seconds after the last request
(`RecoveryService`'s watchdog); a stream that stalls is closed by its idle
timeout, which asks that group again. A group asked twice ships twice, the
second shipping replacing the first.

Replay orders dependencies before ordinary data. Cluster and bucket metadata,
the cluster gate, catalog operations, and range-split state are restored before
data records are allowed to complete. Barriers across log-group streams prevent
a data record from being interpreted against an obsolete schema or placement
model.

Each replay request is fenced by the candidate term. Data replay is idempotent:
records already represented by an equal or newer committed version are skipped,
and records outside the recovered NG's current ownership are ignored. In-flight
schema, split, scale, and migration operations are resumed from their durable
stage through recovery transaction requests.

A recovered schema operation's coordinator NG restores a write intent on the
catalog entry, so data replay of the table proceeds, and the operation resumes
after the log record it was recovered from, at the timestamp that record
carries. A participant restores the lock the coordinator may rely on: after a
prepare-stage record the write lock, unless a range split it coordinates holds
the table's catalog read lock, and for an index build only after its last
prepare-data record; after a commit-stage record the committed schema and no
lock ([range-split-schema-op-recovery.md](range-split-schema-op-recovery.md)). A
node whose catalog entry is write-locked this way finishes start-up only once
the operation commits. The recovered cluster gate is set in place, and the
gate's coordinator re-sends its install with no lock, releasing the write lock
wherever the gate transaction still holds it.

The node publishes its serving leader term only after every log group reports
replay complete. A broken replay stream is retried; partial progress never
authorizes normal traffic.

### Checkpoints during replay

An NG's log may hold more data than the node has memory. So the checkpointer
also visits an NG that the node is still recovering, under its candidate term,
and what it flushes can be evicted while the replay goes on. It starts once
every log group has replayed its schema and range-split records
(`RecoveryService::DdlReplayed()`), because the flush reads the catalog entries
that this replay installs and locks. It covers object tables only; the replay
of other tables waits for memory without limit.

Such a flush (`DataSyncStatus::during_recovery_`) covers only what the replay
has reached so far. It therefore never truncates the log and records no
checkpoint timestamp for the NG or a partition: if the node fails, the next
leader replays from the same timestamp over what was flushed.

A log group does not ship a key's records in commit order, so a record may
arrive after a newer one of its key was flushed and evicted. Two rules keep it
from bringing the older value back:

- Once a map has evicted an entry, replay loads a key that is not in memory
  before it applies any command to it, also one that overwrites the object. The
  loaded commit timestamp tells which records to skip.
- The flush stores a deleted object as an empty value with the delete's commit
  timestamp instead of removing the key. A load reports it as deleted at that
  timestamp. The value expires at the delete's commit time
  (`RecoveryDeleteExpireTs`), so the first checkpoint after the recovery that
  covers it lets the store drop it. A store that cannot keep such a value
  (`DataStoreHandler::KeepsRecoveryDeletes()`) gets no flush during replay.

A replay request that has waited for memory for
`shard_memory_wait_ckpt_cycles` checkpoint cycles lets the replay of its shard
exceed the memory limit by a tenth, and by another tenth after as many cycles
again (`CcShard::LetReplayExceedMemoryLimit()`). This ends waits that no flush
can end: commands that need an earlier record another log group has yet to ship
stay in memory, and so does a table whose catalog entry a recovered schema
operation holds write-locked.

### Expired objects in the data store

A delete has a log record; the expiry of a key's TTL has none. If the data store
dropped an expired object by the machine's clock, a replay of older records
could bring back a value from before the TTL was set, and records that were
applied on the dropped version would wait for it forever. So the data store
decides what has expired by the time that the last checkpoint covers, not by the
machine's clock, and drops an object only once no replay can need it:

- A flush writes an expired object like any other, with its TTL.
- Every write request to the store carries the NG's expiry clock
  (`CcNode::ExpiryClock()`): the time of the last finished checkpoint that every
  log group has recorded, which is where a replay starts. The store may drop
  what expired up to then. If a log group does not record a checkpoint, the
  clock stays where it was until a later one is recorded.
- While the node recovers the NG the clock is 0 and nothing expires.
- A standby that writes its own data store uses the earlier of the primary's
  recorded checkpoint, which `UpdateStandbyCkptTs` brings along
  (`log_ckpt_ts`), and its own last checkpoint.

Clients do not see the difference: the tx service checks an object's TTL
whenever it uses the object. The price is space. An expired object stays in the
store until a checkpoint covers its expiry and the store cleans up after that.

Commands whose object has expired by now, through its earlier TTL or one they
set themselves, need no previous version when they are replayed: they amount to
a delete (`TxnCmd::valid_scope_`).

## Orphaned transaction locks

Locks can remain on participant NGs after the coordinator fails. Recovery first
checks whether the coordinator can still establish the transaction's state,
which takes a coordinator that still leads its NG in the term the lock records:
cores look transactions up by number, and keep those of earlier terms. If that
is inconclusive, `RecoveryService` asks the log service whether the
transaction is committed under the recorded coordinator and participant terms.

An uncommitted transaction can be cleared. A committed transaction is replayed
onto entries that still retain its write lock and then released. A transaction
found as a multi-stage operation or as the cluster gate transaction is also
committed, but nothing is shipped: its metadata locks stay until its
coordinator's recovery releases them. An unreachable
log service leaves the lock in place for a later retry. This favors correctness
over availability when the commit decision is unknown.

## MVCC persistence

When MVCC is enabled, an update archives the prior committed version before
installing the new one. Checkpoint data sync persists both base values and
historical versions: per entry, the newest version at or below the round's
checkpoint timestamp goes to the base table and older ones to the archives
table. Snapshot reads first consult the in-memory version chain and fetch the
necessary base or archive version from the store when the chain no longer
covers the requested timestamp. A snapshot transaction starts at the later of
the shard's timestamp base and its wall clock, and advances the base.

The oldest active snapshot transaction's start alone bounds the reclamation of
in-memory versions (`CcEntry::KickOutArchiveRecords`). The checkpoint delay
(`checkpointer_delay_seconds`, 5 s by default) is a cache residency choice:
while a snapshot transaction that started earlier runs, it lowers a round's
checkpoint timestamp by at most the delay, so recently updated entries stay
dirty and therefore resident, and a snapshot read finds their versions in
memory. Active-transaction timestamp collection is therefore part of the
garbage-collection model rather than only an observability feature.

## Snapshots and standby bootstrap

`SnapshotManager` coordinates storage snapshots for backup, and standby
bootstrap. A standby opens the data store only after checkpoint progress passes
the subscription barrier, then it applies the overlapping incremental stream
with version checks. The detailed ordering and out-of-sync contract is defined
in
[standby_replication_protocol.md](standby_replication_protocol.md).

If each node keeps the data on its own disks, a checkpoint has one more step
between the flush and its record in the log: the primary pushes it to its
backups (`Checkpointer::FinishCheckpoint`, `BackupPusher`), and tries again for
as long as one of them does not have it; the log keeps the records meanwhile. A
round concludes without waiting for that. Only the last checkpoint before a
shutdown waits, for up to 10 s.

Snapshot creation does not replace WAL replay for leader recovery. It provides
a durable base image; replay supplies all effects after that base and resolves
incomplete durable operations.

Checkpoint rounds may start from the periodic interval, shutdown, or an
accepted request caused by memory pressure, the dirty-memory threshold, or an
explicit caller. Trigger diagnostics record why scheduling occurred, not
checkpoint completion; rate-limited or coalesced requests do not create a new
accepted-request event.

Each round is also one checkpoint cycle of the node (`CkptCycle`,
`Checkpointer::ConcludedCkptCycles()`): the round starts a flush of every NG
the node leads or is recovering, and the cycle concludes when all of those
flushes have concluded. An NG's flush is one data sync operation
(`DataSyncStatus`): the checkpointer, its coordinator, creates and enqueues the
data sync operation's tasks, then signals that all of them are enqueued. The
flush concludes when the data sync operation finalizes: with its timestamp
advanced after every task finished, with nothing to flush, or with a failure.
It also concludes when the round abandons the data sync operation after a
leadership change. An NG whose timestamp a write lock pins at or below the last
one is skipped. A flush still running keeps the cycle open. When a later
round's checkpoint of a partition is merged into a checkpoint flush task an
earlier round still has pending, the later round's data sync operation counts
that task as one of its own unfinished tasks, so the later round concludes only
when that task finishes or fails: a flush concludes every round that depended
on it, one each, and no round concludes before the data it covers has landed. Shards use the count to bound how long a request may stay parked for
memory ([03](03-concurrency-control.md)); the shard heap is shared by every NG
the node hosts, which is why the cycle is per node. The node exports the count
as the `checkpoint_cycles_concluded_total` metric.

Checkpoints follow each other, and each is written evenly over the time until
the next one starts: the data store is told how long the writes may take
([09](09-store-handler.md)). `CkptSchedule` decides on that time. Unsaved keys
cannot be evicted, so they may take only a part of each shard's memory
(`dirty_memory_size_threshold_mb`, by default a tenth) once it is full. The time
is what the keys that change now need to fill that part. Keys are then written
at the rate at which others become unsaved, which is the least that keeps their
number from growing. Three things change the time:

- Free memory counts too, as far as it would still be free after 10 minutes if
  the used memory kept growing as it does. While all keys fit into memory, they
  need not be written for its sake.
- It is at most `checkpointer_interval` (at least 5 s). This bounds the age of
  an unsaved key: one that changes right after a round started is found by the
  next and durable in the data store at its end, after two intervals, if the
  disks keep up. Until then the log has it.
- It is at least `checkpointer_min_ckpt_request_interval`, since every round
  costs a scan and a commit per partition.

The checkpointer looks at the shards once a second. If the load rises it gives
the running round less time and starts the next one earlier; it never gives a
running round more. The shard with the least time decides, as each has memory of
its own.

The writes of a round may take the whole time until the next one starts, so the
disks have no planned pause between rounds. Estimates are never exact: a core
whose writes end late starts its next scan right after them, since its task
waits in `DataSyncTaskLimiter::pending_tasks_` until then, and that round is
written a little faster. What remains is the time that the scan of a core takes
until it hands over its first buffer.

Nobody waits for such a round. A round that was requested, the last one before
shutdown and one during recovery are written as fast as possible, and so is a
round already running once requests wait for memory or a snapshot for a standby
or a backup starts (`Checkpointer::HurryCkpt()`).

## Cross-cutting invariants

- A checkpoint timestamp never passes an active write whose outcome is not
  represented durably, and no transaction commits at or below it afterwards.
- Log truncation advances only after every included store write and required
  persistence barrier succeeds, and never from a flush begun during replay. With
  a data store on each node's disks it also waits for every backup.
- A candidate term fences replay and the flushes during it; a serving leader
  term is published only after all log groups finish.
- Replay is version-aware and idempotent so reconnecting a stream cannot apply
  a committed effect twice.
- Unknown commit status retains write locks until coordinator or WAL evidence
  makes cleanup safe.
- Cache eviction is legal only for versions covered by the store checkpoint.
- Data-sync scan references are released on their source shard after all
  consumers finish and before a scan request is reset or retained across waits.

## Source map

| Claim | Repository source |
|---|---|
| Transaction commit writes term-fenced WAL records | `tx_service/include/tx_operation.h`; `tx_service/src/tx_operation.cpp`; `tx_service/src/tx_execution.cpp`; `tx_service/tx-log-protos/log.proto` |
| The tx-side log abstraction provides write, checkpoint, replay, and transaction-recovery operations | `tx_service/include/txlog.h`; `tx_service/tx-log-protos/log_agent.h`; `tx_service/tx-log-protos/log_agent.cpp` |
| Checkpoint timestamps are derived and advanced by the checkpointer | `tx_service/include/checkpointer.h`; `tx_service/src/checkpointer.cpp` |
| Checkpoint triggers distinguish periodic, unsaved-keys, shutdown, memory-pressure, and explicit requests | `tx_service/include/checkpointer.h`; `tx_service/src/checkpointer.cpp`; `tx_service/include/cc/cc_shard.h`; `tx_service/src/cc/cc_shard.cpp`; `tx_service/src/cc/cc_req_misc.cpp` |
| A round is one node-wide cycle, concluded when every NG's flush started by the round has concluded | `tx_service/include/data_sync_task.h` (`CkptCycle`, `DataSyncStatus::JoinCkptCycle`); `tx_service/src/data_sync_task.cpp`; `tx_service/src/checkpointer.cpp` (`Ckpt`); `tx_service/include/checkpointer.h` (`ConcludedCkptCycles`, `OnCkptCycleConcluded`) |
| The concluded-cycle count is exported as a metric; live rounds merged into a held checkpoint flush task, and an NG's flush abandoned on a leadership change, are checked on a multi-node cluster | `tx_service/include/tx_service_metrics.h` (`NAME_CHECKPOINT_CYCLES_CONCLUDED_TOTAL`); `tx_service/src/data_sync_task.cpp` (`CkptCycle::Release`); EloqDoc `cmake/tests/multinode/ckpt_cycles.py` |
| The time between periodic rounds follows from memory and the rate at which keys become unsaved | `tx_service/include/ckpt_schedule.h`; `tx_service/src/checkpointer.cpp` (`Run`, `SampleUnsavedKeys`); `tx_service/src/cc/cc_shard.cpp` (`GetUnsavedKeys`); `tx_service/tests/CkptSchedule-Test.cpp` |
| Periodic rounds are paced, others are not | `tx_service/src/checkpointer.cpp` (`Ckpt`, `HurryCkpt`); `tx_service/src/cc/cc_req_misc.cpp` (`ShardCleanCc::Execute`); `tx_service/src/store/snapshot_manager.cpp`; `tx_service/tests/CkptCycle-Test.cpp` |
| Dirty entries flow through data-sync tasks and the store durability barrier | `tx_service/include/data_sync_task.h`; `tx_service/src/data_sync_task.cpp`; `tx_service/src/cc/local_cc_shards.cpp`; `tx_service/include/store/data_store_handler.h` |
| Range data-sync scan references are released on their source shard after consumption | `tx_service/include/cc/cc_request.h`; `tx_service/include/cc/local_cc_shards.h`; `tx_service/src/cc/local_cc_shards.cpp` |
| Leader recovery replays all log groups under a candidate term before service | `tx_service/include/fault/cc_node.h`; `tx_service/src/fault/cc_node.cpp`; `tx_service/include/fault/log_replay_service.h`; `tx_service/src/fault/log_replay_service.cpp` |
| A recovering NG's object tables are flushed and evicted without truncating the log, and older records do not replace newer flushed versions | `tx_service/src/checkpointer.cpp` (`Ckpt`); `tx_service/include/data_sync_task.h`; `tx_service/include/cc/object_cc_map.h` (`Execute(ReplayLogCc)`, `BackFill`); `store_handler/data_store_service_client.cpp` (`PrepareObjectData`); `store_handler/rocksdb_handler.cpp` (`AddFlushRecord`); `tx_service/tests/RecoveryReplay-Test.cpp`; `tx_service/tests/CheckpointFlush-Test.cpp`; `tx_service/tests/RealDataStore-Test.cpp` |
| The data store drops expired objects by the last checkpoint that every log group has recorded, and none during recovery | `tx_service/src/fault/cc_node.cpp` (`ExpiryClock`); `tx_service/src/checkpointer.cpp` (`NotifyLogOfCkptTs`); `store_handler/data_store_service_client.cpp` (`BatchWriteRecordsInternal`); `store_handler/rocksdb_handler.cpp` (`PutAll`); `tx_service/tests/ExpiryClock-Test.cpp`; `tx_service/tests/LogAgentConfig-Test.cpp`; `tx_service/tests/TTLCompactionFilter-Test.cpp`; `tx_service/tests/RealDataStore-Test.cpp` |
| Object log replay exceeds the memory limit after waiting out the checkpoint cycles | `tx_service/include/cc/cc_req_base.h` (`MemoryWait`); `tx_service/src/cc/cc_shard.cpp`; `tx_service/tests/PayloadReservation-Test.cpp` |
| Replay restores metadata dependencies and resumes incomplete durable operations | `tx_service/include/cc/catalog_cc_map.h`; `tx_service/include/cc/range_cc_map.h`; `tx_service/include/cc/cluster_config_cc_map.h`; `tx_service/include/cc/range_bucket_cc_map.h` |
| MVCC versions are archived, fetched, and reclaimed against active snapshots | `tx_service/include/cc/cc_entry.h`; `tx_service/include/tx_start_ts_collector.h`; `tx_service/include/store/data_store_handler.h` |
| Standby bootstrap and backup snapshots are coordinated above the storage interface | `tx_service/include/store/snapshot_manager.h`; `tx_service/src/store/snapshot_manager.cpp`; `tx_service/include/store/data_store_handler.h` |
| The checkpoint counts each transaction's latest data or catalog write-lock grant | `tx_service/include/cc/cc_shard.h`; `tx_service/src/cc/cc_shard.cpp`; `tx_service/tests/CkptLockRegistry-Test.cpp` |
| Forwarded keys are logged to every NG they are written to | `tx_service/src/tx_execution.cpp` |
| Replay is requested once per log group and again only for a silent group | `tx_service/src/sharder.cpp`; `tx_service/src/fault/log_replay_service.cpp`; `tx_service/tx-log-protos/log_agent.cpp` |
| Recovered schema operations restore intents or write locks by role, and the gate is reinstalled | `tx_service/include/cc/catalog_cc_map.h`; `tx_service/include/cc/cluster_config_cc_map.h`; `tx_service/src/tx_execution.cpp`; `docs/range-split-schema-op-recovery.md` |
| Checkpoint publication, split ownership, state and MVCC behavior have focused unit coverage | `tx_service/tests/CheckpointFlush-Test.cpp`; `tx_service/tests/RangeSplitCheckpoint-Test.cpp`; `tx_service/tests/CheckpointMetricsState-Test.cpp`; `tx_service/tests/CcEntry-Test.cpp`; `tx_service/tests/StartTsCollector-Test.cpp` |
