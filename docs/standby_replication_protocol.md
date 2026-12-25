# Standby Replication Protocol

Standby replication maintains a warm in-memory copy of a node group's (NG's)
committed state on data-bearing candidate nodes. It combines the data store with
a continuously sequenced stream of committed commands. The data store gives the
standby a durable base; version-aware stream replay closes the gap without
pausing writes on the primary.

This protocol is distinct from WAL recovery. WAL remains the commit and leader
recovery authority; standby replication reduces recovery work by keeping an
additional in-memory replica close to current state.

## Roles and session identity

The NG leader is the primary for a standby session. A following node progresses
through two states:

- A candidate standby has registered a subscription but has not opened a data
  store that covers it. The primary retains the stream history it may need.
- A full standby has opened the data store and has a consistent incremental
  replay position. It may later provide a warm base for leader recovery.

Each subscription has a standby term derived from the primary term and a unique
subscription id. That term fences stream messages, bootstrap requests, and
checkpoint updates from an older session. Leadership change or re-subscription
creates a new identity; delayed work from the prior identity is discarded.

## Capture and sequencing

Committed object changes are captured on the owner shard's apply path. A
forwarded command represents the command after owner-side execution, because
the standby performs commit replay and does not rerun the command's execution
phase. Whole-object replacement is available for changes that cannot safely be
expressed as an incremental command.

Each `CcShard` is an independent sequence group and assigns monotonically
increasing forward sequence ids. This provides FIFO ordering within a shard and
therefore for a key, since one key has one owner shard. There is no total order
across shards; consumers must use commit timestamps and object versions rather
than infer cross-shard serialization from arrival order.

A shard collects the writes it forwards and sends them as one stream message, a
batch, at the end of its processing round or once 128 writes or 256 KB have come
together. A client may therefore get its reply shortly before the write leaves
the primary; replication is asynchronous either way. A shard always runs a round
before it sleeps, so no write stays behind. The standby hands a batch to the
shard that owns its sequence group, which parses it and applies its writes in
their order.

The primary sends through the existing CC stream transport. All shards share one
stream per standby, which may have 32 MB under way. Successful stream write is
not an application acknowledgement: a connection that breaks loses what the
primary counts as sent. The standby tracks gaps, while the primary retains
batches needed by a failed send or a bootstrapping candidate. A gap that does
not close within ten seconds counts as a lost message, and the standby
subscribes again.

## Bounded backlog and resynchronization

The primary-side history is a bounded recovery backlog, not an unbounded audit
log. Batches that every subscriber has passed and no candidate still needs are
released. If the stream does not take a batch, the primary retries from the
subscriber's next sequence id while the required batches remain buffered. New
writes then collect into full batches before they join the backlog, so that it
is sent in few messages. A subscriber may get a batch that begins before its
start sequence; it discards the earlier writes.

Memory pressure may evict a batch that a subscriber still needs. In that case
the primary sends an explicit out-of-sync indication and stops advancing the
affected session. The standby must create a new subscription and install a new
snapshot; silently skipping the missing sequence is never valid.

This bounded design prevents an unavailable standby from consuming unbounded
primary memory, at the cost of requiring full re-bootstrap after excessive lag.

The standby bounds its side as well. A forwarded write that finds no memory
waits, and holds memory while it does. It stops waiting when a checkpoint of
the primary covers it, since the store then has it. If waiting writes come to
hold a configured share of a shard's memory, the standby gives up its cache and
those writes and subscribes again
([03-concurrency-control.md](03-concurrency-control.md)).

## Subscription and bootstrap

Bootstrap overlaps a checkpoint with incremental forwarding:

1. The standby registers with the primary and receives a start sequence for
   every shard.
2. The primary records the candidate at those positions. Resetting the sequence
   state activates streaming and establishes the subscription barrier.
3. Checkpointing advances the data store past that barrier, after which
   `SnapshotManager` tells the standby.
4. The standby opens the data store, reconciles the overlapping stream, and is
   promoted to full standby only after that.

With EloqStore on shared storage the standby opens the newest data there, as it
does again after every later checkpoint. The primary makes no snapshot for it.
Compaction may therefore delete a file of the state that the standby has loaded;
a read that misses it loads the partition's newest manifest and tries again.

If each node keeps the data on disks of its own
(`DataStoreHandler::PushesToBackups`), the primary first pushes a complete copy
of its data store, and the standby opens its store on it
([Data stores on local disks](#data-stores-on-local-disks)).

The subscription barrier is a lower bound, not the exact time of what the
standby opens. It ensures the data store includes writes committed before
subscription, but ongoing checkpoint work may also include later writes, and
some partitions may be newer than others. Streaming begins before the standby
opens the data store, so data store and stream intentionally overlap.

Version-aware replay makes this overlap safe: effects already present in the
data store are skipped, while effects whose base version has not arrived are
buffered until the base record can be fetched. A consumer that cannot compare
commit timestamps and object versions cannot safely consume this protocol
directly.

## Standby apply and consistency

Incoming messages are routed to their sequence group's shard and applied
through the same CC-map path with standby semantics. Each shard tracks the next
expected id, gaps, and the last contiguous sequence. Only the contiguous prefix
advances that shard's consistent timestamp; later out-of-order messages do not
make an earlier gap invisible. A received write that the standby cannot apply
and drops caps the timestamp just below that write, and the standby subscribes
again.

Replay is version-aware and idempotent. A command whose effect is already
represented by an equal or newer local version is skipped. A command that
depends on a missing base version waits with the entry until storage fill makes
ordered replay possible. Whole-object replacement resets that dependency when
the protocol explicitly marks the message as an overwrite.

The primary also broadcasts its checkpoint progress. Standbys combine that
watermark with their contiguous stream state for cache and failover decisions:
an entry becomes evictable, and a write waiting for memory unnecessary, once
the standby's store shows a checkpoint that covers it. Term validation prevents
checkpoint information from one session advancing another. The broadcast also
brings the last checkpoint that the log has recorded, by which a standby's own
data store expires objects ([07](07-durability-and-recovery.md)).

## Data stores on local disks

EloqStore without shared storage keeps the node group's data on the disks of
each node, and the standby's store is a replica of the primary's. All nodes
share one log, and its record of the last checkpoint is what a new leader's
replay starts from. A checkpoint may therefore be recorded only once it is in
the data store of every node that could lead next. `BackupPusher`, on the
primary, sees to that:

1. A checkpoint flushes to the primary's data store.
2. The primary pushes what changed to each backup over rsync: the data files,
   and the manifests last. Compaction cannot delete a file meanwhile, since the
   push takes them from an EloqStore archive, which it drops afterwards.
3. The backup puts the manifests in place and syncs them (`InstallCheckpoint`
   RPC).
4. Now the checkpoint is done: the primary records it in the log, which may
   drop what came before, and broadcasts it. The backup reopens the partitions
   on the files that have arrived.

The primary's memory does not wait for the backups: an entry is evictable once
the primary's own store has it.

A failed push is repeated for as long as it takes. A checkpoint waits for every
node of the group that could lead, also for one that is down, and the log keeps
everything since the last one that all of them have. So any of them can lead
with what it has: it opens its own data store, and the replay brings the rest.
The price is that the log grows while a backup is away. The primary logs every
10 s which node it waits for.

### Changes outside checkpoints

Some changes to the data store are no part of a checkpoint: catalog rows, the
tables that a schema change drops or truncates, and the data that a range split
moves. The replay does not repeat them once their transaction has ended. So the
transaction itself makes the change in both stores: its step ends only when
every backup has it (`BackupPusher::RunOnceOnBackups`,
`DataStoreHandler::StoreOnBackups`), and it takes a push longer. While a backup
is down, or still receives its first complete copy, the transaction waits, with
its locks. If the primary dies meanwhile, the new leader recovers the
transaction and waits in the same way.

### A node that comes back

A node that subscribes gets a complete copy of the primary's data store as it is
on disk, without a flush before it: a flush needs locks that a waiting schema
change may hold. rsync sends only what the node's files lack.

The copy goes to a directory of its own and replaces the node's data partition by
partition, each one atomically, once all of it has arrived. Until then the
node's old data is unchanged. If the primary dies before, or while partitions
are replaced, the node has an old or a new state of each partition, and the log
still has everything since the older one: the node can lead.

The node becomes a full standby with the first checkpoint that covers its
subscription and that it has on disk; `SnapshotManager` asks for one when the
copy is complete. Until then it takes over cold.

### Who may lead

The one thing a node must have is a complete copy. Each data store records
whether it does (`DataStoreHandler::ReadHasFullCopy`):

| Its record | Meaning | It |
|---|---|---|
| yes | it has led, or once received a complete copy | leads |
| no | it follows, and its first copy is not complete | does not lead |
| none | it has neither led nor followed yet | leads if it is the group's preferred leader, and the store has data or the log has no checkpoint |

The last rule keeps a new, empty standby from winning the first election and
replacing the data its primary already has. A node that does not lead hands the
leadership to the next candidate. A node group without another candidate leads
with what it has, and logs an error.

A "yes" holds because no checkpoint is recorded without the node. That ends when
the node is removed from the group: before it is added again, its data
directories must be emptied.

The push needs rsync 3.2.4 or later on both nodes, and ssh without a password
from the primary to each backup.

## Failover boundary

Cluster leadership owns the transition from standby to candidate leader. With
the WAL on, a node that becomes the leader first registers its term with every
log group and learns the last checkpoint the log has recorded, which stays the
last one because the log refuses the checkpoints of older terms from then on
([10-log-service.md](10-log-service.md)). Only then does it open its data store
at the new term. The old primary may still be writing a checkpoint to shared
storage: were that one recorded after the new leader has loaded a partition,
the log would no longer ship writes that the loaded partition lacks.

A full standby then applies the writes it has received that wait for memory,
above the memory limit if need be, since only its own checkpoints as the leader
can make room; writes that wait for a schema change the old primary never
forwarded are dropped.

The log ships only what comes after its last checkpoint, and no schema change
that has finished. So with the WAL on the standby keeps its cache only if its
minimum consistent timestamp has reached both that checkpoint and the newest
schema change, range split or cluster scale on the log's record, and none of
these is unfinished. It also drops the cache if the cluster configuration
changed since it subscribed, or if it holds tables of an engine whose writes
are not forwarded. If a log group does not answer in time, it drops the cache
before it opens the data store, so that nothing is loaded until the log ships
its records. Without the cache it recovers cold, from the last checkpoint and
the WAL. Replay starts after the last checkpoint either way, and skips what the
kept cache already has.

What was tied to the standby term cannot finish after it: before the cache is
used under the new term, record loads in flight are given up, the locks of the
standby's readers are released, and commands that wait for an earlier version
are dropped, since the store has them or the log ships them again.

A candidate standby has only the writes since it subscribed, without the
checkpoint they build on, so its cache is no recovery base. It drops the cache
and recovers cold. It can open the last checkpoint without the old primary if
checkpoints go to shared storage
(`DataStoreHandler::OpensWithoutPrimary`), or if it has a data store of its own
with a complete copy, and the WAL. Where a standby gets its files from the
primary in another way, a candidate may miss some, and hands the leadership on.
Without a WAL everything since the last checkpoint is lost.

The serving leader term is still published only after every log group completes
WAL replay. Standby state spares the node loading its data again but does not
weaken the term or all-log-groups recovery barriers described in
[06-distribution-and-clustering.md](06-distribution-and-clustering.md) and
[07-durability-and-recovery.md](07-durability-and-recovery.md).

## Protocol invariants

- A standby on shared storage only reads the node group's data store. The
  primary alone writes it.
- A new leader opens the data store only after every log group has its term, or
  with an empty cache.
- With data stores on local disks, the log records a checkpoint, and a schema
  change or range split ends, only when every node that could lead has it on
  disk. A node that never had a complete copy does not lead while another
  candidate exists.
- Ordering is FIFO per shard and per key; no cross-shard total order exists.
- Session terms fence every stream and bootstrap action from stale primaries or
  prior subscriptions.
- Data store and stream overlap is expected and requires version-aware,
  idempotent replay.
- The primary backlog is memory-bounded. Missing evicted history produces an
  explicit out-of-sync state and full re-bootstrap.
- A standby consistent timestamp advances only with the contiguous sequence
  prefix, and stays below every write the standby dropped.
- A standby keeps its cache as the leader only if the cache holds every write
  and schema change that WAL replay will not bring.
- Full-standby status requires an open data store that covers the subscription;
  the stream alone is not a complete recovery base.
- Standby replication accelerates failover but never replaces WAL's commit
  decision or final recovery fence.

## Source map

| Claim | Repository source |
|---|---|
| Standby entries, sequence groups, session terms, and checkpoint broadcasts define the protocol state | `tx_service/include/standby.h`; `tx_service/src/standby.cpp` |
| Committed commands are captured on the owner-side apply path with standby replay semantics | `tx_service/include/cc/object_cc_map.h`; `tx_service/tests/StandbyForward-Test.cpp` |
| Per-shard sequencing, bounded buffering, retry, gap tracking, and out-of-sync handling live in `CcShard` | `tx_service/include/cc/cc_shard.h`; `tx_service/src/cc/cc_shard.cpp` |
| Writes are sent in batches, at the end of a processing round or when a batch is full | `tx_service/include/standby_forward_batch.h`; `tx_service/src/cc/cc_shard.cpp` (`FlushStandbyMessages`); `tx_service/include/tx_service.h` (`RunOneRound`, `ForwardTx`); `tx_service/tests/StandbyHistory-Test.cpp` |
| Subscription, sequence reset, bootstrap, and checkpoint RPCs cross the CC control plane | `tx_service/include/proto/cc_request.proto`; `tx_service/src/remote/cc_node_service.cpp` |
| Stream receive hands each batch to the shard that owns its sequence group | `tx_service/src/remote/cc_stream_receiver.cpp` (`ApplyStandbyBatch`); `tx_service/src/remote/cc_stream_sender.cpp` |
| Following and standby-to-leader transitions are coordinated by `CcNode`, which decides whether the cache is kept (`CanKeepStandbyMemory`) | `tx_service/include/fault/cc_node.h`; `tx_service/src/fault/cc_node.cpp` |
| Gaps, lost messages and dropped writes bound the consistent timestamp; loads, locks and waiting commands of the standby end with its term | `tx_service/include/standby.h` (`StandbySequenceGroup`); `tx_service/src/cc/cc_shard.cpp`; `tx_service/tests/StandbyTakeover-Test.cpp`; `tx_service/tests/RecoveryReplay-Test.cpp`; `tx_service/tests/FetchRecordCc-Test.cpp` |
| A standby opens the data store only once a checkpoint has passed the subscription barrier | `tx_service/include/store/snapshot_manager.h`; `tx_service/src/store/snapshot_manager.cpp`; `tx_service/src/checkpointer.cpp` |
| With data stores on local disks the primary pushes each checkpoint to the backups before it is recorded, and ends changes outside checkpoints when they have them | `tx_service/include/store/backup_pusher.h`; `tx_service/src/store/backup_pusher.cpp`; `tx_service/src/checkpointer.cpp` (`FinishCheckpoint`); `store_handler/eloq_data_store_service/data_store_service.cpp` (`PushToBackup`); `tx_service/tests/BackupPusher-Test.cpp` |
| A schema change or range split changes the data store of every backup before it ends | `tx_service/src/tx_operation.cpp` (`store_on_backups_op_`); `store_handler/data_store_service_client.cpp` (`StoreOnBackups`); `store_handler/eloq_data_store_service/eloq_store_data_store.cpp` (`FinishOnBackups`) |
| A copy of all data replaces a standby's partitions atomically | `store_handler/eloq_data_store_service/eloqstore/src/checkpoint_push.cpp` (`InstallCopy`); `store_handler/eloq_data_store_service/eloqstore/tests/checkpoint_push.cpp` |
| With a data store of its own a node leads only with a complete copy | `tx_service/src/fault/cc_node.cpp` (`CanLeadFromOwnStore`, `OnLeaderStart`); `tx_service/tests/LeaderStart-Test.cpp` |
| Writes waiting for memory are bounded, and end with a checkpoint, the subscription or a takeover | `tx_service/include/cc/cc_request.h` (`KeyObjectStandbyForwardCc`); `tx_service/src/cc/cc_shard.cpp`; `tx_service/src/fault/cc_node.cpp`; `tx_service/tests/PayloadReservation-Test.cpp` |
| WAL replay remains the final leader-recovery fence | `tx_service/include/fault/log_replay_service.h`; `tx_service/src/fault/log_replay_service.cpp`; `tx_service/src/fault/cc_node.cpp` |
