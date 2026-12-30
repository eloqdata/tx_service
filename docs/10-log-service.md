# 10 — Log Service

The log service is Data Substrate's write-ahead durability and recovery
authority. It stores transaction effects in independently replicated log
groups, remembers the current term for each CC node group (NG), exposes the
checkpoint/truncation boundary, and streams committed records back to a
recovering tx node.

The tx service accesses this subsystem through the `TxLog` abstraction and
`LogAgent`; it does not depend on the log-state implementation. The tx-side
checkpoint and replay model is described in
[07-durability-and-recovery.md](07-durability-and-recovery.md).

## Component boundary

`LogServer` hosts the brpc service and braft services. It creates one
`LogInstance` state machine for each log group assigned to the process.
`LogInstance` proposes mutating requests through braft, applies committed
entries to `LogState`, manages Raft snapshots and membership, and starts
`LogShippingAgent`s for replay.

`LogState` separates the replicated state machine from physical retention and
scan mechanics. Build configuration selects an in-memory, RocksDB, or
RocksDB-Cloud implementation. The persistent variants keep data logs in their
storage engine while the braft state machine orders writes, term changes,
checkpoint updates, and recovery metadata.

`LogAgent` is the tx-side client. It maps transaction work to a log group,
caches each group's leader, refreshes stale leaders, and exposes write,
checkpoint, replay, transaction-recovery, and membership operations through the
`TxLog` contract.

## Deployment and sharding

The log service may be started in process by Data Substrate or reached through
configured external endpoints. Both modes use the same protobuf and `LogAgent`
boundary. Without `txlog_service_list` the log nodes are the members of every
cc node group, each running a log server at its tx port + 2: the tx nodes and,
if the cluster has them, their standbys (`tx_standby_ip_port_list`) and
voter-only nodes. Standbys therefore raise the default number of log groups;
they also keep the log available when a cluster with a single tx node loses it.
With the list, a node runs a log server in process exactly when its address (tx
port + 2) is in the list, with its index as the log node id; the other entries
are standalone log servers (`launch_sv`). A list may therefore mix the two, e.g. leaders inside the tx
processes of one zone and followers on log-only nodes in other zones. A log
group is an independent braft replication group and therefore an independent
availability and throughput unit. The in-process service also maintains
recovery metadata when transaction WAL is disabled.

Each transaction writes its durable record to one selected log group, even when
its affected data spans several CC NGs. Consequently, recovery of one CC NG
must inspect every log group: records relevant to that NG may have been written
by transactions coordinated elsewhere.

`LogUtil::GenerateLogRaftGroupConfig` derives the log groups from the log node
list, for both the log service and `LogAgent`; nothing is exchanged at runtime.
The rules are in `ComputeLogGroupLayout` (`log_group_layout.h`). With N nodes,
R replicas and G groups (`--txlog_group_count`), group g replicates the R
consecutive nodes from its start node, wrapping. There are at least ceil(N/R)
groups, so that every node replicates one; a smaller G, including the default
0, means ceil(N/R):

- G = ceil(N/R): group g starts at node g·R, the layout clusters have always
  had. Four nodes with three replicas form (0,1,2) and (3,0,1).
- G > ceil(N/R): group g starts at node floor(g·N/G), which spreads the starts
  evenly. G = N starts a group on every node (the ring layout), so every node
  leads one group and follows R-1 others: the co-located deployment.

No two groups share a start node, and any two nodes replicate numbers of groups
that differ by at most one. G cannot exceed N.

Each group lists its designated leader first, which makes it the log group's
preferred leader (`LogInstance::IsPreferLeader`). Any log replica of the log
group can win an election; it then hands the log group's leadership to the log
replica that should lead (below). `--txlog_node_zones` gives every node's
availability zone, in node order, and `--txlog_leader_zone` the zone leaders
should run in. Zones assume that the tx nodes run in one zone, with the log
groups' leaders there and their followers in other zones. When zones are given,
the log nodes in tx processes must share one zone (otherwise the node refuses to
start), and the leader zone defaults to it; a named leader zone overrides it,
with a warning when they differ. A separate log service, with no log node in a
tx process, names the zone. A group's candidates are its nodes in the leader
zone, or all of its nodes without one, and group g is led by:

1. its start node, if it has no candidate;
2. else tx node g's log server, if it is a candidate;
3. else its start node, if that is a candidate not chosen in step 2;
4. else the candidate that makes the largest number of groups one node leads
   as small as possible, counting steps 2 and 3 (ties to the lower node).

Tx node g is the preferred leader of node group g
([06](06-distribution-and-clustering.md)), which is not always the node whose id
is g (`DataSubstrate::NodeGroupLogAddresses`). Step 2 applies only with
`--txlog_route_by_node_group` (below), because only then does group g serve node
group g. Without step 2 and without zones the start node leads, as it always
has. Steps 2 and 4 can move a group's leader off its start
node, and with fewer leader-zone nodes than groups one node leads several
groups.

A standalone log server is not given the tx node list
(`LogUtil::SetNodeGroupLogAddresses`, set by `log_init.cpp`): it skips step 2
and cannot default the leader zone to the tx nodes' zone. In a list that mixes
standalone servers with log servers in tx processes, every process must still
compute the same leaders, so whoever creates the cluster, knowing both lists,
sets up the standalone servers to match:

- with zones, give every standalone server the same `--txlog_node_zones`, and
  with `--txlog_leader_zone` the leader zone the tx processes use. A tx process
  may leave that flag empty only when the leader zone is the tx nodes' own
  zone, its default; any other leader zone is named on every process;
- with `--txlog_route_by_node_group`, order the log node list so that tx node
  g's log server is the start node of log group g. Step 3 on a standalone
  server then picks the node step 2 picks in a tx process.

Otherwise a standalone log server can take another node for the preferred
leader; the groups and the transaction rule are unaffected, but a standalone
log server that leads a log group then hands the log group's leadership to that
node (below), where it can stay. `--txlog_group_count` and `--txlog_node_zones`
are set identically on every log and tx node, and all three flags only when the
cluster is created.

A log group whose preferred leader co-locates with a cc node group's preferred
leader, that is runs in the same process (`LogUtil::NodeGroupOfLogNode`),
belongs to that cc node group: the log group's leadership goes to the log
replica that co-locates with the cc node group's current leader. A commit of the
cc node group's leader then depends on no other node than those of a raft
majority of the log group. If the log group's leader stayed on another node, a
broken link between that node and the cc node group's leader would stop all
writes although every other link works. A log replica co-locates with a tx node
when it has the tx node's host and tx port + 2.

The leadership of any other log group, and of a log group that has no log
replica co-located with its cc node group's leader, goes to the log group's
preferred leader. A log server outside a tx process knows no cc node groups, so
as a log group's leader it hands over to the preferred leader, which hands over
again if another log replica co-locates with the cc node group's leader.

While the log replica that should lead cannot take over, a log group's leader
outside the leader zone hands over to a log replica in the leader zone
(`LogInstance::StandInLeader`), which leads until the log replica that should
lead can take over. A log group's leader in the leader zone stays. Zones need
no other rule: the tx nodes run in one zone, so a log replica co-located with a
tx node is in it, and with a leader zone the preferred leader is in that zone.

The log group's leader hands the log group's leadership over by itself
(`LogInstance::HandOverLeadership`); a follower of the log group never asks for
it. Which log replica should lead (`LogInstance::ReplicaThatShouldLead`) changes
only at moments that the log group's leader sees, so the log group's leader
checks at three moments:

- A cc node group's new leader sends its `ReplayLogRequest`, which records where
  that cc node group leader is. If another log replica should lead now, the log
  group's leader hands over first, sends no log records and answers `NotLeader`.
  The cc node group's leader asks again 200 ms later and gets the log records
  from the log replica that leads the log group then: normally the one that
  co-locates with it. If the hand-over cannot start, or the cc node group's
  leader asks the same log replica again, that log replica sends the log
  records and hands over afterwards.
- A log replica becomes the log group's leader although another log replica
  should lead, for example because that other log replica was down.
- The log group's members change.

If the hand-over cannot start at such a moment, the log group's leader tries
again every second until it is no longer the log group's leader or is the log
replica that should lead; a log group's leader that should lead runs no check
at all. A hand-over
starts only when the other log replica would take over at once: it answered a
raft request within the last second (or it co-locates with a cc node group's new
leader, which just sent its request), is not receiving a snapshot and misses
fewer than 4096 log entries (`LogInstance::CanTakeOver`). During a transfer
braft accepts no writes to the log group, for up to an election timeout if the
target does not take over, and a log replica that just restarted still has to
catch up. A hand-over also waits while the log group's leader sends a cc node
group's leader the log records to recover from, since that recovery would have
to start again, and for 10 s after the last hand-over that the log replica
started.

The rule is the same in every build and in every deployment, a log cluster of
its own included. A build with `WITH_CLOUD_AZ_INFO` still takes each process's
`prefer_zone`/`current_zone`, but they no longer decide where a log group's
leadership goes; a cluster names its zones with `--txlog_node_zones` and
`--txlog_leader_zone`.

A transaction's log group is a function of its number alone
(`TxLog::GetLogGroupId`, `LogAgent::LogGroupIdOfTx`), the same on every node:
orphan lock recovery asks that group whether the transaction committed, and a
group without the transaction's record answers that it did not. The number is
`(global core id << 32) | identity`, with the coordinator's node group in bits
42-62 and its core in bits 32-41 (`tx_number.h`). A transaction pinned to log
group 0 carries bit 63 and always maps to log group 0; cluster-scale, data
migration and cluster gate transactions are pinned, because their progress
lives in log group 0's state. Any other number follows one of two rules, chosen
by `--txlog_route_by_node_group`:

- the hash rule (the default): the group at index `number % G`, which spreads
  every node group's transactions over all log groups;
- the node group rule: the group whose id is the coordinator's node group,
  modulo the group count. It is meant for tx nodes that run the log servers
  themselves, with one log group per tx node (`--txlog_group_count`): step 2
  then lets tx node g lead log group g if it replicates it, so a commit record
  goes to the log leader in the coordinator's own process. A node group added
  later shares an existing log group, because log groups cannot be added.

The rule is a setting, not derived from the cluster's shape, because the number
of node groups changes while the cluster runs: a node added at runtime starts
with more node groups than the running nodes started with, and nodes that
disagree on the rule look for a transaction's record in the wrong log group.
Every tx node must therefore be given the same value, and it must not change
after the cluster is created. Nothing stores or checks it: keeping it is up to
the operator. Code that decodes a node group from a number goes through the
`tx_number.h` helpers, which skip the pin bit.

Restarting the whole cluster is not enough to change the rule. Each log write
computes its group from the transaction's number, and recovery resumes an
unfinished schema operation or range split under its original number. Under
another rule its remaining stages, cleanup included, go to another log group,
while the group that holds the operation keeps returning it for replay. Changing
the rule needs a new log service (below).

Binaries from before the pin bit read bit 63 as part of the node group id. While
such binaries run next to current ones, during an upgrade or a downgrade, do not
scale the cluster, migrate data, or pause or resume the cluster gate. Before a
downgrade, finish every cluster-scale and cluster gate operation started on a
current binary: an old binary misreads its number and can skip its recovery.

Binaries from before `--txlog_group_count` always compute ceil(N/R) log groups
and always use the hash rule. A cluster with more log groups, or one that routes
by node group, cannot be downgraded to them on its existing log data, by a
rolling or a full restart: they never replay the extra groups, so writes not yet
checkpointed are lost, and they resume unfinished operations in the wrong group.

Such a downgrade, and any change of the group count or the routing rule, needs a
new, empty log service:

1. Stop all writes and schema operations, and let every unfinished operation
   finish: schema operations, range splits, cluster scaling with its data
   migration, and cluster gate operations.
2. If the cluster gate is paused, resume it. Only the log keeps a pause, so an
   empty log would drop it silently.
3. Checkpoint everything in the log.
4. Let every change data capture consumer read to the end of the log, or plan to
   initialize it again from a full copy: the changes kept for consumers
   (`--txlog_cdc_retention_seconds`) go with the log, checkpointed or not.
5. Stop the whole cluster and remove the log service's data on every log node,
   and its objects in cloud storage.
6. Start the cluster with the new settings or the old binaries.

This procedure has not been tested.

If `txlog_service_list` names tx nodes, the old tx nodes start no log server.
Run `launch_sv` in their place, with the same address and node id, on the tx
node's log directory.

The layout settings sit under `[cluster]` of the config file, next to the node
list and the replica count, under their gflag names; a value set on the command
line wins. A tx node's file takes all four. A standalone log server's takes the
group count and the zones; it routes no transactions.

Bootstrap (`--bootstrap`) runs one node before the rest of the cluster is up,
with WAL disabled, but still logs schema operations. If that node would host a
log server, it starts a temporary log service of its own instead
(`DataSubstrate::StartBootstrapLogService`): one log node, one log group, its
log state in memory whatever the build's log state is, and its raft log in a new
directory of its own, `bootstrap_log_service.<unique>` next to the node's
`log_service` directory, removed at the end. An interrupted bootstrap leaves its
directory behind, and the next attempt neither uses it nor resumes what the
interrupted one logged. The cluster's log node list, layout settings and cloud
settings do not apply to it, and bootstrap neither opens nor removes the
cluster's log data. If `txlog_service_list` names only other nodes, bootstrap
uses them, and they must be running.

A log server process may host replicas of several log groups. Each group has its
own raft and log-state directories (`<path>/<group id>`). A RocksDB Cloud log
state also needs its own object path per group: only a group's leader uploads,
but the leaders of different groups run at the same time and would write
different DBs over each other's objects. A process hosting one group uses the
single configured object path (or OSS URL) and archive path. A process hosting
several needs a comma-separated list with one entry per log group, in group id
order and the same on every node; the archive paths follow the same shape and
default to `<entry>_archives`, where an OSS URL's entry is the path in the URL
(`s3://logs/p` gives `p_archives`), in a tx node, launch_sv and `AttachLog`
alike; an archive path set empty disables archiving. The live and archive paths,
defaults included, may not touch each other's objects, because object-store
listings are recursive and a group's archive purger deletes the expired SSTs it
finds anywhere under its archive path (those whose name starts with a timestamp
older than the retention cutoff and an underscore): no two locations of
different groups may be equal or lie inside one another, and a group's archive
path may not equal or hold its own live path (its live path may hold its archive
path, as an attached server's DB at the bucket root does). Locations are
compared by bucket and object path, not by spelling: the bucket name in any
case, and the object path without redundant slashes (`a//b` and `a/b` name the
same objects, and so do `/a/` and `a`). The URL scheme does not count, as a
build has one cloud backend (`s3://b/p` and `gs://b/p` are the same), and
neither does an endpoint, as implicit and explicit endpoints, ports and host
spellings can reach one store and the GCS backend ignores endpoints; so
independent stores that use one bucket name need disjoint paths. A group's
archive path lives in its location's bucket. `AddLogReplicas` resolves these
paths (`log_group_cloud_paths.h`) before it registers any group and refuses the
configuration otherwise, so the server does not start. A standalone log server
takes these and its other settings from launch_sv's flags and config file, or,
when the control plane re-attaches it, from the config file named in the
`AttachLog` request; both read the keys `LogServerSettingKeys` lists
(`log_server_settings.h`), in `[cluster]` (the node list `conf` and
`log_group_replica_num`, also accepted in `[local]`, where `[cluster]` wins),
`[local]`, `[rocksdb]` and `[rocksdb_cloud]`. launch_sv applies them, like any
other gflag at the top level of its file, to its flags before logging starts and
lets the command line win; `AttachLog` reads only the sections. Both read a
value the same way: an empty value as the default, except
`archive_object_path`, where it turns archiving off, and booleans and integers
with `ParseConfigBool` and `ParseConfigInteger` (as gflags reads them; a
leading zero such as `010`, which used to read as octal 8, is refused).
`AttachLog` refuses an invalid value with `CONFIG_PARSE_ERROR`; launch_sv does
not start. launch_sv also refuses, at the top level, the flags every log server
sets itself (`kLogServerForcedFlags`). The AWS credentials never go into launch_sv's flags, which
brpc's `/flags` page shows (`txlog::ConfigFileSecret`). An attached server keeps its
historical defaults, among them a bucket per start group id
(`<bucket_prefix><start group id>-<bucket_name>`).

## Write and term fencing

The serving log-group leader accepts a write, serializes it as a braft task, and
responds after the committed task is applied to `LogState`. Followers reject
the request and return leader information so `LogAgent` can refresh its route.

With `--txlog_bundle_data_logs` (off by default), `LogAgent` sends a node's
data-log records for one log group in `WriteLogBundle` RPCs instead of one
`WriteLog` RPC each. The group's `WriteLogBundler` sends a record at once while
fewer than `--txlog_bundle_max_inflight` bundles are in flight and queues it
otherwise; when a bundle completes, the queue leaves as the next bundle, up to
`--txlog_bundle_max_records` records and `--txlog_bundle_max_bytes` bytes. An
idle group therefore adds no delay, and bundles grow with the backlog. The
sender builds the RPC attachment as the raft entry (a 0 marker byte, the record
count, then the records; `log_util.h`), and the leader checks its framing,
marker included, and proposes the attachment unchanged as one braft entry.
Applying the entry runs each record through the same path as a single
`WriteLog`, so every replica reaches the same per-record outcome; the bundle is
acknowledged after its records are flushed to `LogState`, with each record's
status. An older replica cannot apply a bundle entry, so senders turn bundling
on only once every log service replica runs a version that implements it.

Each write carries the terms of the CC NGs whose locks protect the transaction.
Replay registration advances the log service's term for a recovering NG. A
later write carrying an older term is rejected, which prevents a former CC
leader from making a transaction durable after its authority has ended.

Data records contain the serialized transaction effects needed by tx-side
replay. Multi-stage catalog, range-split, cluster-scale, and migration records
retain the durable operation state needed to resolve work that was interrupted
between metadata and data publication. A cluster gate record (the gate that
pauses schema operations, [06](06-distribution-and-clustering.md)) carries the
terms of the NGs that granted its lock, so the log service refuses it if one of
them failed over in between. Every gate transaction writes to log group 0, whose
one cluster gate slot keeps the newest gate and its version; the slot is never
purged, because a pause lasts until a resume replaces it. The exact protobuf
fields are a wire contract and remain defined in `log.proto`; architecture
depends on their semantic categories, not a duplicated field inventory.

## Checkpoint and retention

After store checkpointing succeeds, the current CC leader reports a checkpoint
timestamp to every log group. `LogInstance` accepts the update only for the
recorded CC NG term, so an old leader cannot truncate records needed by its
successor.

`LogState` uses the checkpoint as the lower recovery boundary and eventually
removes data records that are no longer needed. Retention mechanics differ by
backend: memory and RocksDB variants can use different physical cleanup
strategies, but all must preserve records at or above the safe checkpoint and
the staged operation metadata still required for recovery.

Log-service pressure may request an earlier tx-side checkpoint; it does not
independently choose a higher safe truncation timestamp. The checkpointer
remains responsible for proving that store persistence completed.

The change data capture (CDC) retention floor keeps data records in the live
store for `txlog_cdc_retention_seconds` behind the checkpoint: every backend's
purge spares a file holding a record at or above `min_ckpt_ts` minus that
window (`LogState::CdcRetentionFloor`), and the DDL history is trimmed at the
same floor. The default, 0, leaves retention exactly as above. The cloud
backend's archive, which nothing reads, is outside the window.

## Replay and transaction recovery

`ReplayLog` records the candidate CC leader and term, selects the requested
records from `LogState`, and opens a shipping stream to the tx node's recovery
service. Separate shipping work per log group allows a node to receive replay
in parallel. The tx side orders metadata before ordinary data and publishes its
leader term only after all groups finish. The replay list carries the cluster
gate slot after cluster-scale and before schema metadata.

Each group's finish message also carries the latest transaction identity it has
committed for the NG: the low 32 bits of a transaction number, a per-core
counter that wraps around. The log service tracks it with a wraparound-aware
comparison (`TxIdentityNotBefore`, `tx_number.h`), which assumes identities in
use span less than half the counter's range. The recovering leader combines the
reports with the same comparison and, just before it publishes its leader term,
moves its cores' counters forward to the next identity
(`CcNode::FinishLogGroupReplay`, `LocalCcShards::SetTxIdent`). Only groups that
hold the NG's ordinary transactions count: every group under the hash rule,
the NG's own group under `--txlog_route_by_node_group`.

A pinned transaction's number matters only while it runs. It releases its locks
before its clean log, so a finished one leaves nothing behind. Replay resumes an
unfinished one under its old number, and the counters start after that number
too (`ResumedPinnedTxs`, `CcNode::CountResumedTxs`): a cluster scale that the NG
coordinates and the NG's own migration transactions. The cluster gate slot does
not record that its transaction finished, so the gate's number counts for an
hour after its log entry. That limit concerns the number only: replay installs
the gate and re-sends the install however old the entry is.

A counter never moves back: a core's finished transactions keep their
identities, and `CcShard::LocateTx` matches a transaction number by identity
alone, so a node that leads its NG again, or a standby that ran its own
transactions, keeps a counter that is already ahead.

The tx node sends each log group one bounded replay request per attempt
(`LogAgent::ReplayLogOnce`) and asks again only a group that opened no replay
stream, since a lost request, a group without a leader and a lost reply look
the same to it. A request at a term no lower than the NG's current one replaces
the NG's shipping: the earlier agent stops at its next message, closes its
stream without the finish message, and the replacing request waits until it
has stopped.

`RecoverTx` resolves locks left on participant NGs when a coordinator
disappears. The log service compares the recorded terms and transaction record
to distinguish an uncommitted transaction from a committed one. For a committed
transaction it can stream the relevant record back for lock-scoped replay;
without conclusive evidence, the tx side retains the lock and retries later.

Raft snapshots preserve the log state machine's control and recovery metadata,
including when transaction WAL is disabled. Local RocksDB snapshots include a
checkpoint of the data logs even for an empty database, and restore uses that
checkpoint together with the metadata. Snapshot installation and backend
reopening reconstruct a coherent term, checkpoint, and staged-operation view
before the replica serves as leader.

Snapshot metadata is captured on the serialized state machine, then filesystem
work runs on a dedicated pthread. Captured state remains owned until the worker
finishes cleanup, before braft completion permits another snapshot or node
shutdown to finish. Braft retains responsibility for snapshot finalization.

Raft snapshots also carry the cluster gate slot and the DDL history (below).

An application snapshot is publishable only after its complete file set is
written and registered. The snapshot shares the raft log's volume and must be
as durable as the log, because braft drops the log prefix it covers: the
RocksDB and RocksDB-Cloud log states sync each snapshot file and the snapshot
directory before publication. Failed application attempts leave the previous
snapshot intact and allow the node to keep serving and retry. They use a
non-fatal braft status; braft's own storage or publication failures may still
disable the replica until restart or recreation.

## Change data capture scan

`CdcScan` is a read-only, leader-only RPC for EloqDoc change streams. It
returns a page of the log group's committed data records and DDL records
merged by commit timestamp, data first within one timestamp, only those at or
below the group's arrival-complete timestamp: the lowest checkpoint timestamp
the CC NGs have reported (`min_ckpt_ts`), which the reply also carries. No
transaction commits at or below that timestamp later, so no later page holds a
record below it. A `continuation` resumes both streams exactly after the page's
last record, and a page is cut near `max_bytes` but is never empty while a
record remains. A follower answers `NotLeader` with the leader's address, and a
cloud-backend leader whose database is not yet in sync answers with its own.

The DDL history holds one record per EloqDoc schema operation, positioned at
its prepare-log timestamp for index operations and at its commit-log timestamp
otherwise, plus one at the commit-log timestamp for an index build rolled back
after its prepare log; it lives in the replicated log state and its Raft
snapshot. An idle
scan with a wait parks on the leader until the arrival-complete timestamp
advances, its deadline (capped by `cdc_scan_max_park_ms`), the caller's
cancellation, or the leader's stop, whichever comes first; past
`cdc_scan_max_parked` parked requests a scan answers at once (`CdcLongPoll`).

With metrics enabled, every log group exports `cdc_arrival_complete_ts` on each
replica and `cdc_scan_parked_requests` on the leader, labelled by `lg_id`.

## Cross-cutting invariants

- Mutating log-service state is ordered by the log group's braft state machine.
- A successful WAL response represents a committed and applied log-group task.
- CC NG terms fence both new writes and checkpoint/truncation updates.
- Recovering one CC NG requires completion from every log group.
- Backend-specific retention must preserve the common replay and staged-operation
  contract.
- Log-group leader caches are advisory; clients must refresh and retry after a
  `NotLeader` response.
- `CdcScan` returns no record above the arrival-complete timestamp, so no
  record it has not yet returned can appear at or below a timestamp it has
  passed.
- The cluster gate slot is never purged; every recovering NG replays it.

## Source map

| Claim | Repository source |
|---|---|
| `LogServer` hosts brpc/braft services and assigned log groups | `eloq_log_service/include/log_server.h`; `eloq_log_service/src/log_server.cpp`; `eloq_log_service/include/log_service.h` |
| Each log group hosted by a process gets its own RocksDB Cloud object path and archive path | `eloq_log_service/include/log_group_cloud_paths.h`; `eloq_log_service/include/log_service.h`; `eloq_log_service/test/LogGroupCloudPaths-Test.cpp` |
| launch_sv and `AttachLog` read a standalone log server's settings through one reader | `eloq_log_service/include/log_server_settings.h`; `eloq_log_service/src/launch_sv.cpp`; `eloq_log_service/include/log_service.h`; `eloq_log_service/test/LogServerSettings-Test.cpp` |
| `LogInstance` is the braft state machine for writes, terms, checkpoints, replay, snapshots, and membership | `eloq_log_service/include/log_instance.h`; `eloq_log_service/src/log_instance.cpp` |
| `LogState` abstracts in-memory, RocksDB, and cloud retention implementations | `eloq_log_service/include/log_state.h`; `eloq_log_service/include/log_state_memory_impl.h`; `eloq_log_service/include/log_state_rocksdb_impl.h`; `eloq_log_service/src/log_state_memory_impl.cpp`; `eloq_log_service/src/log_state_rocksdb_impl.cpp`; `eloq_log_service/src/log_state_rocksdb_cloud_impl.cpp` |
| `LogAgent` implements the tx-side `TxLog` client boundary and leader refresh | `tx_service/include/txlog.h`; `tx_service/tx-log-protos/log_agent.h`; `tx_service/tx-log-protos/log_agent.cpp` |
| WAL, replay, checkpoint, recovery, and staged-operation wire contracts are defined in protobuf | `tx_service/tx-log-protos/log.proto` |
| Replay records are selected and shipped back to tx recovery services | `eloq_log_service/include/log_shipping_agent.h`; `eloq_log_service/src/log_instance.cpp`; `tx_service/src/fault/log_replay_service.cpp` |
| Startup selects in-process, external or mixed log-service deployment | `core/src/log_init.cpp`; `build_eloq_log_service.cmake`; `CMakeLists.txt` |
| Log group count, start nodes and zone leaders; a transaction number's log group and the log group 0 pin | `tx_service/tx-log-protos/log_group_layout.h`; `tx_service/tx-log-protos/log_util.h`; `tx_service/tx-log-protos/log_agent.cpp`; `tx_service/tx-log-protos/tx_number.h`; `tx_service/src/cc/local_cc_handler.cpp`; `tx_service/tests/LogGroupLayout-Test.cpp` |
| A log group's leadership follows the leader of the cc node group that the log group belongs to | `eloq_log_service/src/log_instance.cpp`; `eloq_log_service/include/log_shipping_agent.h`; `tx_service/tx-log-protos/log_util.h`; `tx_service/tests/LogLeaderPlacement-Test.cpp` |
| The log group layout settings are read under [cluster] | `core/src/data_substrate.cpp`; `eloq_log_service/src/launch_sv.cpp`; `tx_service/tests/DataSubstrateConfigFile-Test.cpp` |
| `CdcScan` merges data and DDL records up to the arrival-complete timestamp, with continuations | `eloq_log_service/include/cdc_scan.h`; `eloq_log_service/src/cdc_scan.cpp`; `eloq_log_service/src/log_instance.cpp`; `eloq_log_service/include/log_service.h` |
| Idle scans park until the checkpoint advances, a deadline, cancellation or leader stop | `eloq_log_service/include/cdc_long_poll.h`; `eloq_log_service/src/cdc_long_poll.cpp` |
| The DDL history, the CDC retention floor and the cluster gate slot live in the log state and its snapshot | `eloq_log_service/include/log_state.h`; `eloq_log_service/src/log_state_rocksdb_impl.cpp`; `eloq_log_service/src/log_state_rocksdb_cloud_impl.cpp` |
| Per-log-group CDC metrics | `eloq_log_service/include/log_service_metrics.h` |
| Data-log bundling: the sender's bundler, the bundle RPC and its apply path, with focused tests | `tx_service/tx-log-protos/log_agent.cpp`; `eloq_log_service/src/log_instance.cpp`; `tx_service/tx-log-protos/log_util.h`; `tx_service/tests/LogAgentBundle-Test.cpp`; `eloq_log_service/test/LogBundleFraming-Test.cpp` |
| Bounded replay requests and shipping replacement | `tx_service/tx-log-protos/log_agent.cpp`; `eloq_log_service/include/log_shipping_agent.h`; `tx_service/src/fault/log_replay_service.cpp` |
| A recovering leader continues its NG's transaction identities across the counter's wraparound | `tx_service/src/fault/cc_node.cpp`; `tx_service/src/fault/log_replay_service.cpp`; `tx_service/tx-log-protos/tx_number.h`; `eloq_log_service/include/log_state.h`; `tx_service/tests/NodeRole-Test.cpp` |
| CDC scan, long poll, gate slot and schema-op state have focused tests | `eloq_log_service/test/CdcScan-Test.cpp`; `eloq_log_service/test/CdcLongPoll-Test.cpp`; `eloq_log_service/test/LogStateClusterGate-Test.cpp`; `eloq_log_service/test/LogStateSchemaOp-Test.cpp`; `tx_service/tests/LogAgentCdc-Test.cpp` |
| Replicated writes, replay and snapshot recovery have focused service tests | `eloq_log_service/test/write_log_test.cpp`; `eloq_log_service/test/async_write_log_test.cpp`; `eloq_log_service/test/rocksdb_test.cpp`; `eloq_log_service/test/log_server_rocksdb_cloud_tests.cpp`; `eloq_log_service/test/log_snapshot_test.cpp`; `eloq_log_service/test/log_snapshot_stream_test.cpp` |
