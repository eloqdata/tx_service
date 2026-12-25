# 06 — Distribution & Clustering

Data Substrate partitions ownership across node groups (NGs). At any moment,
one recovered leader serves an NG's in-memory data; the other members either
maintain a standby copy or participate only in election. `Sharder` is the
process-wide boundary between transaction execution and this distributed
topology: it resolves ownership, tracks leadership terms, and connects local
CC requests to remote nodes.

This document describes the stable distribution model. Range internals and
bucket movement are covered by
[08-range-and-bucket-management.md](08-range-and-bucket-management.md), while
leader recovery is covered by
[07-durability-and-recovery.md](07-durability-and-recovery.md).

## Topology and placement

`ClusterConfig` assigns nodes and their roles to NGs and carries a monotonically
ordered configuration version. Each process creates a `CcNode` lifecycle object
for every NG in which it participates. The host manager owns election and
membership decisions; the tx service interacts with it only through the
`HostMangerService` RPC contract and receives leader transition callbacks
through `CcRpcService`.

A member has one role in each NG it belongs to (`NodeRole`): the preferred
leader is the tx node the NG was created for, a standby keeps a warm copy of its
cc maps and takes over from it, and a voter, usually another NG's tx node, only
votes. The first two are the NG's election candidates. An NG with fewer members
than `node_group_replica_num` is filled up with other NGs' tx nodes as voters.
Standbys take node ids without adding an NG, so a node id says nothing about
the NG the node leads once a tx node is added to a cluster with standbys. The
cluster config file, the cluster config record, the cluster-scale log and the
RPCs store a candidate flag, not the role: every config lists the preferred
leader before the standbys, so an NG's first candidate is its preferred leader
(`NodeConfig::RoleOfCandidate`). When a preferred leader is removed from the
cluster, its first standby takes the role.

Data placement has two levels:

1. A key hash, or a range identifier for a range-partitioned table, maps to one
   of the fixed range buckets.
2. Bucket metadata names the owning NG, and the bucket id selects the local
   `CcShard` when the request reaches that NG's leader.

The placement lookup is intentionally independent of the physical storage
backend. Hash-partition identifiers and range-partition identifiers remain
distinct at the store boundary even when they ultimately map to the same
storage service.

Topology and bucket ownership are not merely process-local caches. The current
cluster configuration is represented by `ClusterConfigCcMap`, and bucket
ownership by `RangeBucketCcMap`. Treating both as transactional metadata lets
normal CC locking, WAL, replay, and version checks protect routing changes.
In-memory copies are the fast read path; the transactional records are the
coordination and recovery boundary.

## Request routing

The local and remote CC handlers expose the same transaction-facing behavior.
A request for locally owned data is enqueued directly to the responsible
`CcShard`; a request for another NG is encoded as a `CcMessage`, sent to the
cached leader, reconstructed as a CC request there, and executed by the same
shard code as a local request.

Persistent brpc streams carry the high-volume request/response data plane.
Unary `CcRpcService` calls carry lifecycle and control operations such as
leader transitions, topology changes, migration coordination, snapshots, and
backup. Separating these paths keeps request routing asynchronous without
making transaction execution depend on the control plane's RPC granularity.

Remote completion is fenced twice: the destination validates the NG leadership
term, and the coordinator validates the transaction identity and command
generation before accepting a response. Leader-location caches are advisory;
senders must handle a stale destination, refresh leadership, and retry through
the owning operation's retry policy.

Every leader update carries its term, and the term alone orders them. A node
learns a leader from the host manager's `NotifyNewLeaderStart`, from a log
write's reply, which carries the log service's view of each NG's leader and
term, and from a lookup after a "not leader" error or at start-up. The lookup
asks the host manager, whose answer names the node only, then asks that node
for its term (`FetchNodeInfo`); a node that does not lead the NG answers none,
and the lookup changes nothing. The cache applies an update only above its
term, the leader and the term together. Every update it applies goes to the
store handler (`DataStoreHandler::OnLeaderChanged`), also when the leader is
the same node, so a store that binds data shards to NGs keeps each shard's
version at the leader's term and refuses an older move
([09](09-store-handler.md)).

## Leadership lifecycle and term fencing

Election does not immediately make a node serviceable. `OnLeaderStart` first
places the NG in candidate-leader state and starts recovery, ending with the
NG's only replay request to the log groups
([07](07-durability-and-recovery.md)). Once it succeeds, the host manager sends
every node the NG, its new leader and the term (`NotifyNewLeaderStart`, best
effort). The leader term is
published only after every log group has completed replay, so normal CC
requests cannot observe a partially recovered in-memory replica. Until then the
candidate term admits the replay itself and the checkpoints that make room for
it. A synchronized standby may retain its warm state and replay only the missing
tail; a cold candidate rebuilds from storage and WAL.

Terms also order the NG's data: a store that puts the writer's term in its
files refuses to open them at a smaller one. A new cluster may start over the
data of an earlier one, whose terms its own consensus groups do not know. So a
starting node asks the store, for every NG it can lead, for the largest term in
the existing data (`DataStoreHandler::LargestDataTerm`) and passes it to the
host manager in the `StartNode` request, and the NG's elections continue above
it. The node does not start if the store cannot tell. The earlier cluster must
be stopped by then. An NG added to a running cluster starts without this: it is
new and has no data. A single node without a cluster has no elections and keeps
writing in the largest term of its data.

On stepdown, the serving and candidate terms are invalidated before NG-owned
memory is released. Code that accesses such memory outside the shard lifecycle
must pair `TryPinNodeGroupData` with `UnpinNodeGroupData`; stepdown waits for
those pins so readers cannot race destruction.

Terms are correctness fences rather than discovery hints. CC messages, WAL
writes, replay work, and standby sessions carry the term under which they were
created. A newer leadership term invalidates old work even if a cached network
route still points at the former leader.

## Cluster scaling

Cluster scaling changes two related authorities: NG membership in
`ClusterConfigCcMap` and data ownership in `RangeBucketCcMap`. The cluster-scale
transaction serializes the topology update and, when ownership changes,
coordinates data-migration transactions on the old owners.

Migration installs a versioned pending owner, makes the affected bucket use the
locked metadata path, synchronizes durable data and any transferable cache
state, then publishes the new owner and removes obsolete state from the old
owner. WAL records preserve the durable stages needed to resume an interrupted
scale or migration; replay uses the stored version and stage instead of
restarting from an assumed process-local state. The record also holds the new
cluster config with every member's address (`cluster_scale_log.h`): a recovering
node with an older config installs it, and the coordinator's successor resumes
the scale with it.

Adding election peers without changing bucket ownership does not require data
migration. Changes that do move ownership must not expose the new owner before
the synchronized data is durable and routable.

## Cluster gate

The cluster configuration record carries an optional cluster gate, which
EloqDoc's change data capture pauses while a consumer copies the data. Schema
operations hold the cluster configuration read lock from their first step
through their last write to all NGs, so a scale waits for them and every such
step reaches the same NGs. While the gate is paused, a schema operation is
refused at that first step with `CLUSTER_GATED`, before writing any log; one
past it, or one resumed by recovery, is never refused. A pause or resume is a
transaction on log group 0 that takes the record's write lock on every NG,
which is granted only once every admitted schema operation has released its
read lock, so the pause's commit timestamp bounds every schema operation
committed before it. Its update sets only the gate in place and never changes
`Sharder`'s topology, and a retried update whose transaction no longer holds
the lock stores nothing. Replay reinstalls the gate on every recovering NG
([07](07-durability-and-recovery.md)), and with metrics on each NG exports
`cluster_gate_paused`.

## Standby replication boundary

Candidate data-bearing members subscribe to the leader's per-shard committed
write stream and combine it with the data store. This is a separate protocol
with ordering, buffering, re-bootstrap, and overlap invariants; see
[standby_replication_protocol.md](standby_replication_protocol.md). The cluster
layer owns role and term transitions, while the standby protocol owns how a
candidate becomes a complete in-memory replica.

## Cross-cutting invariants

- Only a fully recovered leader term authorizes normal service for an NG.
- Bucket metadata is the authority for NG ownership; cached leader identities
  only locate the current server for that owner.
- Topology versions and NG terms must advance monotonically. Retried or replayed
  updates at an older version are idempotent no-ops or are rejected.
- Remote responses are valid only for the transaction generation and leader
  term that issued the request.
- An NG's leader terms stay above every term its existing data was written in,
  also when the cluster is a new one.
- A leader update is applied only above the cached term for its NG.
- While the cluster gate is paused no new schema operation is admitted, and a
  pause commits only after every admitted one has released its read lock.
- Every successful node-group data pin must be released; otherwise leader
  stepdown cannot safely reclaim the NG's state.
- The host manager implementation is outside this documentation boundary. Its
  protobuf service contract and the tx-side callbacks are the supported
  integration surface.

## Source map

| Claim | Repository source |
|---|---|
| Cluster topology, placement functions, leader caches, terms, and data pinning are owned by `Sharder` | `tx_service/include/sharder.h`; `tx_service/src/sharder.cpp` |
| Election and membership cross the host-manager RPC boundary | `tx_service/include/proto/cc_request.proto`; `tx_service/src/remote/cc_node_service.cpp`; `tx_service/src/sharder.cpp` |
| An NG becomes serviceable only after leader recovery completes | `tx_service/include/fault/cc_node.h`; `tx_service/src/fault/cc_node.cpp`; `tx_service/src/fault/log_replay_service.cpp` |
| Local and remote requests converge on the CC-request/shard execution model | `tx_service/include/remote/remote_cc_handler.h`; `tx_service/include/remote/remote_cc_request.h`; `tx_service/src/remote/cc_stream_sender.cpp`; `tx_service/src/remote/cc_stream_receiver.cpp` |
| Every NG member has a role, which the stored forms give back | `tx_service/include/sharder.h`; `tx_service/include/util.h`; `tx_service/include/cluster_scale_log.h`; `tx_service/tests/NodeRole-Test.cpp` |
| Cluster configuration and bucket ownership are transactional metadata | `tx_service/include/cc/cluster_config_cc_map.h`; `tx_service/include/cluster_config_record.h`; `tx_service/include/cc/range_bucket_cc_map.h`; `tx_service/src/cc/local_cc_shards.cpp` |
| Scaling and data migration are resumable transaction operations | `tx_service/include/tx_operation.h`; `tx_service/src/tx_operation.cpp`; `tx_service/tx-log-protos/log.proto` |
| Elections start above the largest term in the existing data | `tx_service/src/sharder.cpp`; `tx_service/include/proto/cc_request.proto` (`StartNodeRequest.data_terms`); `tx_service/include/store/data_store_handler.h` (`LargestDataTerm`) |
| Leader updates carry terms; lookups ask the named node for its term | `tx_service/src/sharder.cpp`; `tx_service/src/remote/cc_node_service.cpp`; `tx_service/src/tx_operation.cpp` |
| The cluster gate admits schema operations at their first step and is paused, resumed and recovered by its own transaction | `tx_service/include/cluster_config_record.h`; `tx_service/include/cc/cluster_config_cc_map.h`; `tx_service/src/tx_cluster_gate_operation.cpp`; `tx_service/src/tx_upsert_table_operation.cpp`; `tx_service/src/tx_index_operation.cpp`; `tx_service/tests/ClusterGate-Test.cpp` |
| Cross-NG request routing is exercised by the cluster harness | `tx_service/tests/ClusterCrossNg-Test.cpp`; `tx_service/tests/cluster/` |
| Standby replication has a distinct sequencing and bootstrap protocol | `tx_service/include/standby.h`; `tx_service/src/standby.cpp`; `tx_service/tests/StandbyForward-Test.cpp` |
