// Copyright 2015 The etcd Authors
// Copyright 2026 Leo Cheng
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

///|
/// This server's soft state — its known leader and current role (etcd's
/// `raft.softState`). Reading it never disturbs the protocol.
pub fn RaftNode::soft_state(self : RaftNode) -> SoftState {
  { lead: self.leader(), state: self.role(), }
}

///|
/// The goroutine-free driver of a Raft server (etcd's `RawNode`). The core
/// `RaftNode` produces its output — messages to send, entries appended,
/// commits — as return values of `tick`/`step`/`propose`; `RawNode` batches
/// that output into the synchronous Ready/Advance cycle a real deployment runs:
/// take a `Ready`, persist its entries and hard state, send its messages, apply
/// its committed entries, then call `advance`.
///
/// It needs no language-level `async`: a `Ready` is a plain value and `advance`
/// a plain call. The unstable-vs-stable split that separates entries still to be
/// written (`entries`) from committed entries ready to apply
/// (`committed_entries`) is kept by a real `RaftLog`: its `storage` holds what
/// the application has persisted, its `unstable` tail holds what has not.
pub struct RawNode {
  raft : RaftNode
  // Mirror of the core node's durable state, kept current by `sync_log`. Rebuilt
  // when the core installs a snapshot (see `reflect_snapshot`), so it is mutable.
  mut log : RaftLog
  // The concrete store `log` reads through. Kept alongside so an operation only
  // the backend understands — a local compaction — can still be driven (etcd's
  // rafttest holds the `MemoryStorage` itself and calls `Compact` on it).
  mut storage : MemoryStorage
  // The per-Ready committed-entry byte budget, retained so the log can be rebuilt
  // with the same pagination after a snapshot install.
  max_committed : UInt64
  msgs : Array[Message]
  // Requests and responses that must be stepped only once the Ready that
  // produced them has been handled (etcd's `stepsOnAdvance`, in older versions
  // `msgsAfterAppend`): a follower's append acknowledgement is held until its
  // entries are durable, which is what puts the ack in the Ready *after* the
  // write. Captured by `accept_ready`, drained by `advance`.
  steps_on_advance : Array[Message]
  read_states : Array[ReadState]
  mut prev_soft : SoftState
  mut prev_hard : HardState
  // When set (etcd's AsyncStorageWrites), a Ready hands its entries and committed
  // entries to local storage threads as directives rather than expecting the
  // caller to persist/apply them inline before `advance`.
  mut async_storage : Bool
  // The snapshot baseline already reflected into `log`, and how many snapshots the
  // core has *installed from a leader*. A local compaction also advances the
  // core's `snapshot_index` (it moves the durable floor), but there is no snapshot
  // to hand the application — only an install produces `Ready.snapshot`.
  mut reflected_snap : UInt64
  mut seen_snap_installs : UInt64
}

///|
/// Build a driver over `raft` (etcd's `NewRawNode`). The previous soft and hard
/// states are seeded from the server as it stands, so the first `Ready` reports
/// a change only if one genuinely happens afterwards. The `RaftLog` is recovered
/// from the node's durable state: whatever is already in the node's log (and its
/// snapshot baseline) is loaded into stable storage, so only entries appended
/// afterwards land in the unstable tail and need writing.
pub fn RawNode::new(raft : RaftNode) -> RawNode {
  RawNode::new_sized(raft, no_limit)
}

///|
/// Build a driver that paginates each Ready's committed entries to at most
/// `max_committed_size` bytes (etcd's `MaxCommittedSizePerReady`). A burst of
/// commits is then handed to the application over several `Ready`s instead of
/// one unbounded batch.
pub fn RawNode::new_sized(
  raft : RaftNode,
  max_committed_size : UInt64,
) -> RawNode {
  // The driver knows when a Ready became durable, so responses that depend on
  // durability wait for `advance` rather than taking effect inside the call that
  // produced them.
  raft.enable_deferred_responses()
  let node = raft.node()
  let storage = MemoryStorage::new()
  if node.snapshot_index > 0 {
    // Seed the fresh storage's baseline directly: `apply_snapshot`'s out-of-date
    // guard is meaningless against an empty baseline, and its raising signature
    // would force a vacuous catch here.
    storage.seed_snapshot({
      last_index: node.snapshot_index,
      last_term: node.snapshot_term,
      data: b"",
      conf_state: ConfState::empty(),
    })
  }
  storage.append(node.entries_after(node.snapshot_index))
  let log = RaftLog::new_with_size(storage, max_committed_size)
  log.seed(node.commit_index, node.last_applied)
  {
    raft,
    log,
    storage,
    max_committed: max_committed_size,
    msgs: [],
    steps_on_advance: [],
    read_states: [],
    prev_soft: raft.soft_state(),
    prev_hard: node.hard_state(),
    async_storage: false,
    reflected_snap: node.snapshot_index,
    seen_snap_installs: node.snapshots_installed,
  }
}

///|
/// View this server through the Ready/Advance contract, paginating committed
/// entries to `max_committed_size` bytes per `Ready`.
pub fn RaftNode::raw_with_max_committed_size(
  self : RaftNode,
  max_committed_size : UInt64,
) -> RawNode {
  RawNode::new_sized(self, max_committed_size)
}

///|
/// View this server under AsyncStorageWrites (etcd's `Config.AsyncStorageWrites`):
/// each `Ready` hands its entries and committed entries to local storage threads
/// as `StorageAppend` / `StorageApply` directives, and the caller returns the
/// paired responses through `step_append_resp` / `step_apply_resp` once the work
/// is durable/applied. `advance` becomes a no-op; the responses drive the
/// stable/applied cursors instead.
pub fn RaftNode::raw_async(self : RaftNode) -> RawNode {
  let rn = self.raw()
  rn.async_storage = true
  rn
}

///|
/// As `raw_async`, but also paginating each `StorageApply` batch to
/// `max_committed_size` bytes (etcd's `AsyncStorageWrites` +
/// `MaxCommittedSizePerReady`).
pub fn RaftNode::raw_async_sized(
  self : RaftNode,
  max_committed_size : UInt64,
) -> RawNode {
  let rn = RawNode::new_sized(self, max_committed_size)
  rn.async_storage = true
  rn
}

///|
/// Whether this driver is in AsyncStorageWrites mode.
pub fn RawNode::is_async(self : RawNode) -> Bool {
  self.async_storage
}

///|
/// View this server through the Ready/Advance contract. The two are the same
/// server; the `RawNode` only batches the core's output into the cycle a real
/// deployment drives.
pub fn RaftNode::raw(self : RaftNode) -> RawNode {
  RawNode::new(self)
}

///|
/// The underlying core server, for reading protocol state in tests and drivers.
pub fn RawNode::node(self : RawNode) -> RaftNode {
  self.raft
}

///|
/// The snapshot available to be applied but not yet handed to a `Ready`, if any
/// (etcd's `raftLog.nextUnstableSnapshot`). Reconciles with the core first, so a
/// snapshot the core installed since the last poll is reflected into the mirror.
pub fn RawNode::next_unstable_snapshot(self : RawNode) -> Snapshot? {
  self.sync_log()
  self.log.next_unstable_snapshot()
}

///|
/// Buffer messages the core emitted so the next `Ready` carries them.
fn RawNode::record(self : RawNode, msgs : Array[Message]) -> Unit {
  for m in msgs {
    self.msgs.push(m)
  }
}

///|
/// Advance the logical clock by one tick, buffering any messages the tick emits
/// (a leader's heartbeats, or a follower's campaign) for the next `Ready`.
pub fn RawNode::tick(self : RawNode) -> Unit {
  for m in self.raft.tick() {
    self.msgs.push(m)
  }
}

///|
/// Start a campaign, buffering the vote (or pre-vote) requests it emits.
pub fn RawNode::campaign(self : RawNode) -> Unit {
  for m in self.raft.campaign() {
    self.msgs.push(m)
  }
}

///|
/// Propose a client command. On a leader it is appended and the resulting
/// AppendEntries are buffered; on a follower it is forwarded to the known leader
/// (etcd's MsgProp forwarding), or dropped if forwarding is disabled or no leader
/// is known; a candidate drops it.
pub fn RawNode::propose(self : RawNode, data : Bytes) -> Unit {
  for m in self.raft.propose(data) {
    self.msgs.push(m)
  }
}

///|
/// As `propose`, but reports whether the proposal was refused (etcd's `Step`
/// returning `ErrProposalDropped`). The datadriven harness surfaces a refusal as
/// "raft proposal dropped".
pub fn RawNode::propose_checked(self : RawNode, data : Bytes) -> Bool {
  for m in self.raft.propose(data) {
    self.msgs.push(m)
  }
  self.raft.propose_dropped()
}

///|
/// Propose a configuration change, appended and replicated like any entry so
/// every server folds it in at the same log position once committed (§6).
pub fn RawNode::propose_conf(self : RawNode, cc : ConfChange) -> Unit {
  for m in self.raft.propose_conf(cc) {
    self.msgs.push(m)
  }
}

///|
/// Propose a batch (joint) configuration change, appended and replicated like
/// any entry so every server folds the same change in at the same log position
/// once it commits (etcd's `ProposeConfChange` with a `ConfChangeV2`).
pub fn RawNode::propose_conf_v2(self : RawNode, cc : ConfChangeV2) -> Unit {
  for m in self.raft.propose_conf_v2(cc) {
    self.msgs.push(m)
  }
}

///|
/// The current membership as a `ConfState` (etcd's `ApplyConfChange` return /
/// `ConfState()`): the voters, learners, the outgoing half while joint, the
/// staged-demotion `learners_next`, and whether an auto-leave is pending.
pub fn RawNode::conf_state(self : RawNode) -> ConfState {
  self.raft.conf_state()
}

///|
/// Feed one received message to the core, buffering the replies it produces.
pub fn RawNode::step(self : RawNode, msg : Message) -> Unit {
  self.step_checked(msg) |> ignore
}

///|
/// The synthetic sender of a `StorageAppend` acknowledgement (etcd's
/// `LocalAppendThread`): a local thread, not a network peer.
pub let append_thread_id : String = "AppendThread"

///|
/// The synthetic sender of a `StorageApply` acknowledgement (etcd's
/// `LocalApplyThread`).
pub let apply_thread_id : String = "ApplyThread"

///|
/// As `step`, but reports whether the message was accepted. A reply from a peer
/// this node no longer tracks is refused rather than stepped — upstream's
/// `RawNode.Step` returns `ErrStepPeerNotFound`, which the datadriven harness
/// prints as `raft: cannot step as peer not found` (a removed server keeps
/// sending acknowledgements for a while, and there is no progress to fold them
/// into). Returns true when the message was handled.
pub fn RawNode::step_checked(self : RawNode, msg : Message) -> Bool {
  // A storage thread's reply is not a protocol message: it releases the cursors
  // that only this driver can move (etcd handles MsgStorageAppendResp and
  // MsgStorageApplyResp in `raft.Step` for the same reason).
  match msg.payload {
    StorageAppendResp(resp) => {
      self.step_append_resp(resp)
      return true
    }
    StorageApplyResp(resp) => {
      self.step_apply_resp(resp)
      return true
    }
    _ => ()
  }
  // etcd's `IsResponseMsg` gate: only the four protocol replies are checked, so
  // a proposal forwarded by a server that has since been removed still reaches
  // the leader, while its acknowledgements do not.
  let is_response = match msg.payload {
    AppendResp(_) | VoteResp(_) | PreVoteResp(_) | HeartbeatResp(_) => true
    _ => false
  }
  let from_is_local = msg.from == append_thread_id ||
    msg.from == apply_thread_id ||
    msg.from == msg.to
  // A peer is tracked when it is either in the replication progress (a leader) or
  // still part of the configuration (any other role, where this port builds no
  // progress). Only a sender that is neither has been removed outright.
  let from_is_tracked = self.raft.progress.contains(msg.from) ||
    self.raft.config.contains(msg.from)
  if is_response && !from_is_local && !from_is_tracked {
    return false
  }
  self.record(self.raft.step(msg))
  // Reconcile the mirror now so an append that rewrote a divergent suffix is
  // reported from within this step (upstream prints it from `raftLog.append`),
  // not deferred to the next Ready poll.
  self.sync_log()
  true
}

///|
/// Request a linearizable read (etcd's `ReadIndex`, which steps a `MsgReadIndex`).
/// Under `ReadOnlySafe` the read is not answered from the leader's lease but
/// confirmed by a fresh heartbeat quorum, so the confirming heartbeats are
/// buffered for the next `Ready`; the read surfaces once a quorum acknowledges the
/// position (drained from the core in `sync_log`). The synchronous lease accessor
/// `RaftNode::read_index` was wrong here: it returns an index without emitting the
/// confirmation round, so under `ReadOnlySafe` the read was never confirmed.
pub fn RawNode::read_index(self : RawNode, rctx : Bytes) -> Unit {
  for m in self.raft.request_read_index(rctx) {
    self.msgs.push(m)
  }
}

///|
/// Apply a committed configuration change to the local configuration and report
/// the resulting voter set (etcd's `ApplyConfChange`).
pub fn RawNode::apply_conf_change(
  self : RawNode,
  cc : ConfChange,
) -> Array[String] {
  cc.apply_to(self.raft.config)
  self.raft.config.voters()
}

///|
/// Begin transferring leadership to `target` (etcd's `TransferLeader`).
pub fn RawNode::transfer_leader(self : RawNode, target : String) -> Unit {
  for m in self.raft.transfer_leadership(target) {
    self.msgs.push(m)
  }
}
