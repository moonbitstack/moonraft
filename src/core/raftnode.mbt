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
/// A message-driven Raft server: the consensus core (`Node`) wrapped with
/// everything a real deployment needs to run it — the peer set and configuration,
/// per-follower replication progress, election and heartbeat timers with
/// randomized timeouts, pre-vote, and a deterministic PRNG so tests can replay a
/// run exactly. It communicates only through `Message`s: `tick` and `step`
/// return the messages to send, and a transport (real or simulated) delivers
/// them. This mirrors etcd's `raft.Node`/`Ready` split of logic from I/O.
pub struct RaftNode {
  core : Node
  id : String
  peers : Array[String]
  config : Membership
  progress : Map[String, Progress]
  votes : Map[String, Bool]
  // Whether this server runs the pre-vote probe before a real election (etcd's
  // Config.PreVote). Mutable so a mixed-version cluster can flip it mid-run, as a
  // rolling restart enables pre-vote replica by replica (etcd sets `r.preVote`
  // directly in newPreVoteMigrationCluster).
  mut pre_vote : Bool
  mut check_quorum : Bool
  mut in_pre_campaign : Bool
  mut leader_id : String?
  mut election_elapsed : Int32
  mut heartbeat_elapsed : Int32
  election_timeout : Int32
  heartbeat_timeout : Int32
  mut randomized_election_timeout : Int32
  // Byte cap on a single outbound AppendEntries batch (etcd's MaxSizePerMsg).
  max_msg_bytes : UInt64
  // Byte cap on the uncommitted log tail (etcd's MaxUncommittedEntriesSize); 0
  // disables the check. `uncommitted_size` is the running tally.
  max_uncommitted_size : UInt64
  mut uncommitted_size : UInt64
  // Per-follower replication flow-control window: at most `max_inflight`
  // outstanding AppendEntries and, when non-zero, at most `max_inflight_bytes`
  // outstanding payload bytes (etcd's MaxInflightMsgs / MaxInflightBytes). Both
  // are handed to each follower's `Progress` so its `Inflights` enforces them.
  max_inflight : Int32
  max_inflight_bytes : UInt64
  mut rng : UInt64
  // Highest log index whose configuration change has been folded into the live
  // configuration, so a committed ConfChange is applied exactly once.
  mut conf_applied : UInt64
  // The target of an in-flight leadership transfer, if any (Raft §3.10). While
  // set, the leader stops accepting proposals and hands off once the target is
  // caught up; it is cleared on timeout, step-down, or the target's removal.
  mut lead_transferee : String?
  // Linearizable read-index bookkeeping (Raft §6.4).
  read_only : ReadOnly
  // Read-index requests (origin id, opaque context) received before the leader
  // has committed an entry in its current term. etcd holds these in
  // `pendingReadIndexMessages` and releases them on the first in-term commit
  // rather than dropping the read.
  pending_read_index : Array[(String, Bytes)]
  // etcd's DisableProposalForwarding: when set, a follower drops client proposals
  // instead of forwarding them to the leader (for deployments that route writes
  // to the leader out-of-band). Off by default: a follower forwards.
  mut no_forward : Bool
  // The highest log index that carries a not-yet-applied configuration change
  // (etcd's `pendingConfIndex`). A leader refuses to propose a further change
  // until its applied index passes this, so at most one change is in flight.
  // Set conservatively to the last index on becoming leader, and reset on any
  // other state change.
  mut pending_conf_index : UInt64
  // etcd's DisableConfChangeValidation: turns off the propose-time checks below
  // (only-one-in-flight, joint-ordering). Off by default.
  no_conf_change_validation : Bool
  // etcd's StepDownOnRemoval: when set, a leader removed from the configuration
  // (or demoted to a learner) steps down. Off by default — matching etcd, whose
  // zero-valued Config leaves a removed leader in place until the new
  // configuration elects a replacement (etcd's `switchToConfig`).
  step_down_on_removal : Bool
  // Final appends owed to servers this leader is about to reconcile out of its
  // peer set: a committed removal drops a peer eagerly on apply, so before its
  // progress is discarded the leader stages the append carrying that commit here
  // and flushes it on the next broadcast, so the departing server learns of its
  // own removal instead of stalling on the pre-removal commit index. etcd keeps
  // the progress until the application applies the change, which has the same
  // effect.
  pending_farewell : Array[Message]
  // Self-addressed responses that must not take effect until the Ready that
  // produced them is durable (etcd's `msgsAfterAppend`): the candidate's own
  // vote and the leader's acknowledgement of its own append. They are stepped at
  // the advance boundary, which is what makes "became leader" land after the
  // Ready that persisted the vote rather than inside the campaign call.
  deferred : Array[Message]
  // Messages the protocol decided to send while folding a configuration change
  // (etcd's `switchToConfig` probes the new peers before returning, and reports
  // any further commit). They are collected here because the fold can happen
  // during `advance`, which returns nothing; `step` and the Ready driver drain
  // this buffer.
  pending : Array[Message]
  // Whether a configuration fold is already running: `maybe_commit` re-enters it
  // (committing a change can shrink the quorum and let more entries commit), and
  // the fold itself calls `maybe_commit`.
  mut applying_conf : Bool
  // Whether the most recent direct `propose` was refused (etcd's `Step`
  // returning `ErrProposalDropped`). `step_propose` clears it on entry and sets
  // it on every drop path, so a driver can report a dropped proposal instead of
  // silently losing it.
  mut last_propose_dropped : Bool
  // Whether those responses wait for the advance boundary. A caller that drives
  // the node through `RawNode` is saying when a Ready became durable, so the
  // responses wait (the faithful ordering). A caller that steps the node
  // directly has no such boundary — there is nothing to wait for — so the
  // candidate's self-vote and the leader's self-ack take effect at once.
  mut defer_responses : Bool
  // Diagnostics sink (etcd's `Config.Logger`); a no-op by default.
  logger : &Logger
  // State-transition tracer (etcd's `Config.TraceLogger`); a no-op by default.
  tracer : &Tracer
  // Voting-only witness members (braft/SOFAJRaft style): participate in quorum
  // votes and commit advancement without receiving full business snapshots.
  witnesses : Map[String, Bool]
  // In-progress multi-chunk InstallSnapshot continuation buffer keyed by offset.
  snap_chunks : Map[UInt64, Bytes]
  mut snap_chunk_index : UInt64
}

///|
/// Create a server with id `id`, the other voters `peers`, and a deterministic
/// seed. Election timeouts randomize in [election_timeout, 2*election_timeout),
/// the spread that keeps split votes rare (Raft §5.2). Heartbeats go out every
/// `heartbeat_timeout` ticks, which must be well below the election timeout.
///
/// `snapshot` starts the server on a compacted log: the snapshot's index and
/// term become the log's baseline, its commit index and applied watermark, and
/// its `ConfState` the configuration, exactly as etcd's `newRaft` reads them
/// back from `Storage.InitialState` (raft.go:439). A server restored that way
/// has no entries to replay, which is what makes a bootstrap at a non-zero index
/// reproducible in a test.
pub fn RaftNode::new(
  id : String,
  peers : Array[String],
  seed~ : UInt64 = 1,
  election_timeout~ : Int32 = 10,
  heartbeat_timeout~ : Int32 = 1,
  max_msg_bytes~ : UInt64 = 18446744073709551615UL,
  max_uncommitted_size~ : UInt64 = 0,
  max_inflight~ : Int32 = 256,
  max_inflight_bytes~ : UInt64 = 0,
  check_quorum~ : Bool = false,
  // etcd's Config.PreVote is opt-in (zero value false); default off to match.
  pre_vote~ : Bool = false,
  step_down_on_removal~ : Bool = false,
  disable_conf_change_validation~ : Bool = false,
  // etcd's zero value is ReadOnlySafe ("default and suggested"); a LeaseBased
  // default without check-quorum is a configuration etcd's validate() rejects.
  read_only_option~ : ReadOnlyOption = Safe,
  logger~ : &Logger = NopLogger::{ },
  tracer~ : &Tracer = NopTracer::{ },
  snapshot? : Snapshot,
  applied~ : UInt64 = 0,
) -> RaftNode {
  // Reject an unusable configuration at construction, as etcd's newRaft panics on
  // an invalid Config.validate() (raft.go:440). This convenience constructor
  // shares the exact checks with the explicit Config path.
  Config::new(
    id,
    peers,
    election_tick=election_timeout,
    heartbeat_tick=heartbeat_timeout,
    max_msg_bytes~,
    max_inflight~,
    max_inflight_bytes~,
    check_quorum~,
    read_only_option~,
  ).validate() catch {
    EmptyId => abort("invalid raft config: empty id")
    HeartbeatTickNotPositive =>
      abort("invalid raft config: heartbeat tick <= 0")
    ElectionTickNotGreater =>
      abort("invalid raft config: election tick <= heartbeat tick")
    MaxInflightNotPositive => abort("invalid raft config: max inflight <= 0")
    MaxInflightBytesTooSmall =>
      abort("invalid raft config: max inflight bytes < max message size")
    LeaseBasedNeedsCheckQuorum =>
      abort("invalid raft config: ReadOnlyLeaseBased requires CheckQuorum")
  }
  let all = [id]
  for p in peers {
    all.push(p)
  }
  let node = {
    core: Node::new(id),
    id,
    peers: peers.copy(),
    config: Membership::new(all),
    progress: Map([]),
    votes: Map([]),
    pre_vote,
    check_quorum,
    in_pre_campaign: false,
    leader_id: None,
    election_elapsed: 0,
    heartbeat_elapsed: 0,
    election_timeout,
    heartbeat_timeout,
    randomized_election_timeout: election_timeout,
    max_msg_bytes,
    max_uncommitted_size,
    uncommitted_size: 0,
    max_inflight,
    max_inflight_bytes,
    rng: seed,
    conf_applied: 0,
    lead_transferee: None,
    read_only: ReadOnly::new(),
    pending_read_index: [],
    no_forward: false,
    pending_conf_index: 0,
    no_conf_change_validation: disable_conf_change_validation,
    step_down_on_removal,
    pending_farewell: [],
    deferred: [],
    pending: [],
    applying_conf: false,
    last_propose_dropped: false,
    defer_responses: false,
    logger,
    tracer,
    witnesses: Map([]),
    snap_chunks: Map([]),
    snap_chunk_index: 0UL,
  }
  // Broadcasts and vote requests follow ascending id order upstream; keep the
  // peer set sorted from the start (a snapshot bootstrap re-sorts in
  // `reconcile_peers`).
  node.peers.sort()
  node.read_only.safe = read_only_option is Safe
  node.tracer.on_event(InitState(id))
  match snapshot {
    Some(snap) => {
      node.core.install_snapshot(snap)
      node.restore_conf_state(snap.conf_state)
    }
    None => ()
  }
  // A restart resumes with the watermark the application has already applied
  // (etcd's Config.Applied), set before the log position is announced.
  if applied > 0UL {
    node.advance_applied(applied)
  }
  node.reset_timeout()
  // etcd's `newRaft` announces the three facts a restart reconstructs: the
  // configuration it restored from storage, the state it settled into, and the
  // log position it resumes at (raft.go:439-497).
  node.logger.log(
    Info,
    "\{id} switched to configuration \{node.config.describe()}",
  )
  node.logger.log(
    Info,
    "\{id} became follower at term \{node.core.current_term()}",
  )
  node.log_new_raft()
  node
}

///|
/// The `newRaft` line: the peer list, term, commit, applied and log tail a
/// server starts from. One line, because a restart is a single event in a log.
fn RaftNode::log_new_raft(self : RaftNode) -> Unit {
  let voters = self.voter_nodes()
  self.logger.log(
    Info,
    "newRaft \{self.id} [peers: [\{voters.join(",")}], term: \{self.core.current_term()}, commit: \{self.core.commit_index}, applied: \{self.core.last_applied}, lastindex: \{self.core.last_log_index()}, lastterm: \{self.core.last_log_term()}]",
  )
}

///|
/// The voters of the current configuration, sorted (etcd's `VoterNodes`), for
/// status and diagnostics. Sorting makes the list deterministic regardless of
/// the order members were added.
pub fn RaftNode::voter_nodes(self : RaftNode) -> Array[String] {
  let out = self.config.voters()
  out.sort()
  out
}

///|
/// Whether this node may stand for election (etcd's `promotable`): it must be a
/// voter of the current configuration. A learner or a node that has been removed
/// is not promotable. (etcd also refuses while a snapshot is being applied; this
/// port installs snapshots synchronously, so there is no such in-progress state.)
pub fn RaftNode::promotable(self : RaftNode) -> Bool {
  self.config.contains(self.id)
}

///|
/// The next value of the node's deterministic PRNG (a 64-bit LCG). Randomizing
/// election timeouts from a per-node seed makes whole-cluster runs reproducible.
fn RaftNode::next_rand(self : RaftNode) -> UInt64 {
  self.rng = self.rng * 6364136223846793005UL + 1442695040888963407UL
  self.rng
}

///|
/// Reset both timers and pick a fresh randomized election timeout in
/// [election_timeout, 2*election_timeout). The spread is taken from the *high*
/// bits of the LCG: an LCG's low bits are notoriously non-random (the lowest
/// cycles with period 2), so `next_rand() % et` on the raw value never reaches
/// some residues — using the top bits gives the uniform spread §5.2 needs.
fn RaftNode::reset_timeout(self : RaftNode) -> Unit {
  self.election_elapsed = 0
  self.heartbeat_elapsed = 0
  let spread = ((self.next_rand() >> 33) % self.election_timeout.to_uint64()).to_int()
  self.randomized_election_timeout = self.election_timeout + spread
}

///|
/// This server's id.
pub fn RaftNode::id(self : RaftNode) -> String {
  self.id
}

///|
/// The current role (etcd's `SoftState.RaftState`). During the pre-vote probe
/// the core genuinely occupies the `PreCandidate` state — a first-class Raft
/// state, not a derived flag — having changed role without adopting the
/// hypothetical term.
pub fn RaftNode::role(self : RaftNode) -> Role {
  self.core.role()
}

///|
/// The randomized election timeout this server is currently counting toward, in
/// ticks. Exposed for tests that check the timeout stays within its band.
pub fn RaftNode::election_deadline(self : RaftNode) -> Int32 {
  self.randomized_election_timeout
}

///|
/// The current term.
pub fn RaftNode::term(self : RaftNode) -> UInt64 {
  self.core.current_term()
}

///|
/// Whether this server currently believes it is the leader.
pub fn RaftNode::is_leader(self : RaftNode) -> Bool {
  self.core.role() == Leader
}

///|
/// The leader this server last heard from, if any.
pub fn RaftNode::leader(self : RaftNode) -> String? {
  self.leader_id
}

///|
/// The underlying consensus core, for reading log/commit state in tests.
pub fn RaftNode::node(self : RaftNode) -> Node {
  self.core
}

///|
/// The commit index of the underlying core.
pub fn RaftNode::commit_index(self : RaftNode) -> UInt64 {
  self.core.commit_index
}

///|
/// The ids that have granted this server (pre-)votes so far, itself included.
fn RaftNode::granted(self : RaftNode) -> Array[String] {
  let out : Array[String] = []
  for id, ok in self.votes {
    if ok {
      out.push(id)
    }
  }
  out
}
