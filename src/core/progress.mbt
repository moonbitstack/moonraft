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
/// Fold every committed-but-unapplied `ConfChange` entry into the live
/// configuration, replication progress and peer set, in log order (Raft §6).
/// This is what actually makes an added server a voter, stops a removed server
/// counting toward quorum, and steps down a leader that removed itself.
fn RaftNode::apply_committed_conf(self : RaftNode) -> Unit {
  if self.applying_conf {
    return
  }
  self.applying_conf = true
  // How far the configuration may have advanced. A driver tells us what it has
  // applied (`last_applied`), and a change takes effect there; a caller without a
  // Ready loop has no such watermark, so commitment stands in for it.
  let upto = if self.defer_responses {
    self.core.last_applied
  } else {
    self.core.commit_index
  }
  while self.conf_applied < upto {
    let idx = self.conf_applied + 1
    if self.core.entry_at(idx) is Some(e) && e.is_conf_change() {
      // A batch (ConfChangeV2) is tagged 'V'; anything else is a single change.
      match ConfChangeV2::decode(e.command) {
        Some(v2) => self.apply_conf_change_v2(v2)
        None =>
          if ConfChange::decode(e.command) is Some(cc) {
            cc.apply_to(self.config)
          }
      }
      // etcd's `switchToConfig` announces the new configuration before acting on
      // it — stepping down a removed leader, probing new peers — so the
      // "switched" line precedes any removal-driven "became follower".
      self.logger.log(
        Info,
        "\{self.id} switched to configuration \{self.config.describe()}",
      )
      self.reconcile_peers()
      self.report_after_config()
    }
    self.conf_applied = idx
  }
  // Auto-leave: a leader in an auto-leave joint config appends the matching
  // LeaveJoint (§4.3). This is driven by the *durable* config flag, not a
  // one-shot marker, and re-checked whenever the committed prefix advances, so
  // if the LeaveJoint is truncated before committing the leader appends it
  // again — the flag is only cleared when the LeaveJoint itself commits.
  self.maybe_append_auto_leave()
  self.applying_conf = false
}

///|
/// What a leader does right after a change takes effect (etcd's
/// `switchToConfig`): if the smaller quorum let more entries commit, broadcast
/// that; otherwise probe the peers, including the one that just joined, so it
/// does not have to wait out a heartbeat interval or the next proposal.
fn RaftNode::report_after_config(self : RaftNode) -> Unit {
  if self.core.role() != Leader || self.config.voters().is_empty() {
    return
  }
  if self.maybe_commit() {
    for m in self.bcast_append() {
      self.pending.push(m)
    }
  } else {
    for peer in self.peers.copy() {
      // `maybeSendAppend(id, sendIfEmpty=false)` bails out on a paused follower
      // (full in-flight window or pending snapshot), just like bcastAppend.
      if self.progress[peer].is_paused() {
        continue
      }
      // A follower with nothing to catch up on is left alone, while an append
      // that carries entries — or the snapshot a far-behind follower needs — goes
      // out now.
      let msg = self.send_to(peer)
      if msg is Some(m) && m.kind() != "Probe" {
        self.pending.push(m)
      }
    }
  }
}

///|
/// Append the messages a configuration fold produced to `out`, so an entry point
/// that folded a change returns them with the rest of its output.
fn RaftNode::drain_pending(
  self : RaftNode,
  out : Array[Message],
) -> Array[Message] {
  for m in self.take_pending() {
    out.push(m)
  }
  out
}

///|
/// Hand over the messages a configuration fold produced, and clear the buffer.
pub fn RaftNode::take_pending(self : RaftNode) -> Array[Message] {
  let out = self.pending.copy()
  self.pending.clear()
  out
}

///|
/// If we are a leader in an auto-leave joint config and no LeaveJoint entry is
/// already in flight, append one. Robust to truncation: `has_pending_leave`
/// scans the uncommitted tail, so a truncated LeaveJoint is simply re-appended.
fn RaftNode::maybe_append_auto_leave(self : RaftNode) -> Unit {
  // A LeaveJoint is already staged if one sits at or past the applied watermark
  // (`has_pending_leave` scans from there). That covers a leave that has been
  // committed but not yet applied — which would otherwise look absent and be
  // appended a second time — while a leave lost to a truncation is, correctly,
  // no longer found and gets re-appended.
  if self.core.role() == Leader &&
    self.config.is_joint() &&
    self.config.auto_leave &&
    !self.has_pending_leave() {
    // The leader announces the transition it is starting, so a reader can see
    // which entry the leave came from (etcd's `maybeAutoLeave`).
    self.logger.log(
      Info,
      "initiating automatic transition out of joint configuration \{self.config.describe()}",
    )
    let _ = self.core.append_conf(
      self.core.current_term(),
      ConfChangeV2::leave_joint().encode(),
    )
    // Self-ack the auto-appended leave, as with any leader self-append.
    self.self_ack()
    // Upstream proposes the leave by stepping a MsgProp, which appends *and*
    // broadcasts in one go, so the peers see the leave in the same turn the
    // leader logs that it is starting the transition.
    for m in self.bcast_append() {
      self.pending.push(m)
    }
    // The auto-appended leave is itself now the pending change, so no other
    // conf change is proposed until it applies (etcd tracks pendingConfIndex for
    // the automatic transition too).
    self.pending_conf_index = self.core.last_log_index()
  }
}

///|
/// Whether any committed-but-unapplied entry is a configuration change (etcd's
/// `hasUnappliedConfChanges`). A server refuses to campaign while one is pending,
/// so it does not become leader under a membership it has not yet folded in.
fn RaftNode::has_unapplied_conf_changes(self : RaftNode) -> Bool {
  if self.core.last_applied >= self.core.commit_index {
    return false
  }
  let mut i = self.core.last_applied + 1
  while i <= self.core.commit_index {
    if self.core.entry_at(i) is Some(e) && e.is_conf_change() {
      return true
    }
    i = i + 1
  }
  false
}

///|
/// Whether a LeaveJoint conf-change entry is already present in the uncommitted
/// tail (so we should not append another).
fn RaftNode::has_pending_leave(self : RaftNode) -> Bool {
  // Start at the applied watermark, not the commit index: a LeaveJoint that is
  // committed but not yet applied is still "pending" and must not be re-appended.
  let mut i = self.conf_applied + 1
  while i <= self.core.last_log_index() {
    if self.core.entry_at(i) is Some(e) &&
      e.is_conf_change() &&
      ConfChangeV2::decode(e.command) is Some(v2) &&
      v2.is_leave() {
      return true
    }
    i = i + 1
  }
  false
}

///|
/// The current membership as a `ConfState`, to stamp into a snapshot so a
/// follower restoring from it rebuilds the same voter/learner sets (§7).
pub fn RaftNode::conf_state(self : RaftNode) -> ConfState {
  {
    voters: self.config.members.copy(),
    learners: self.config.learners.copy(),
    voters_outgoing: if self.config.joint {
      self.config.outgoing.copy()
    } else {
      []
    },
    learners_next: self.config.learners_next.copy(),
    auto_leave: self.config.auto_leave,
  }
}

///|
/// A read-only view of one follower's replication progress, surfaced for status
/// and monitoring (etcd's `tracker.Progress` as exposed through `Status` and
/// `WithProgress`). It is a copied value, so reading it never disturbs the
/// running protocol.
#derive(Eq)
pub(all) struct ProgressStatus {
  id : String
  match_index : UInt64
  next_index : UInt64
  state : ProgressState
  paused : Bool
  pending_snapshot : UInt64
  is_learner : Bool
  // Whether the follower has been heard from within the last election timeout
  // (etcd's `RecentActive`); an inactive follower is not sent entries.
  recent_active : Bool
  // Outstanding AppendEntries not yet acknowledged, and whether that window is
  // full (etcd's `Inflights.Count()` / `Full()`).
  inflight : Int32
  inflight_full : Bool
}

///|
fn progress_status_of(id : String, p : Progress) -> ProgressStatus {
  {
    id,
    match_index: p.match_index,
    next_index: p.next_index,
    state: p.state,
    paused: p.is_paused(),
    pending_snapshot: p.pending_snapshot,
    is_learner: p.is_learner,
    recent_active: p.is_active(),
    inflight: p.inflights.count(),
    inflight_full: p.inflights.full(),
  }
}

///|
/// The full status of the server (etcd's `Status`): the basic status, a snapshot
/// of every tracked follower's replication progress — including the leader's own
/// entry, fully caught up — and the current configuration as a `ConfState`.
pub(all) struct FullStatus {
  basic : RaftStatus
  progress : Array[ProgressStatus]
  config : ConfState
}

///|
/// A snapshot of every tracked follower's progress. On a leader this includes
/// the leader's own entry (caught up to its last index); a non-leader tracks no
/// progress and returns an empty view.
pub fn RaftNode::progress_status(self : RaftNode) -> Array[ProgressStatus] {
  let out : Array[ProgressStatus] = []
  // Every tracked peer, the leader itself included: its own progress advances
  // only when the self-addressed acknowledgement becomes durable, so reporting
  // it from the log tail would claim entries the leader has not persisted (etcd
  // reports `trk.Progress` verbatim).
  for id, p in self.progress {
    out.push(progress_status_of(id, p))
  }
  out
}

///|
/// One member's progress view, or `None` if it is not tracked. A leader also
/// answers for itself (etcd tracks the leader in its own progress map).
pub fn RaftNode::progress_of(self : RaftNode, id : String) -> ProgressStatus? {
  if id == self.id && self.core.role() == Leader {
    return Some({
      id,
      match_index: self.core.last_log_index(),
      next_index: self.core.last_log_index() + 1,
      state: Replicate,
      paused: false,
      pending_snapshot: 0,
      is_learner: false,
      recent_active: true,
      inflight: 0,
      inflight_full: false,
    })
  }
  self.progress.get(id).map(p => progress_status_of(id, p))
}

///|
/// Visit every tracked follower's progress (etcd's `WithProgress`). The visitor
/// must not retain the `Progress` beyond the call; it is handed a copied view.
pub fn RaftNode::with_progress(
  self : RaftNode,
  visit : (String, ProgressStatus) -> Unit,
) -> Unit {
  for entry in self.progress_status() {
    visit(entry.id, entry)
  }
}

///|
/// The full status of this server (etcd's `Status`): basic status + per-follower
/// progress + the current configuration.
pub fn RaftNode::full_status(self : RaftNode) -> FullStatus {
  {
    basic: self.status(),
    progress: self.progress_status(),
    config: self.conf_state(),
  }
}

///|
/// Bring the peer set and replication progress into line with the current
/// configuration after a change: add newcomers (with progress, if leading),
/// drop departed servers, abort a transfer to a removed target, and step down if
/// we ourselves are no longer part of the configuration (Raft §6).
fn RaftNode::reconcile_peers(self : RaftNode) -> Unit {
  let desired = self.config.nodes()
  self.peers.retain(fn(p) { desired.contains(p) })
  let stale : Array[String] = []
  for peer, _ in self.progress {
    if !desired.contains(peer) {
      stale.push(peer)
    }
  }
  for peer in stale {
    // A leader tells a departing server about the commit that removes it before
    // discarding its progress, so it does not stall on the pre-removal commit
    // index. Withheld only when `send_to` itself withholds (an inactive peer
    // behind the snapshot), matching etcd, which would not ship it a snapshot.
    if self.core.role() == Leader {
      if self.send_to(peer) is Some(m) {
        self.pending_farewell.push(m)
      }
    }
    self.progress.remove(peer)
  }
  for id in desired {
    if id != self.id {
      if !self.peers.contains(id) {
        self.peers.push(id)
      }
      if self.core.role() == Leader && !self.progress.contains(id) {
        // A server that just joined starts *optimistically* at the last index,
        // not past it: the leader assumes it has everything but the final entry
        // and probes with that one, so an empty follower rejects and is caught up
        // by the ordinary (snapshot) recovery path (etcd's `Changer`, which uses
        // `LastIndex` here).
        let p = Progress::new(
          self.core.last_log_index(),
          max_inflight=self.max_inflight,
          max_inflight_bytes=self.max_inflight_bytes,
        )
        // etcd's initProgress marks a newcomer recently active, so a check-quorum
        // leader that adds a voter is not immediately stepped down by the very
        // next quorum check for a member it has not yet had a chance to hear from.
        p.recent_active = true
        self.progress[id] = p
      }
      // Keep each progress's learner flag in step with the configuration.
      if self.progress.get(id) is Some(p) {
        p.is_learner = self.config.is_learner(id)
      }
    }
  }
  // Upstream iterates voters in ascending id order (`ProgressMap.Visit` sorts
  // before visiting), which fixes the order of broadcasts and vote requests.
  // Keeping `peers` sorted makes every loop over it reproduce that order.
  self.peers.sort()
  if self.lead_transferee is Some(t) && !self.config.contains(t) {
    self.lead_transferee = None
  }
  // etcd's `switchToConfig`: a leader that is removed (or demoted to a learner)
  // steps down only when `StepDownOnRemoval` is set. By default it stays leader
  // over a configuration it is no longer part of, until the survivors elect a
  // replacement — matching etcd, whose zero-valued Config does not step down.
  if self.core.role() == Leader &&
    self.step_down_on_removal &&
    (!self.config.contains(self.id) || self.config.is_learner(self.id)) {
    self.step_down()
  }
}

///|
pub extend ProgressStatus with Eq::{not_equal, equal}
