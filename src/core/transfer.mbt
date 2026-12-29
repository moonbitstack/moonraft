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
/// Make the responses that depend on durability wait for the advance boundary
/// (etcd's `msgsAfterAppend`, stepped by `Advance`). `RawNode` turns this on for
/// the server it drives.
pub fn RaftNode::enable_deferred_responses(self : RaftNode) -> Unit {
  self.defer_responses = true
}

///|
/// Hand over the responses that are waiting for durability and clear the queue
/// (etcd steps `msgsAfterAppend` on `Advance`).
pub fn RaftNode::take_deferred(self : RaftNode) -> Array[Message] {
  let out = self.deferred.copy()
  self.deferred.clear()
  out
}

///|
/// The responses waiting for durability, as a copy: what an async append
/// directive carries to the storage thread.
pub fn RaftNode::deferred_responses(self : RaftNode) -> Array[Message] {
  self.deferred.copy()
}

///|
/// Whether a response is waiting to be stepped once the current Ready is
/// durable, so the driver does not report the node idle while it is not.
pub fn RaftNode::has_deferred(self : RaftNode) -> Bool {
  !self.deferred.is_empty()
}

///|
/// Begin transferring leadership to `target` (Raft §3.10). If the target is
/// already caught up it is sent a TimeoutNow so it campaigns immediately;
/// otherwise it is first sent the entries it lacks and the caller retries the
/// transfer once it has caught up. A no-op on a non-leader or an unknown target.
pub fn RaftNode::transfer_leadership(
  self : RaftNode,
  target : String,
) -> Array[Message] {
  if self.core.role() != Leader {
    return []
  }
  // A learner can never be leader, so a transfer to one is ignored outright,
  // without disturbing any transfer already under way (etcd checks pr.IsLearner
  // first).
  if self.config.is_learner(target) {
    self.logger.log(
      Debug,
      "\{self.id} is learner. Ignored transferring leadership",
    )
    return []
  }
  // A transfer already in progress (§3.10): a repeat to the same target is
  // ignored (the handoff continues); a request naming a different target aborts
  // the old one before the new is considered (etcd's stepLeader).
  if self.lead_transferee is Some(last) {
    if last == target {
      self.logger.log(
        Info,
        "\{self.id} [term \{self.core.current_term()}] transfer leadership to \{target} is in progress, ignores request to same node \{target}",
      )
      return []
    }
    self.lead_transferee = None
    self.logger.log(
      Info,
      "\{self.id} [term \{self.core.current_term()}] abort previous transferring leadership to \{last}",
    )
  }
  // Transferring to ourselves is a no-op — but note it still aborts a pending
  // transfer above, which is how a leader cancels a handoff (etcd's
  // "already leader" branch runs after abortLeaderTransfer).
  if target == self.id {
    self.logger.log(
      Debug,
      "\{self.id} is already leader. Ignored transferring leadership to self",
    )
    return []
  }
  // An unknown / non-member target is a no-op.
  if !self.config.contains(target) {
    return []
  }
  self.logger.log(
    Info,
    "\{self.id} [term \{self.core.current_term()}] starts to transfer leadership to \{target}",
  )
  self.lead_transferee = Some(target)
  self.election_elapsed = 0
  // A voting member on a leader always has a progress entry (reconcile_peers
  // keeps the two in step), so index it directly.
  let p = self.progress[target]
  if p.match_index == self.core.last_log_index() {
    self.logger.log(
      Info,
      "\{self.id} sends MsgTimeoutNow to \{target} immediately as \{target} already has up-to-date log",
    )
    [Message::new(self.id, target, TimeoutNow(self.core.current_term()))]
  } else if self.send_to(target) is Some(m) {
    [m]
  } else {
    // The target is behind the compacted snapshot and has not been heard from,
    // so `send_to` withholds even the snapshot (D-snap-recentactive). Nothing is
    // sent; the transfer waits for the target to become active.
    []
  }
}

///|
/// Request that leadership move to `target` (etcd's TransferLeader). On a leader
/// this begins the handoff; on a follower the request is forwarded to the leader,
/// so a transfer may be initiated from any server. Routes through the same
/// `TransferLeader` message path a forwarded request takes.
pub fn RaftNode::request_transfer_leader(
  self : RaftNode,
  target : String,
) -> Array[Message] {
  self.step_transfer_leader(self.id, target)
}

///|
/// Forget the currently-recognised leader (etcd's MsgForgetLeader): a follower
/// clears its leader so it may grant (pre)votes at once instead of waiting out a
/// check-quorum lease, without moving its term or resetting its election timer.
/// Ignored under lease-based reads; a no-op on a candidate or leader.
pub fn RaftNode::forget_leader(self : RaftNode) -> Unit {
  self.step(Message::new(self.id, self.id, ForgetLeader)) |> ignore
}

///|
/// Build the AppendEntries or InstallSnapshot message for one follower, based on
/// its progress. If the entry the follower needs has been compacted away, a
/// snapshot is sent instead (Raft §7). Returns `None` when nothing should be
/// sent — currently only when a snapshot would be needed but the follower has
/// not been heard from this liveness window (etcd's `maybeSendSnapshot` refuses
/// to ship a snapshot to a `!RecentActive` follower, since it is probably gone
/// and the snapshot would be wasted bandwidth).
fn RaftNode::send_to(self : RaftNode, peer : String) -> Message? {
  self.send_to_if(peer, true)
}

///|
/// The workhorse behind `send_to`: `send_if_empty` mirrors etcd's
/// `maybeSendAppend(to, sendIfEmpty)`. A batch pump passes `false` so it never
/// emits a content-free MsgApp on top of the commit bump it already sent.
fn RaftNode::send_to_if(
  self : RaftNode,
  peer : String,
  send_if_empty : Bool,
) -> Message? {
  // A leader never sends an append to itself: it acknowledges its own entries
  // through `self_ack`. Reaching here with our own id means a response travelled
  // the self-addressed path, and sending would produce a message no transport can
  // deliver (etcd panics rather than send it).
  if peer == self.id {
    return None
  }
  let p = self.progress[peer]
  // A snapshot is already in flight: etcd's `IsPaused` is always true for
  // StateSnapshot, so no append (and no second snapshot) is sent until its ack
  // reconnects the follower.
  if p.state == Snapshot {
    return None
  }
  let prev = p.next_index - 1
  if prev < self.core.snapshot_index {
    // Witness nodes participate in elections and commit arbitration only;
    // never ship full business snapshots to a witness.
    if self.witnesses.get(peer) == Some(true) {
      self.logger.log(Debug, "skipping business snapshot for witness \{peer}")
      return None
    }
    if !p.is_active() {
      self.logger.log(
        Debug,
        "ignore sending snapshot to \{peer} since it is not recently active",
      )
      return None
    }
    // The snapshot that ships is the state the application has applied, which is
    // at or ahead of the compaction point: a server that has applied past its
    // last compaction still holds a snapshot of that state (etcd keeps the two
    // apart — `raftLog.snapshot()` returns the storage's, whose index is the
    // applied one, while `firstIndex()` follows the compaction).
    let snap_index = if self.core.last_applied > self.core.snapshot_index {
      self.core.last_applied
    } else {
      self.core.snapshot_index
    }
    let snap_term = self.core.term_at(snap_index)
    // Report the snapshot before the progress moves into `StateSnapshot`, then
    // report the pause it causes (etcd logs both, in that order).
    self.logger.log(
      Debug,
      "\{self.id} [firstindex: \{self.core.snapshot_index + 1}, commit: \{self.core.commit_index}] sent snapshot[index: \{snap_index}, term: \{snap_term}] to \{peer} [\{progress_text(p)}]",
    )
    p.become_snapshot(snap_index)
    self.logger.log(
      Debug,
      "\{self.id} paused sending replication messages to \{peer} [\{progress_text(p)}]",
    )
    let snap : Snapshot = {
      last_index: snap_index,
      last_term: snap_term,
      data: b"",
      // Stamp the current membership so the follower rebuilds it on install.
      conf_state: self.conf_state(),
    }
    return Some(
      Message::new(
        self.id,
        peer,
        Snapshot(
          InstallSnapshotArgs::whole(self.core.current_term(), self.id, snap),
        ),
      ),
    )
  }
  // A streaming follower whose in-flight window is full is sent a content-free
  // probe (no new entries, no window slot consumed), rather than more entries it
  // has no room to track — matching etcd's ShouldSendMsgApp (§5.3 flow control).
  let entries = if p.state == Replicate && p.inflights.full() {
    []
  } else {
    // Cap the batch by encoded byte size alone (etcd's MaxSizePerMsg), matching
    // `sendAppend`'s `entries(pr.Next, r.maxMsgSize)` (raft.go:640); limit_size
    // always keeps at least one entry.
    limit_size(self.core.entries_after(prev)[:], self.max_msg_bytes)
  }
  let has = !entries.is_empty()
  // etcd's `maybeSendAppend`: an empty batch is dropped unless the caller asked
  // for a content-free message to carry the commit index.
  if !has && !send_if_empty {
    return None
  }
  let last = if has { entries[entries.length() - 1].index } else { prev }
  // Total payload bytes in this batch, for the in-flight byte budget
  // (etcd's payloadsSize). Inert unless MaxInflightBytes is set.
  let mut ents_size = 0UL
  for e in entries {
    ents_size = ents_size + payload_size(e)
  }
  // Advance the flow controller: stream (consume a window slot) or pause a probe.
  p.sent_entries(last, has, bytes=ents_size)
  // Record the commit index just put in flight to this follower, so a later
  // eager commit-only send can be skipped when it would tell the follower
  // nothing new (etcd's SentCommit / CanBumpCommit optimization).
  p.note_commit_sent(self.core.commit_index)
  Some(
    Message::new(
      self.id,
      peer,
      Append({
        term: self.core.current_term(),
        leader_id: self.id,
        prev_log_index: prev,
        prev_log_term: self.core.term_at(prev),
        entries,
        leader_commit: self.core.commit_index,
      }),
    ),
  )
}

///|
/// A follower's progress in etcd's `Progress.String` shape:
/// `StateReplicate match=11 next=15 [learner] [paused] [pendingSnap=n]
/// [inactive] [inflight=n[full]]`.
fn progress_text(p : Progress) -> String {
  let buf = StringBuilder()
  let state = match p.state {
    Probe => "StateProbe"
    Replicate => "StateReplicate"
    Snapshot => "StateSnapshot"
  }
  buf.write_string("\{state} match=\{p.match_index} next=\{p.next_index}")
  if p.is_learner {
    buf.write_string(" learner")
  }
  // `is_paused` follows etcd's `MsgAppFlowPaused`; also surface a full in-flight
  // window, which reads as paused to an operator even before the next send.
  if p.is_paused() || p.inflights.full() {
    buf.write_string(" paused")
  }
  if p.pending_snapshot > 0UL {
    buf.write_string(" pendingSnap=\{p.pending_snapshot}")
  }
  if !p.is_active() {
    buf.write_string(" inactive")
  }
  let n = p.inflights.count()
  if n > 0 {
    buf.write_string(" inflight=\{n}")
    if p.inflights.full() {
      buf.write_string("[full]")
    }
  }
  buf.to_string()
}

///|
/// Register `id` as a voting-only witness member (receives votes/heartbeats and
/// log metadata, never full business snapshots).
pub fn RaftNode::add_witness(self : RaftNode, id : String) -> Unit {
  self.witnesses[id] = true
}

///|
/// Remove witness status from `id`.
pub fn RaftNode::remove_witness(self : RaftNode, id : String) -> Unit {
  self.witnesses.remove(id)
}

///|
/// Whether `id` is currently marked as a voting-only witness member.
pub fn RaftNode::is_witness(self : RaftNode, id : String) -> Bool {
  self.witnesses.get(id) == Some(true)
}

///|
/// Sorted list of all voting-only witness node ids.
pub fn RaftNode::witnesses(self : RaftNode) -> Array[String] {
  let out : Array[String] = []
  for id, ok in self.witnesses {
    if ok {
      out.push(id)
    }
  }
  out.sort()
  out
}
