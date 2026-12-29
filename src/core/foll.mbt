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

///|
/// Recognise `lead` as the leader at `term` and defer our own election: a
/// follower keeps its role, while a candidate or pre-candidate steps down and
/// says so (`becomeFollower` logs once, and only when the role actually moves).
fn RaftNode::adopt_leader(
  self : RaftNode,
  term : UInt64,
  lead : String,
) -> Unit {
  if self.core.role() != Follower {
    self.become_follower(term)
  } else if self.in_pre_campaign {
    // A pre-candidate models as a follower with this flag set; hearing from a
    // leader returns it to a plain follower, and etcd logs that transition out
    // of StatePreCandidate.
    self.logger.log(
      Info,
      "\{self.id} became follower at term \{self.core.current_term()}",
    )
  }
  self.leader_id = Some(lead)
  self.election_elapsed = 0
  self.in_pre_campaign = false
}

///|
fn RaftNode::handle_append(
  self : RaftNode,
  from : String,
  args : AppendEntriesArgs,
) -> Array[Message] {
  let reply = self.core.handle_append_entries(args)
  if !reply.success && reply.term == args.term {
    // Our log does not match at the anchor. Upstream names the term we hold
    // there (zero when the index is past our log) beside the leader's, which is
    // what makes a divergent tail diagnosable from one line.
    self.logger.log(
      Debug,
      "\{self.id} [logterm: \{self.core.term_at(args.prev_log_index)}, index: \{args.prev_log_index}] rejected MsgApp [logterm: \{args.prev_log_term}, index: \{args.prev_log_index}] from \{args.leader_id}",
    )
  }
  // reply.term == args.term means we did not reject for being ahead: the sender
  // is a legitimate current leader, so recognise it and defer our election.
  if reply.term == args.term {
    // A current leader talking to us: recognise it, and step down if we were
    // campaigning — a candidate that hears from a leader at its own term yields
    // to it (etcd's `stepCandidate`, which calls becomeFollower for MsgApp).
    self.adopt_leader(args.term, args.leader_id)
  }
  // A follower folds committed configuration changes into its own view of the
  // membership as its commit index advances, so every server shares one config.
  self.apply_committed_conf()
  [Message::new(self.id, from, AppendResp(reply))]
}

///|
/// Handle a heartbeat from the current leader (Raft §5.2): recognise the leader,
/// defer our election, advance our commit index toward the leader's, and reply.
fn RaftNode::handle_heartbeat(
  self : RaftNode,
  from : String,
  args : HeartbeatArgs,
) -> Array[Message] {
  if args.term >= self.core.current_term() {
    self.adopt_leader(args.term, args.leader_id)
    // Commit only up to what we actually hold; the leader already caps `commit`.
    let upto = if args.commit < self.core.last_log_index() {
      args.commit
    } else {
      self.core.last_log_index()
    }
    self.core.advance_commit(upto)
    self.apply_committed_conf()
  }
  [
    Message::new(
      self.id,
      from,
      HeartbeatResp({ term: self.core.current_term(), context: args.context, }),
    ),
  ]
}

///|
/// Report the outcome of a snapshot the leader shipped (etcd's ReportSnapshot /
/// MsgSnapStatus). A failure discards the pending snapshot; either way the
/// follower leaves the Snapshot state and is probed, paused until its next
/// AppendEntries response confirms where it now stands.
pub fn RaftNode::report_snapshot(
  self : RaftNode,
  id : String,
  reject : Bool,
) -> Unit {
  guard self.core.role() == Leader else { return }
  if self.progress.get(id) is Some(p) && p.state == Snapshot {
    if reject {
      p.pending_snapshot = 0
    }
    p.become_probe()
    p.msg_app_flow_paused = true
  }
}

///|
/// Report that a follower is unreachable (etcd's ReportUnreachable). A streaming
/// follower drops back to probing so the leader stops optimistically advancing
/// into messages that are being lost.
pub fn RaftNode::report_unreachable(self : RaftNode, id : String) -> Unit {
  guard self.core.role() == Leader else { return }
  match self.progress.get(id) {
    Some(p) => {
      // Optimistic replication assumes the follower is keeping up; a report that
      // it is unreachable means the in-flight appends are probably lost, so fall
      // back to probing one entry at a time (etcd's MsgUnreachable handling).
      if p.state == Replicate {
        p.become_probe()
      }
      self.logger.log(
        Debug,
        "\{self.id} failed to send message to \{id} because it is unreachable [\{progress_text(p)}]",
      )
    }
    None => ()
  }
}

///|

///|
/// Whether `id` appears in none of a `ConfState`'s membership sets (voters,
/// learners, or the outgoing voters of a joint config). etcd checks these three;
/// `learners_next` need not be checked because such a peer is also in
/// `voters_outgoing` (raft.go:1888).
fn not_in_conf_state(cs : ConfState, id : String) -> Bool {
  !cs.voters.contains(id) &&
  !cs.learners.contains(id) &&
  !cs.voters_outgoing.contains(id)
}

///|
fn RaftNode::handle_snapshot(
  self : RaftNode,
  from : String,
  args : InstallSnapshotArgs,
) -> Array[Message] {
  // Defense-in-depth (etcd's `restore`, raft.go:1901): refuse a snapshot whose
  // recorded configuration does not list us at all — installing it would drop us
  // from every membership set and leave the progress tracker assuming we are
  // present. This should never happen for a correct leader, so it is only a
  // guard: the term/leader were already adopted in `step` before dispatch. A
  // refusal answers like any failed restore — an `AppendResp` at our commit
  // index (etcd's `handleSnapshot` false branch, raft.go:1852).
  if !args.conf_state.is_empty() && not_in_conf_state(args.conf_state, self.id) {
    return [self.snapshot_ack(from, self.core.commit_index)]
  }
  // Multi-chunk snapshot continuation: accumulate non-final chunks by offset
  // and assemble once `done == true` arrives.
  let effective_args = if !args.done {
    if self.snap_chunk_index != args.last_index {
      self.snap_chunks.clear()
      self.snap_chunk_index = args.last_index
    }
    self.snap_chunks[args.offset] = args.data
    return [self.snapshot_ack(from, self.core.commit_index)]
  } else if args.offset > 0UL &&
    self.snap_chunk_index == args.last_index &&
    !self.snap_chunks.is_empty() {
    self.snap_chunks[args.offset] = args.data
    let offsets : Array[UInt64] = []
    for k, _ in self.snap_chunks {
      offsets.push(k)
    }
    offsets.sort()
    let combined : Array[Byte] = []
    for off in offsets {
      for b in self.snap_chunks[off] {
        combined.push(b)
      }
    }
    self.snap_chunks.clear()
    self.snap_chunk_index = 0UL
    InstallSnapshotArgs::{
      term: args.term,
      leader_id: args.leader_id,
      last_index: args.last_index,
      last_term: args.last_term,
      offset: 0UL,
      data: Bytes::from_array(combined),
      done: true,
      conf_state: args.conf_state,
    }
  } else {
    args
  }
  // The pre-install log state, as etcd's `raftLog.String()` prints it. It is
  // captured before the install and reported with the restore, because that is
  // the shape of upstream's line: the log that is about to be replaced.
  let log_before = "committed=\{self.core.commit_index}, applied=\{self.core.last_applied}, applying=\{self.core.last_applied}, unstable.offset=\{self.core.last_log_index() + 1}, unstable.offsetInProgress=\{self.core.last_log_index() + 1}, len(unstable.Entries)=0"
  let before = self.core.snapshot_index
  let reply = self.core.handle_install_snapshot(effective_args)
  if reply.term == args.term {
    // A current leader talking to us: recognise it, and step down if we were
    // campaigning — a candidate that hears from a leader at its own term yields
    // to it (etcd's `stepCandidate`, which calls becomeFollower for MsgApp).
    self.adopt_leader(args.term, args.leader_id)
  }
  // If the snapshot was actually installed (its baseline advanced ours) and it
  // records a configuration, rebuild the live membership from it (§7) — so a
  // follower does not silently lose its voter/learner sets on restore.
  let installed = self.core.snapshot_index > before
  if installed {
    self.logger.log(
      Info,
      "log [\{log_before}] starts to restore snapshot [index: \{args.last_index}, term: \{args.last_term}]",
    )
    if !args.conf_state.is_empty() {
      self.restore_conf_state(args.conf_state)
    }
    // Restoring discards the log and adopts the snapshot's configuration, so the
    // membership is announced exactly as any other switch is.
    self.logger.log(
      Info,
      "\{self.id} switched to configuration \{self.config.describe()}",
    )
    self.logger.log(
      Info,
      "\{self.id} [commit: \{self.core.commit_index}, lastindex: \{self.core.last_log_index()}, lastterm: \{self.core.term_at(self.core.last_log_index())}] restored snapshot [index: \{args.last_index}, term: \{args.last_term}]",
    )
    self.logger.log(
      Info,
      "\{self.id} [commit: \{self.core.commit_index}] restored snapshot [index: \{args.last_index}, term: \{args.last_term}]",
    )
  }
  // Answer with an `AppendResp`, as etcd's `handleSnapshot` answers `MsgSnap`
  // with `MsgAppResp` (raft.go:1848/1852): the follower's last index once the
  // snapshot took, or its commit index when the snapshot was stale and left the
  // log untouched. The leader's ordinary append-response handler then folds this
  // into the follower's progress, aborting the pending snapshot on success.
  let index = if installed {
    self.core.last_log_index()
  } else {
    self.core.commit_index
  }
  [self.snapshot_ack(from, index)]
}

///|
/// The follower's answer to an InstallSnapshot: a non-rejecting `AppendResp` at
/// `index`, the shape etcd gives `handleSnapshot`'s `MsgAppResp` reply. Carrying
/// the real index (rather than a bare term) lets the leader learn where the
/// follower now stands and resume replication through the shared append path.
fn RaftNode::snapshot_ack(
  self : RaftNode,
  from : String,
  index : UInt64,
) -> Message {
  Message::new(
    self.id,
    from,
    AppendResp({
      term: self.core.current_term(),
      success: true,
      match_index: index,
      conflict_index: 0,
      conflict_term: 0,
      reject_index: 0,
    }),
  )
}
