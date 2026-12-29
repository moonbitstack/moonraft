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
/// Step a client proposal (etcd's MsgProp). On a leader the carried entries are
/// appended under the current term and replicated. On a follower the proposal is
/// forwarded to the known leader — preserving the original requester as `from` so
/// a chain of forwards still points back to the origin — unless forwarding is
/// disabled or no leader is known, in which case it is dropped (etcd's
/// ErrProposalDropped). A candidate has no leader to forward to and drops it.
fn RaftNode::step_propose(
  self : RaftNode,
  from : String,
  entries : Array[Entry],
) -> Array[Message] {
  self.last_propose_dropped = false
  match self.core.role() {
    Leader => {
      // A leader no longer in the configuration (removed while leading without
      // stepping down) has no self progress and drops proposals (etcd:
      // `Progress[r.id] == nil`).
      if self.progress.get(self.id) is None {
        self.last_propose_dropped = true
        return []
      }
      // A leader handing off leadership stops accepting proposals so the transfer
      // target can catch up to a fixed log (§3.10).
      if self.lead_transferee is Some(t) {
        self.logger.log(
          Debug,
          "\{self.id} [term \{self.core.current_term()}] transfer leadership to \{t} is in progress; dropping proposal",
        )
        self.last_propose_dropped = true
        return []
      }
      let mut total = 0UL
      for e in entries {
        total = total + e.command.length().to_uint64()
      }
      // Drop the batch if it would push the uncommitted tail over its quota
      // (etcd's ErrProposalDropped), unless the tail is currently empty.
      if !self.increase_uncommitted_size(total) {
        self.last_propose_dropped = true
        return []
      }
      for e in entries {
        if e.is_conf_change() {
          let is_leave = match ConfChangeV2::decode(e.command) {
            Some(v2) => v2.is_leave()
            None => false
          }
          let reason = self.conf_change_refusal(is_leave)
          if reason != "" {
            // A refused change is announced with the reason, because the client's
            // proposal silently turns into a no-op entry and the log line is the
            // only place that says why (etcd's `stepLeader` MsgProp).
            let what = match ConfChangeV2::decode(e.command) {
              Some(v2) => v2.describe()
              None =>
                match ConfChange::decode(e.command) {
                  Some(cc) => cc.describe_proto()
                  None => ""
                }
            }
            self.logger.log(
              Info,
              "\{self.id} ignoring conf change \{what} at config \{self.config.describe()}: \{reason}",
            )
            // etcd replaces a refused conf change with an empty Normal entry: the
            // log position is still consumed but no membership change is applied.
            self.core.append(self.core.current_term(), b"") |> ignore
          } else {
            self.core.append_conf(self.core.current_term(), e.command) |> ignore
            self.pending_conf_index = self.core.last_log_index()
          }
        } else {
          self.core.append(self.core.current_term(), e.command) |> ignore
        }
      }
      // Self-ack the appended tail before committing, as etcd's leader self-acks
      // its own writes (it sends no MsgApp to itself); the leader's own progress
      // must reflect its stored log for `maybe_commit` to count it.
      self.self_ack()
      self.maybe_commit() |> ignore
      self.bcast_append()
    }
    // A (pre-)candidate has no leader to forward to and drops the proposal
    // (etcd's stepCandidate). PreCandidate is unreachable via `core.role()` —
    // the core stays a follower during pre-vote — but the arm keeps the match
    // exhaustive and mirrors candidate behaviour.
    Candidate | PreCandidate => {
      self.last_propose_dropped = true
      []
    }
    Follower =>
      match self.leader_id {
        Some(lead) =>
          if self.no_forward {
            self.logger.log(
              Info,
              "\{self.id} not forwarding to leader \{lead} at term \{self.core.current_term()}; dropping proposal",
            )
            self.last_propose_dropped = true
            []
          } else {
            [Message::new(from, lead, Propose(entries))]
          }
        None => {
          self.logger.log(
            Info,
            "\{self.id} no leader at term \{self.core.current_term()}; dropping proposal",
          )
          self.last_propose_dropped = true
          []
        }
      }
  }
}

///|
/// Step a linearizable-read request (etcd's MsgReadIndex). A leader serves it
/// (locally, or by answering a remote requester once its leadership is confirmed
/// for the read). A follower forwards it to the leader, preserving the origin as
/// `from` so the answer routes back to the requester; with no known leader it is
/// dropped.
fn RaftNode::step_read_index(
  self : RaftNode,
  from : String,
  ctx : Bytes,
) -> Array[Message] {
  if self.core.role() == Leader {
    return self.lead_read_index(from, ctx)
  }
  match self.leader_id {
    Some(lead) => [Message::new(from, lead, ReadIndex(ctx))]
    None => []
  }
}

///|
/// A follower records the read index the leader confirmed (etcd appends it to
/// readStates), so a caller waiting on `take_read_states` observes the index the
/// state machine must reach before answering the read.
fn RaftNode::handle_read_index_resp(
  self : RaftNode,
  reply : ReadIndexResp,
) -> Array[Message] {
  self.read_only.ready.push({ index: reply.index, request_ctx: reply.context, })
  []
}

///|
/// Step a leadership-transfer request (etcd's MsgTransferLeader). On a leader it
/// begins the handoff to `target`; on a follower it is forwarded to the leader so
/// a transfer may be requested from any server.
fn RaftNode::step_transfer_leader(
  self : RaftNode,
  from : String,
  target : String,
) -> Array[Message] {
  if self.core.role() == Leader {
    self.logger.log(
      Info,
      "\{self.id} [term \{self.core.current_term()}] starts to transfer leadership to \{target}",
    )
    return self.transfer_leadership(target)
  }
  match self.leader_id {
    Some(lead) => [Message::new(from, lead, TransferLeader(target))]
    None => []
  }
}

///|
/// Step a forget-leader request (etcd's MsgForgetLeader): a follower drops its
/// recognised leader without moving its term or resetting its election timer, so
/// a follower stuck behind a partition can re-enable (pre)votes at once rather
/// than waiting out a full election timeout. Ignored under lease-based reads,
/// where forgetting the leader would undermine the lease that reads depend on
/// (etcd rejects MsgForgetLeader when ReadOnlyLeaseBased). A candidate or leader,
/// which recognises no current leader anyway, is a no-op.
fn RaftNode::step_forget_leader(self : RaftNode) -> Array[Message] {
  if !self.read_only.safe {
    return []
  }
  if self.core.role() == Follower {
    if self.leader_id is Some(lead) {
      self.logger.log(
        Info,
        "\{self.id} forgetting leader \{lead} at term \{self.core.current_term()}",
      )
    }
    self.leader_id = None
  }
  []
}

///|
/// Handle a heartbeat acknowledgement (Raft §5.2). It is pure liveness — no log
/// index — so it marks the follower active (for check-quorum and lease reads)
/// and resumes replication: a follower still behind is sent the entries it
/// lacks, or a content-free probe when its in-flight window is full.
fn RaftNode::handle_heartbeat_resp(
  self : RaftNode,
  from : String,
  reply : HeartbeatReply,
) -> Array[Message] {
  guard self.core.role() == Leader else { return [] }
  let out : Array[Message] = []
  // ReadOnlySafe: an ack echoing a read-index context counts toward confirming
  // the leader still commands a quorum for that read (§6.4). A confirmed read is
  // delivered to its originator — recorded locally, or answered to the follower
  // that forwarded it with a ReadIndexResp.
  if !reply.context.is_empty() {
    self.read_only.recv_ack(from, reply.context)
    for req in self.read_only.maybe_advance(self.config) {
      for m in self.deliver_read(req) {
        out.push(m)
      }
    }
  }
  match self.progress.get(from) {
    None => out
    Some(p) => {
      p.mark_active()
      // A heartbeat response clears the flow throttle (etcd), so one more
      // message goes out to a follower that is still behind.
      p.unpause()
      // The follower was just marked active and unpaused, so `send_to` yields a
      // message. etcd sends one when the follower is behind OR is being probed —
      // the latter is how a caught-up prober learns its ack and moves back to
      // streaming (`heartbeat_resp_recovers_from_probing`).
      if p.match_index < self.core.last_log_index() || p.state == Probe {
        if self.send_to(from) is Some(m) {
          out.push(m)
        }
      }
      out
    }
  }
}

///|
fn RaftNode::handle_append_resp(
  self : RaftNode,
  from : String,
  reply : AppendEntriesReply,
) -> Array[Message] {
  if self.core.role() != Leader {
    return []
  }
  // No higher-term guard here: `step` classifies the term first and
  // `adopt_higher_term` steps a leader down before dispatch, so this handler
  // only ever runs at the aligned term (a stale reply is dropped in `on_stale`).
  match self.progress.get(from) {
    None => []
    Some(p) => {
      p.mark_active()
      if reply.success {
        let updated = p.maybe_update(reply.match_index)
        // etcd also repairs a prober that acks exactly its current match without
        // advancing: the ack proves the probe landed, so it may stream again
        // (`raft.go` stepLeader: `pr.Match == m.Index && pr.State == StateProbe`).
        let probe_repair = p.match_index == reply.match_index &&
          p.state == Probe
        if !(updated || probe_repair) {
          return []
        }
        // A first ack promotes a prober to streaming; a streaming follower just
        // releases the acknowledged slots of its in-flight window.
        match p.state {
          Probe => p.become_replicate()
          Replicate => p.free_le(reply.match_index)
          // A snapshotting follower whose ack reconnects it to the leader's log
          // (its match is at or past the snapshot baseline) resumes streaming,
          // aborting the pending snapshot (etcd's StateSnapshot recovery).
          Snapshot =>
            if p.match_index >= self.core.snapshot_index {
              self.logger.log(
                Debug,
                "\{self.id} recovered from needing snapshot, resumed sending replication messages to \{from} [\{progress_text(p)}]",
              )
              p.become_probe()
              p.become_replicate()
            }
        }
        let out : Array[Message] = []
        if self.maybe_commit() {
          // The commit index advanced into the current term, so it is now safe
          // to answer any read-index requests that were waiting for it (etcd
          // releases pending reads here before broadcasting).
          for m in self.release_pending_read_index() {
            out.push(m)
          }
          // A new commit: tell every follower, which also carries entries to
          // any that are behind.
          for m in self.bcast_append() {
            out.push(m)
          }
        } else if from != self.id &&
          !p.is_paused() &&
          p.can_bump_commit(self.core.commit_index) {
          // No new commit from this ack, but the follower may be missing the
          // latest commit index. etcd sends one content-free append to bump it
          // (`CanBumpCommit`), then falls through to the batch pump below.
          if self.send_to(from) is Some(m) {
            out.push(m)
          }
        }
        // etcd pumps further size-limited batches with `sendIfEmpty=false` (and
        // no send at all while paused), so a freed in-flight window can ship
        // several MsgApps at once but never an empty one on top of the bump.
        if from != self.id && !p.is_paused() {
          while self.send_to_if(from, false) is Some(m) {
            out.push(m)
          }
        }
        // A leadership-transfer target that has now caught up to the leader's
        // last index is told to time out and campaign at once (§3.10).
        if self.lead_transferee == Some(from) &&
          p.match_index == self.core.last_log_index() {
          out.push(
            Message::new(self.id, from, TimeoutNow(self.core.current_term())),
          )
        }
        out
      } else {
        // Back off. The follower's hint is refined against the leader's own log
        // (two-sided findConflictByTerm): if it reported the term at its
        // conflict point, jump to the last leader index whose term does not
        // exceed it, skipping a whole run of superseded entries in one retry.
        // `rejected` is the probe point the follower echoed back (etcd's
        // `m.GetIndex()`, raft.go:1512), not a value re-derived from `next_index`:
        // feeding the carried index lets `maybe_decr_to`'s staleness guard
        // (`next_index - 1 != rejected`) discard a reordered reject for an entry
        // no longer in flight instead of driving a spurious back-off.
        // Name the hint the follower gave before refining it (etcd logs this at
        // the top of the rejection branch, so the raw hint and the position it
        // was for are both visible).
        self.logger.log(
          Debug,
          "\{self.id} received MsgAppResp(rejected, hint: (index \{reply.conflict_index}, term \{reply.conflict_term})) from \{from} for index \{reply.reject_index}",
        )
        let rejected = reply.reject_index
        let next_probe = if reply.conflict_term > 0 {
          let (idx, _) = self.core.find_conflict_by_term(
            reply.conflict_index,
            reply.conflict_term,
          )
          idx
        } else {
          reply.conflict_index
        }
        if p.maybe_decr_to(rejected, next_probe) {
          self.logger.log(
            Debug,
            "\{self.id} decreased progress of \{from} to [\{progress_text(p)}]",
          )
          if p.state == Replicate {
            p.become_probe()
          }
          // The follower was just marked active, so `send_to` yields the retry.
          let out : Array[Message] = []
          if self.send_to(from) is Some(m) {
            out.push(m)
          }
          out
        } else {
          []
        }
      }
    }
  }
}
