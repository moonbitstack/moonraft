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
/// Advance the logical clock by one tick, returning the messages to send. A
/// leader beats every `heartbeat_timeout` ticks; a follower or candidate that
/// reaches its randomized election timeout starts a new campaign.
pub fn RaftNode::tick(self : RaftNode) -> Array[Message] {
  if self.core.role() == Leader {
    self.heartbeat_elapsed = self.heartbeat_elapsed + 1
    self.election_elapsed = self.election_elapsed + 1
    let out : Array[Message] = []
    // Once per election timeout, close the liveness window. With check-quorum
    // on, a leader that has not heard from a majority in that window steps down
    // so a partitioned-away leader cannot linger (etcd's CheckQuorum, §6.4).
    if self.election_elapsed >= self.election_timeout {
      self.election_elapsed = 0
      // A leadership transfer that has not completed within an election timeout
      // is abandoned, so proposals are not blocked indefinitely (§3.10).
      self.lead_transferee = None
      if self.check_quorum && !self.quorum_active() {
        self.logger.log(
          Warning,
          "\{self.id} stepped down to follower since quorum is not active",
        )
        self.step_down()
        return []
      }
      self.reset_recent_active()
    }
    if self.heartbeat_elapsed >= self.heartbeat_timeout {
      self.heartbeat_elapsed = 0
      for m in self.bcast_heartbeat() {
        out.push(m)
      }
    }
    return out
  }
  self.election_elapsed = self.election_elapsed + 1
  if self.election_elapsed >= self.randomized_election_timeout {
    return self.campaign()
  }
  []
}

///|
/// Turn on check-quorum and lease reads for this server.
pub fn RaftNode::enable_check_quorum(self : RaftNode) -> Unit {
  self.check_quorum = true
}

///|
/// Enable or disable the pre-vote probe at runtime (etcd sets `r.preVote`
/// directly). A mixed-version rolling restart flips replicas one at a time, so a
/// cluster momentarily runs some nodes with pre-vote and some without.
pub fn RaftNode::set_pre_vote(self : RaftNode, on : Bool) -> Unit {
  self.pre_vote = on
}

///|
/// Pin this server's randomized election timeout, as etcd's test helper
/// `SetRandomizedElectionTimeout` does. A run that has to be reproducible needs
/// the timeout to be a number the test chose, not one the election PRNG drew;
/// the node draws a fresh one on its next state change, so a caller that wants
/// it held sets it immediately before the ticks it means to control.
pub fn RaftNode::set_randomized_election_timeout(
  self : RaftNode,
  ticks : Int32,
) -> Unit {
  self.randomized_election_timeout = ticks
}

///|
/// Stand down to follower in the current term, e.g. on losing quorum contact.
/// This is etcd's `becomeFollower`, so it announces the transition like every
/// other state change does.
fn RaftNode::step_down(self : RaftNode) -> Unit {
  self.become_follower(self.core.current_term())
}

///|
/// Start a campaign. With pre-vote enabled the node first runs a pre-vote round
/// under a hypothetical next term without touching its own term or vote, so a
/// partitioned node cannot force real elections and inflate terms (Raft §9.6,
/// pre-vote). Winning the pre-vote — or pre-vote being disabled — starts the
/// real election.
pub fn RaftNode::campaign(self : RaftNode) -> Array[Message] {
  // A leader ignores a fresh campaign (etcd's `hup`: "already leader"): it must
  // not step itself down to candidate and inflate the term.
  if self.core.role() == Leader {
    self.logger.log(Debug, "\{self.id} ignoring MsgHup because already leader")
    return []
  }
  // Only a promotable voter may stand for election; a learner or a node no
  // longer in the configuration never campaigns (§4.2.1, promotable).
  if !self.promotable() {
    self.logger.log(Warning, "\{self.id} is unpromotable and can not campaign")
    return []
  }
  // Do not campaign while a committed configuration change is still unapplied:
  // electing a leader under a stale view of the membership could split the
  // quorum (etcd's `hup`/`hasUnappliedConfChanges`, raft.go:983).
  if self.has_unapplied_conf_changes() {
    self.logger.log(
      Warning,
      "\{self.id} cannot campaign at term \{self.core.current_term()} since there are still pending configuration changes to apply",
    )
    return []
  }
  self.logger.log(
    Info,
    "\{self.id} is starting a new election at term \{self.core.current_term()}",
  )
  self.reset_timeout()
  if self.pre_vote {
    self.start_pre_campaign()
  } else {
    self.start_real_campaign()
  }
}

///|
fn RaftNode::start_pre_campaign(self : RaftNode) -> Array[Message] {
  // Genuinely enter the PreCandidate state (etcd's becomePreCandidate) — the
  // core changes role without adopting the hypothetical term. `in_pre_campaign`
  // stays as the pre-vote bookkeeping flag, kept in step with the role.
  self.core.become_pre_candidate()
  self.logger.log(
    Info,
    "\{self.id} became pre-candidate at term \{self.core.current_term()}",
  )
  self.leader_id = None
  self.in_pre_campaign = true
  self.votes.clear()
  if !self.defer_responses {
    self.votes[self.id] = true
  }
  let out : Array[Message] = []
  let args : RequestVoteArgs = {
    term: self.core.current_term() + 1,
    candidate_id: self.id,
    last_log_index: self.core.last_log_index(),
    last_log_term: self.core.last_log_term(),
  }
  for p in self.vote_peers() {
    self.logger.log(
      Info,
      "\{self.id} [logterm: \{args.last_log_term}, index: \{args.last_log_index}] sent MsgPreVote request to \{p} at term \{self.core.current_term()}",
    )
    out.push(Message::new(self.id, p, PreVote(args)))
  }
  if self.defer_responses {
    // The candidate votes for itself, but the vote only counts once it is
    // durable: the acknowledgement waits for the advance boundary (etcd's
    // msgsAfterAppend), so a single-node cluster becomes a candidate now and a
    // leader then.
    self.deferred.push(
      Message::new(
        self.id,
        self.id,
        PreVoteResp({ term: args.term, vote_granted: true, }),
      ),
    )
  } else if self.config.has_majority(self.granted()) {
    // No durability boundary to wait for: a single-node cluster wins its own
    // pre-vote inside the call.
    return self.start_real_campaign()
  }
  out
}

///|
/// The peers a campaign solicits: voters only (a learner never votes), excluding
/// ourselves (the self-vote is a response, not a request), in ascending id order
/// as etcd's sorted `trk.Voters.IDs()` produces.
fn RaftNode::vote_peers(self : RaftNode) -> Array[String] {
  let out : Array[String] = []
  for v in self.config.voters() {
    if v != self.id {
      out.push(v)
    }
  }
  out.sort()
  out
}

///|
fn RaftNode::start_real_campaign(
  self : RaftNode,
  force~ : Bool = false,
) -> Array[Message] {
  self.in_pre_campaign = false
  self.core.become_candidate()
  self.logger.log(
    Info,
    "\{self.id} became candidate at term \{self.core.current_term()}",
  )
  self.leader_id = None
  self.votes.clear()
  if !self.defer_responses {
    self.votes[self.id] = true
  }
  let out : Array[Message] = []
  // A leadership-transfer campaign marks its votes forced so a follower still
  // leased to the outgoing leader grants them, letting the handover complete
  // instead of stalling out a full election timeout (§3.10).
  let args = self.core.request_vote_args()
  for p in self.vote_peers() {
    self.logger.log(
      Info,
      "\{self.id} [logterm: \{args.last_log_term}, index: \{args.last_log_index}] sent MsgVote request to \{p} at term \{self.core.current_term()}",
    )
    out.push(Message::new(self.id, p, Vote(args), force~))
  }
  if self.defer_responses {
    self.deferred.push(
      Message::new(
        self.id,
        self.id,
        VoteResp({ term: self.core.current_term(), vote_granted: true, }),
      ),
    )
  } else if self.config.has_majority(self.granted()) {
    // No durability boundary to wait for: winning with only our own vote means
    // there are no peers, so the campaign returns the (empty) append round.
    self.become_leader()
    return self.bcast_append()
  }
  out
}

///|
/// Acknowledge the leader's own freshly-appended entries. The leader sends no
/// MsgApp to itself, so it acknowledges the append the way a follower would —
/// with a self-addressed MsgAppResp — and that acknowledgement waits for the
/// entries to be durable (etcd's `appendEntry`). A no-op on a node that does not
/// track itself (i.e. not a leader): the response would find no progress.
fn RaftNode::self_ack(self : RaftNode) -> Unit {
  if !self.defer_responses {
    if self.progress.get(self.id) is Some(p) {
      p.maybe_update(self.core.last_log_index()) |> ignore
    }
    return
  }
  if self.progress.contains(self.id) {
    self.deferred.push(
      Message::new(
        self.id,
        self.id,
        AppendResp({
          term: self.core.current_term(),
          success: true,
          match_index: self.core.last_log_index(),
          conflict_index: 0UL,
          conflict_term: 0UL,
          reject_index: 0UL,
        }),
      ),
    )
  }
}

///|
/// Take leadership: initialise per-follower progress, then append a no-op entry
/// under the new term. Committing that entry commits everything before it,
/// which is how a new leader safely learns its true commit index (Raft §5.4.2).
fn RaftNode::become_leader(self : RaftNode) -> Unit {
  self.core.become_leader()
  self.leader_id = Some(self.id)
  self.lead_transferee = None
  // etcd's reset() zeroes the uncommitted-tail accumulator on every transition;
  // the no-op appended below is empty (payload 0), so it stays 0 for a new leader.
  self.uncommitted_size = 0
  self.progress.clear()
  let last = self.core.last_log_index()
  // Conservatively assume any inherited tail may hold a pending conf change:
  // block new ones until the applied index passes it (etcd sets pendingConfIndex
  // to lastIndex here, before appending the no-op below). For a fresh leader with
  // an empty log this is 0, so the first conf change is allowed at once.
  self.pending_conf_index = last
  // etcd's reset() seeds every follower's progress at match 0 / next last+1, but
  // the leader's own entry at its last index, already streaming (becomeLeader
  // then calls pr.BecomeReplicate on it). The leader tracks itself in the same
  // progress map because it must self-ack its own appends — it sends no MsgApp to
  // itself — so `maybe_commit` counts the leader's stored log like any voter's.
  let self_pr = Progress::new(
    last + 1,
    max_inflight=self.max_inflight,
    max_inflight_bytes=self.max_inflight_bytes,
  )
  self_pr.match_index = last
  self_pr.become_replicate()
  self_pr.recent_active = true
  self.progress[self.id] = self_pr
  for p in self.peers {
    self.progress[p] = Progress::new(
      last + 1,
      max_inflight=self.max_inflight,
      max_inflight_bytes=self.max_inflight_bytes,
    )
  }
  let _ = self.core.append(self.core.current_term(), b"")
  // The no-op is acknowledged through the deferred self-response, so it commits
  // only once it is durable — not inside this transition.
  self.self_ack()
  // Like etcd's reset() on every state change, re-randomize the election
  // timeout and clear the timers.
  self.reset_timeout()
  if !self.defer_responses {
    // A direct caller has no advance boundary, so a single-node leader commits
    // its no-op here, which is also what arms reads.
    self.maybe_commit() |> ignore
  }
  // A leader inheriting a committed auto-leave joint config (whose LeaveJoint
  // was never committed, e.g. truncated on the term change) appends the leave.
  self.maybe_append_auto_leave()
  self.tracer.on_event(StateChange(self.id, Leader, self.core.current_term()))
  self.logger.log(
    Info,
    "\{self.id} became leader at term \{self.core.current_term()}",
  )
}

///|
/// Transition to follower in `term`, re-randomizing the election timeout. Every
/// state change routes through the timer reset (Raft §5.2), which is what makes
/// the per-node timeout fresh on each transition and keeps split votes rare.
pub fn RaftNode::become_follower(self : RaftNode, term : UInt64) -> Unit {
  self.core.become_follower(term)
  self.leader_id = None
  self.in_pre_campaign = false
  self.pending_conf_index = 0
  self.uncommitted_size = 0
  self.lead_transferee = None
  self.reset_timeout()
  self.tracer.on_event(StateChange(self.id, Follower, term))
  self.logger.log(Info, "\{self.id} became follower at term \{term}")
}

///|
/// Transition to candidate (advancing the term and voting for self), also
/// re-randomizing the election timeout.
pub fn RaftNode::become_candidate(self : RaftNode) -> Unit {
  self.core.become_candidate()
  self.leader_id = None
  self.in_pre_campaign = false
  self.pending_conf_index = 0
  self.uncommitted_size = 0
  self.lead_transferee = None
  self.reset_timeout()
  self.tracer.on_event(
    StateChange(self.id, Candidate, self.core.current_term()),
  )
  self.logger.log(
    Info,
    "\{self.id} became candidate at term \{self.core.current_term()}",
  )
}
