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
/// Handle a TimeoutNow from the leader (Raft §3.10, leadership transfer). The
/// target campaigns at once — skipping pre-vote and the usual election-timeout
/// wait — so an orderly handover completes in about one round trip rather than
/// waiting for the old leader to look dead.
fn RaftNode::handle_timeout_now(
  self : RaftNode,
  from : String,
  term : UInt64,
) -> Array[Message] {
  if term < self.core.current_term() || self.core.role() == Leader {
    return []
  }
  // etcd records the intent before the promotable check, so a node that cannot
  // stand still logs that it was asked to (`campaign(campaignTransfer)` never
  // pre-votes: a hand-off is not a partition recovery).
  self.logger.log(
    Info,
    "\{self.id} [term \{self.core.current_term()}] received MsgTimeoutNow from \{from} and starts an election to get leadership.",
  )
  if !self.promotable() {
    self.logger.log(Warning, "\{self.id} is unpromotable and can not campaign")
    return []
  }
  if self.has_unapplied_conf_changes() {
    self.logger.log(
      Warning,
      "\{self.id} cannot campaign at term \{self.core.current_term()} since there are still pending configuration changes to apply",
    )
    return []
  }
  // etcd's `hup`: announce the election under the current term, then campaign
  // (which increments it). `campaignTransfer` skips pre-vote.
  self.logger.log(
    Info,
    "\{self.id} is starting a new election at term \{self.core.current_term()}",
  )
  self.reset_timeout()
  self.start_real_campaign(force=true)
}

///|
fn RaftNode::handle_pre_vote(
  self : RaftNode,
  from : String,
  args : RequestVoteArgs,
) -> Array[Message] {
  // etcd's `canVote` (raft.go:1214) governs pre-votes as well as real votes: a
  // node may (pre)vote when it has already voted for this candidate, or when it
  // has neither voted nor recognised a leader this term, or — the pre-vote-only
  // clause — when the solicitation is for a strictly future term. The first two
  // clauses grant a pre-vote at the *same* term, which the earlier port missed by
  // requiring a strictly higher term outright (FINDINGS_LEDGER #23).
  let can_vote = self.core.voted_for == Some(from) ||
    (self.core.voted_for == None && self.leader_id == None) ||
    args.term > self.core.current_term()
  // B3: while we still have contact with a leader (check-quorum lease), refuse
  // to encourage a challenger, so a partitioned node that keeps timing out
  // cannot force needless elections and inflate the term (§4.2.3 disruption).
  let granted = !self.in_lease() &&
    can_vote &&
    log_up_to_date(self.core, args.last_log_term, args.last_log_index)
  let term = if granted { args.term } else { self.core.current_term() }
  self.log_vote_decision("MsgPreVote", from, args, granted, self.core.voted_for)
  [Message::new(self.id, from, PreVoteResp({ term, vote_granted: granted, }))]
}

///|
fn RaftNode::handle_pre_vote_resp(
  self : RaftNode,
  from : String,
  reply : RequestVoteReply,
) -> Array[Message] {
  guard self.in_pre_campaign else { return [] }
  // A rejection revealing a higher term ends the pre-campaign (etcd only skips
  // stepping down for a *granted* pre-vote, which carries our own future term).
  if !reply.vote_granted && reply.term > self.core.current_term() {
    self.core.become_follower(reply.term)
    self.in_pre_campaign = false
    return []
  }
  self.log_vote_response(from, reply.vote_granted, "MsgPreVoteResp")
  self.record_vote(from, reply.vote_granted)
  let (granted, rejected) = self.vote_tally()
  self.logger.log(
    Info,
    "\{self.id} has received \{granted} MsgPreVoteResp votes and \{rejected} vote rejections",
  )
  match self.config.vote_result(self.votes) {
    @quorum.VoteWon => self.start_real_campaign()
    @quorum.VoteLost => {
      // A majority declined the pre-vote: step back to follower rather than
      // linger in the PreCandidate state (the cluster already has a leader).
      self.become_follower(self.core.current_term())
      []
    }
    @quorum.VotePending => []
  }
}

///|
fn RaftNode::handle_vote(
  self : RaftNode,
  from : String,
  args : RequestVoteArgs,
) -> Array[Message] {
  // At the *same* term a lease does not silence us: the reply is a plain refusal
  // (etcd's `canVote` finds a leader, so the vote is not granted, and the sender
  // learns we already follow someone).
  if self.in_lease() {
    self.log_vote_decision("MsgVote", from, args, false, self.core.voted_for)
    return [
      Message::new(
        self.id,
        from,
        VoteResp({ term: self.core.current_term(), vote_granted: false, }),
      ),
    ]
  }
  let vote_before = self.core.voted_for
  let reply = self.core.handle_request_vote(args)
  self.log_vote_decision("MsgVote", from, args, reply.vote_granted, vote_before)
  if reply.vote_granted {
    self.election_elapsed = 0
    self.leader_id = None
  }
  [Message::new(self.id, from, VoteResp(reply))]
}

///|
/// Announce a solicitation ignored because we are still leased to a leader:
/// `1 [logterm: 1, index: 11, vote: 1] ignored MsgVote from 2 [logterm: 1,
/// index: 11] at term 1: lease is not expired (remaining ticks: 3)`.
fn RaftNode::log_lease_ignored(
  self : RaftNode,
  kind : String,
  from : String,
  args : RequestVoteArgs,
) -> Unit {
  let vote = match self.core.voted_for {
    Some(v) => v
    None => "0"
  }
  let remaining = self.election_timeout - self.election_elapsed
  self.logger.log(
    Info,
    "\{self.id} [logterm: \{self.core.last_log_term()}, index: \{self.core.last_log_index()}, vote: \{vote}] ignored \{kind} from \{from} [logterm: \{args.last_log_term}, index: \{args.last_log_index}] at term \{self.core.current_term()}: lease is not expired (remaining ticks: \{remaining})",
  )
}

///|
/// Announce one (pre-)vote acknowledgement, as etcd's `poll` does. A rejection
/// is logged as such: a run of rejections is how a candidate discovers it cannot
/// win, and the count that follows says by how much.
fn RaftNode::log_vote_response(
  self : RaftNode,
  from : String,
  granted : Bool,
  kind : String,
) -> Unit {
  if granted {
    self.logger.log(
      Info,
      "\{self.id} received \{kind} from \{from} at term \{self.core.current_term()}",
    )
  } else {
    self.logger.log(
      Info,
      "\{self.id} received \{kind} rejection from \{from} at term \{self.core.current_term()}",
    )
  }
}

///|
/// Announce a (pre-)vote decision in upstream's shape:
/// `1 [logterm: 1, index: 2, vote: 0] cast MsgVote for 2 [logterm: 1, index: 2]
/// at term 1`. The leading bracket is this node's own log position and vote, the
/// trailing one the candidate's, so one line says whether the candidate was up
/// to date and which way the vote went.
fn RaftNode::log_vote_decision(
  self : RaftNode,
  kind : String,
  from : String,
  args : RequestVoteArgs,
  granted : Bool,
  vote_before : String?,
) -> Unit {
  let vote = match vote_before {
    Some(v) => v
    None => "0"
  }
  // Upstream distinguishes the two verdicts by preposition: a granted vote is
  // cast *for* the candidate, a refused one is rejected *from* it.
  let verdict = if granted { "cast" } else { "rejected" }
  let preposition = if granted { "for" } else { "from" }
  self.logger.log(
    Info,
    "\{self.id} [logterm: \{self.core.last_log_term()}, index: \{self.core.last_log_index()}, vote: \{vote}] \{verdict} \{kind} \{preposition} \{from} [logterm: \{args.last_log_term}, index: \{args.last_log_index}] at term \{self.core.current_term()}",
  )
}

///|
/// How many (pre-)votes were granted and how many were rejected, as etcd's
/// tracker `TallyVotes` reports them.
fn RaftNode::vote_tally(self : RaftNode) -> (Int32, Int32) {
  let mut granted = 0
  let mut rejected = 0
  for _, v in self.votes {
    if v {
      granted = granted + 1
    } else {
      rejected = rejected + 1
    }
  }
  (granted, rejected)
}

///|
/// Record a (pre-)vote from `id` (etcd's tracker `RecordVote`): the first vote a
/// node casts in a term is kept, and a later differing response from the same
/// node is ignored. This is what stops a duplicated or reordered vote message
/// from flipping a vote already counted toward the tally.
fn RaftNode::record_vote(self : RaftNode, id : String, granted : Bool) -> Unit {
  if !self.votes.contains(id) {
    self.votes[id] = granted
  }
}

///|
/// Whether we are within a check-quorum lease: check-quorum is on, we currently
/// recognise a leader, and our election timer has not yet expired. During the
/// lease we treat the leader as alive and reject vote solicitations.
fn RaftNode::in_lease(self : RaftNode) -> Bool {
  self.check_quorum &&
  self.leader_id is Some(_) &&
  self.election_elapsed < self.election_timeout
}

///|
fn RaftNode::handle_vote_resp(
  self : RaftNode,
  from : String,
  reply : RequestVoteReply,
) -> Array[Message] {
  guard self.core.role() == Candidate else { return [] }
  self.log_vote_response(from, reply.vote_granted, "MsgVoteResp")
  self.record_vote(from, reply.vote_granted)
  // Count with the quorum's three-valued result so a candidate that is denied
  // by a majority steps down at once instead of waiting out its timer.
  let (granted, rejected) = self.vote_tally()
  self.logger.log(
    Info,
    "\{self.id} has received \{granted} MsgVoteResp votes and \{rejected} vote rejections",
  )
  match self.config.vote_result(self.votes) {
    @quorum.VoteWon => {
      self.become_leader()
      self.bcast_append()
    }
    @quorum.VoteLost => {
      self.core.become_follower(self.core.current_term())
      []
    }
    @quorum.VotePending => []
  }
}
