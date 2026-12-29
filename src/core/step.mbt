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
/// Whether a candidate log described by `(cand_term, cand_index)` is at least as
/// up-to-date as `core`'s (Raft §5.4.1): a higher last term wins, and on a tie
/// the longer log wins.
fn log_up_to_date(core : Node, cand_term : UInt64, cand_index : UInt64) -> Bool {
  let my_term = core.last_log_term()
  cand_term > my_term ||
  (cand_term == my_term && cand_index >= core.last_log_index())
}

///|
/// How an incoming message's term compares with ours. Classifying once, up
/// front, is what lets `step` treat a stale message structurally instead of
/// leaving each handler to remember the check — the omission that was bug B1.
priv enum TermRel {
  Stale
  Aligned
  Ahead
}

///|
fn RaftNode::term_rel(self : RaftNode, msg : Message) -> TermRel {
  let t = msg.term()
  let cur = self.core.current_term()
  if t < cur {
    Stale
  } else if t > cur {
    Ahead
  } else {
    Aligned
  }
}

///|
/// Process one incoming message and return the messages to send in reply. This
/// is the single entry point the transport drives; together with `tick` it is
/// the whole externally-visible behaviour of a server.
///
/// The term is classified first (Raft §5.1). A stale message is never allowed
/// to reach a handler as if it were current: acting on a stale *response* is
/// exactly what let a late `VoteResp` be miscounted into a false majority
/// (double leader) or a late `AppendResp` inflate a follower's progress.
pub fn RaftNode::step(self : RaftNode, msg : Message) -> Array[Message] {
  let out = self.step_message(msg)
  // A configuration change folded into the configuration can emit messages of its
  // own — the probe to a server that just joined — so they are collected too.
  for m in self.take_pending() {
    out.push(m)
  }
  if !self.defer_responses {
    return out
  }
  self.split_responses(out)
}

///|
/// Whether `m` is a response whose publication depends on state being durable
/// (etcd's `send`: `MsgAppResp`, `MsgVoteResp`, `MsgPreVoteResp`). Publishing a
/// vote before it is on disk would let a server vote twice across a restart, and
/// acknowledging an append before the entry is on disk would let a committed
/// entry be lost — so these wait (Raft thesis §3.8).
fn is_durability_response(m : Message) -> Bool {
  match m.payload {
    VoteResp(_) | PreVoteResp(_) | AppendResp(_) => true
    _ => false
  }
}

///|
/// Route the durability responses in `out` to the queue that `RawNode` drains
/// once the Ready they were decided in has been handled (etcd's
/// `msgsAfterAppend`), and return the messages that may go out at once.
fn RaftNode::split_responses(
  self : RaftNode,
  out : Array[Message],
) -> Array[Message] {
  let immediate : Array[Message] = []
  for m in out {
    if is_durability_response(m) {
      self.deferred.push(m)
    } else {
      immediate.push(m)
    }
  }
  immediate
}

///|
/// The message dispatch behind `step`: term handling, then the role's handler.
fn RaftNode::step_message(self : RaftNode, msg : Message) -> Array[Message] {
  self.tracer.on_event(ReceiveMessage(msg))
  // Local, routable messages (etcd's Term-0 messages) bypass the term check: a
  // client request carries no term, so it is neither stale nor ahead. The read-
  // index *reply* does carry a term and is dispatched normally below.
  match msg.payload {
    // Storage-thread replies are driver-level: the log cursors they advance live
    // in the Ready driver, not in the core, so a core that is stepped directly
    // has nothing to do with them.
    StorageAppendResp(_) | StorageApplyResp(_) => return []
    Propose(entries) => return self.step_propose(msg.from, entries)
    ReadIndex(ctx) => return self.step_read_index(msg.from, ctx)
    TransferLeader(target) => return self.step_transfer_leader(msg.from, target)
    ForgetLeader => return self.step_forget_leader()
    _ => ()
  }
  match self.term_rel(msg) {
    Stale => self.on_stale(msg)
    Ahead => {
      // A higher-term vote solicitation is refused while we are leased to a
      // leader — and crucially *without* adopting the challenger's term, so a
      // disruptive candidate cannot force the cluster up a term (§4.2.3). A
      // *forced* vote (a leadership transfer, etcd's campaignTransfer) is exempt:
      // the outgoing leader is deliberately handing off, so the lease must not
      // block it. Pre-vote is handled in its own dispatch (it never bumps term).
      // The solicitation is dropped without a reply: answering would tell the
      // challenger our term, and a disruptive candidate would only inflate it.
      if self.in_lease() && !msg.force {
        match msg.payload {
          Vote(args) => {
            self.log_lease_ignored("MsgVote", msg.from, args)
            return []
          }
          PreVote(args) => {
            self.log_lease_ignored("MsgPreVote", msg.from, args)
            return []
          }
          _ => ()
        }
      }
      self.adopt_higher_term(msg)
      self.dispatch(msg)
    }
    Aligned => self.dispatch(msg)
  }
}

///|
/// Handle a message stamped with a term below ours. Responses are dropped, so a
/// reply from a superseded term can never move our state. Requests are still
/// answered — the reply carries our current term, which is how the sender
/// learns it is behind and steps down — and their handlers already reject on
/// the stale term. (etcd's `Step` does the same: ignore stale responses; for
/// stale MsgApp/MsgVote/MsgSnap reveal our term to the sender.)
fn RaftNode::on_stale(self : RaftNode, msg : Message) -> Array[Message] {
  match msg.payload {
    VoteResp(_)
    | PreVoteResp(_)
    | AppendResp(_)
    | HeartbeatResp(_)
    | ReadIndexResp(_)
    | TimeoutNow(_) => {
      // Every stale message that is not the check-quorum/pre-vote heartbeat or
      // append case is ignored with the diagnostic (etcd's `Step`).
      self.logger.log(
        Info,
        "\{self.id} [term: \{self.core.current_term()}] ignored a \{msg.type_name()} message with lower term from \{msg.from} [term: \{msg.term()}]",
      )
      []
    }
    Append(_) | Heartbeat(_) =>
      // Under check-quorum or pre-vote, a stale leader's append/heartbeat is
      // answered with a bare MsgAppResp that reveals our term, so the deposed
      // leader steps down; no diagnostic is logged for it (etcd's `Step`).
      if self.check_quorum || self.pre_vote {
        [
          Message::new(
            self.id,
            msg.from,
            AppendResp({
              term: self.core.current_term(),
              // A non-reject response with the index unset: it only reveals our
              // term (etcd sends a bare `MsgAppResp`, rendered `Log:0/0`).
              success: true,
              match_index: 0,
              conflict_index: 0,
              conflict_term: 0,
              reject_index: 0,
            }),
          ),
        ]
      } else {
        // Without check-quorum/pre-vote the stale request is still answered: the
        // reply carries our higher term, which makes the deposed leader step
        // down. The handler rejects on the stale term, so the term is preserved.
        self.logger.log(
          Info,
          "\{self.id} [term: \{self.core.current_term()}] ignored a \{msg.type_name()} message with lower term from \{msg.from} [term: \{msg.term()}]",
        )
        self.dispatch(msg)
      }
    PreVote(_) | Vote(_) | Snapshot(_) => {
      self.logger.log(
        Info,
        "\{self.id} [term: \{self.core.current_term()}] ignored a \{msg.type_name()} message with lower term from \{msg.from} [term: \{msg.term()}]",
      )
      self.dispatch(msg)
    }
    // Local, routable messages are intercepted term-free in `step` and never
    // reach the term classifier, so one arriving here is a routing bug.
    Propose(_)
    | ReadIndex(_)
    | TransferLeader(_)
    | ForgetLeader
    | StorageAppendResp(_)
    | StorageApplyResp(_) => abort("local message reached on_stale")
  }
}

///|
/// Adopt a strictly higher term and step down — except for pre-vote traffic,
/// which is hypothetical (a pre-candidate probes under a term it has not
/// adopted) and must neither move our term nor make us yield.
fn RaftNode::adopt_higher_term(self : RaftNode, msg : Message) -> Unit {
  match msg.payload {
    PreVote(_) | PreVoteResp(_) => ()
    _ => {
      self.logger.log(
        Info,
        "\{self.id} [term: \{self.core.current_term()}] received a \{msg.type_name()} message with higher term from \{msg.from} [term: \{msg.term()}]",
      )
      // Stepping down goes through the same transition every other path uses, so
      // it announces `became follower` in upstream's wording and resets the
      // election timer exactly once (etcd's `becomeFollower`).
      self.become_follower(msg.term())
      // A current leader that talks to us is recorded as the leader we follow;
      // a vote solicitation carries no leader.
      self.leader_id = match msg.payload {
        Append(a) => Some(a.leader_id)
        Heartbeat(a) => Some(a.leader_id)
        Snapshot(a) => Some(a.leader_id)
        _ => None
      }
    }
  }
}

///|
/// Route a term-checked message to its handler.
fn RaftNode::dispatch(self : RaftNode, msg : Message) -> Array[Message] {
  match msg.payload {
    PreVote(args) => self.handle_pre_vote(msg.from, args)
    PreVoteResp(reply) => self.handle_pre_vote_resp(msg.from, reply)
    Vote(args) => self.handle_vote(msg.from, args)
    VoteResp(reply) => self.handle_vote_resp(msg.from, reply)
    Append(args) => self.handle_append(msg.from, args)
    AppendResp(reply) => self.handle_append_resp(msg.from, reply)
    Heartbeat(args) => self.handle_heartbeat(msg.from, args)
    HeartbeatResp(reply) => self.handle_heartbeat_resp(msg.from, reply)
    Snapshot(args) => self.handle_snapshot(msg.from, args)
    TimeoutNow(term) => self.handle_timeout_now(msg.from, term)
    ReadIndexResp(reply) => self.handle_read_index_resp(reply)
    // Local, routable messages are handled term-free in `step` and never reach
    // dispatch, so one arriving here is a routing bug.
    Propose(_)
    | ReadIndex(_)
    | TransferLeader(_)
    | ForgetLeader
    | StorageAppendResp(_)
    | StorageApplyResp(_) => abort("local message reached dispatch")
  }
}
