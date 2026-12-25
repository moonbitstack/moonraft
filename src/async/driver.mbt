// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
/// Asynchronous durable log and snapshot storage boundary for [`AsyncNode`]
/// (openraft-style outer persistence seam decoupled from Sans-I/O `@core.RawNode`).
pub(open) trait AsyncStorage {
  async fn append(Self, Array[@raftpb.Entry], @raftpb.HardState?) -> Unit
  async fn apply_snapshot(Self, @raftpb.Snapshot) -> Unit
}

///|
/// Asynchronous outbound message delivery boundary for [`AsyncNode`].
pub(open) trait AsyncTransport {
  async fn send(Self, Array[@raftpb.Message]) -> Unit
}

///|
/// Openraft-style asynchronous Raft runtime driver wrapping a pure Sans-I/O
/// `@core.RawNode`, an application `@core.StateMachine`, an [`AsyncStorage`],
/// and an [`AsyncTransport`].
pub struct AsyncNode {
  raw : @core.RawNode
  sm : &@core.StateMachine
  storage : &AsyncStorage
  transport : &AsyncTransport
}

///|
/// Create an [`AsyncNode`] over `raw`, `sm`, `storage`, and `transport`.
pub fn AsyncNode::new(
  raw : @core.RawNode,
  sm : &@core.StateMachine,
  storage : &AsyncStorage,
  transport : &AsyncTransport,
) -> AsyncNode {
  { raw, sm, storage, transport, }
}

///|
/// Snapshot of this node's current Raft status.
pub fn AsyncNode::status(self : AsyncNode) -> @core.RaftStatus {
  self.raw.status()
}

///|
/// Trigger an immediate election campaign on this node and drain any ready work.
pub async fn AsyncNode::campaign(self : AsyncNode) -> Int32 {
  self.raw.campaign()
  self.flush_ready()
}

///|
/// Advance the logical Raft clock by one tick and drain any ready work.
pub async fn AsyncNode::tick(self : AsyncNode) -> Int32 {
  self.raw.tick()
  self.flush_ready()
}

///|
/// Propose an application command `cmd`, draining ready work when accepted.
/// Returns `false` if this node cannot currently accept proposals.
pub async fn AsyncNode::propose(self : AsyncNode, cmd : Bytes) -> Bool {
  let dropped = self.raw.propose_checked(cmd)
  if !dropped {
    ignore(self.flush_ready())
  }
  !dropped
}

///|
/// Propose a membership configuration change `cc` and drain ready work.
pub async fn AsyncNode::propose_conf(
  self : AsyncNode,
  cc : @confchange.ConfChange,
) -> Int32 {
  self.raw.propose_conf(cc)
  self.flush_ready()
}

///|
/// Deliver an inbound Raft protocol message `msg`, draining ready work when accepted.
pub async fn AsyncNode::step(self : AsyncNode, msg : @raftpb.Message) -> Bool {
  let ok = self.raw.step_checked(msg)
  if ok {
    ignore(self.flush_ready())
  }
  ok
}

///|
/// Drain one `Ready` batch asynchronously: persist snapshot/entries/hard-state,
/// dispatch outbound messages, apply committed entries and membership changes,
/// and advance the underlying `RawNode`. Returns the number of applied entries.
pub async fn AsyncNode::flush_ready(self : AsyncNode) -> Int32 {
  let mut applied = 0
  while self.raw.has_ready() {
    let rd = self.raw.ready()
    if rd.snapshot is Some(snap) {
      self.storage.apply_snapshot(snap)
    }
    if !rd.entries.is_empty() || rd.hard_state is Some(_) {
      self.storage.append(rd.entries, rd.hard_state)
    }
    self.raw.store(rd)
    if !rd.messages.is_empty() {
      self.transport.send(rd.messages)
    }
    for e in rd.committed_entries {
      match e.entry_type {
        @raftpb.EntryType::ConfChange =>
          if @confchange.ConfChange::decode(e.command) is Some(cc) {
            ignore(self.raw.apply_conf_change(cc))
            applied = applied + 1
          }
        @raftpb.EntryType::Normal =>
          if !e.command.is_empty() {
            self.sm.apply(e.command)
            applied = applied + 1
          }
      }
    }
    self.raw.advance(rd)
  }
  applied
}
