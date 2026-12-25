// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
priv struct MemSm {
  applied : Array[Bytes]
}

///|
impl @core.StateMachine for MemSm with fn apply(self, cmd) {
  self.applied.push(cmd)
}

///|
priv struct MemStorage {
  entries : Array[@raftpb.Entry]
  mut hard_states : Int32
  mut snapshots : Int32
}

///|
impl @async_raft.AsyncStorage for MemStorage with fn append(self, ents, hs) {
  @ml_async.pause()
  for e in ents {
    self.entries.push(e)
  }
  if hs is Some(_) {
    self.hard_states = self.hard_states + 1
  }
}

///|
impl @async_raft.AsyncStorage for MemStorage with fn apply_snapshot(self, _snap) {
  self.snapshots = self.snapshots + 1
}

///|
priv struct MemTransport {
  outbox : Array[@raftpb.Message]
}

///|
impl @async_raft.AsyncTransport for MemTransport with fn send(self, msgs) {
  for m in msgs {
    self.outbox.push(m)
  }
}

///|
async test "async node drives election, proposal, confchange, and idle flush" {
  let raw = @core.RaftNode::new("n1", []).raw()
  let sm : MemSm = { applied: [], }
  let store : MemStorage = { entries: [], hard_states: 0, snapshots: 0, }
  let net : MemTransport = { outbox: [], }
  let node = @async_raft.AsyncNode::new(raw, sm, store, net)

  assert_eq(node.flush_ready(), 0)
  assert_eq(node.propose(b"early"), false)

  ignore(node.campaign())
  assert_eq(node.status().leader, Some("n1"))
  ignore(node.tick())
  assert_eq(node.propose(b"set x=1"), true)
  assert_eq(sm.applied, [b"set x=1"])
  assert_true(store.entries.length() > 0)
  assert_true(store.hard_states > 0)

  let added = node.propose_conf(@confchange.ConfChange::add("n2"))
  assert_eq(added, 1)
  assert_eq(node.status().id, "n1")
}

///|
async test "async cluster replicates across two nodes and applies snapshot" {
  let raw1 = @core.RaftNode::new("n1", ["n2"]).raw()
  let sm1 : MemSm = { applied: [], }
  let st1 : MemStorage = { entries: [], hard_states: 0, snapshots: 0, }
  let tx1 : MemTransport = { outbox: [], }
  let n1 = @async_raft.AsyncNode::new(raw1, sm1, st1, tx1)

  let raw2 = @core.RaftNode::new("n2", ["n1"]).raw()
  let sm2 : MemSm = { applied: [], }
  let st2 : MemStorage = { entries: [], hard_states: 0, snapshots: 0, }
  let tx2 : MemTransport = { outbox: [], }
  let n2 = @async_raft.AsyncNode::new(raw2, sm2, st2, tx2)

  ignore(n1.campaign())
  for _ in 0..<6 {
    while !tx1.outbox.is_empty() {
      let msg = tx1.outbox.remove(0)
      ignore(n2.step(msg))
    }
    while !tx2.outbox.is_empty() {
      let msg = tx2.outbox.remove(0)
      ignore(n1.step(msg))
    }
  }
  assert_eq(n1.status().leader, Some("n1"))
  assert_eq(n1.propose(b"hello"), true)
  for _ in 0..<6 {
    while !tx1.outbox.is_empty() {
      let msg = tx1.outbox.remove(0)
      ignore(n2.step(msg))
    }
    while !tx2.outbox.is_empty() {
      let msg = tx2.outbox.remove(0)
      ignore(n1.step(msg))
    }
  }
  assert_eq(sm1.applied, [b"hello"])
  assert_eq(sm2.applied, [b"hello"])

  let snap : @raftpb.Snapshot = {
    last_index: 10UL,
    last_term: n1.status().term,
    data: b"snap",
    conf_state: { ..@raftpb.ConfState::empty(), voters: ["n1", "n2"], },
  }
  let snap_msg = @raftpb.Message::new(
    "n1",
    "n2",
    @raftpb.Payload::Snapshot(
      @raftpb.InstallSnapshotArgs::whole(n1.status().term, "n1", snap),
    ),
  )
  assert_eq(n2.step(snap_msg), true)
  assert_eq(st2.snapshots, 1)

  let bad_msg = @raftpb.Message::new(
    "ghost",
    "n2",
    @raftpb.Payload::HeartbeatResp({ term: 1UL, context: b"", }),
  )
  assert_eq(n2.step(bad_msg), false)
}
