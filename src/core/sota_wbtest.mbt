///|
test "config resolve applies preset < config < flat precedence" {
  let preset = Config::new(
    "n1",
    ["n2", "n3"],
    election_tick=20,
    heartbeat_tick=2,
    check_quorum=true,
    pre_vote=true,
    max_inflight=64,
  )
  let cfg = Config::new(
    "n1",
    ["n2", "n3"],
    election_tick=15,
    heartbeat_tick=2,
    check_quorum=true,
    pre_vote=false,
    max_inflight=128,
  )
  let resolved = Config::resolve(
    "n1",
    ["n2", "n3"],
    preset~,
    config=cfg,
    election_tick=12,
  )
  assert_eq(resolved.election_tick, 12) // flat wins
  assert_eq(resolved.max_inflight, 128) // config wins over preset
  assert_eq(resolved.heartbeat_tick, 2) // preset/config preserved
  assert_eq(resolved.pre_vote, false) // config wins over preset
  // Also cover the no-preset / no-config default path in Config::resolve.
  let bare = Config::resolve("n1", ["n2", "n3"])
  assert_eq(bare.election_tick, 10)
  assert_eq(bare.heartbeat_tick, 1)
}

///|
test "witness role skips business snapshot while remaining a voter" {
  let n = RaftNode::new("a", ["b", "w"], seed=1)
  n.add_witness("w")
  assert_true(n.is_witness("w"))
  assert_false(n.is_witness("b"))
  assert_eq(n.witnesses(), ["w"])
  // Elect "a" as leader and compact past follower/witness progress.
  let _ = n.campaign()
  let _ = n.step(
    Message::new("b", "a", VoteResp({ term: 1UL, vote_granted: true, })),
  )
  assert_true(n.is_leader())
  let _ = n.propose(b"k1")
  let _ = n.propose(b"k2")
  n.core.commit_index = 2UL
  n.core.compact(2UL, b"full-business-snapshot") |> ignore
  assert_eq(n.core.snapshot_index, 2UL)
  n.progress["w"].next_index = 1UL
  n.progress["w"].state = Probe
  n.progress["w"].recent_active = true
  n.progress["b"].next_index = 1UL
  n.progress["b"].state = Probe
  n.progress["b"].recent_active = true
  // Witness gets no business snapshot; normal voter gets Snapshot.
  assert_true(n.send_to("w") is None)
  let b_msg = n.send_to("b")
  guard b_msg is Some(m) else { fail("expected snapshot for voter b") }
  assert_true(m.payload is Snapshot(_))
  n.remove_witness("w")
  assert_false(n.is_witness("w"))
}

///|
test "follower assembles multi-chunk InstallSnapshot by offset" {
  let n = RaftNode::new("b", ["a"], seed=2)
  let cs : ConfState = {
    voters: ["a", "b"],
    voters_outgoing: [],
    learners: [],
    learners_next: [],
    auto_leave: false,
  }
  let c0 : InstallSnapshotArgs = {
    term: 2UL,
    leader_id: "a",
    last_index: 5UL,
    last_term: 2UL,
    offset: 0UL,
    data: b"hel",
    done: false,
    conf_state: ConfState::empty(),
  }
  let c1 : InstallSnapshotArgs = {
    term: 2UL,
    leader_id: "a",
    last_index: 5UL,
    last_term: 2UL,
    offset: 3UL,
    data: b"lo!",
    done: true,
    conf_state: cs,
  }
  let _ = n.step(Message::new("a", "b", Snapshot(c0)))
  assert_eq(n.core.snapshot_index, 0UL)
  let _ = n.step(Message::new("a", "b", Snapshot(c1)))
  assert_eq(n.core.snapshot_index, 5UL)
  assert_eq(n.core.snapshot_data, b"hello!")
}

///|
test "asymmetric partition, clock drift and WAL tail tear helpers" {
  let c = Cluster::new(["a", "b", "c"], seed=7)
  c.partition_one_way("a", "c")
  assert_false(c.reachable("a", "c"))
  assert_true(c.reachable("c", "a"))
  c.heal_link("a", "c")
  assert_true(c.reachable("a", "c"))
  c.set_clock_drift("b", 15)
  assert_eq(c.clock_drift_of("b"), 15)
  assert_eq(c.clock_drift_of("a"), 0)
  assert_eq(tear_wal_tail(b"abcdef", 2), b"abcd")
  assert_eq(tear_wal_tail(b"abc", 10), b"")
}
