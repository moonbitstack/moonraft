///|
priv struct MemAsyncStorage {
  entries : Array[@raftpb.Entry]
  mut hs : @raftpb.HardState?
}

///|
impl @async_raft.AsyncStorage for MemAsyncStorage with fn append(self, ents, hs) {
  for e in ents {
    self.entries.push(e)
  }
  if hs is Some(h) {
    self.hs = Some(h)
  }
}

///|
impl @async_raft.AsyncStorage for MemAsyncStorage with fn apply_snapshot(
  _self,
  _snap,
) {
  ()
}

///|
priv struct MemAsyncTransport {
  sent : Array[@raftpb.Message]
}

///|
impl @async_raft.AsyncTransport for MemAsyncTransport with fn send(self, msgs) {
  for m in msgs {
    self.sent.push(m)
  }
}

///|
priv struct MemKvSm {
  applied : Array[Bytes]
}

///|
impl @core.StateMachine for MemKvSm with fn apply(self, cmd) {
  self.applied.push(cmd)
}

///|
test "async config resolve, batch proposer and bounded lease guard" {
  let preset = @async_raft.AsyncConfig::preset()
  let resolved = @async_raft.AsyncConfig::resolve(
    preset~,
    max_batch_size=32,
    max_clock_drift_ns=10_000_000UL,
  )
  assert_eq(resolved.max_batch_size, 32)
  assert_eq(resolved.max_clock_drift_ns, 10_000_000UL)
  assert_eq(resolved.auto_promote_lag, 16UL)

  let guard_lease = @async_raft.LeaseGuard::new(
    lease_duration_ns=500_000_000UL,
    max_clock_drift_ns=50_000_000UL,
  )
  assert_false(guard_lease.is_valid(100UL))
  guard_lease.renew(1_000_000_000UL)
  assert_true(guard_lease.is_valid(1_100_000_000UL))
  assert_false(guard_lease.is_valid(1_400_000_000UL))
  guard_lease.revoke()
  assert_false(guard_lease.is_valid(1_000_000_001UL))
  // Safety margin >= lease duration disables the lease immediately.
  let tiny = @async_raft.LeaseGuard::new(
    lease_duration_ns=10UL,
    max_clock_drift_ns=10UL,
  )
  tiny.renew(1_000UL)
  assert_false(tiny.is_valid(1_000UL))

  // Exercise AsyncConfig::resolve with an explicit config layer.
  let cfg_layer = @async_raft.AsyncConfig::resolve(
    config=resolved,
    auto_promote_lag=8UL,
    lease_duration_ns=400_000_000UL,
    heartbeat_interval_ticks=2,
  )
  assert_eq(cfg_layer.auto_promote_lag, 8UL)
  assert_eq(cfg_layer.lease_duration_ns, 400_000_000UL)
  assert_eq(cfg_layer.heartbeat_interval_ticks, 2)
}

///|
async test "async edge cases: follower reads, empty flush, learner promote" {
  let follower_raw = @core.RaftNode::new("f1", ["f2"], seed=1).raw()
  let sm : MemKvSm = { applied: [], }
  let store : MemAsyncStorage = { entries: [], hs: None, }
  let tx : MemAsyncTransport = { sent: [], }
  let follower = @async_raft.AsyncNode::new(follower_raw, sm, store, tx)
  let lease = @async_raft.LeaseGuard::new()
  assert_true(follower.linearizable_read(b"r", 10UL, lease) is NotLeader)
  assert_eq(follower.learners_ready_to_promote(10UL), [])
  let b0 = @async_raft.BatchProposer::new(max_batch_size=0)
  assert_eq(b0.flush(follower).length(), 0)
  let drop_rec = follower.propose_and_wait(b"nope")
  assert_false(drop_rec.accepted)
  let b4 = @async_raft.BatchProposer::new(max_batch_size=4)
  b4.enqueue(b"drop")
  let drop_batch = b4.flush(follower)
  assert_eq(drop_batch.length(), 1)
  assert_false(drop_batch[0].accepted)

  // Single-node leader with a learner promoted via drive_rounds.
  let lead_raw = @core.RaftNode::new("a", [], seed=2).raw()
  let lead = @async_raft.AsyncNode::new(lead_raw, sm, store, tx)
  let _ = lead.campaign()
  let _ = lead.propose_conf({
    change_type: @conf.ConfChangeType::AddLearnerNode,
    node_id: "l1",
  })
  let _ = lead.drive_rounds(1)
  if lead_raw.node().progress.get("l1") is Some(pr) {
    pr.match_index = 0UL
  }
  assert_eq(lead.learners_ready_to_promote(100UL), ["l1"])
  if lead_raw.node().progress.get("l1") is Some(pr) {
    pr.match_index = lead_raw.node().node().last_log_index()
  }
  let _ = lead.drive_rounds(2, auto_promote_lag=100UL)
  assert_true(lead.status().role == @core.Role::Leader)
}

///|
async test "async batch proposer coalesces 100 commands and lease read works" {
  let raw = @core.RaftNode::new("a", [], seed=1).raw()
  let sm : MemKvSm = { applied: [], }
  let store : MemAsyncStorage = { entries: [], hs: None, }
  let tx : MemAsyncTransport = { sent: [], }
  let node = @async_raft.AsyncNode::new(raw, sm, store, tx)
  let _ = node.campaign()
  assert_true(node.status().role == @core.Role::Leader)

  let batcher = @async_raft.BatchProposer::new(max_batch_size=25)
  for i in 0..<100 {
    batcher.enqueue(Bytes::from_array([b'c', i.to_byte()]))
  }
  let mut total_accepted = 0
  while batcher.pending_count() > 0 {
    let rs = batcher.flush(node)
    for r in rs {
      if r.accepted {
        total_accepted = total_accepted + 1
      }
    }
  }
  assert_eq(batcher.batches_flushed(), 4)
  assert_eq(batcher.proposals_flushed(), 100)
  assert_eq(total_accepted, 100)
  assert_eq(sm.applied.length(), 100)

  let lease = @async_raft.LeaseGuard::new(
    lease_duration_ns=500_000_000UL,
    max_clock_drift_ns=50_000_000UL,
  )
  lease.renew(1_000UL)
  let fast = node.linearizable_read(b"r1", 10_000UL, lease)
  assert_true(fast is @async_raft.ReadOutcome::LeaseFastPath(_))
  let safe = node.linearizable_read(b"r2", 900_000_000UL, lease)
  assert_true(safe is @async_raft.ReadOutcome::ReadIndexRequested(_))

  let single = node.propose_and_wait(b"final")
  assert_true(single.accepted)
  assert_true(store.hs is Some(_))
}
