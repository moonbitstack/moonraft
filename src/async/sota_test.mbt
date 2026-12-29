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
