// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
/// Physical monotonic clock guard for bounded `LeaseRead` linearizability.
/// A leader may serve a local read without a quorum heartbeat round-trip only
/// while `now_ns + max_clock_drift_ns < lease_expires_ns`.
pub struct LeaseGuard {
  lease_duration_ns : UInt64
  max_clock_drift_ns : UInt64
  mut lease_expires_ns : UInt64
}

///|
/// Create a `LeaseGuard` with `lease_duration_ns` and drift bound
/// `max_clock_drift_ns`.
pub fn LeaseGuard::new(
  lease_duration_ns~ : UInt64 = 500_000_000UL,
  max_clock_drift_ns~ : UInt64 = 50_000_000UL,
) -> LeaseGuard {
  { lease_duration_ns, max_clock_drift_ns, lease_expires_ns: 0UL, }
}

///|
/// Record a quorum-confirmed heartbeat started at monotonic timestamp
/// `sent_at_ns`. The safe lease window shrinks by `2 * max_clock_drift_ns`.
pub fn LeaseGuard::renew(self : LeaseGuard, sent_at_ns : UInt64) -> Unit {
  let safety_margin = self.max_clock_drift_ns * 2UL
  if self.lease_duration_ns > safety_margin {
    self.lease_expires_ns = sent_at_ns +
      (self.lease_duration_ns - safety_margin)
  } else {
    self.lease_expires_ns = 0UL
  }
}

///|
/// Invalidate the lease immediately (e.g. on step-down or transfer).
pub fn LeaseGuard::revoke(self : LeaseGuard) -> Unit {
  self.lease_expires_ns = 0UL
}

///|
/// Whether a local lease read is provably safe at monotonic time `now_ns`.
pub fn LeaseGuard::is_valid(self : LeaseGuard, now_ns : UInt64) -> Bool {
  self.lease_expires_ns > 0UL &&
  now_ns + self.max_clock_drift_ns < self.lease_expires_ns
}

///|
/// Outcome of a `linearizable_read` request.
#derive(Eq)
pub(all) enum ReadOutcome {
  LeaseFastPath(UInt64)
  ReadIndexRequested(UInt64)
  NotLeader
}

///|
/// Perform a linearizable read on `node` at monotonic time `now_ns`: uses the
/// zero-RTT local lease fast path when `lease` is valid, otherwise falls back
/// to a quorum-confirmed `ReadIndex` request.
pub async fn AsyncNode::linearizable_read(
  self : AsyncNode,
  rctx : Bytes,
  now_ns : UInt64,
  lease : LeaseGuard,
) -> ReadOutcome {
  let st = self.raw.status()
  if st.role != @core.Role::Leader {
    return NotLeader
  }
  if lease.is_valid(now_ns) {
    return LeaseFastPath(st.commit)
  }
  self.raw.read_index(rctx)
  ignore(self.flush_ready())
  ReadIndexRequested(st.commit)
}
