// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
/// Three-layer merged runtime configuration for `AsyncNode` helpers
/// (`Preset < Config < Flat` via `@moonknob.Merge`).
#derive(Eq)
pub struct AsyncConfig {
  max_batch_size : Int32
  auto_promote_lag : UInt64
  lease_duration_ns : UInt64
  max_clock_drift_ns : UInt64
  heartbeat_interval_ticks : Int32
}

///|
/// Default production-safe `AsyncConfig` preset.
pub fn AsyncConfig::preset() -> AsyncConfig {
  {
    max_batch_size: 64,
    auto_promote_lag: 16UL,
    lease_duration_ns: 500_000_000UL,
    max_clock_drift_ns: 50_000_000UL,
    heartbeat_interval_ticks: 1,
  }
}

///|
/// Resolve an `AsyncConfig` with `@moonknob.Merge` (`preset < config < flat`).
pub fn AsyncConfig::resolve(
  preset? : AsyncConfig,
  config? : AsyncConfig,
  max_batch_size? : Int32,
  auto_promote_lag? : UInt64,
  lease_duration_ns? : UInt64,
  max_clock_drift_ns? : UInt64,
  heartbeat_interval_ticks? : Int32,
) -> AsyncConfig {
  let m = @moonknob.Merge::new(@moonknob.Wins::Extra)
  let base = preset.unwrap_or(AsyncConfig::preset())
  let mid_batch = match config {
    Some(c) =>
      m.pick("max_batch_size", base.max_batch_size, Some(c.max_batch_size))
    None => base.max_batch_size
  }
  let mid_lag = match config {
    Some(c) =>
      m.pick(
        "auto_promote_lag",
        base.auto_promote_lag,
        Some(c.auto_promote_lag),
      )
    None => base.auto_promote_lag
  }
  let mid_lease = match config {
    Some(c) =>
      m.pick(
        "lease_duration_ns",
        base.lease_duration_ns,
        Some(c.lease_duration_ns),
      )
    None => base.lease_duration_ns
  }
  let mid_drift = match config {
    Some(c) =>
      m.pick(
        "max_clock_drift_ns",
        base.max_clock_drift_ns,
        Some(c.max_clock_drift_ns),
      )
    None => base.max_clock_drift_ns
  }
  let mid_hb = match config {
    Some(c) =>
      m.pick(
        "heartbeat_interval_ticks",
        base.heartbeat_interval_ticks,
        Some(c.heartbeat_interval_ticks),
      )
    None => base.heartbeat_interval_ticks
  }
  {
    max_batch_size: m.pick("max_batch_size", mid_batch, max_batch_size),
    auto_promote_lag: m.pick("auto_promote_lag", mid_lag, auto_promote_lag),
    lease_duration_ns: m.pick("lease_duration_ns", mid_lease, lease_duration_ns),
    max_clock_drift_ns: m.pick(
      "max_clock_drift_ns", mid_drift, max_clock_drift_ns,
    ),
    heartbeat_interval_ticks: m.pick(
      "heartbeat_interval_ticks", mid_hb, heartbeat_interval_ticks,
    ),
  }
}

///|
/// Return the ids of all `Learner` nodes whose replication lag is within
/// `max_lag` entries of the leader's last log index, ready for auto-promotion.
pub fn AsyncNode::learners_ready_to_promote(
  self : AsyncNode,
  max_lag : UInt64,
) -> Array[String] {
  let out : Array[String] = []
  let st = self.raw.full_status()
  if st.basic.leader != Some(self.raw.node().id()) {
    return out
  }
  let last = self.raw.node().node().last_log_index()
  for ps in st.progress {
    if ps.is_learner {
      let lag = if last >= ps.match_index { last - ps.match_index } else { 0UL }
      if lag <= max_lag {
        out.push(ps.id)
      }
    }
  }
  out.sort()
  out
}

///|
/// Run `rounds` tick cycles on this node, draining any `Ready` batch and
/// optionally auto-promoting caught-up learners within `auto_promote_lag`.
pub async fn AsyncNode::drive_rounds(
  self : AsyncNode,
  rounds : Int32,
  auto_promote_lag? : UInt64,
) -> Int32 {
  let mut applied = 0
  for _ in 0..<rounds {
    applied = applied + self.tick()
    if auto_promote_lag is Some(lag) {
      for id in self.learners_ready_to_promote(lag) {
        applied = applied +
          self.propose_conf({
            change_type: @conf.ConfChangeType::AddNode,
            node_id: id,
          })
      }
    }
  }
  applied
}
