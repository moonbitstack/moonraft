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
/// Resolve a `Config` using `@moonknob.Merge` three-layer precedence:
/// `preset < config < flat` (explicit parameter overrides win over `config`,
/// which wins over `preset`). Preserves full `Config::new`/`validate` compat.
pub fn Config::resolve(
  id : String,
  peers : Array[String],
  preset? : Config,
  config? : Config,
  election_tick? : Int32,
  heartbeat_tick? : Int32,
  max_msg_bytes? : UInt64,
  max_uncommitted_size? : UInt64,
  max_inflight? : Int32,
  max_inflight_bytes? : UInt64,
  check_quorum? : Bool,
  pre_vote? : Bool,
  read_only_option? : ReadOnlyOption,
  step_down_on_removal? : Bool,
  disable_proposal_forwarding? : Bool,
  disable_conf_change_validation? : Bool,
  async_storage_writes? : Bool,
  max_committed_size? : UInt64,
  applied? : UInt64,
  seed? : UInt64,
) -> Config raise ConfigError {
  let m = @moonknob.Merge::new(@moonknob.Wins::Extra)
  let base = match preset {
    Some(p) => p
    None => Config::new(id, peers)
  }
  let mid_et = match config {
    Some(c) =>
      m.pick("election_tick", base.election_tick, Some(c.election_tick))
    None => base.election_tick
  }
  let mid_hb = match config {
    Some(c) =>
      m.pick("heartbeat_tick", base.heartbeat_tick, Some(c.heartbeat_tick))
    None => base.heartbeat_tick
  }
  let mid_msg = match config {
    Some(c) =>
      m.pick("max_msg_bytes", base.max_msg_bytes, Some(c.max_msg_bytes))
    None => base.max_msg_bytes
  }
  let mid_unc = match config {
    Some(c) =>
      m.pick(
        "max_uncommitted_size",
        base.max_uncommitted_size,
        Some(c.max_uncommitted_size),
      )
    None => base.max_uncommitted_size
  }
  let mid_inf = match config {
    Some(c) => m.pick("max_inflight", base.max_inflight, Some(c.max_inflight))
    None => base.max_inflight
  }
  let mid_infb = match config {
    Some(c) =>
      m.pick(
        "max_inflight_bytes",
        base.max_inflight_bytes,
        Some(c.max_inflight_bytes),
      )
    None => base.max_inflight_bytes
  }
  let mid_cq = match config {
    Some(c) => m.pick("check_quorum", base.check_quorum, Some(c.check_quorum))
    None => base.check_quorum
  }
  let mid_pv = match config {
    Some(c) => m.pick("pre_vote", base.pre_vote, Some(c.pre_vote))
    None => base.pre_vote
  }
  let mid_ro = match config {
    Some(c) =>
      m.pick(
        "read_only_option",
        base.read_only_option,
        Some(c.read_only_option),
      )
    None => base.read_only_option
  }
  let mid_sdr = match config {
    Some(c) =>
      m.pick(
        "step_down_on_removal",
        base.step_down_on_removal,
        Some(c.step_down_on_removal),
      )
    None => base.step_down_on_removal
  }
  let mid_dpf = match config {
    Some(c) =>
      m.pick(
        "disable_proposal_forwarding",
        base.disable_proposal_forwarding,
        Some(c.disable_proposal_forwarding),
      )
    None => base.disable_proposal_forwarding
  }
  let mid_dcc = match config {
    Some(c) =>
      m.pick(
        "disable_conf_change_validation",
        base.disable_conf_change_validation,
        Some(c.disable_conf_change_validation),
      )
    None => base.disable_conf_change_validation
  }
  let mid_asw = match config {
    Some(c) =>
      m.pick(
        "async_storage_writes",
        base.async_storage_writes,
        Some(c.async_storage_writes),
      )
    None => base.async_storage_writes
  }
  let mid_mcs = match config {
    Some(c) =>
      m.pick(
        "max_committed_size",
        base.max_committed_size,
        Some(c.max_committed_size),
      )
    None => base.max_committed_size
  }
  let mid_app = match config {
    Some(c) => m.pick("applied", base.applied, Some(c.applied))
    None => base.applied
  }
  let mid_seed = match config {
    Some(c) => m.pick("seed", base.seed, Some(c.seed))
    None => base.seed
  }
  let out : Config = {
    id,
    peers,
    election_tick: m.pick("election_tick", mid_et, election_tick),
    heartbeat_tick: m.pick("heartbeat_tick", mid_hb, heartbeat_tick),
    max_msg_bytes: m.pick("max_msg_bytes", mid_msg, max_msg_bytes),
    max_uncommitted_size: m.pick(
      "max_uncommitted_size", mid_unc, max_uncommitted_size,
    ),
    max_inflight: m.pick("max_inflight", mid_inf, max_inflight),
    max_inflight_bytes: m.pick(
      "max_inflight_bytes", mid_infb, max_inflight_bytes,
    ),
    check_quorum: m.pick("check_quorum", mid_cq, check_quorum),
    pre_vote: m.pick("pre_vote", mid_pv, pre_vote),
    read_only_option: m.pick("read_only_option", mid_ro, read_only_option),
    step_down_on_removal: m.pick(
      "step_down_on_removal", mid_sdr, step_down_on_removal,
    ),
    disable_proposal_forwarding: m.pick(
      "disable_proposal_forwarding", mid_dpf, disable_proposal_forwarding,
    ),
    disable_conf_change_validation: m.pick(
      "disable_conf_change_validation", mid_dcc, disable_conf_change_validation,
    ),
    async_storage_writes: m.pick(
      "async_storage_writes", mid_asw, async_storage_writes,
    ),
    max_committed_size: m.pick(
      "max_committed_size", mid_mcs, max_committed_size,
    ),
    applied: m.pick("applied", mid_app, applied),
    logger: match config {
      Some(c) => c.logger
      None => base.logger
    },
    tracer: match config {
      Some(c) => c.tracer
      None => base.tracer
    },
    seed: m.pick("seed", mid_seed, seed),
  }
  out.validate()
  out
}
