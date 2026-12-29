// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
/// Identifier of one Raft consensus group (Region / Shard) hosted by a node.
pub type GroupId = UInt64

///|
/// A Raft protocol message tagged with its owning consensus group.
pub(all) struct GroupMessage {
  group_id : GroupId
  msg : @raftpb.Message
}

///|
/// One coalesced outbound heartbeat frame carrying all idle group heartbeats
/// bound for the same peer node `to` in a single transport packet.
#derive(Eq)
pub struct CoalescedHeartbeat {
  from : String
  to : String
  entries : Array[(GroupId, UInt64, UInt64)]
}

///|
/// Batch of durable log entries and optional hard state emitted by one group
/// during a shared `MultiRaft` poll cycle.
pub struct GroupAppend {
  group_id : GroupId
  entries : Array[@raftpb.Entry]
  hard_state : @raftpb.HardState?
}

///|
/// Three-layer merged configuration for `MultiRaft` (`Preset < Config < Flat`).
#derive(Eq)
pub struct MultiConfig {
  coalesce_heartbeats : Bool
  max_groups : Int32
  heartbeat_tick : Int32
  election_tick : Int32
}

///|
/// Default `MultiConfig` preset.
pub fn MultiConfig::preset() -> MultiConfig {
  {
    coalesce_heartbeats: true,
    max_groups: 4096,
    heartbeat_tick: 1,
    election_tick: 10,
  }
}

///|
/// Resolve a `MultiConfig` via `@moonknob.Merge` (`preset < config < flat`).
pub fn MultiConfig::resolve(
  preset? : MultiConfig,
  config? : MultiConfig,
  coalesce_heartbeats? : Bool,
  max_groups? : Int32,
  heartbeat_tick? : Int32,
  election_tick? : Int32,
) -> MultiConfig {
  let m = @moonknob.Merge::new(@moonknob.Wins::Extra)
  let base = preset.unwrap_or(MultiConfig::preset())
  let mid_ch = match config {
    Some(c) =>
      m.pick(
        "coalesce_heartbeats",
        base.coalesce_heartbeats,
        Some(c.coalesce_heartbeats),
      )
    None => base.coalesce_heartbeats
  }
  let mid_mg = match config {
    Some(c) => m.pick("max_groups", base.max_groups, Some(c.max_groups))
    None => base.max_groups
  }
  let mid_hb = match config {
    Some(c) =>
      m.pick("heartbeat_tick", base.heartbeat_tick, Some(c.heartbeat_tick))
    None => base.heartbeat_tick
  }
  let mid_et = match config {
    Some(c) =>
      m.pick("election_tick", base.election_tick, Some(c.election_tick))
    None => base.election_tick
  }
  {
    coalesce_heartbeats: m.pick(
      "coalesce_heartbeats", mid_ch, coalesce_heartbeats,
    ),
    max_groups: m.pick("max_groups", mid_mg, max_groups),
    heartbeat_tick: m.pick("heartbeat_tick", mid_hb, heartbeat_tick),
    election_tick: m.pick("election_tick", mid_et, election_tick),
  }
}

///|
/// Aggregate output of one shared `MultiRaft::poll_ready` pass.
pub struct MultiReady {
  active_groups : Array[GroupId]
  appends : Array[GroupAppend]
  messages : Array[GroupMessage]
  heartbeats : Array[CoalescedHeartbeat]
}

///|
/// Total outbound wire frames after heartbeat coalescing.
pub fn MultiReady::wire_frame_count(self : MultiReady) -> Int32 {
  self.messages.length() + self.heartbeats.length()
}
