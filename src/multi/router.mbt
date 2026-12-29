// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
/// Pure Sans-I/O Multi-Raft multiplexer hosting up to thousands of consensus
/// groups on a single shared tick wheel with per-peer coalesced heartbeats and
/// batched WAL append aggregation.
pub struct MultiRaft {
  node_id : String
  config : MultiConfig
  groups : Map[GroupId, @core.RawNode]
  dirty : Map[GroupId, Bool]
}

///|
/// Create a `MultiRaft` host for `node_id`.
pub fn MultiRaft::new(node_id : String, config? : MultiConfig) -> MultiRaft {
  {
    node_id,
    config: config.unwrap_or(MultiConfig::preset()),
    groups: Map([]),
    dirty: Map([]),
  }
}

///|
/// Register a `RawNode` under `group_id`.
pub fn MultiRaft::add_group(
  self : MultiRaft,
  group_id : GroupId,
  raw : @core.RawNode,
) -> Unit {
  self.groups[group_id] = raw
  self.dirty[group_id] = true
}

///|
/// Remove a consensus group from this host.
pub fn MultiRaft::remove_group(self : MultiRaft, group_id : GroupId) -> Unit {
  self.groups.remove(group_id)
  self.dirty.remove(group_id)
}

///|
/// Number of hosted Raft groups.
pub fn MultiRaft::group_count(self : MultiRaft) -> Int32 {
  self.groups.length()
}

///|
/// Access the underlying `RawNode` for `group_id`, if registered.
pub fn MultiRaft::group(self : MultiRaft, group_id : GroupId) -> @core.RawNode? {
  self.groups.get(group_id)
}

///|
/// Advance the shared logical clock for every hosted group and mark any group
/// with pending `Ready` work as dirty.
pub fn MultiRaft::tick_all(self : MultiRaft) -> Int32 {
  let mut awakened = 0
  for gid, raw in self.groups {
    raw.tick()
    if raw.has_ready() {
      self.dirty[gid] = true
      awakened = awakened + 1
    }
  }
  awakened
}

///|
/// Deliver an inbound `GroupMessage` to its target group and wake it if ready.
pub fn MultiRaft::step(self : MultiRaft, gm : GroupMessage) -> Bool {
  guard self.groups.get(gm.group_id) is Some(raw) else { return false }
  let ok = raw.step_checked(gm.msg)
  if ok && raw.has_ready() {
    self.dirty[gm.group_id] = true
  }
  ok
}

///|
/// Poll only dirty/active groups, aggregate WAL appends, and coalesce outbound
/// `Heartbeat` frames by destination peer so `G` idle groups emit `O(peers)`
/// frames instead of `O(G * peers)`.
pub fn MultiRaft::poll_ready(self : MultiRaft) -> MultiReady {
  let active_groups : Array[GroupId] = []
  let appends : Array[GroupAppend] = []
  let messages : Array[GroupMessage] = []
  let hb_by_peer : Map[String, Array[(GroupId, UInt64, UInt64)]] = Map([])
  let dirty_ids : Array[GroupId] = []
  for gid, is_dirty in self.dirty {
    if is_dirty {
      dirty_ids.push(gid)
    }
  }
  dirty_ids.sort()
  self.dirty.clear()
  for gid in dirty_ids {
    guard self.groups.get(gid) is Some(raw) else { continue }
    if !raw.has_ready() {
      continue
    }
    active_groups.push(gid)
    let rd = raw.ready()
    if !rd.entries.is_empty() || rd.hard_state is Some(_) {
      appends.push({
        group_id: gid,
        entries: rd.entries,
        hard_state: rd.hard_state,
      })
    }
    raw.store(rd)
    for m in rd.messages {
      match m.payload {
        @raftpb.Payload::Heartbeat(args) if self.config.coalesce_heartbeats => {
          let list = match hb_by_peer.get(m.to) {
            Some(existing) => existing
            None => {
              let fresh : Array[(GroupId, UInt64, UInt64)] = []
              hb_by_peer[m.to] = fresh
              fresh
            }
          }
          list.push((gid, args.term, args.commit))
        }
        _ => messages.push({ group_id: gid, msg: m, })
      }
    }
    raw.advance(rd)
    if raw.has_ready() {
      self.dirty[gid] = true
    }
  }
  let peers : Array[String] = []
  for peer, _ in hb_by_peer {
    peers.push(peer)
  }
  peers.sort()
  let heartbeats : Array[CoalescedHeartbeat] = []
  for peer in peers {
    heartbeats.push({ from: self.node_id, to: peer, entries: hb_by_peer[peer], })
  }
  { active_groups, appends, messages, heartbeats, }
}
