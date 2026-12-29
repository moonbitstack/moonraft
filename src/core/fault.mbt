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

///|
/// Set the per-message drop probability, in parts per thousand.
pub fn Cluster::set_drop(self : Cluster, permil : Int32) -> Unit {
  self.drop_permil = permil
}

///|
/// Set the maximum extra delivery delay, in ticks. Any value above zero also
/// reorders traffic, since messages sent together can arrive apart.
pub fn Cluster::set_delay(self : Cluster, max_delay : Int32) -> Unit {
  self.max_delay = max_delay
}

///|
/// Split the cluster so that the two id groups cannot exchange messages. Nodes
/// inside a group still reach each other; nodes not listed keep their group.
pub fn Cluster::partition(
  self : Cluster,
  group_a : Array[String],
  group_b : Array[String],
) -> Unit {
  let ga = self.next_group
  let gb = self.next_group + 1
  self.next_group = self.next_group + 2
  for id in group_a {
    self.part[id] = ga
  }
  for id in group_b {
    self.part[id] = gb
  }
}

///|
/// Cut one node off from every other node.
pub fn Cluster::isolate(self : Cluster, id : String) -> Unit {
  self.part[id] = self.next_group
  self.next_group = self.next_group + 1
}

///|
/// Heal all partitions: every node shares one network again.
pub fn Cluster::heal(self : Cluster) -> Unit {
  for id in self.ids {
    self.part[id] = 0
  }
  self.blocked_links.clear()
}

///|
/// Block traffic strictly in one direction (`from -> to`), modelling an
/// asymmetric half-duplex network partition.
pub fn Cluster::partition_one_way(
  self : Cluster,
  from : String,
  to : String,
) -> Unit {
  self.blocked_links[from + "->" + to] = true
}

///|
/// Restore a previously blocked unidirectional link (`from -> to`).
pub fn Cluster::heal_link(self : Cluster, from : String, to : String) -> Unit {
  self.blocked_links.remove(from + "->" + to)
}

///|
/// Configure synthetic clock drift in parts per thousand for node `id`
/// (positive runs faster, negative runs slower).
pub fn Cluster::set_clock_drift(
  self : Cluster,
  id : String,
  drift_permil : Int32,
) -> Unit {
  self.clock_drift[id] = drift_permil
}

///|
/// Read the configured clock drift (in parts per thousand) for node `id`.
pub fn Cluster::clock_drift_of(self : Cluster, id : String) -> Int32 {
  self.clock_drift.get(id).unwrap_or(0)
}

///|
/// Simulate a WAL tail tear by truncating the last `drop_bytes` bytes.
pub fn tear_wal_tail(data : Bytes, drop_bytes : Int32) -> Bytes {
  if drop_bytes <= 0 || drop_bytes >= data.length() {
    return b""
  }
  data[:data.length() - drop_bytes].to_owned()
}

///|
/// Stop a node: it no longer ticks and all traffic to or from it is dropped,
/// modelling a crash. Its state is retained, so `restart` brings it back as it
/// would return after reloading from stable storage.
pub fn Cluster::crash(self : Cluster, id : String) -> Unit {
  self.down[id] = true
}

///|
/// Bring a stopped node back.
pub fn Cluster::restart(self : Cluster, id : String) -> Unit {
  self.down[id] = false
}

///|
/// Whether `id` is currently stopped.
pub fn Cluster::is_down(self : Cluster, id : String) -> Bool {
  self.down.get(id) == Some(true)
}

///|
/// Whether a message from `from` to `to` can be delivered: both endpoints up
/// and in the same network partition.
fn Cluster::reachable(self : Cluster, from : String, to : String) -> Bool {
  if self.down.get(from) == Some(true) || self.down.get(to) == Some(true) {
    return false
  }
  if self.blocked_links.get(from + "->" + to) == Some(true) {
    return false
  }
  // Only simulated nodes emit messages, and every simulated node is registered
  // in `part`, so the sender's group is always present. The recipient may be a
  // peer added by a configuration change that this cluster never instantiated;
  // such an id defaults to group 0 (its messages are later dropped when the node
  // lookup fails in `deliver_due`).
  let ga = self.part[from]
  let gb = self.part.get(to).unwrap_or(0)
  ga == gb
}
