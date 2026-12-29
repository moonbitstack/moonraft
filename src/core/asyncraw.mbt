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
/// Reconcile the log with the consensus core: fold any entries the core has
/// appended (or a divergent suffix it rewrote) into the unstable tail, and pull
/// the commit index forward. The core keeps the authoritative log on `Node`;
/// this is where that truth flows into the unstable/stable split the driver
/// reports. Committed entries never change, so the scan starts just past them.
fn RawNode::sync_log(self : RawNode) -> Unit {
  let node = self.raft.node()
  // A snapshot the core installed since the last sync (a follower digesting a
  // leader-sent snapshot) has discarded the core's log below its baseline. Rebuild
  // the mirror on that baseline and hand the snapshot to the unstable tail, so it
  // surfaces once through `Ready.snapshot` — etcd's `raftLog.restore`, which the
  // consumer persists and then acknowledges via `stable_snap_to`. A local
  // compaction moves the same `snapshot_index` but installs nothing, so the count
  // of installs — not the index — is what makes a snapshot real.
  if node.snapshots_installed != self.seen_snap_installs {
    self.seen_snap_installs = node.snapshots_installed
    self.reflect_snapshot({
      last_index: node.snapshot_index,
      last_term: node.snapshot_term,
      data: node.snapshot_data,
      conf_state: self.raft.conf_state(),
    })
  }
  let node_last = node.last_log_index()
  let mut i = self.log.committed() + 1
  let known_last = self.log.last_index()
  while i <= node_last && i <= known_last {
    if node.term_at(i) != self.log.zero_term_on_out_of_bounds(i) {
      break
    }
    i = i + 1
  }
  if i <= node_last {
    // Upstream's `raftLog.findConflict` names a real conflict; then
    // `unstable.truncateAndAppend` reports which branch the append takes, in its
    // exact order — a plain append (fromIndex == offset + len) says nothing.
    if i <= known_last {
      self.raft.logger.log(
        Info,
        "found conflict at index \{i} [existing term: \{self.log.zero_term_on_out_of_bounds(i)}, conflicting term: \{node.term_at(i)}]",
      )
    }
    let offset = self.log.unstable_offset()
    let end = offset + self.log.unstable_entries_len().to_uint64()
    if i == end {
      // pure append: no diagnostic
    } else if i <= offset {
      self.raft.logger.log(Info, "replace the unstable entries from index \{i}")
    } else {
      self.raft.logger.log(
        Info,
        "truncate the unstable entries before index \{i}",
      )
    }
    self.log.append(node.entries_after(i - 1)) |> ignore
  }
  let last = self.log.last_index()
  self.log.commit_to(
    if node.commit_index < last {
      node.commit_index
    } else {
      last
    },
  )
  // A read confirmed by the core (a lease read, or a safe read a heartbeat quorum
  // has now acknowledged) lives in the core's read-state buffer; fold it into the
  // driver's so it surfaces in the next Ready and is cleared on accept.
  for rs in self.raft.take_read_states() {
    self.read_states.push(rs)
  }
}

///|
/// Rebuild the log mirror on a freshly installed snapshot baseline and place the
/// snapshot in the unstable tail (etcd's `raftLog.restore`). Storage is reseeded
/// to the baseline alone; any entries the core holds past it are folded back in by
/// the caller (`sync_log`). The snapshot then flows out through one `Ready` and is
/// cleared from the tail once the consumer persists it (`store` / `stable_snap_to`).
fn RawNode::reflect_snapshot(self : RawNode, snap : Snapshot) -> Unit {
  let storage = MemoryStorage::new()
  storage.seed_snapshot(snap)
  let log = RaftLog::new_with_size(storage, self.max_committed)
  log.restore(snap)
  self.log = log
  self.storage = storage
  self.reflected_snap = snap.last_index
}

///|
/// Drop the durable prefix below `new_first_index` after a local compaction
/// (etcd's `MemoryStorage.Compact`, which the rafttest `compact` command drives
/// on the node's storage). The core's own log has already been truncated by
/// `Node::compact`; this keeps the durable mirror in step so what a reader sees
/// is the post-compaction log. A request past the last durable index cannot be
/// honoured and is ignored, as the storage contract allows.
pub fn RawNode::compact_storage(
  self : RawNode,
  new_first_index : UInt64,
) -> Unit {
  let last = self.log.storage_last_index()
  if new_first_index == 0UL || new_first_index > last {
    // Nothing durable to compact to: the durable log does not reach that index
    // (the mirror only holds what the driver has been handed so far).
    return
  }
  self.storage.compact(new_first_index) catch {
    _ => ()
  }
}

///|
/// Return a `StorageAppend` acknowledgement: the entries have been made durable.
/// The confirmed unstable prefix moves into stable storage and the unstable tail
/// is truncated — but only if the response is not stale: a response whose term is
/// below the node's current term (a later term has taken over) is ignored, and
/// the ABA guard in `async_stabilize` further requires the unstable log to still
/// hold that `(index, log_term)`.
pub fn RawNode::step_append_resp(
  self : RawNode,
  resp : StorageAppendResp,
) -> Unit {
  let term = self.raft.node().current_term()
  if resp.term < term {
    // The write completed, but the entries it attests belong to a log this node
    // has since replaced: confirming them would mark the *new* entries at those
    // indices durable. etcd reports the dropped confirmation and still honours
    // any snapshot the write carried, because snapshot contents are committed
    // and therefore term-independent.
    if resp.index != 0 {
      self.raft.logger.log(
        Info,
        "\{self.raft.id} [term: \{term}] ignored entry appends from a MsgStorageAppendResp message with lower term [term: \{resp.term}]",
      )
    }
    return
  }
  match self.log.async_stabilize_checked(resp.index, resp.log_term) {
    Stabilized => ()
    Missing =>
      self.raft.logger.log(
        Info,
        "entry at index \{resp.index} missing from unstable log; ignoring",
      )
    MatchedSnapshot =>
      self.raft.logger.log(
        Info,
        "entry at index \{resp.index} matched unstable snapshot; ignoring",
      )
    TermMismatch(existing_term~) =>
      self.raft.logger.log(
        Info,
        "entry at (index,term)=(\{resp.index},\{resp.log_term}) mismatched with entry at (\{resp.index},\{existing_term}) in unstable log; ignoring",
      )
  }
  // etcd carries the snapshot on the MsgStorageAppendResp and stabilizes it there;
  // our response does not name it, so a pending snapshot (guarded by the same
  // non-stale term check above) is acknowledged on the append that carried it.
  if self.log.pending_snapshot_index() is Some(idx) {
    self.log.stable_snap_to(idx)
    self.log.applied_to(idx, 0)
  }
}

///|
/// Write an append directive's entries to this driver's durable storage without
/// moving the stable watermark — what the local append thread of an async-storage
/// deployment does on its own schedule (etcd's rafttest `processAppend`). The
/// write is unconditional: an append that lost a race against a newer term still
/// lands, and the acknowledgement it produces is then ignored.
pub fn RawNode::append_stable(self : RawNode, entries : Array[Entry]) -> Unit {
  self.log.append_stable(entries)
}

///|
/// Return a `StorageApply` acknowledgement: the committed entries have been
/// applied. Advance the applied cursor and release the applied entries' quota.
/// Committed entries are term-independent, so there is no staleness check.
pub fn RawNode::step_apply_resp(
  self : RawNode,
  resp : StorageApplyResp,
) -> Unit {
  let n = resp.entries.length()
  if n == 0 {
    return
  }
  let last = resp.entries[n - 1].index
  self.log.applied_to(last, ents_size(resp.entries[:]))
  self.raft.advance_applied(last)
}

///|
/// This server's status snapshot (etcd's `Status`/`BasicStatus`).
pub fn RawNode::status(self : RawNode) -> RaftStatus {
  self.raft.status()
}

///|
/// Drive the node to quiescence for a caller that owns message delivery: keep
/// taking a `Ready`, treat its entries as persisted and its committed entries as
/// applied via `advance`, and collect every outbound message, until no work
/// remains. Returns the messages a transport would deliver. This is the plain,
/// synchronous read of the Ready/Advance loop that single-node drivers and the
/// browser demo run in place of a goroutine.
pub fn RawNode::stabilize(self : RawNode) -> Array[Message] {
  let out : Array[Message] = []
  while self.has_ready() {
    let rd = self.ready()
    for m in rd.messages {
      out.push(m)
    }
    // The full synchronous cycle in one place: persist, (implicitly apply), then
    // advance. A caller with its own state machine runs the same three steps.
    self.store(rd)
    self.advance(rd)
  }
  out
}
