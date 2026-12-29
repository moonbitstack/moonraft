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
/// Voluntarily forget the current leader so this node can start an election
/// without waiting out the election timeout (etcd's `ForgetLeader`).
pub fn RawNode::forget_leader(self : RawNode) -> Unit {
  self.raft.forget_leader()
}

///|
/// Report that a message to `id` could not be delivered (etcd's
/// `ReportUnreachable`): the leader stops streaming to that follower until it
/// responds again.
pub fn RawNode::report_unreachable(self : RawNode, id : String) -> Unit {
  self.raft.report_unreachable(id)
}

///|
/// Report the outcome of a snapshot sent to `id` (etcd's `ReportSnapshot`):
/// `reject` true means the follower could not apply it, so the leader retries.
pub fn RawNode::report_snapshot(
  self : RawNode,
  id : String,
  reject : Bool,
) -> Unit {
  self.raft.report_snapshot(id, reject)
}

///|
/// This server's basic status (etcd's `BasicStatus`): id, term, vote, commit,
/// leader and role, without the per-follower progress map.
pub fn RawNode::basic_status(self : RawNode) -> RaftStatus {
  self.raft.status()
}

///|
/// This server's full status (etcd's `Status`): basic status plus the
/// per-follower progress view and the current configuration.
pub fn RawNode::full_status(self : RawNode) -> FullStatus {
  self.raft.full_status()
}

///|
/// Visit each follower's progress (etcd's `WithProgress`).
pub fn RawNode::with_progress(
  self : RawNode,
  visit : (String, ProgressStatus) -> Unit,
) -> Unit {
  self.raft.with_progress(visit)
}

///|
/// The entries appended but not yet persisted by the application (etcd's
/// `nextUnstableEnts`): the unstable tail not already being written.
fn RawNode::next_unstable(self : RawNode) -> Array[Entry] {
  self.log.next_unstable_ents()
}

///|
/// The committed-but-unapplied entries ready to hand to the state machine
/// (etcd's `nextCommittedEnts`). In the synchronous contract the caller persists
/// `entries` before applying these, so committed entries need not be capped at
/// the last stable index (etcd's `applyUnstableEntries` == `!asyncStorageWrites`):
/// a freshly committed entry surfaces as both `entries` and `committed_entries` in
/// the same `Ready`. Under async writes application waits for the append ack, so
/// they are capped at the stable index.
fn RawNode::next_committed(self : RawNode) -> Array[Entry] {
  self.log.next_committed_ents(!self.async_storage)
}

///|
/// Assemble a `Ready` without committing to handle it (etcd's
/// `readyWithoutAccept`): a pure read that leaves the buffered messages, read
/// states, and cursors untouched, so a caller may inspect pending work and
/// decide not to consume it.
pub fn RawNode::ready_without_accept(self : RawNode) -> Ready {
  self.sync_log()
  let node = self.raft.node()
  let entries = self.next_unstable()
  let committed = self.next_committed()
  let snapshot = self.log.next_unstable_snapshot()
  let soft = self.raft.soft_state()
  let hard = node.hard_state()
  let hard_changed = hard != self.prev_hard
  let mut storage_append : StorageAppend? = None
  let mut storage_apply : StorageApply? = None
  if self.async_storage {
    // Hand the append (entries + any hard-state change) to the local append
    // thread. The response attests the current last (index, term) — not the last
    // of `entries` — so that a response arriving after a term change is dropped
    // (see StorageAppendResp / newStorageAppendResp).
    // A response waiting for durability needs an append to ride on, even when
    // nothing else is being written (etcd's `needStorageAppendMsg`).
    if !entries.is_empty() ||
      hard_changed ||
      snapshot is Some(_) ||
      self.raft.has_deferred() {
      let resp : StorageAppendResp = if self.log.has_next_or_in_progress_unstable_ents() {
        let last = self.log.last_entry_id()
        { index: last.index, log_term: last.term, term: node.current_term(), }
      } else {
        { index: 0, log_term: 0, term: node.current_term(), }
      }
      storage_append = Some({
        entries,
        hard_state: if hard_changed {
          Some(hard)
        } else {
          None
        },
        snapshot,
        resp,
        responses: self.raft.deferred_responses(),
      })
    }
    if !committed.is_empty() {
      storage_apply = Some({
        entries: committed,
        resp: { entries: committed, },
      })
    }
  }
  // Outbound work first, then the acknowledgements that were waiting for the
  // state they attest (etcd appends `msgsAfterAppend` to `Messages` in the same
  // order). Under async writes they travel inside the append directive instead.
  let messages = self.msgs.copy()
  if !self.async_storage {
    for m in self.raft.deferred_responses() {
      if m.to != self.raft.id {
        messages.push(m)
      }
    }
  }
  {
    soft_state: if soft == self.prev_soft {
      None
    } else {
      Some(soft)
    },
    hard_state: if hard_changed {
      Some(hard)
    } else {
      None
    },
    read_states: self.read_states.copy(),
    entries,
    snapshot,
    committed_entries: committed,
    messages,
    must_sync: must_sync(hard, self.prev_hard, entries.length()),
    storage_append,
    storage_apply,
  }
}

///|
/// Record that the caller has taken the given `Ready` and will handle it
/// (etcd's `acceptReady`): adopt the reported soft/hard states as the new
/// baseline, drop the served read states, and clear the drained message buffer.
/// The stable/applied watermarks move in `advance`, not here.
fn RawNode::accept_ready(self : RawNode, rd : Ready) -> Unit {
  if rd.soft_state is Some(s) {
    self.prev_soft = s
  }
  if rd.hard_state is Some(h) {
    self.prev_hard = h
  }
  // Mark the reported entries and committed entries as being written / applied,
  // so the next Ready does not re-offer them. `accept_unstable` is called
  // unconditionally, as in etcd's `acceptReady` (a no-op when the unstable tail is
  // empty or already in progress).
  self.log.accept_unstable()
  let c = rd.committed_entries.length()
  if c > 0 {
    self.log.accept_applying(
      rd.committed_entries[c - 1].index,
      ents_size(rd.committed_entries[:]),
      !self.async_storage,
    )
  }
  if !rd.read_states.is_empty() {
    self.read_states.clear()
  }
  self.msgs.clear()
  if self.async_storage {
    // The deferred responses travelled with the append directive, so the node
    // no longer holds them: the storage thread steps them when the write is
    // durable.
    self.raft.take_deferred() |> ignore
  } else {
    // A response addressed to ourselves is stepped at the advance boundary —
    // that is what makes a persisted vote turn into a leader and a persisted
    // append turn into a commit *after* the Ready that carried them (etcd's
    // `stepsOnAdvance`). The ones addressed to peers already left in `Messages`.
    for m in self.raft.take_deferred() {
      if m.to == self.raft.id {
        self.steps_on_advance.push(m)
      }
    }
  }
}

///|
/// Take the outstanding work and commit to handling it (etcd's `Ready`): the
/// same batch as `ready_without_accept`, but the messages are now drained and
/// the soft/hard baseline advanced, so the next `Ready` reports only new work.
/// The returned batch *must* be handled and passed back to `advance`.
pub fn RawNode::ready(self : RawNode) -> Ready {
  let rd = self.ready_without_accept()
  self.accept_ready(rd)
  rd
}

///|
/// Whether any work is outstanding (etcd's `HasReady`): a soft- or hard-state
/// change, buffered messages, entries to persist or apply, or pending read
/// states. Lets a driver skip building a `Ready` when the node is idle.
pub fn RawNode::has_ready(self : RawNode) -> Bool {
  self.sync_log()
  if self.raft.soft_state() != self.prev_soft {
    return true
  }
  let hard = self.raft.node().hard_state()
  if !hard.is_empty() && hard != self.prev_hard {
    return true
  }
  if self.log.has_next_unstable_snapshot() {
    return true
  }
  if !self.msgs.is_empty() || self.raft.has_deferred() {
    return true
  }
  if !self.next_unstable().is_empty() {
    return true
  }
  if !self.next_committed().is_empty() {
    return true
  }
  if !self.read_states.is_empty() {
    return true
  }
  false
}

///|
/// Persist a `Ready`'s entries to stable storage (etcd's `storage.Append(rd.
/// Entries)`, which the caller runs *before* applying `committed_entries`). This
/// is the first half of handling a synchronous `Ready`: the caller `store`s, then
/// applies `committed_entries`, then calls `advance`. A no-op under async writes,
/// where the append is instead driven by `StorageAppend` + `step_append_resp`.
pub fn RawNode::store(self : RawNode, rd : Ready) -> Unit {
  if self.async_storage {
    return
  }
  if !rd.entries.is_empty() {
    self.log.commit_stable(rd.entries)
  }
  // Persisting the snapshot to stable storage is acknowledged by dropping it from
  // the unstable tail (etcd's `appliedSnap` -> `stableSnapTo`); the mirror's
  // storage already carries the baseline from `reflect_snapshot`, so the tail is
  // simply cleared and the applied cursor caught up to the snapshot index.
  if rd.snapshot is Some(s) {
    self.log.stable_snap_to(s.last_index)
    self.log.applied_to(s.last_index, 0)
  }
}

///|
/// Notify the driver that the last `Ready` has been handled (etcd's `Advance`):
/// its entries were persisted (by `store`) and its committed entries applied, so
/// move the applied cursor past them. The stable watermark already moved in
/// `store`. Under async writes the responses drive the cursors instead, and the
/// deferred responses travel with the append directive.
///
/// The self-addressed responses that waited for durability are stepped here (etcd
/// keeps them in `stepsOnAdvance`), which is what turns a just-persisted vote into
/// a leader or a just-persisted append into a commit.
pub fn RawNode::advance(self : RawNode, rd : Ready) -> Unit {
  if self.async_storage {
    return
  }
  let c = rd.committed_entries.length()
  if c != 0 {
    let last = rd.committed_entries[c - 1].index
    self.log.applied_to(last, ents_size(rd.committed_entries[:]))
    // Applying the committed entries releases their uncommitted-tail quota
    // (etcd releases at apply time, not commit time), advances the core's applied
    // watermark, and is where a committed configuration change takes effect — so
    // the messages it emits (a probe to a new peer) are collected here.
    //
    // This runs *before* the durability responses below because that is the
    // caller's side of the contract: an application applies `CommittedEntries`
    // and only then calls `Advance` (etcd's `ApplyConfChange` therefore sees the
    // pre-advance commit index). A config change that is applied first probes the
    // newly added peers with the commit index in force at that moment.
    self.raft.advance_applied(last)
    for m in self.raft.take_pending() {
      self.msgs.push(m)
    }
  }
  // Then release the responses that waited for durability: stepping them can
  // commit the entries that just became durable and broadcast the new commit.
  for m in self.steps_on_advance {
    self.record(self.raft.step(m))
  }
  self.steps_on_advance.clear()
}
