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
/// Move `entries` from the unstable tail into stable storage, then mark them
/// stable — the persist half of a driver's Ready/Advance cycle.
pub fn RaftLog::commit_stable(self : RaftLog, entries : Array[Entry]) -> Unit {
  if entries.is_empty() {
    return
  }
  self.storage.append(entries)
  self.stable_to(entries[entries.length() - 1].id())
}

///|
/// What a stable-append acknowledgement did. The three no-op outcomes are named
/// rather than swallowed so the caller that owns a logger can report them the
/// way etcd's `unstable.stableTo` does.
pub(all) enum StableOutcome {
  /// The confirmation matched the unstable tail and the tail moved up.
  Stabilized
  /// The index is not held by the unstable tail at all.
  Missing
  /// The index matched the unstable snapshot baseline, not an entry.
  MatchedSnapshot
  /// The unstable tail holds a different term at that index, so the write that
  /// just completed belonged to a log this node has since replaced.
  TermMismatch(existing_term~ : UInt64)
}

///|
/// Acknowledge an asynchronous append made durable up to `(index, log_term)`:
/// move the confirmed unstable prefix into storage and truncate the unstable
/// tail. This is a no-op — the ABA guard — unless the unstable log *still* holds
/// `(index, log_term)`; if a later term rewrote that index, the stale ack must
/// not be mistaken for a confirmation of the new entries.
pub fn RaftLog::async_stabilize(
  self : RaftLog,
  index : UInt64,
  log_term : UInt64,
) -> Unit {
  self.async_stabilize_checked(index, log_term) |> ignore
}

///|
/// As `async_stabilize`, but names what happened so the driver can log the
/// ignored cases (etcd logs them from `unstable.stableTo`). An `index` of zero
/// means the write carried no entries and there is nothing to confirm.
pub fn RaftLog::async_stabilize_checked(
  self : RaftLog,
  index : UInt64,
  log_term : UInt64,
) -> StableOutcome {
  if index == 0 {
    return Stabilized
  }
  match self.unstable.maybe_term(index) {
    None => Missing
    Some(t) =>
      if index < self.unstable.offset {
        // The index is the snapshot baseline, not an entry of the tail.
        MatchedSnapshot
      } else if t != log_term {
        TermMismatch(existing_term=t)
      } else {
        self.storage.append(
          self.unstable.slice(self.unstable.offset, index + 1),
        )
        self.stable_to({ term: log_term, index, })
        Stabilized
      }
  }
}

///|
/// Write `entries` to durable storage without moving the stable watermark: the
/// append thread of an async-storage deployment persists what it was handed on
/// its own schedule, which is why a write can land after this node has already
/// replaced the same index under a newer term (etcd's rafttest `processAppend`).
pub fn RaftLog::append_stable(self : RaftLog, entries : Array[Entry]) -> Unit {
  self.storage.append(entries)
}

///|
/// The index of the first entry still durable in storage (etcd's
/// `Storage.FirstIndex`), which is what the rafttest `raft-log` command reads.
pub fn RaftLog::storage_first_index(self : RaftLog) -> UInt64 {
  self.storage.first_index()
}

///|
/// The index of the last entry durable in storage (etcd's `Storage.LastIndex`).
pub fn RaftLog::storage_last_index(self : RaftLog) -> UInt64 {
  self.storage.last_index()
}

///|
/// The entries currently durable in storage, in index order (etcd's
/// `Storage.Entries` as the rafttest `raft-log` command reads it). Empty when
/// storage holds nothing past its snapshot baseline.
pub fn RaftLog::stable_entries(self : RaftLog) -> Array[Entry] {
  let first = self.storage.first_index()
  let last = self.storage.last_index()
  if last < first {
    return []
  }
  self.storage.storage_entries(first, last + 1, no_limit) catch {
    _ => []
  }
}

///|
/// Confirm the unstable tail entries up to `id` are durably stored.
pub fn RaftLog::stable_to(self : RaftLog, id : EntryId) -> Unit {
  self.unstable.stable_to(id)
}

///|
/// Confirm the unstable snapshot at index `i` is durably stored.
pub fn RaftLog::stable_snap_to(self : RaftLog, i : UInt64) -> Unit {
  self.unstable.stable_snap_to(i)
}

///|
/// The index of the snapshot still held in the unstable tail, if any (whether or
/// not its write is in progress). Used to acknowledge a snapshot made durable
/// under async storage writes, where the append response does not name it.
pub fn RaftLog::pending_snapshot_index(self : RaftLog) -> UInt64? {
  self.unstable.snapshot.map(s => s.last_index)
}

///|
/// Mark the current unstable entries and snapshot as being written.
pub fn RaftLog::accept_unstable(self : RaftLog) -> Unit {
  self.unstable.accept_in_progress()
}

///|
/// The unstable entries ready to be written and not already in progress.
pub fn RaftLog::next_unstable_ents(self : RaftLog) -> Array[Entry] {
  self.unstable.next_entries()
}

///|
/// Whether any unstable entries are ready to be written.
pub fn RaftLog::has_next_unstable_ents(self : RaftLog) -> Bool {
  !self.next_unstable_ents().is_empty()
}

///|
/// Whether there are any unstable entries, whether or not already in progress.
pub fn RaftLog::has_next_or_in_progress_unstable_ents(self : RaftLog) -> Bool {
  !self.unstable.entries.is_empty()
}

///|
fn RaftLog::has_next_or_in_progress_snapshot(self : RaftLog) -> Bool {
  self.unstable.snapshot is Some(_)
}

///|
/// The unstable snapshot ready to be applied and not already in progress.
pub fn RaftLog::next_unstable_snapshot(self : RaftLog) -> Snapshot? {
  self.unstable.next_snapshot()
}

///|
/// Whether an unstable snapshot is ready to be applied.
pub fn RaftLog::has_next_unstable_snapshot(self : RaftLog) -> Bool {
  self.unstable.next_snapshot() is Some(_)
}

///|
/// Restore the log to a snapshot baseline: commit follows the snapshot forward,
/// and the unstable tail is replaced by it.
pub fn RaftLog::restore(self : RaftLog, s : Snapshot) -> Unit {
  self.committed = s.last_index
  self.unstable.restore(s)
}

///|
/// The most recent snapshot: the unstable one if present, else storage's.
pub fn RaftLog::snapshot(self : RaftLog) -> Snapshot raise StorageError {
  match self.unstable.snapshot {
    Some(s) => s
    None => self.storage.storage_snapshot()
  }
}
