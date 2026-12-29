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
/// The one way a `RaftLog` read can fail: the requested index predates the
/// snapshot baseline and has been compacted away. `slice` / `entries` /
/// `must_check_out_of_bounds` narrow the storage layer's four-variant
/// `StorageError` to this single mode at the boundary — a caller such as
/// `all_entries` then handles exactly the failure that can occur, and no wildcard
/// arm can silently swallow an `Unavailable` or contract-violating error (etcd
/// documents that `raftLog.slice` only ever returns `ErrCompacted`).
pub suberror LogCompacted

///|
fn u64_min(a : UInt64, b : UInt64) -> UInt64 {
  if a < b {
    a
  } else {
    b
  }
}

///|
fn u64_max(a : UInt64, b : UInt64) -> UInt64 {
  if a > b {
    a
  } else {
    b
  }
}

///|
/// The raft log (etcd's `raftLog`): a `MemoryStorage` of durable entries with an
/// `Unstable` in-memory tail layered on top, plus the commit/apply cursors.
///
/// `committed` is the highest index known committed on a quorum; `applying` and
/// `applied` track how far the state machine has been told to apply and has
/// finished applying. `applying_ents_size` / `max_applying_ents_size` bound the
/// bytes of committed-but-unapplied entries handed out at once, so a burst of
/// commits cannot force an unbounded apply batch (byte-level pagination).
pub struct RaftLog {
  storage : &RaftStorage
  unstable : Unstable
  mut committed : UInt64
  mut applying : UInt64
  mut applied : UInt64
  max_applying_ents_size : UInt64
  mut applying_ents_size : UInt64
  mut applying_ents_paused : Bool
}

///|
/// Recover a log from `storage`, positioned at the last compaction: committed,
/// applying and applied all start at `first_index - 1`, and the unstable tail is
/// empty just past `last_index`.
pub fn RaftLog::new(storage : MemoryStorage) -> RaftLog {
  RaftLog::new_with_size(storage, no_limit)
}

///|
/// As `new`, but capping the byte size of entries returned per apply batch.
pub fn RaftLog::new_with_size(
  storage : &RaftStorage,
  max_applying_ents_size : UInt64,
) -> RaftLog {
  let first = storage.first_index()
  let last = storage.last_index()
  {
    storage,
    unstable: Unstable::new(last + 1),
    committed: first - 1,
    applying: first - 1,
    applied: first - 1,
    max_applying_ents_size,
    applying_ents_size: 0,
    applying_ents_paused: false,
  }
}

///|
/// The index at which the unstable (not-yet-persisted) tail begins. An append that
/// rewrites an entry at or past this index replaces unstable entries rather than
/// extending them (etcd's `unstable.offset`).
pub fn RaftLog::unstable_offset(self : RaftLog) -> UInt64 {
  self.unstable.offset
}

///|
/// How many entries currently sit in the unstable tail. Together with
/// `unstable_offset` this is the anchor `unstable.truncateAndAppend` compares an
/// incoming append against.
pub fn RaftLog::unstable_entries_len(self : RaftLog) -> Int32 {
  self.unstable.entries.length()
}

///|
/// A one-line description of the log's cursors for debugging (etcd's
/// `raftLog.String()`).
pub fn RaftLog::to_string(self : RaftLog) -> String {
  "committed=\{self.committed}, applied=\{self.applied}, applying=\{self.applying}, unstable.offset=\{self.unstable.offset}, unstable.offsetInProgress=\{self.unstable.offset_in_progress}, len(unstable.Entries)=\{self.unstable.entries.length()}"
}

///|
/// Seed the commit and applied cursors from a recovered node on construction.
/// Commit only moves forward; applied and applying jump to the recovered point.
pub fn RaftLog::seed(
  self : RaftLog,
  committed : UInt64,
  applied : UInt64,
) -> Unit {
  if committed > self.committed {
    self.commit_to(committed)
  }
  self.applied = applied
  self.applying = u64_max(self.applying, applied)
}

///|
/// The committed index.
pub fn RaftLog::committed(self : RaftLog) -> UInt64 {
  self.committed
}

///|
/// The first index still readable (one past the snapshot).
pub fn RaftLog::first_index(self : RaftLog) -> UInt64 {
  match self.unstable.maybe_first_index() {
    Some(i) => i
    None => self.storage.first_index()
  }
}

///|
/// The index of the last entry in the log.
pub fn RaftLog::last_index(self : RaftLog) -> UInt64 {
  match self.unstable.maybe_last_index() {
    Some(i) => i
    None => self.storage.last_index()
  }
}

///|
/// The term of entry `i`. `Compacted` if it predates the first index,
/// `Unavailable` if it is past the last. The term at `first_index-1` is retained
/// for log-matching even though the entry itself is gone.
pub fn RaftLog::term(self : RaftLog, i : UInt64) -> UInt64 raise StorageError {
  // Consult the unstable tail first; a hit there is always in range.
  match self.unstable.maybe_term(i) {
    Some(t) => t
    None => {
      if i + 1 < self.first_index() {
        raise Compacted
      }
      if i > self.last_index() {
        raise Unavailable
      }
      self.storage.storage_term(i)
    }
  }
}

///|
/// The term at `i`, or 0 when the index is out of bounds (etcd's
/// `zeroTermOnOutOfBounds`), used where a missing term is simply "no match".
pub fn RaftLog::zero_term_on_out_of_bounds(
  self : RaftLog,
  i : UInt64,
) -> UInt64 {
  self.term(i) catch {
    Compacted => 0
    Unavailable => 0
    // etcd's zeroTermOnOutOfBounds panics on any other error; term only ever
    // raises the two above, so this arm exists solely for exhaustiveness.
    _ => abort("unexpected error getting term")
  }
}

///|
/// Whether the log holds the identified entry with that exact term.
pub fn RaftLog::match_term(self : RaftLog, id : EntryId) -> Bool {
  (Some(self.term(id.index)) catch { _ => None }) == Some(id.term)
}

///|
/// The identity of the last entry.
pub fn RaftLog::last_entry_id(self : RaftLog) -> EntryId {
  let index = self.last_index()
  let t = self.term(index) catch {
    _ => abort("unexpected error getting last term")
  }
  { term: t, index, }
}

///|
/// Whether the log ending at `their` is at least as up-to-date as ours (§5.4.1).
pub fn RaftLog::is_up_to_date(self : RaftLog, their : EntryId) -> Bool {
  let our = self.last_entry_id()
  their.term > our.term || (their.term == our.term && their.index >= our.index)
}
