// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
/// Receipt returned for each command submitted through `BatchProposer`.
#derive(Eq)
pub struct ProposeReceipt {
  accepted : Bool
  batch_id : Int32
  log_index : UInt64
}

///|
/// Micro-batch coalescing proposer: accumulates concurrent client commands up to
/// `max_batch_size` and flushes them as a single Raft submission round.
pub struct BatchProposer {
  max_batch_size : Int32
  pending : Array[Bytes]
  mut batches_flushed : Int32
  mut proposals_flushed : Int32
}

///|
/// Create a `BatchProposer` capped at `max_batch_size` entries per flush.
pub fn BatchProposer::new(max_batch_size~ : Int32 = 64) -> BatchProposer {
  let cap = if max_batch_size <= 0 { 1 } else { max_batch_size }
  {
    max_batch_size: cap,
    pending: [],
    batches_flushed: 0,
    proposals_flushed: 0,
  }
}

///|
/// Number of queued commands not yet flushed.
pub fn BatchProposer::pending_count(self : BatchProposer) -> Int32 {
  self.pending.length()
}

///|
/// Total number of coalesced batches flushed so far.
pub fn BatchProposer::batches_flushed(self : BatchProposer) -> Int32 {
  self.batches_flushed
}

///|
/// Total number of individual commands flushed so far.
pub fn BatchProposer::proposals_flushed(self : BatchProposer) -> Int32 {
  self.proposals_flushed
}

///|
/// Enqueue a command for the next micro-batch.
pub fn BatchProposer::enqueue(self : BatchProposer, cmd : Bytes) -> Unit {
  self.pending.push(cmd)
}

///|
/// Flush up to `max_batch_size` queued commands into `node` in one round and
/// return a receipt per submitted command.
pub async fn BatchProposer::flush(
  self : BatchProposer,
  node : AsyncNode,
) -> Array[ProposeReceipt] {
  if self.pending.is_empty() {
    return []
  }
  let take = if self.pending.length() < self.max_batch_size {
    self.pending.length()
  } else {
    self.max_batch_size
  }
  let batch : Array[Bytes] = []
  for i in 0..<take {
    batch.push(self.pending[i])
  }
  let rest : Array[Bytes] = []
  for i in take..<self.pending.length() {
    rest.push(self.pending[i])
  }
  self.pending.clear()
  for r in rest {
    self.pending.push(r)
  }
  let batch_id = self.batches_flushed + 1
  let receipts : Array[ProposeReceipt] = []
  for cmd in batch {
    let accepted = !node.raw.propose_checked(cmd)
    let log_index = if accepted {
      node.raw.node().node().last_log_index()
    } else {
      0UL
    }
    receipts.push({ accepted, batch_id, log_index, })
  }
  let _ = node.flush_ready()
  self.batches_flushed = batch_id
  self.proposals_flushed = self.proposals_flushed + take
  receipts
}

///|
/// Submit a single command through `node` and wait for `flush_ready` to return
/// its commit receipt.
pub async fn AsyncNode::propose_and_wait(
  self : AsyncNode,
  cmd : Bytes,
) -> ProposeReceipt {
  let accepted = !self.raw.propose_checked(cmd)
  let log_index = if accepted {
    self.raw.node().node().last_log_index()
  } else {
    0UL
  }
  if accepted {
    ignore(self.flush_ready())
  }
  { accepted, batch_id: 1, log_index, }
}
