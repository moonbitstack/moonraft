// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
/// One streaming snapshot frame carrying a bounded slice of state-machine bytes
/// together with its byte `offset`, `done` marker, and CRC32C checksum.
#derive(Eq)
pub struct SnapshotChunk {
  last_index : UInt64
  last_term : UInt64
  offset : UInt64
  data : Bytes
  done : Bool
  crc : UInt32
  conf_state : @raftpb.ConfState
}

///|
/// Convert a `SnapshotChunk` into an `InstallSnapshotArgs` RPC payload.
pub fn SnapshotChunk::to_rpc(
  self : SnapshotChunk,
  term : UInt64,
  leader_id : String,
) -> @raftpb.InstallSnapshotArgs {
  {
    term,
    leader_id,
    last_index: self.last_index,
    last_term: self.last_term,
    offset: self.offset,
    data: self.data,
    done: self.done,
    conf_state: if self.done {
      self.conf_state
    } else {
      @raftpb.ConfState::empty()
    },
  }
}

///|
/// Constant-memory streaming slicer over any `@slice.ByteSource`, yielding
/// bounded `SnapshotChunk`s with per-chunk CRC32C integrity.
pub struct SnapshotChunker {
  source : &@slice.ByteSource
  total_len : Int64
  last_index : UInt64
  last_term : UInt64
  conf_state : @raftpb.ConfState
  chunk_size : Int32
  mut offset : Int64
  mut finished : Bool
}

///|
/// Construct a `SnapshotChunker` reading from `source` in blocks of at most
/// `chunk_size` bytes.
pub fn SnapshotChunker::new(
  source : &@slice.ByteSource,
  last_index : UInt64,
  last_term : UInt64,
  conf_state~ : @raftpb.ConfState = @raftpb.ConfState::empty(),
  chunk_size~ : Int32 = 1048576,
) -> SnapshotChunker {
  let sz = if chunk_size <= 0 { 1 } else { chunk_size }
  {
    source,
    total_len: source.length(),
    last_index,
    last_term,
    conf_state,
    chunk_size: sz,
    offset: 0L,
    finished: false,
  }
}

///|
/// Emit the next bounded chunk, or `None` once the entire source has been sent.
pub fn SnapshotChunker::next_chunk(self : SnapshotChunker) -> SnapshotChunk? {
  if self.finished {
    return None
  }
  let rem = self.total_len - self.offset
  if rem <= 0L {
    self.finished = true
    return Some({
      last_index: self.last_index,
      last_term: self.last_term,
      offset: self.offset.reinterpret_as_uint64(),
      data: b"",
      done: true,
      crc: crc32c(b""[:]),
      conf_state: self.conf_state,
    })
  }
  let take = if rem < self.chunk_size.to_int64() {
    rem.to_int()
  } else {
    self.chunk_size
  }
  let data = @slice.read_bytes_at(self.source, self.offset, take) catch {
    _ => {
      self.finished = true
      return None
    }
  }
  let off = self.offset.reinterpret_as_uint64()
  self.offset = self.offset + take.to_int64()
  let done = self.offset >= self.total_len
  if done {
    self.finished = true
  }
  Some({
    last_index: self.last_index,
    last_term: self.last_term,
    offset: off,
    data,
    done,
    crc: crc32c(data[:]),
    conf_state: if done {
      self.conf_state
    } else {
      @raftpb.ConfState::empty()
    },
  })
}

///|
/// Errors raised while reassembling a chunked snapshot stream.
#derive(Eq)
pub(all) suberror ChunkError {
  BadChunkChecksum(offset~ : UInt64, expected~ : UInt32, actual~ : UInt32)
  SnapshotMismatch(expected_index~ : UInt64, actual_index~ : UInt64)
  MissingChunk(expected_offset~ : UInt64)
}

///|
/// Receiving-side reassembler that accepts out-of-order or retransmitted
/// `SnapshotChunk`s, verifies per-chunk CRC32C, deduplicates by offset, and
/// emits the finalized `Snapshot` once contiguous coverage reaches `done`.
pub struct SnapshotAssembler {
  mut last_index : UInt64
  mut last_term : UInt64
  mut conf_state : @raftpb.ConfState
  chunks : Map[UInt64, Bytes]
  mut total_size : UInt64?
  mut peak_buffered : Int32
}

///|
/// Create an empty `SnapshotAssembler`.
pub fn SnapshotAssembler::new() -> SnapshotAssembler {
  {
    last_index: 0UL,
    last_term: 0UL,
    conf_state: @raftpb.ConfState::empty(),
    chunks: Map([]),
    total_size: None,
    peak_buffered: 0,
  }
}

///|
/// Record the highest number of bytes buffered concurrently in this assembler.
pub fn SnapshotAssembler::peak_buffered_bytes(
  self : SnapshotAssembler,
) -> Int32 {
  self.peak_buffered
}

///|
/// Reset assembler state after finishing or aborting a snapshot transfer.
pub fn SnapshotAssembler::reset(self : SnapshotAssembler) -> Unit {
  self.last_index = 0UL
  self.last_term = 0UL
  self.conf_state = @raftpb.ConfState::empty()
  self.chunks.clear()
  self.total_size = None
}

///|
/// Accept one chunk (possibly duplicated or out-of-order). Returns `Some(snap)`
/// once all contiguous bytes from offset 0 through the `done` chunk are present.
pub fn SnapshotAssembler::push(
  self : SnapshotAssembler,
  chunk : SnapshotChunk,
) -> @raftpb.Snapshot? raise ChunkError {
  let actual = crc32c(chunk.data[:])
  if actual != chunk.crc {
    raise BadChunkChecksum(offset=chunk.offset, expected=chunk.crc, actual~)
  }
  if self.last_index == 0UL {
    self.last_index = chunk.last_index
    self.last_term = chunk.last_term
  } else if self.last_index != chunk.last_index {
    raise SnapshotMismatch(
      expected_index=self.last_index,
      actual_index=chunk.last_index,
    )
  }
  if !self.chunks.contains(chunk.offset) {
    self.chunks[chunk.offset] = chunk.data
  }
  let mut cur_buf = 0
  for _, v in self.chunks {
    cur_buf = cur_buf + v.length()
  }
  if cur_buf > self.peak_buffered {
    self.peak_buffered = cur_buf
  }
  if chunk.done {
    self.conf_state = chunk.conf_state
    self.total_size = Some(chunk.offset + chunk.data.length().to_uint64())
  }
  match self.total_size {
    None => None
    Some(total) => {
      let mut pos = 0UL
      let parts : Array[Bytes] = []
      while pos < total {
        match self.chunks.get(pos) {
          None => return None
          Some(b) => {
            parts.push(b)
            pos = pos + b.length().to_uint64()
          }
        }
      }
      let out : Array[Byte] = []
      for p in parts {
        for byte in p {
          out.push(byte)
        }
      }
      let snap : @raftpb.Snapshot = {
        last_index: self.last_index,
        last_term: self.last_term,
        data: Bytes::from_array(out),
        conf_state: self.conf_state,
      }
      self.reset()
      Some(snap)
    }
  }
}
