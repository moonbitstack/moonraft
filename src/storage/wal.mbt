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
/// One record in the write-ahead log. A real Raft node appends these to a file
/// (fsync'd before it replies to any RPC) and replays them in order after a
/// crash to rebuild exactly the state it had promised (Raft §5.3, §7). A
/// `WalSnapshot` marks a compaction baseline; the `WalEntry` records after it
/// carry the log tail; `WalHardState` records the term/vote/commit at the time.
#derive(Eq)
pub(all) enum WalRecord {
  WalHardState(HardState)
  WalEntry(Entry)
  WalSnapshot(Snapshot)
}

///|
/// Durable, append-only write-ahead log. Implemented over a file in production;
/// the in-memory `MemWal` in the tests is used for tests and single-process
/// runs.
pub(open) trait WalStore {
  fn append_record(Self, WalRecord) -> Unit
  fn load(Self) -> Array[WalRecord]
}

///|
/// Errors raised when decoding a CRC32C-framed WAL binary stream.
#derive(Eq)
pub(all) suberror WalError {
  TruncatedFrame
  BadMagic
  BadChecksum(expected~ : UInt32, actual~ : UInt32)
  UnknownTag(Byte)
  InvalidUtf8
}

///|
/// Compute the Castagnoli CRC32C checksum of `data`.
pub fn crc32c(data : BytesView) -> UInt32 {
  let mut crc : UInt32 = 0xFFFF_FFFFU
  for b in data {
    crc = crc ^ b.to_uint()
    for _ in 0..<8 {
      if (crc & 1U) != 0U {
        crc = (crc >> 1) ^ 0x82F6_3B78U
      } else {
        crc = crc >> 1
      }
    }
  }
  crc ^ 0xFFFF_FFFFU
}

///|
fn put_u32_le(out : Array[Byte], v : UInt32) -> Unit {
  out.push((v & 0xFFU).to_byte())
  out.push(((v >> 8) & 0xFFU).to_byte())
  out.push(((v >> 16) & 0xFFU).to_byte())
  out.push(((v >> 24) & 0xFFU).to_byte())
}

///|
fn put_u64_le(out : Array[Byte], v : UInt64) -> Unit {
  put_u32_le(out, v.to_uint())
  put_u32_le(out, (v >> 32).to_uint())
}

///|
fn get_u32_le(b : BytesView, off : Int32) -> UInt32 {
  b[off].to_uint() |
  (b[off + 1].to_uint() << 8) |
  (b[off + 2].to_uint() << 16) |
  (b[off + 3].to_uint() << 24)
}

///|
fn get_u64_le(b : BytesView, off : Int32) -> UInt64 {
  get_u32_le(b, off).to_uint64() | (get_u32_le(b, off + 4).to_uint64() << 32)
}

///|
fn put_bytes(out : Array[Byte], data : Bytes) -> Unit {
  put_u32_le(out, data.length().reinterpret_as_uint())
  for b in data {
    out.push(b)
  }
}

///|
fn put_str(out : Array[Byte], s : String) -> Unit {
  let bytes = @utf8.encode(s)
  put_bytes(out, bytes)
}

///|
fn read_bytes(src : BytesView, off : Int32) -> (Bytes, Int32) raise WalError {
  if off + 4 > src.length() {
    raise TruncatedFrame
  }
  let len = get_u32_le(src, off).reinterpret_as_int()
  let start = off + 4
  if len < 0 || start + len > src.length() {
    raise TruncatedFrame
  }
  (src[start:start + len].to_owned(), start + len)
}

///|
fn read_str(src : BytesView, off : Int32) -> (String, Int32) raise WalError {
  let (raw, next) = read_bytes(src, off)
  let s = @utf8.decode(raw[:]) catch { _ => raise InvalidUtf8 }
  (s, next)
}

///|
fn put_str_list(out : Array[Byte], xs : Array[String]) -> Unit {
  put_u32_le(out, xs.length().reinterpret_as_uint())
  for x in xs {
    put_str(out, x)
  }
}

///|
fn read_str_list(
  src : BytesView,
  off : Int32,
) -> (Array[String], Int32) raise WalError {
  if off + 4 > src.length() {
    raise TruncatedFrame
  }
  let n = get_u32_le(src, off).reinterpret_as_int()
  let mut p = off + 4
  let out : Array[String] = []
  for _ in 0..<n {
    let (s, next) = read_str(src, p)
    out.push(s)
    p = next
  }
  (out, p)
}

///|
/// Binary CRC32C-framed codec for `WalRecord` streams.
/// Frame layout: `magic(4) = "MWAL" | crc32c(4) | payload_len(4) | tag(1) | body`.
pub(all) struct WalCodec {}

///|
/// Encode a single `WalRecord` into a CRC32C-protected binary frame.
pub fn WalCodec::encode(rec : WalRecord) -> Bytes {
  let body : Array[Byte] = []
  match rec {
    WalHardState(hs) => {
      body.push(b'\x01')
      put_u64_le(body, hs.term)
      put_u64_le(body, hs.commit)
      match hs.vote {
        None => body.push(b'\x00')
        Some(v) => {
          body.push(b'\x01')
          put_str(body, v)
        }
      }
    }
    WalEntry(e) => {
      body.push(b'\x02')
      put_u64_le(body, e.term)
      put_u64_le(body, e.index)
      body.push(
        match e.entry_type {
          @raftpb.EntryType::Normal => b'\x00'
          @raftpb.EntryType::ConfChange => b'\x01'
        },
      )
      put_bytes(body, e.command)
    }
    WalSnapshot(s) => {
      body.push(b'\x03')
      put_u64_le(body, s.last_index)
      put_u64_le(body, s.last_term)
      put_bytes(body, s.data)
      put_str_list(body, s.conf_state.voters)
      put_str_list(body, s.conf_state.voters_outgoing)
      put_str_list(body, s.conf_state.learners)
      put_str_list(body, s.conf_state.learners_next)
      body.push(if s.conf_state.auto_leave { b'\x01' } else { b'\x00' })
    }
  }
  let payload = Bytes::from_array(body)
  let sum = crc32c(payload[:])
  let frame : Array[Byte] = [b'M', b'W', b'A', b'L']
  put_u32_le(frame, sum)
  put_u32_le(frame, payload.length().reinterpret_as_uint())
  for b in payload {
    frame.push(b)
  }
  Bytes::from_array(frame)
}

///|
/// Decode a single WAL frame starting at byte offset 0 of `src`.
/// Returns `(record, bytes_consumed)`.
pub fn WalCodec::decode_one(
  src : BytesView,
) -> (WalRecord, Int32) raise WalError {
  if src.length() < 12 {
    raise TruncatedFrame
  }
  if src[0] != b'M' || src[1] != b'W' || src[2] != b'A' || src[3] != b'L' {
    raise BadMagic
  }
  let expected = get_u32_le(src, 4)
  let len = get_u32_le(src, 8).reinterpret_as_int()
  if len < 1 || 12 + len > src.length() {
    raise TruncatedFrame
  }
  let payload = src[12:12 + len]
  let actual = crc32c(payload)
  if actual != expected {
    raise BadChecksum(expected~, actual~)
  }
  let tag = payload[0]
  let rec : WalRecord = match tag {
    b'\x01' => {
      if payload.length() < 18 {
        raise TruncatedFrame
      }
      let term = get_u64_le(payload, 1)
      let commit = get_u64_le(payload, 9)
      let vote : String? = if payload[17] == b'\x00' {
        None
      } else {
        let (v, _) = read_str(payload, 18)
        Some(v)
      }
      WalHardState({ term, vote, commit, })
    }
    b'\x02' => {
      if payload.length() < 18 {
        raise TruncatedFrame
      }
      let term = get_u64_le(payload, 1)
      let index = get_u64_le(payload, 9)
      let entry_type : @raftpb.EntryType = if payload[17] == b'\x01' {
        @raftpb.EntryType::ConfChange
      } else {
        @raftpb.EntryType::Normal
      }
      let (command, _) = read_bytes(payload, 18)
      WalEntry({ term, index, entry_type, command, })
    }
    b'\x03' => {
      if payload.length() < 17 {
        raise TruncatedFrame
      }
      let last_index = get_u64_le(payload, 1)
      let last_term = get_u64_le(payload, 9)
      let (data, p0) = read_bytes(payload, 17)
      let (voters, p1) = read_str_list(payload, p0)
      let (voters_outgoing, p2) = read_str_list(payload, p1)
      let (learners, p3) = read_str_list(payload, p2)
      let (learners_next, p4) = read_str_list(payload, p3)
      if p4 >= payload.length() {
        raise TruncatedFrame
      }
      let auto_leave = payload[p4] != b'\x00'
      WalSnapshot({
        last_index,
        last_term,
        data,
        conf_state: {
          voters,
          voters_outgoing,
          learners,
          learners_next,
          auto_leave,
        },
      })
    }
    _ => raise UnknownTag(tag)
  }
  (rec, 12 + len)
}

///|
/// Encode a sequence of `WalRecord`s into concatenated binary frames.
pub fn WalCodec::encode_all(records : Array[WalRecord]) -> Bytes {
  let out : Array[Byte] = []
  for r in records {
    for b in WalCodec::encode(r) {
      out.push(b)
    }
  }
  Bytes::from_array(out)
}

///|
/// Decode all complete records from `src`. When `stop_on_tear` is true, a
/// truncated trailing frame stops replay cleanly instead of raising.
pub fn WalCodec::decode_all(
  src : BytesView,
  stop_on_tear~ : Bool = false,
) -> Array[WalRecord] raise WalError {
  let out : Array[WalRecord] = []
  let mut off = 0
  while off < src.length() {
    let (rec, used) = WalCodec::decode_one(src[off:]) catch {
      e => if stop_on_tear { return out } else { raise e }
    }
    out.push(rec)
    off = off + used
  }
  out
}

///|
pub extend WalRecord with Eq::{not_equal, equal}
