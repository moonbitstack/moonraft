///|
test "snapshot chunker and assembler handle out-of-order and duplicates" {
  let raw : Array[Byte] = []
  for i in 0..<4096 {
    raw.push((i % 251).to_byte())
  }
  let data = Bytes::from_array(raw)
  let src = @slice.BytesSource::of(data[:])
  let cs : @raftpb.ConfState = {
    voters: ["a", "b", "c"],
    voters_outgoing: [],
    learners: [],
    learners_next: [],
    auto_leave: false,
  }
  let chunker = SnapshotChunker::new(
    src,
    100UL,
    5UL,
    conf_state=cs,
    chunk_size=1000,
  )
  let chunks : Array[SnapshotChunk] = []
  while chunker.next_chunk() is Some(c) {
    chunks.push(c)
  }
  assert_eq(chunks.length(), 5)
  assert_true(chunks[4].done)
  assert_eq(chunks[0].offset, 0UL)
  assert_eq(chunks[4].offset, 4000UL)

  // Deliver out-of-order with a duplicate chunk.
  let builder = SnapshotAssembler::new()
  assert_true(builder.push(chunks[3]) is None)
  assert_true(builder.push(chunks[1]) is None)
  assert_true(builder.push(chunks[1]) is None) // duplicate
  assert_true(builder.push(chunks[4]) is None) // done arrives early
  assert_true(builder.push(chunks[0]) is None)
  let snap = builder.push(chunks[2])
  guard snap is Some(s) else { fail("expected complete snapshot") }
  assert_eq(s.last_index, 100UL)
  assert_eq(s.last_term, 5UL)
  assert_eq(s.data, data)
  assert_true(s.conf_state == cs)
  assert_eq(builder.peak_buffered_bytes(), 4096)

  // Verify CRC check rejects corrupted chunk.
  let bad : SnapshotChunk = {
    last_index: 101UL,
    last_term: 5UL,
    offset: 0UL,
    data: b"abc",
    done: true,
    crc: chunks[0].crc, // wrong CRC
    conf_state: cs,
  }
  let mut crc_failed = false
  let _ = builder.push(bad) catch {
    BadChunkChecksum(..) => {
      crc_failed = true
      None
    }
    _ => None
  }
  assert_true(crc_failed)

  // Exercise to_rpc (done=false and done=true), chunk_size=0 clamp, empty source,
  // exhausted next_chunk(), and SnapshotMismatch error.
  let rpc_mid = chunks[0].to_rpc(5UL, "a")
  assert_true(rpc_mid.conf_state.is_empty())
  let rpc_end = chunks[4].to_rpc(5UL, "a")
  assert_true(rpc_end.conf_state == cs)
  let empty_src = @slice.BytesSource::of(b""[:])
  let empty_chunker = SnapshotChunker::new(empty_src, 1UL, 1UL, chunk_size=0)
  guard empty_chunker.next_chunk() is Some(ec) else {
    fail("expected final empty chunk")
  }
  assert_true(ec.done)
  assert_true(empty_chunker.next_chunk() is None)
  let b2 = SnapshotAssembler::new()
  let _ = b2.push(chunks[0])
  let mut mismatch = false
  let _ = b2.push({
    last_index: 999UL,
    last_term: 5UL,
    offset: 1000UL,
    data: b"x",
    done: true,
    crc: crc32c(b"x"[:]),
    conf_state: cs,
  }) catch {
    SnapshotMismatch(..) => {
      mismatch = true
      None
    }
    _ => None
  }
  assert_true(mismatch)

  // Failing ByteSource cleanly terminates chunk iteration.
  let fail_chunker = SnapshotChunker::new(FailSource::{ }, 1UL, 1UL)
  assert_true(fail_chunker.next_chunk() is None)
}

///|
priv struct FailSource {}

///|
impl @slice.ByteSource for FailSource with fn length(_self) {
  10L
}

///|
impl @slice.ByteSource for FailSource with fn read_at(_self, _off, _dst) {
  raise @slice.Refused::NegativeLength(-1)
}
