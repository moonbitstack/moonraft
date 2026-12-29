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
}
