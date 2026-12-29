///|
test "wal codec roundtrip and crc verification" {
  let hs : HardState = { term: 7UL, vote: Some("n2"), commit: 42UL, }
  let e1 : Entry = {
    term: 7UL,
    index: 41UL,
    entry_type: Normal,
    command: b"set k = v",
  }
  let e2 : Entry = {
    term: 7UL,
    index: 42UL,
    entry_type: ConfChange,
    command: b"add n3",
  }
  let snap : Snapshot = {
    last_index: 40UL,
    last_term: 6UL,
    data: b"snap-body",
    conf_state: {
      voters: ["n1", "n2"],
      voters_outgoing: [],
      learners: ["n4"],
      learners_next: [],
      auto_leave: true,
    },
  }
  let recs : Array[WalRecord] = [
    WalSnapshot(snap),
    WalHardState(hs),
    WalEntry(e1),
    WalEntry(e2),
  ]
  let encoded = WalCodec::encode_all(recs)
  let decoded = WalCodec::decode_all(encoded[:])
  assert_true(decoded == recs)

  // Corrupt one payload byte and confirm BadChecksum is raised.
  let bad = encoded.to_array()
  bad[bad.length() - 1] = bad[bad.length() - 1] ^ b'\x01'
  let corrupted = Bytes::from_array(bad)
  let mut got_bad_crc = false
  let _ = WalCodec::decode_all(corrupted[:]) catch {
    BadChecksum(..) => {
      got_bad_crc = true
      []
    }
    _ => []
  }
  assert_true(got_bad_crc)

  // Truncated tail with stop_on_tear=true recovers all earlier frames.
  let torn = encoded[:encoded.length() - 5]
  let recovered = WalCodec::decode_all(torn, stop_on_tear=true)
  assert_eq(recovered.length(), 3)
  assert_true(recovered[0] == recs[0])
  assert_true(recovered[1] == recs[1])
  assert_true(recovered[2] == recs[2])

  // HardState with vote=None and Snapshot with auto_leave=false roundtrip cleanly.
  let hs_none : WalRecord = WalHardState({ term: 1UL, vote: None, commit: 0UL, })
  let hs_enc = WalCodec::encode(hs_none)
  let (hs_dec, _) = WalCodec::decode_one(hs_enc[:])
  assert_true(hs_dec == hs_none)
  let snap_no_leave : WalRecord = WalSnapshot({
    last_index: 1UL,
    last_term: 1UL,
    data: b"",
    conf_state: ConfState::empty(),
  })
  let (sn_dec, _) = WalCodec::decode_one(WalCodec::encode(snap_no_leave)[:])
  assert_true(sn_dec == snap_no_leave)

  // Decode error paths: TruncatedFrame, BadMagic, UnknownTag, InvalidUtf8.
  let expect_err = fn(buf : Bytes) -> Bool {
    let _ = WalCodec::decode_one(buf[:]) catch { _ => return true }
    false
  }
  assert_true(expect_err(b"MWAL")) // < 12 bytes
  assert_true(expect_err(b"BAD!00000000")) // BadMagic
  // Valid header claiming len=50 with only 2 payload bytes.
  assert_true(
    expect_err(
      Bytes::from_array([
        b'M', b'W', b'A', b'L', b'\x00', b'\x00', b'\x00', b'\x00', b'\x32', b'\x00',
        b'\x00', b'\x00', b'\x01', b'\x02',
      ]),
    ),
  )
  // Helper to wrap raw payload in a valid CRC frame.
  let frame = fn(payload : Array[Byte]) -> Bytes {
    let p = Bytes::from_array(payload)
    let sum = crc32c(p[:])
    let out : Array[Byte] = [b'M', b'W', b'A', b'L']
    put_u32_le(out, sum)
    put_u32_le(out, p.length().reinterpret_as_uint())
    for b in p {
      out.push(b)
    }
    Bytes::from_array(out)
  }
  assert_true(expect_err(frame([b'\x99']))) // UnknownTag
  assert_true(expect_err(frame([b'\x01', b'\x00']))) // short HardState
  assert_true(expect_err(frame([b'\x02', b'\x00']))) // short Entry
  assert_true(expect_err(frame([b'\x03', b'\x00']))) // short Snapshot
  // Invalid UTF-8 in HardState vote string.
  let bad_utf8 : Array[Byte] = [b'\x01']
  for _ in 0..<16 {
    bad_utf8.push(b'\x00')
  }
  bad_utf8.push(b'\x01')
  put_u32_le(bad_utf8, 2U)
  bad_utf8.push(b'\xFF')
  bad_utf8.push(b'\xFE')
  assert_true(expect_err(frame(bad_utf8)))
  // Truncated bytes length header in Entry.
  let short_bytes : Array[Byte] = [b'\x02']
  for _ in 0..<17 {
    short_bytes.push(b'\x00')
  }
  assert_true(expect_err(frame(short_bytes)))
  // Truncated bytes payload in Entry.
  let short_payload : Array[Byte] = [b'\x02']
  for _ in 0..<17 {
    short_payload.push(b'\x00')
  }
  put_u32_le(short_payload, 10U)
  short_payload.push(b'\x01')
  assert_true(expect_err(frame(short_payload)))
  // Truncated str_list header and trailing auto_leave byte in Snapshot.
  let short_snap : Array[Byte] = [b'\x03']
  for _ in 0..<16 {
    short_snap.push(b'\x00')
  }
  put_u32_le(short_snap, 0U) // empty data
  assert_true(expect_err(frame(short_snap)))
  for _ in 0..<4 {
    put_u32_le(short_snap, 0U)
  }
  assert_true(expect_err(frame(short_snap))) // missing auto_leave byte
  // decode_all with stop_on_tear=false propagates error.
  let mut raised = false
  let _ = WalCodec::decode_all(torn, stop_on_tear=false) catch {
    _ => {
      raised = true
      []
    }
  }
  assert_true(raised)
}
