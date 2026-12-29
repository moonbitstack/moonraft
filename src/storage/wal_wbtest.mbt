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
      auto_leave: false,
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
}
