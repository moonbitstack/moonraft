///|
test "multiraft coalesces 1000 idle groups into 2 peer heartbeat frames" {
  let cfg = @multi.MultiConfig::resolve(coalesce_heartbeats=true)
  assert_true(cfg.coalesce_heartbeats)
  let host = @multi.MultiRaft::new("n1", config=cfg)
  for gid in 1UL..<=1000UL {
    let rn = @core.RaftNode::new("n1", ["n2", "n3"], seed=gid).raw()
    let _ = rn.campaign()
    rn.step(
      @raftpb.Message::new(
        "n2",
        "n1",
        @raftpb.Payload::VoteResp({ term: 1UL, vote_granted: true, }),
      ),
    )
    host.add_group(gid, rn)
  }
  assert_eq(host.group_count(), 1000)
  // Drain initial election/become-leader ready state until all groups are idle.
  for _ in 0..<4 {
    let _ = host.poll_ready()
  }
  // One heartbeat tick across 1,000 leader groups with 2 peers => 2 coalesced frames.
  let awakened = host.tick_all()
  assert_eq(awakened, 1000)
  let rd = host.poll_ready()
  assert_eq(rd.heartbeats.length(), 2)
  assert_eq(rd.messages.length(), 0)
  assert_eq(rd.wire_frame_count(), 2)
  assert_eq(rd.heartbeats[0].to, "n2")
  assert_eq(rd.heartbeats[0].entries.length(), 1000)
  assert_eq(rd.heartbeats[1].to, "n3")
  assert_eq(rd.heartbeats[1].entries.length(), 1000)
}

///|
test "multiraft config resolve, group lifecycle, step, and uncoalesced send" {
  let base = @multi.MultiConfig::preset()
  let cfg = @multi.MultiConfig::resolve(
    config=base,
    coalesce_heartbeats=false,
    max_groups=16,
    heartbeat_tick=2,
    election_tick=20,
  )
  assert_false(cfg.coalesce_heartbeats)
  assert_eq(cfg.max_groups, 16)
  let host = @multi.MultiRaft::new("n1", config=cfg)
  let rn = @core.RaftNode::new("n1", ["n2"], seed=9).raw()
  host.add_group(42UL, rn)
  assert_true(host.group(42UL) is Some(_))
  assert_true(host.group(99UL) is None)
  // Step on unknown group returns false; valid vote response returns true.
  assert_false(
    host.step({
      group_id: 999UL,
      msg: @raftpb.Message::new(
        "n2",
        "n1",
        @raftpb.Payload::VoteResp({ term: 1UL, vote_granted: true, }),
      ),
    }),
  )
  let _ = rn.campaign()
  assert_true(
    host.step({
      group_id: 42UL,
      msg: @raftpb.Message::new(
        "n2",
        "n1",
        @raftpb.Payload::VoteResp({ term: 1UL, vote_granted: true, }),
      ),
    }),
  )
  // Drain ready and tick with coalesce_heartbeats=false.
  let _ = host.poll_ready()
  let _ = host.poll_ready()
  let _ = host.tick_all()
  let uncoalesced = host.poll_ready()
  assert_eq(uncoalesced.heartbeats.length(), 0)
  // Mark group dirty when already idle to cover no-op skip path.
  host.remove_group(42UL)
  assert_eq(host.group_count(), 0)
}
