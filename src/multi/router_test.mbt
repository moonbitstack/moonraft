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
