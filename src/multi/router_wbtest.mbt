///|
test "multiraft skips dirty group with no ready state" {
  let host = MultiRaft::new("n1")
  let rn = @core.RaftNode::new("n1", ["n2"], seed=1).raw()
  host.add_group(7UL, rn)
  let _ = host.poll_ready()
  host.dirty[7UL] = true
  host.dirty[999UL] = true
  let rd = host.poll_ready()
  assert_eq(rd.active_groups.length(), 0)
}
