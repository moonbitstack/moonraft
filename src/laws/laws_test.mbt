///|
test "moonraft formal laws" {
  assert_eq(@laws.majority_threshold(3), 2)
  assert_true(@laws.has_majority(2, 3))
  assert_false(@laws.has_majority(1, 3))
  assert_eq(@laws.next_term(1, 2), 2)
  assert_eq(@laws.next_term(3, 2), 3)
  assert_eq(@laws.commit_monotone(2, 5), 5)
  assert_eq(@laws.commit_monotone(5, 2), 5)
  assert_true(@laws.quorum_overlap(2, 2, 3))
}
