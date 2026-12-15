// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
test "moonsmt verifies Raft election safety, term BMC, and commit induction" {
  for n in [1, 3, 5, 7] {
    assert_true(verify_election_safety_smt(n))
  }
  for steps in [0, 1, 4] {
    assert_true(verify_term_monotonicity_bmc(steps))
  }
  assert_true(verify_commit_safety_induction(0))
  assert_true(verify_commit_safety_induction(10))

  // Negative check: relaxing the disjointness bound (v1 + v2 <= 2*n) is sat.
  let split_brain =
    #| (set-logic QF_LIA)
    #| (declare-const v1 Int)
    #| (declare-const v2 Int)
    #| (assert (<= (+ v1 v2) 6))
    #| (assert (> (* 2 v1) 3))
    #| (assert (> (* 2 v2) 3))
    #| (check-sat)
  assert_eq(@moonsmt.solve_smt2(split_brain), ["sat"])
}
