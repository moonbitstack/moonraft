// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
/// Verify Raft election safety for `cluster_size` via `moonsmt`: prove no two
/// disjoint majorities (`2 * v1 > n`, `2 * v2 > n`, `v1 + v2 <= n`) can exist
/// in the same term (`unsat`).
pub fn verify_election_safety_smt(cluster_size : Int32) -> Bool raise {
  let n = cluster_size.to_string()
  let script = "(set-logic QF_LIA)\n" +
    "(declare-const v1 Int)\n" +
    "(declare-const v2 Int)\n" +
    "(assert (>= v1 0))\n" +
    "(assert (>= v2 0))\n" +
    "(assert (<= (+ v1 v2) " +
    n +
    "))\n" +
    "(assert (> (* 2 v1) " +
    n +
    "))\n" +
    "(assert (> (* 2 v2) " +
    n +
    "))\n" +
    "(check-sat)\n"
  @moonsmt.solve_smt2(script) == ["unsat"]
}

///|
/// Bounded model check (BMC) of Raft term monotonicity across `steps`
/// transitions via `moonsmt`: prove `t_steps < t_0` is `unsat`.
pub fn verify_term_monotonicity_bmc(steps : Int32) -> Bool raise {
  let sb = StringBuilder()
  sb.write_string("(set-logic QF_LIA)\n")
  for i in 0..<=steps {
    sb.write_string("(declare-const t_" + i.to_string() + " Int)\n")
  }
  sb.write_string("(assert (>= t_0 0))\n")
  for i in 0..<steps {
    sb.write_string(
      "(assert (>= t_" + (i + 1).to_string() + " t_" + i.to_string() + "))\n",
    )
  }
  sb.write_string("(assert (< t_" + steps.to_string() + " t_0))\n")
  sb.write_string("(check-sat)\n")
  @moonsmt.solve_smt2(sb.to_string()) == ["unsat"]
}

///|
/// k-induction check of Raft commit index safety via `moonsmt`: prove an
/// inductive step (`commit_next >= commit_cur >= min_commit`) cannot regress
/// below `min_commit` (`unsat`).
pub fn verify_commit_safety_induction(min_commit : Int32) -> Bool raise {
  let m = min_commit.to_string()
  let script = "(set-logic QF_LIA)\n" +
    "(declare-const commit_cur Int)\n" +
    "(declare-const commit_next Int)\n" +
    "(assert (>= commit_cur " +
    m +
    "))\n" +
    "(assert (>= commit_next commit_cur))\n" +
    "(assert (< commit_next " +
    m +
    "))\n" +
    "(check-sat)\n"
  @moonsmt.solve_smt2(script) == ["unsat"]
}
