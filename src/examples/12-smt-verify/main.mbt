// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
fn main {
  try {
    let election_ok = @core.verify_election_safety_smt(5)
    let bmc_ok = @core.verify_term_monotonicity_bmc(6)
    let commit_ok = @core.verify_commit_safety_induction(10)
    println(
      "smt_verify: election=\{election_ok} term_bmc=\{bmc_ok} commit_ind=\{commit_ok}",
    )
  } catch {
    err => {
      let msg = err.to_string()
      println("error: \{msg}")
    }
  }
}
