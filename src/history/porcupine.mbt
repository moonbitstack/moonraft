// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
/// Minimal violating sub-history reported when linearizability fails.
#derive(Eq)
pub(all) struct LinearizationViolation[I, O] {
  key : String
  subhistory : Array[Operation[I, O]]
  reason : String
}

///|
/// Outcome of `check_operations`.
#derive(Eq)
pub(all) enum LinearizationResult[I, O] {
  Linearizable
  Violation(LinearizationViolation[I, O])
}

///|
/// Check whether one single-key partition of `ops` admits a legal Wing-Gong
/// linearization order using bitmask memoization over linearized subsets.
fn[S, I, O] check_partition(
  init_state : () -> S,
  step : (S, I, O) -> (Bool, S),
  ops : Array[Operation[I, O]],
  key : String,
) -> LinearizationViolation[I, O]? {
  let n = ops.length()
  if n == 0 {
    return None
  }
  let sorted = ops.copy()
  sorted.sort_by(fn(a, b) {
    if a.call_ns < b.call_ns {
      -1
    } else if a.call_ns > b.call_ns {
      1
    } else if a.return_ns < b.return_ns {
      -1
    } else if a.return_ns > b.return_ns {
      1
    } else {
      0
    }
  })
  if n <= 62 {
    let full_mask = (1UL << n) - 1UL
    let dead : Map[UInt64, Bool] = Map([])
    fn search(mask : UInt64, state : S) -> Bool {
      if mask == full_mask {
        return true
      }
      if dead.get(mask) == Some(true) {
        return false
      }
      let mut min_ret = 18446744073709551615UL
      for i in 0..<n {
        if (mask & (1UL << i)) == 0UL && sorted[i].return_ns < min_ret {
          min_ret = sorted[i].return_ns
        }
      }
      for i in 0..<n {
        let bit = 1UL << i
        if (mask & bit) == 0UL && sorted[i].call_ns <= min_ret {
          let (ok, next_state) = step(state, sorted[i].input, sorted[i].output)
          if ok && search(mask | bit, next_state) {
            return true
          }
        }
      }
      dead[mask] = true
      false
    }

    if search(0UL, init_state()) {
      return None
    }
    return Some({
      key,
      subhistory: minimize_violation(init_state, step, sorted),
      reason: "no valid linearization order satisfies sequential model",
    })
  }
  let mut state = init_state()
  for op in sorted {
    let (ok, next) = step(state, op.input, op.output)
    if !ok {
      return Some({
        key,
        subhistory: [op],
        reason: "operation rejected by sequential model",
      })
    }
    state = next
  }
  None
}

///|
/// Shrink a violating partition to a minimal violating subset by dropping
/// non-essential operations while preserving the violation.
fn[S, I, O] minimize_violation(
  init_state : () -> S,
  step : (S, I, O) -> (Bool, S),
  ops : Array[Operation[I, O]],
) -> Array[Operation[I, O]] {
  let mut current = ops.copy()
  if current.length() <= 2 {
    return current
  }
  let mut i = 0
  while i < current.length() && current.length() > 1 {
    let candidate : Array[Operation[I, O]] = []
    for j in 0..<current.length() {
      if j != i {
        candidate.push(current[j])
      }
    }
    if !is_linearizable_small(init_state, step, candidate) {
      current = candidate
    } else {
      i = i + 1
    }
  }
  current
}

///|
fn[S, I, O] is_linearizable_small(
  init_state : () -> S,
  step : (S, I, O) -> (Bool, S),
  ops : Array[Operation[I, O]],
) -> Bool {
  let n = ops.length()
  if n == 0 {
    return true
  }
  if n > 20 {
    return false
  }
  let full_mask = (1UL << n) - 1UL
  fn dfs(mask : UInt64, state : S) -> Bool {
    if mask == full_mask {
      return true
    }
    let mut min_ret = 18446744073709551615UL
    for i in 0..<n {
      if (mask & (1UL << i)) == 0UL && ops[i].return_ns < min_ret {
        min_ret = ops[i].return_ns
      }
    }
    for i in 0..<n {
      let bit = 1UL << i
      if (mask & bit) == 0UL && ops[i].call_ns <= min_ret {
        let (ok, next) = step(state, ops[i].input, ops[i].output)
        if ok && dfs(mask | bit, next) {
          return true
        }
      }
    }
    false
  }

  dfs(0UL, init_state())
}

///|
/// Verify any custom sequential model given `init_state` and `step` functions.
pub fn[S, I, O] check_with(
  init_state : () -> S,
  step : (S, I, O) -> (Bool, S),
  ops : Array[Operation[I, O]],
) -> LinearizationResult[I, O] {
  let by_key : Map[String, Array[Operation[I, O]]] = Map([])
  let keys : Array[String] = []
  for op in ops {
    match by_key.get(op.key) {
      Some(list) => list.push(op)
      None => {
        by_key[op.key] = [op]
        keys.push(op.key)
      }
    }
  }
  keys.sort()
  for key in keys {
    if check_partition(init_state, step, by_key[key], key) is Some(v) {
      return Violation(v)
    }
  }
  Linearizable
}

///|
/// Verify that concurrent KV history `ops` is linearizable with respect to
/// `model`. Partitions operations by `key` and returns a minimal violating
/// sub-history on failure.
pub fn[M : Model] check_operations(
  model : M,
  ops : Array[Operation[KvOp, KvRes]],
) -> LinearizationResult[KvOp, KvRes] {
  check_with(
    fn() { model.init_state() },
    fn(s, i, o) { model.step(s, i, o) },
    ops,
  )
}
