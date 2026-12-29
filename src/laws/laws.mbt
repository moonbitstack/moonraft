///|
#proof_pure
pub fn majority_threshold(cluster_size : Int32) -> Int32 {
  cluster_size / 2 + 1
}

///|
/// Theorem 1: Majority threshold decision is exact.
pub fn has_majority(
  votes : Int32,
  cluster_size : Int32,
) -> Bool where {
  proof_require: valid_quorum(votes, cluster_size),
  proof_ensure: r => r == (votes >= majority_threshold(cluster_size)),
} {
  votes >= majority_threshold(cluster_size)
}

///|
/// Theorem 2: Term transition is monotone and absorbs higher candidate terms.
pub fn next_term(
  current : Int32,
  candidate : Int32,
) -> Int32 where {
  proof_require: current >= 0 && candidate >= 0,
  proof_ensure: r => r >= current && r >= candidate,
} {
  if candidate > current {
    candidate
  } else {
    current
  }
}

///|
/// Theorem 3: Commit index advances monotonically and never rolls back.
pub fn commit_monotone(
  prev : Int32,
  next_idx : Int32,
) -> Int32 where {
  proof_require: prev >= 0 && next_idx >= 0,
  proof_ensure: r => r >= prev && r >= next_idx,
} {
  if next_idx > prev {
    next_idx
  } else {
    prev
  }
}

///|
/// Theorem 4: Any two majorities of a single configuration intersect.
pub fn quorum_overlap(
  v1 : Int32,
  v2 : Int32,
  cluster_size : Int32,
) -> Bool where {
  proof_require: cluster_size >= 1 &&
  cluster_size <= 1000000 &&
  v1 >= 0 &&
  v2 >= 0 &&
  v1 <= cluster_size &&
  v2 <= cluster_size &&
  v1 * 2 > cluster_size &&
  v2 * 2 > cluster_size,
  proof_ensure: r => r,
} {
  v1 + v2 > cluster_size
}

///|
/// Theorem 5: Single-majority voting threshold strictly exceeds half of voters.
pub fn majority_gt_half(
  cluster_size : Int32,
) -> Bool where {
  proof_require: cluster_size >= 1 && cluster_size <= 1000000,
  proof_ensure: r => r,
} {
  let half = cluster_size / 2
  (half + 1) * 2 > cluster_size
}

///|
/// Theorem 6: Joint consensus C(old,new) two-majority overlap is non-empty.
pub fn joint_quorum_overlap(
  v1_old : Int32,
  v2_old : Int32,
  n_old : Int32,
  v1_new : Int32,
  v2_new : Int32,
  n_new : Int32,
) -> Bool where {
  proof_require: n_old >= 1 &&
  n_old <= 1000000 &&
  n_new >= 1 &&
  n_new <= 1000000 &&
  v1_old >= 0 &&
  v2_old >= 0 &&
  v1_old <= n_old &&
  v2_old <= n_old &&
  v1_new >= 0 &&
  v2_new >= 0 &&
  v1_new <= n_new &&
  v2_new <= n_new &&
  v1_old * 2 > n_old &&
  v2_old * 2 > n_old &&
  v1_new * 2 > n_new &&
  v2_new * 2 > n_new,
  proof_ensure: r => r,
} {
  v1_old + v2_old > n_old && v1_new + v2_new > n_new
}

///|
/// Theorem 7: Log matching inductive step preserves equality across matched index.
pub fn log_match_step(
  prev_match : Bool,
  same_term : Bool,
  same_prev_term : Bool,
) -> Bool where {
  proof_require: prev_match && same_term && same_prev_term,
  proof_ensure: r => r,
} {
  prev_match && same_term && same_prev_term
}

///|
#proof_pure
pub fn is_up_to_date(
  cand_term : Int32,
  cand_idx : Int32,
  our_term : Int32,
  our_idx : Int32,
) -> Bool {
  cand_term > our_term || (cand_term == our_term && cand_idx >= our_idx)
}

///|
/// Theorem 8: `is_up_to_date` is reflexive (every log is as up-to-date as itself).
pub fn up_to_date_refl(
  t : Int32,
  idx : Int32,
) -> Bool where {
  proof_require: t >= 0 && idx >= 0,
  proof_ensure: r => r,
} {
  is_up_to_date(t, idx, t, idx)
}

///|
/// Theorem 9: `is_up_to_date` is transitive (forms a valid preorder).
pub fn up_to_date_trans(
  t1 : Int32,
  i1 : Int32,
  t2 : Int32,
  i2 : Int32,
  t3 : Int32,
  i3 : Int32,
) -> Bool where {
  proof_require: t1 >= 0 &&
  i1 >= 0 &&
  t2 >= 0 &&
  i2 >= 0 &&
  t3 >= 0 &&
  i3 >= 0 &&
  is_up_to_date(t1, i1, t2, i2) &&
  is_up_to_date(t2, i2, t3, i3),
  proof_ensure: r => r,
} {
  is_up_to_date(t1, i1, t3, i3)
}

///|
/// Theorem 10: Clock-drift-bounded LeaseRead intervals do not overlap when
/// old lease expires strictly before new election completes minus drift margin.
pub fn lease_disjoint(
  old_sent : Int32,
  lease_dur : Int32,
  max_drift : Int32,
  new_start : Int32,
) -> Bool where {
  proof_require: old_sent >= 0 &&
  lease_dur >= 0 &&
  max_drift >= 1 &&
  old_sent <= 100000000 &&
  lease_dur <= 100000000 &&
  max_drift <= 10000000 &&
  new_start <= 100000000 &&
  lease_dur > max_drift + max_drift &&
  new_start >= old_sent + lease_dur,
  proof_ensure: r => r,
} {
  old_sent + (lease_dur - max_drift) < new_start
}

///|
/// Theorem 11: Inflights ring buffer cursor wrap stays strictly within `[0, cap)`.
pub fn inflights_cursor_in_bounds(
  cursor : Int32,
  cap : Int32,
) -> Bool where {
  proof_require: cap >= 1 && cap <= 1000000 && cursor >= 0 && cursor < cap,
  proof_ensure: r => r,
} {
  let next = (cursor + 1) % cap
  next >= 0 && next < cap
}

///|
/// Theorem 12: Snapshot chunk offset advances strictly monotonically.
pub fn snapshot_offset_monotone(
  offset : Int32,
  chunk_len : Int32,
  total_len : Int32,
) -> Bool where {
  proof_require: offset >= 0 &&
  chunk_len >= 1 &&
  total_len >= 1 &&
  offset <= 100000000 &&
  chunk_len <= 100000000 &&
  offset + chunk_len <= total_len,
  proof_ensure: r => r,
} {
  let next = offset + chunk_len
  next > offset && next <= total_len
}
