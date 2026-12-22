///|
#proof_pure
pub fn majority_threshold(cluster_size : Int32) -> Int32 {
  cluster_size / 2 + 1
}

///|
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
pub fn quorum_overlap(
  v1 : Int32,
  v2 : Int32,
  cluster_size : Int32,
) -> Bool where {
  proof_require: cluster_size >= 1 &&
  cluster_size < 1000000 &&
  v1 >= majority_threshold(cluster_size) &&
  v2 >= majority_threshold(cluster_size) &&
  v1 <= cluster_size &&
  v2 <= cluster_size,
  proof_ensure: r => r,
} {
  v1 + v2 > cluster_size
}
