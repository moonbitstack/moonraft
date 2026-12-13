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
