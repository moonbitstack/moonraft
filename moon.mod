name = "moonbitstack/moonraft"

version = "0.12.0"

readme = "README.md"

repository = "https://github.com/moonbitstack/moonraft"

license = "Apache-2.0"

keywords = [
  "raft",
  "consensus",
  "distributed",
  "distributed-systems",
  "replication",
  "log-replication",
  "state-machine",
  "leader-election",
  "membership",
  "joint-consensus",
  "snapshot",
  "etcd-raft",
  "paxos",
  "pre-vote",
  "read-index",
  "linearizable-read",
  "sans-io",
  "smt",
  "openraft",
]

description = "Raft consensus in MoonBit."

source = "src"

import {
  "moonbitstack/moonknob@0.5.0",
  "moonbitstack/moonlog@0.8.0",
  "moonbitstack/moonsmt@0.1.7",
  "moonbitstack/moonvar@0.6.0",
  "moonbitlang/async@0.22.11",
}
