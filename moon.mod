name = "moonbitstack/moonraft"

version = "0.12.1"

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
  "moonbitstack/moonknob@0.5.1",
  "moonbitstack/moonlog@0.8.2",
  "moonbitstack/moonsmt@0.3.0",
  "moonbitstack/moonvar@0.6.0",
  "moonbitlang/async@0.22.11",
}
