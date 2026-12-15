name = "moonbitstack/moonraft"

version = "0.8.5"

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
  "moonbit",
]

description = "Raft consensus in MoonBit."

source = "src"

import {
  "moonbitstack/moonlog@0.5.1",
  "moonbitstack/moonsmt@0.0.4",
  "moonbitstack/moonvar@0.3.3",
}
