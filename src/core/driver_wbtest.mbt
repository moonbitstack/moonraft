// Copyright 2026 Leo Cheng
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

///|
struct CaptureTracer {
  events : Array[TraceEvent]
}

///|
impl Tracer for CaptureTracer with fn on_event(self, event) {
  self.events.push(event)
}

///|
struct StubTransport {
  mut votes : Int32
  mut appends : Int32
}

///|
impl Transport for StubTransport with fn request_vote(self, _peer, args) {
  self.votes = self.votes + 1
  { term: args.term, vote_granted: true, }
}

///|
impl Transport for StubTransport with fn append_entries(self, _peer, args) {
  self.appends = self.appends + 1
  {
    term: args.term,
    success: true,
    match_index: args.prev_log_index,
    conflict_index: 0UL,
    conflict_term: 0UL,
    reject_index: 0UL,
  }
}

///|
struct CaptureMachine {
  commands : Array[Bytes]
}

///|
impl StateMachine for CaptureMachine with fn apply(self, cmd) {
  self.commands.push(cmd)
}

///|
test "step_ready persists entries before applying commands and returns outbound messages" {
  let raw = RaftNode::new("n1", []).raw()
  let storage = MemoryStorage::new()
  let sm : CaptureMachine = { commands: [], }
  assert_eq(step_ready(raw, storage, sm).is_empty(), true)
  raw.campaign()
  while raw.has_ready() {
    let _msgs = raw.step_ready(storage, sm)
  }
  raw.propose(b"k=1")
  raw.propose(b"k=2")
  let mut steps = 0
  while raw.has_ready() {
    let _msgs = raw.step_ready(storage, sm)
    steps = steps + 1
  }
  assert_eq(steps > 0, true)
  assert_eq(sm.commands, [b"k=1", b"k=2"])
  assert_eq(storage.last_index() >= 3UL, true)
}

///|
test "Tracer and Transport are open traits usable by external impls" {
  let tracer : CaptureTracer = { events: [], }
  let t : &Tracer = tracer
  t.on_event(InitState("n1"))
  assert_eq(tracer.events.length(), 1)
  let transport : StubTransport = { votes: 0, appends: 0, }
  let x : &Transport = transport
  let rv = x.request_vote("n2", {
    term: 2UL,
    candidate_id: "n1",
    last_log_index: 0UL,
    last_log_term: 0UL,
  })
  assert_eq(rv.vote_granted, true)
  let ae = x.append_entries("n2", {
    term: 2UL,
    leader_id: "n1",
    prev_log_index: 1UL,
    prev_log_term: 1UL,
    entries: [],
    leader_commit: 1UL,
  })
  assert_eq(ae.success, true)
  assert_eq(transport.votes, 1)
  assert_eq(transport.appends, 1)
}
