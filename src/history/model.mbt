// Copyright 2026 Leo Cheng
// SPDX-License-Identifier: Apache-2.0

///|
/// One observed concurrent client operation with monotonic invocation and
/// completion timestamps (`call_ns <= return_ns`).
#derive(Eq)
pub(all) struct Operation[I, O] {
  client : Int32
  key : String
  input : I
  output : O
  call_ns : UInt64
  return_ns : UInt64
}

///|
/// Open sequential specification contract for Porcupine-style linearizability
/// verification (Herlihy & Wing 1990).
pub(open) trait Model {
  fn init_state(Self) -> String
  fn step(Self, String, KvOp, KvRes) -> (Bool, String)
}

///|
/// Built-in KV register + CAS input operation.
#derive(Eq)
pub(all) enum KvOp {
  Read(key~ : String)
  Write(key~ : String, val~ : String)
  Cas(key~ : String, expected~ : String, val~ : String)
}

///|
/// Built-in KV register + CAS output result.
#derive(Eq)
pub(all) enum KvRes {
  ReadVal(String)
  WriteOk
  CasOk(Bool)
}

///|
/// Deterministic sequential specification for a linearizable KV register with
/// Read, Write, and Compare-And-Swap (`Cas`).
pub(all) struct KvCasModel {}

///|
pub impl Model for KvCasModel with fn init_state(_self) {
  ""
}

///|
pub impl Model for KvCasModel with fn step(_self, state, input, output) {
  match (input, output) {
    (Read(..), ReadVal(v)) => (v == state, state)
    (Write(val~, ..), WriteOk) => (true, val)
    (Cas(expected~, val~, ..), CasOk(ok)) =>
      if state == expected {
        (ok, val)
      } else {
        (!ok, state)
      }
    _ => (false, state)
  }
}

///|
/// Escape a string for JSON/EDN literal output.
fn escape_lit(s : String) -> String {
  let mut out = ""
  for ch in s {
    match ch {
      '"' => out = out + "\\\""
      '\\' => out = out + "\\\\"
      '\n' => out = out + "\\n"
      _ => out = out + ch.to_string()
    }
  }
  out
}

///|
/// Format a `KvOp` as a JSON string snippet.
fn kv_op_json(op : KvOp) -> String {
  match op {
    Read(key~) => "{\"op\":\"read\",\"key\":\"" + escape_lit(key) + "\"}"
    Write(key~, val~) =>
      "{\"op\":\"write\",\"key\":\"" +
      escape_lit(key) +
      "\",\"val\":\"" +
      escape_lit(val) +
      "\"}"
    Cas(key~, expected~, val~) =>
      "{\"op\":\"cas\",\"key\":\"" +
      escape_lit(key) +
      "\",\"expected\":\"" +
      escape_lit(expected) +
      "\",\"val\":\"" +
      escape_lit(val) +
      "\"}"
  }
}

///|
/// Format a `KvRes` as a JSON string snippet.
fn kv_res_json(res : KvRes) -> String {
  match res {
    ReadVal(v) => "{\"ok\":true,\"val\":\"" + escape_lit(v) + "\"}"
    WriteOk => "{\"ok\":true}"
    CasOk(b) => "{\"ok\":" + (if b { "true" } else { "false" }) + "}"
  }
}

///|
/// Export a KV history in JSON format compatible with external linearizability
/// tooling (`elle-cli` / Jepsen history consumers).
pub fn export_json(ops : Array[Operation[KvOp, KvRes]]) -> String {
  let parts : Array[String] = []
  for o in ops {
    parts.push(
      "{\"client\":" +
      o.client.to_string() +
      ",\"key\":\"" +
      escape_lit(o.key) +
      "\",\"call_ns\":" +
      o.call_ns.to_string() +
      ",\"return_ns\":" +
      o.return_ns.to_string() +
      ",\"input\":" +
      kv_op_json(o.input) +
      ",\"output\":" +
      kv_res_json(o.output) +
      "}",
    )
  }
  "[" + parts.join(",") + "]"
}

///|
/// Export a KV history in Jepsen / `elle-cli` EDN vector format.
pub fn export_edn(ops : Array[Operation[KvOp, KvRes]]) -> String {
  let lines : Array[String] = []
  let mut idx = 0
  for o in ops {
    let (fn_kw, val_edn) = match (o.input, o.output) {
      (Read(..), ReadVal(v)) => (":r", "\"" + escape_lit(v) + "\"")
      (Write(val~, ..), WriteOk) => (":w", "\"" + escape_lit(val) + "\"")
      (Cas(expected~, val~, ..), CasOk(_)) =>
        (
          ":cas",
          "[\"" + escape_lit(expected) + "\" \"" + escape_lit(val) + "\"]",
        )
      _ => (":info", "nil")
    }
    let type_kw = match o.output {
      CasOk(false) => ":fail"
      _ => ":ok"
    }
    lines.push(
      "{:index " +
      idx.to_string() +
      " :process " +
      o.client.to_string() +
      " :type :invoke :f " +
      fn_kw +
      " :value [\"" +
      escape_lit(o.key) +
      "\" " +
      val_edn +
      "] :time " +
      o.call_ns.to_string() +
      "}",
    )
    idx = idx + 1
    lines.push(
      "{:index " +
      idx.to_string() +
      " :process " +
      o.client.to_string() +
      " :type " +
      type_kw +
      " :f " +
      fn_kw +
      " :value [\"" +
      escape_lit(o.key) +
      "\" " +
      val_edn +
      "] :time " +
      o.return_ns.to_string() +
      "}",
    )
    idx = idx + 1
  }
  "[" + lines.join("\n ") + "]"
}
