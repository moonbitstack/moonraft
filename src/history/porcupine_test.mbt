///|
test "porcupine accepts linearizable concurrent kv+cas history" {
  let model : @history.KvCasModel = @history.KvCasModel::{ }
  let ops : Array[@history.Operation[@history.KvOp, @history.KvRes]] = [
    {
      client: 1,
      key: "x",
      input: @history.KvOp::Write(key="x", val="1"),
      output: @history.KvRes::WriteOk,
      call_ns: 1UL,
      return_ns: 5UL,
    },
    {
      client: 2,
      key: "x",
      input: @history.KvOp::Read(key="x"),
      output: @history.KvRes::ReadVal("1"),
      call_ns: 3UL,
      return_ns: 7UL,
    },
    {
      client: 3,
      key: "x",
      input: @history.KvOp::Cas(key="x", expected="1", val="2"),
      output: @history.KvRes::CasOk(true),
      call_ns: 6UL,
      return_ns: 10UL,
    },
    {
      client: 1,
      key: "x",
      input: @history.KvOp::Read(key="x"),
      output: @history.KvRes::ReadVal("2"),
      call_ns: 11UL,
      return_ns: 12UL,
    },
    // Independent key "y" runs concurrently.
    {
      client: 4,
      key: "y",
      input: @history.KvOp::Write(key="y", val="ok"),
      output: @history.KvRes::WriteOk,
      call_ns: 1UL,
      return_ns: 2UL,
    },
  ]
  assert_true(@history.check_operations(model, ops) is Linearizable)
  let json = @history.export_json(ops)
  assert_true(json.contains("\"op\":\"cas\""))
  let edn = @history.export_edn(ops)
  assert_true(edn.contains(":type :invoke"))
  assert_true(edn.contains(":f :cas"))
}

///|
test "porcupine detects stale read and minimizes counterexample" {
  let model : @history.KvCasModel = @history.KvCasModel::{ }
  let ops : Array[@history.Operation[@history.KvOp, @history.KvRes]] = [
    {
      client: 1,
      key: "k",
      input: @history.KvOp::Write(key="k", val="v1"),
      output: @history.KvRes::WriteOk,
      call_ns: 1UL,
      return_ns: 2UL,
    },
    {
      client: 2,
      key: "k",
      input: @history.KvOp::Write(key="k", val="v2"),
      output: @history.KvRes::WriteOk,
      call_ns: 3UL,
      return_ns: 4UL,
    },
    {
      client: 3,
      key: "k",
      input: @history.KvOp::Read(key="k"),
      output: @history.KvRes::ReadVal("v1"), // stale read after v2 committed!
      call_ns: 5UL,
      return_ns: 6UL,
    },
  ]
  let res = @history.check_operations(model, ops)
  guard res is Violation(v) else { fail("expected linearizability violation") }
  assert_eq(v.key, "k")
  assert_true(v.subhistory.length() <= 3)
  assert_true(v.subhistory.length() >= 1)
}
