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

///|
test "porcupine covers cas fail, escaping, sorting, empty, and large fallback" {
  let model : @history.KvCasModel = @history.KvCasModel::{ }
  assert_true(@history.check_operations(model, []) is Linearizable)
  let ops : Array[@history.Operation[@history.KvOp, @history.KvRes]] = [
    {
      client: 1,
      key: "a",
      input: @history.KvOp::Cas(key="a", expected="nope", val="1"),
      output: @history.KvRes::CasOk(false),
      call_ns: 5UL,
      return_ns: 10UL,
    },
    {
      client: 2,
      key: "a",
      input: @history.KvOp::Read(key="a"),
      output: @history.KvRes::ReadVal(""),
      call_ns: 1UL,
      return_ns: 8UL,
    },
    {
      client: 3,
      key: "a",
      input: @history.KvOp::Read(key="a"),
      output: @history.KvRes::ReadVal(""),
      call_ns: 1UL,
      return_ns: 4UL,
    },
    {
      client: 4,
      key: "a",
      input: @history.KvOp::Read(key="a"),
      output: @history.KvRes::ReadVal(""),
      call_ns: 1UL,
      return_ns: 4UL,
    },
  ]
  assert_true(@history.check_operations(model, ops) is Linearizable)
  let bad_pair : Array[@history.Operation[@history.KvOp, @history.KvRes]] = [
    {
      client: 1,
      key: "e\"\\\n",
      input: @history.KvOp::Read(key="e\"\\\n"),
      output: @history.KvRes::WriteOk,
      call_ns: 1UL,
      return_ns: 2UL,
    },
  ]
  let edn = @history.export_edn(bad_pair)
  assert_true(edn.contains(":f :info"))
  let js = @history.export_json(bad_pair)
  assert_true(js.contains("\\n"))
  // Cover export_json/export_edn for CasOk(false) and Model::step mismatch.
  assert_true(@history.export_json(ops).contains("\"ok\":false"))
  assert_true(@history.export_edn(ops).contains(":fail"))
  assert_false(
    @history.Model::step(
      model,
      "",
      @history.KvOp::Read(key="x"),
      @history.KvRes::WriteOk,
    ).0,
  )
  // Overlapping unlinearizable history hits dead-mask memoization and
  // minimize_violation's keep/drop branches (including dfs returning true).
  let diamond : Array[@history.Operation[@history.KvOp, @history.KvRes]] = [
    {
      client: 1,
      key: "d",
      input: @history.KvOp::Write(key="d", val="1"),
      output: @history.KvRes::WriteOk,
      call_ns: 1UL,
      return_ns: 10UL,
    },
    {
      client: 2,
      key: "d",
      input: @history.KvOp::Write(key="d", val="2"),
      output: @history.KvRes::WriteOk,
      call_ns: 1UL,
      return_ns: 10UL,
    },
    {
      client: 3,
      key: "d",
      input: @history.KvOp::Read(key="d"),
      output: @history.KvRes::ReadVal("3"),
      call_ns: 1UL,
      return_ns: 10UL,
    },
  ]
  assert_true(@history.check_operations(model, diamond) is Violation(_))
  // Two-op violation requiring both ops (triggers minimize keep branch + dfs true).
  let pair_viol : Array[@history.Operation[@history.KvOp, @history.KvRes]] = [
    {
      client: 1,
      key: "p",
      input: @history.KvOp::Write(key="p", val="1"),
      output: @history.KvRes::WriteOk,
      call_ns: 1UL,
      return_ns: 2UL,
    },
    {
      client: 2,
      key: "p",
      input: @history.KvOp::Read(key="p"),
      output: @history.KvRes::ReadVal(""),
      call_ns: 3UL,
      return_ns: 4UL,
    },
  ]
  assert_true(@history.check_operations(model, pair_viol) is Violation(_))
  // Reverse-sorted return_ns tie-breaker.
  let tie : Array[@history.Operation[@history.KvOp, @history.KvRes]] = [
    {
      client: 1,
      key: "t",
      input: @history.KvOp::Read(key="t"),
      output: @history.KvRes::ReadVal(""),
      call_ns: 1UL,
      return_ns: 5UL,
    },
    {
      client: 2,
      key: "t",
      input: @history.KvOp::Read(key="t"),
      output: @history.KvRes::ReadVal(""),
      call_ns: 1UL,
      return_ns: 2UL,
    },
    {
      client: 3,
      key: "t",
      input: @history.KvOp::Read(key="t"),
      output: @history.KvRes::ReadVal(""),
      call_ns: 1UL,
      return_ns: 9UL,
    },
  ]
  assert_true(@history.check_operations(model, tie) is Linearizable)
  // Over 62 ops triggers sequential fallback (both passing and failing).
  let big : Array[@history.Operation[@history.KvOp, @history.KvRes]] = []
  for i in 0..<64 {
    big.push({
      client: 1,
      key: "b",
      input: @history.KvOp::Read(key="b"),
      output: @history.KvRes::ReadVal(""),
      call_ns: i.to_uint64(),
      return_ns: (i + 1).to_uint64(),
    })
  }
  assert_true(@history.check_operations(model, big) is Linearizable)
  big.push({
    client: 1,
    key: "b",
    input: @history.KvOp::Read(key="b"),
    output: @history.KvRes::ReadVal("bad"),
    call_ns: 70UL,
    return_ns: 71UL,
  })
  assert_true(@history.check_operations(model, big) is Violation(_))
}
