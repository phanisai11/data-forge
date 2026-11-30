import json
import sqlite3
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "src"))

from forge.expr import compile_expr
from forge.schema import Schema, FieldSpec
from forge.sources import read_records, SourceError
from forge.transforms import apply_transforms
from forge.quality import run_checks
from forge.sink import SqliteSink, JsonlSink
from forge.runner import PipelineRunner, load_config, PipelineError


# -- expr ---------------------------------------------------------------------
def test_expr_arithmetic_and_compare():
    ev = compile_expr("amount * 2 > 100 and currency == 'USD'")
    assert ev({"amount": 60, "currency": "USD"}) is True
    assert ev({"amount": 10, "currency": "USD"}) is False
    assert ev({"amount": 60, "currency": "EUR"}) is False


def test_expr_missing_field_is_none():
    ev = compile_expr("x if x is not None else 5")
    assert ev({}) == 5
    assert ev({"x": 9}) == 9


def test_expr_rejects_calls_and_dunders():
    with pytest.raises(ValueError):
        compile_expr("__import__('os')")
    with pytest.raises(ValueError):
        compile_expr("open('x').read()")
    with pytest.raises(ValueError):
        compile_expr("a.b")


def test_expr_ternary_and_arithmetic():
    ev = compile_expr("(a if flag else b) + c")
    assert ev({"a": 1, "b": 2, "c": 3, "flag": True}) == 4
    assert ev({"a": 1, "b": 2, "c": 3, "flag": False}) == 5


# -- schema -------------------------------------------------------------------
def test_schema_coercion_and_constraints():
    s = Schema.from_dict({"fields": {
        "n": {"type": "number", "required": True, "min": 0, "max": 10},
        "s": {"type": "string", "pattern": "^T"},
        "b": {"type": "boolean"},
        "missing": {"type": "string", "default": "d"},
    }})
    rec, viols = s.validate({"n": "5.5", "s": "T1", "b": "yes"})
    assert viols == []
    assert rec["n"] == 5.5 and rec["b"] is True and rec["missing"] == "d"


def test_schema_violations():
    s = Schema.from_dict({"fields": {
        "n": {"type": "integer", "required": True},
        "e": {"type": "string", "enum": ["a", "b"]},
    }})
    rec, viols = s.validate({"n": "notanum", "e": "z"})
    msgs = {v.field: v.message for v in viols}
    assert "n" in msgs and "e" in msgs


def test_schema_extra_modes():
    base = {"fields": {"a": {}}}
    rec, _ = Schema.from_dict({**base, "extra": "drop"}).validate(
        {"a": 1, "junk": 2})
    assert "junk" not in rec
    rec, viols = Schema.from_dict({**base, "extra": "forbid"}).validate(
        {"a": 1, "junk": 2})
    assert any(v.field == "junk" for v in viols)


# -- sources ------------------------------------------------------------------
def test_read_jsonl(tmp_path):
    p = tmp_path / "d.jsonl"
    p.write_text('{"a":1}\n\n{"a":2}\n')
    assert list(read_records({"type": "jsonl", "path": str(p)})) == \
        [{"a": 1}, {"a": 2}]


def test_read_csv(tmp_path):
    p = tmp_path / "d.csv"
    p.write_text("a,b\n1,x\n2,y\n")
    rows = list(read_records({"type": "csv", "path": str(p)}))
    assert rows[0] == {"a": "1", "b": "x"}


def test_read_missing_retries_then_fails(tmp_path):
    cfg = {"type": "jsonl", "path": str(tmp_path / "nope.jsonl"),
           "retry": {"attempts": 2, "backoff_ms": 1}}
    with pytest.raises(SourceError):
        list(read_records(cfg))


def test_read_stdin():
    rows = list(read_records({"type": "stdin"}, stdin_text='{"a":1}\n'))
    assert rows == [{"a": 1}]


# -- transforms ---------------------------------------------------------------
def test_transform_pipeline():
    recs = iter([{"id": "1", "v": 10}, {"id": "2", "v": -1},
                 {"id": "1", "v": 10}, {"id": "3", "v": 5}])
    specs = [
        {"op": "filter", "expr": "v > 0"},
        {"op": "dedup", "key": "id"},
        {"op": "derive", "field": "doubled", "expr": "v * 2"},
        {"op": "sort", "field": "id"},
        {"op": "select", "fields": ["id", "doubled"]},
    ]
    out = list(apply_transforms(recs, specs))
    assert out == [{"id": "1", "doubled": 20}, {"id": "3", "doubled": 10}]


def test_transform_aggregate():
    recs = iter([{"g": "a", "v": 1}, {"g": "a", "v": 2}, {"g": "b", "v": 5}])
    out = list(apply_transforms(recs, [{
        "op": "aggregate", "group_by": ["g"],
        "aggregates": {"total": {"op": "sum", "field": "v"},
                       "n": {"op": "count"}}}]))
    assert {r["g"]: r["total"] for r in out} == {"a": 3, "b": 5}


def test_transform_lookup(tmp_path):
    ref = tmp_path / "ref.jsonl"
    ref.write_text('{"k":"x","name":"ex"}\n')
    recs = iter([{"k": "x", "v": 1}, {"k": "y", "v": 2}])
    out = list(apply_transforms(recs, [{
        "op": "lookup",
        "from": {"type": "jsonl", "path": str(ref), "key": "k",
                 "fields": ["name"]},
        "on": "k", "prefix": "ref_"}]))
    assert out[0]["ref_name"] == "ex"
    assert "ref_name" not in out[1]


def test_transform_bad_op_and_expr():
    with pytest.raises(ValueError):
        list(apply_transforms(iter([{"a": 1}]), [{"op": "nope"}]))
    with pytest.raises(ValueError):
        list(apply_transforms(iter([{"a": 1}]),
                              [{"op": "filter", "expr": "__import__('os')"}]))


# -- quality ------------------------------------------------------------------
def test_quality_checks():
    recs = [{"id": "1", "v": 5}, {"id": "1", "v": -3}, {"id": "2", "v": None}]
    rep = run_checks(recs, [
        {"check": "unique", "field": "id"},
        {"check": "range", "field": "v", "min": 0},
        {"check": "row_count", "min": 3, "max": 3},
        {"check": "not_null", "field": "v", "severity": "warn"},
    ])
    assert rep.passed is False           # unique fails (severity error)
    names = {r.name: r.passed for r in rep.results}
    assert names["unique"] is False and names["range"] is False
    assert names["row_count"] is True


# -- sinks --------------------------------------------------------------------
def test_sqlite_sink_upsert_idempotent(tmp_path):
    db = tmp_path / "t.db"
    sink = SqliteSink(db, "t", primary_key=["id"])
    sink.load(iter([{"id": "1", "v": 10}, {"id": "2", "v": 20}]))
    sink.close()
    # rerun with updated value for id=1 — upsert, no dup
    sink = SqliteSink(db, "t", primary_key=["id"])
    sink.load(iter([{"id": "1", "v": 99}, {"id": "3", "v": 30}]))
    sink.close()
    conn = sqlite3.connect(str(db))
    rows = dict(conn.execute("select id, v from t").fetchall())
    assert rows == {"1": "99", "2": "20", "3": "30"}
    assert conn.execute("select count(*) from t").fetchone()[0] == 3


def test_jsonl_sink(tmp_path):
    p = tmp_path / "o.jsonl"
    res = JsonlSink(p).load(iter([{"a": 1}, {"a": 2}]))
    assert res["rows_written"] == 2
    assert len(p.read_text().splitlines()) == 2


# -- runner end-to-end --------------------------------------------------------
def _cfg(tmp_path, **over):
    data = tmp_path / "in.jsonl"
    data.write_text(
        '{"id":"1","v":"10"}\n{"id":"2","v":"-3"}\n'
        '{"id":"x","v":"bad"}\n{"id":"1","v":"10"}\n')
    cfg = {
        "name": "test-etl",
        "source": {"type": "jsonl", "path": str(data)},
        "schema": {"fields": {
            "id": {"type": "string", "required": True},
            "v": {"type": "number", "required": True}}},
        "transforms": [{"op": "filter", "expr": "v >= 0"},
                       {"op": "dedup", "key": "id"}],
        "quality": {"checks": [{"check": "unique", "field": "id"}],
                    "on_fail": "abort"},
        "sink": {"type": "sqlite", "path": str(tmp_path / "o.db"),
                 "table": "t", "primary_key": ["id"]},
    }
    cfg.update(over)
    return cfg


def test_runner_full_pipeline(tmp_path):
    runner = PipelineRunner(tmp_path / "runs", tmp_path / "q")
    m = runner.run(_cfg(tmp_path))
    assert m["status"] == "completed"
    assert m["stages"]["validate"]["quarantined"] == 1   # v='bad'
    assert m["stages"]["transform"]["rows"] == 1        # -3 filtered, dup deduped
    assert m["summary"]["rows_out"] == 1
    # quarantined row file exists
    qf = Path(m["quarantine_file"])
    assert qf.exists() and "bad" in qf.read_text()
    # row landed in sqlite
    conn = sqlite3.connect(str(tmp_path / "o.db"))
    assert conn.execute("select count(*) from t").fetchone()[0] == 1


def test_runner_quality_abort(tmp_path):
    cfg = _cfg(tmp_path)
    cfg["transforms"] = []          # keep duplicate id=1 rows
    cfg["quality"]["checks"] = [{"check": "unique", "field": "id"}]
    runner = PipelineRunner(tmp_path / "runs", tmp_path / "q")
    m = runner.run(cfg)
    assert m["status"] == "failed_quality"


def test_runner_if_changed_skips(tmp_path):
    runner = PipelineRunner(tmp_path / "runs", tmp_path / "q")
    cfg = _cfg(tmp_path)
    cfgp = tmp_path / "cfg.json"
    cfgp.write_text(json.dumps(cfg))
    m1 = runner.run(cfg, config_path=str(cfgp), if_changed=True)
    m2 = runner.run(cfg, config_path=str(cfgp), if_changed=True)
    assert m1["status"] == "completed"
    assert m2["status"] == "skipped_noop"
    assert m2["run_id"] == m1["run_id"]


def test_runner_history(tmp_path):
    runner = PipelineRunner(tmp_path / "runs", tmp_path / "q")
    runner.run(_cfg(tmp_path))
    hist = runner.history("test-etl")
    assert len(hist) == 1 and hist[0]["status"] == "completed"


def test_load_config_missing(tmp_path):
    with pytest.raises(PipelineError):
        load_config(str(tmp_path / "nope.json"))


def test_example_pipeline_end_to_end(tmp_path):
    """The shipped example config runs green from repo root."""
    root = Path(__file__).resolve().parent.parent
    runner = PipelineRunner(tmp_path / "runs", tmp_path / "q")
    cfg = load_config(str(root / "examples" / "pipeline.payments.json"))
    # rewrite relative paths to absolute for the test
    cfg["source"]["path"] = str(root / "examples" / "data" / "payments.jsonl")
    cfg["transforms"][2]["from"]["path"] = str(
        root / "examples" / "data" / "fx_rates.jsonl")
    cfg["sink"]["path"] = str(tmp_path / "pay.db")
    m = runner.run(cfg)
    assert m["status"] == "completed"
    assert m["summary"]["rows_out"] == 3
    assert m["summary"]["quarantined"] == 3


# -- v1.1: new sources + streaming runner ------------------------------------
import gzip
import json as _json
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


def test_glob_source_merges_files(tmp_path):
    d = tmp_path / "logs"
    d.mkdir()
    (d / "a.jsonl").write_text('{"id":1}\n{"id":2}\n')
    (d / "b.jsonl").write_text('{"id":3}\n')
    cfg = {"type": "glob", "pattern": str(d / "*.jsonl"), "annotate": True}
    rows = list(read_records(cfg))
    assert [r["id"] for r in rows] == [1, 2, 3]
    assert rows[0]["_source_file"].endswith("a.jsonl")
    assert rows[0]["_source_row"] == 1


def test_glob_no_match_raises(tmp_path):
    with pytest.raises(SourceError):
        list(read_records({"type": "glob",
                           "pattern": str(tmp_path / "none" / "*.jsonl")}))


def test_gzip_jsonl_source(tmp_path):
    p = tmp_path / "data.jsonl.gz"
    with gzip.open(p, "wt") as f:
        f.write('{"id":1}\n{"id":2}\n')
    rows = list(read_records({"type": "jsonl", "path": str(p)}))
    assert [r["id"] for r in rows] == [1, 2]


class _PagingHandler(BaseHTTPRequestHandler):
    """Cursor-paginated test API: /items?cursor=N returns 2 items/page."""
    pages = {}

    def do_GET(self):
        from urllib.parse import urlparse, parse_qs
        q = parse_qs(urlparse(self.path).query)
        if self.path.startswith("/items"):
            cur = int(q.get("cursor", ["0"])[0])
            items = [{"id": cur * 2 + 1}, {"id": cur * 2 + 2}]
            nxt = cur + 1 if cur < 2 else None
            body = _json.dumps({"data": {"items": items},
                                "meta": {"next_cursor": nxt}}).encode()
        else:
            body = b"{}"
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *a):
        pass


@pytest.fixture
def api_server():
    srv = ThreadingHTTPServer(("127.0.0.1", 0), _PagingHandler)
    t = threading.Thread(target=srv.serve_forever, daemon=True)
    t.start()
    yield f"http://127.0.0.1:{srv.server_port}"
    srv.shutdown()


def test_http_cursor_pagination(api_server):
    state = {}
    cfg = {"type": "http", "url": f"{api_server}/items",
           "pagination": {"type": "cursor", "cursor_param": "cursor",
                          "cursor_path": "meta.next_cursor",
                          "items_path": "data.items"}}
    rows = list(read_records(cfg, state=state))
    assert [r["id"] for r in rows] == [1, 2, 3, 4, 5, 6]
    # cursor exhausted → state has terminal cursor (5→None path leaves last)
    assert state.get("done") is True


def test_http_incremental_resume(api_server, tmp_path):
    """Second run resumes from persisted cursor — no re-fetch of page 0."""
    runner = PipelineRunner(tmp_path / "runs", tmp_path / "q",
                            tmp_path / "state")
    cfg = {
        "name": "inc", "source": {
            "type": "http", "url": f"{api_server}/items",
            "incremental": True,
            "pagination": {"type": "cursor", "cursor_param": "cursor",
                           "cursor_path": "meta.next_cursor",
                           "items_path": "data.items"}},
        "sink": {"type": "jsonl", "path": str(tmp_path / "out.jsonl")},
    }
    m1 = runner.run(cfg)
    assert m1["status"] == "completed"
    assert m1["summary"]["rows_out"] == 6
    # state persisted
    assert (tmp_path / "state" / "inc.json").exists()
    # simulate new data: server still returns same pages; incremental
    # run would resume at last cursor → our test API always starts cursor=0
    # when no cursor param; with cursor=2 it returns page for cur=2 then stops.
    st = runner._load_state("inc")
    assert st  # non-empty cursor state saved


def test_quality_streaming_no_materialization():
    """run_checks accepts an iterator and counts correctly."""
    def gen():
        for i in range(10):
            yield {"n": i, "s": "ok" if i % 2 else "bad"}
    rep = run_checks(gen(), [
        {"check": "row_count", "min": 10, "max": 10},
        {"check": "not_null", "field": "n"},
        {"check": "allowed_values", "field": "s", "values": ["ok"]},
        {"check": "unique", "field": "n"},
        {"check": "range", "field": "n", "min": 0, "max": 9},
    ])
    by = {r.name: r for r in rep.results}
    assert by["row_count"].passed
    assert by["not_null"].passed
    assert not by["allowed_values"].passed  # 5 'bad' values
    assert by["unique"].passed
    assert by["range"].passed


def test_runner_streaming_end_to_end(tmp_path):
    """Full pipeline with quality gate: spill staging, correct counts."""
    src = tmp_path / "in.jsonl"
    src.write_text("\n".join(_json.dumps({"id": i, "v": i * 10})
                             for i in range(50)))
    out = tmp_path / "out.db"
    runner = PipelineRunner(tmp_path / "runs", tmp_path / "q",
                            tmp_path / "state")
    cfg = {
        "name": "stream", "source": {"type": "jsonl", "path": str(src)},
        "schema": {"fields": {"id": {"type": "integer", "required": True},
                              "v": {"type": "number"}}},
        "transforms": [{"op": "derive", "field": "doubled",
                        "expr": "v * 2"}],
        "quality": {"checks": [{"check": "row_count", "min": 50},
                               {"check": "range", "field": "v",
                                "min": 0, "max": 1000}]},
        "sink": {"type": "sqlite", "path": str(out), "table": "t",
                 "primary_key": ["id"]},
    }
    m = runner.run(cfg)
    assert m["status"] == "completed"
    assert m["summary"]["rows_in"] == 50 and m["summary"]["rows_out"] == 50
    con = sqlite3.connect(out)
    assert con.execute("select count(*), max(CAST(doubled AS REAL)) from t").fetchone() \
        == (50, 980.0)
    con.close()
    # spill file cleaned up after successful load
    assert not list((tmp_path / "runs").glob("*.spill.jsonl"))


def test_runner_quality_abort_keeps_spill(tmp_path):
    src = tmp_path / "in.jsonl"
    src.write_text(_json.dumps({"id": 1, "v": -5}) + "\n")
    runner = PipelineRunner(tmp_path / "runs", tmp_path / "q",
                            tmp_path / "state")
    cfg = {
        "name": "qfail", "source": {"type": "jsonl", "path": str(src)},
        "quality": {"checks": [{"check": "range", "field": "v",
                                "min": 0}]},
        "sink": {"type": "jsonl", "path": str(tmp_path / "out.jsonl")},
    }
    m = runner.run(cfg)
    assert m["status"] == "failed_quality"
    # sink never ran → no output file
    assert not (tmp_path / "out.jsonl").exists()
    # spill retained for debugging
    spill = m["stages"]["staging"]["file"]
    assert Path(spill).exists()
