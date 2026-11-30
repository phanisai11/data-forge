"""Pipeline runner: source → transforms → schema → quality → sink → manifest.

Memory model (production-grade):
  - extract/validate/transform are lazy generator stages — records flow
    one at a time, never materialized as a list.
  - quality checks run in a single streaming pass (see quality.py).
  - When quality checks are configured, transformed records are spilled
    to a temp JSONL (staging) so the gate can abort BEFORE load without
    holding the dataset in memory; on pass the sink streams the spill.
  - With no quality checks the pipeline is fully streaming end-to-end.

Idempotency: sink upserts by primary key, so re-running the same input
produces identical table state. `input_hash` (sha256 of canonical config +
source bytes) is recorded in the manifest; `--if-changed` skips no-op runs.

Incremental ingest: http sources with `incremental: true` resume from the
cursor/offset persisted in `state/<name>.json` after the last completed run.
"""
from __future__ import annotations

import hashlib
import json
import time
import uuid
from pathlib import Path
from typing import Any, Iterator, Optional

from .quality import run_checks
from .schema import Schema
from .sink import JsonlSink, SqliteSink
from .sources import SourceError, read_records
from .transforms import apply_transforms


class PipelineError(Exception):
    pass


def _hash_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _input_hash(cfg: dict, cfg_path: Optional[str]) -> str:
    h = hashlib.sha256()
    h.update(json.dumps(cfg, sort_keys=True, default=str).encode())
    src = cfg.get("source") or {}
    if src.get("path") and Path(src["path"]).exists():
        h.update(_hash_file(src["path"]).encode())
    if cfg_path:
        h.update(Path(cfg_path).read_bytes())
    return h.hexdigest()


def _counting(it: Iterator[dict], counter: dict) -> Iterator[dict]:
    for r in it:
        counter["n"] += 1
        yield r


class PipelineRunner:
    def __init__(self, run_dir: str | Path = "runs",
                 quarantine_dir: str | Path = "quarantine",
                 state_dir: str | Path = "state"):
        self.run_dir = Path(run_dir)
        self.quarantine_dir = Path(quarantine_dir)
        self.state_dir = Path(state_dir)
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self.quarantine_dir.mkdir(parents=True, exist_ok=True)
        self.state_dir.mkdir(parents=True, exist_ok=True)

    # -- incremental state ---------------------------------------------------
    def _state_path(self, name: str) -> Path:
        return self.state_dir / f"{name}.json"

    def _load_state(self, name: str) -> dict:
        p = self._state_path(name)
        if p.exists():
            try:
                return json.loads(p.read_text())
            except json.JSONDecodeError:
                return {}
        return {}

    def _save_state(self, name: str, state: dict) -> None:
        state = {k: v for k, v in state.items() if k != "done"}
        state["updated_at"] = time.time()
        self._state_path(name).write_text(json.dumps(state, indent=2))

    # -- main -----------------------------------------------------------------
    def run(self, config: dict, config_path: Optional[str] = None,
            if_changed: bool = False,
            stdin_text: Optional[str] = None) -> dict:
        t0 = time.time()
        name = config.get("name", "pipeline")
        input_hash = _input_hash(config, config_path)

        # idempotent skip: same input hash as last successful run
        if if_changed:
            last = self._last_manifest(name)
            if last and last.get("input_hash") == input_hash \
                    and last.get("status") == "completed":
                return {"run_id": last["run_id"], "name": name,
                        "status": "skipped_noop",
                        "input_hash": input_hash,
                        "summary": last.get("summary", {})}

        run_id = f"{name}-{uuid.uuid4().hex[:8]}"
        manifest: dict[str, Any] = {
            "run_id": run_id, "name": name, "status": "running",
            "input_hash": input_hash, "started_at": t0,
            "stages": {}, "quarantined": 0,
        }
        src_cfg = dict(config.get("source") or {})
        incremental = bool(src_cfg.get("incremental"))
        state = self._load_state(name) if incremental else {}
        spill_path: Optional[Path] = None

        try:
            # -- extract (lazy) -------------------------------------------
            ts = time.time()
            extract_n = {"n": 0}
            raw = _counting(
                read_records(src_cfg, stdin_text=stdin_text, state=state),
                extract_n)
            manifest["stages"]["extract"] = {
                "rows": "streaming", "ms": _ms(ts)}

            # -- validate (streaming: coerce, quarantine bad rows) --------
            ts = time.time()
            schema = Schema.from_dict(config.get("schema") or {})
            qpath = self.quarantine_dir / f"{run_id}.jsonl"
            qfile = None
            val_n = {"n": 0}
            q_n = {"n": 0}

            def _validated():
                nonlocal qfile
                for r in raw:
                    rec, viols = schema.validate(r)
                    if viols:
                        q_n["n"] += 1
                        if qfile is None:
                            qfile = open(qpath, "w", encoding="utf-8")
                        qfile.write(json.dumps(
                            {"record": r,
                             "violations": [v.as_dict() for v in viols]},
                            default=str) + "\n")
                    else:
                        val_n["n"] += 1
                        yield rec

            clean = _validated()

            # -- transform (lazy chain) ------------------------------------
            ts_t = time.time()
            tx = apply_transforms(iter(clean),
                                  config.get("transforms") or [])

            # -- quality + staging ------------------------------------------
            # With checks configured: spill transformed records to disk in a
            # single pass that also computes the checks — bounded memory and
            # the gate still aborts before any load happens.
            qcfg = config.get("quality") or {}
            checks = qcfg.get("checks", []) if isinstance(qcfg, dict) \
                else qcfg
            on_fail = qcfg.get("on_fail", "abort") \
                if isinstance(qcfg, dict) else "abort"
            ts = time.time()
            load_source = tx
            if checks:
                spill_path = self.run_dir / f"{run_id}.spill.jsonl"
                tx_n = {"n": 0}
                with open(spill_path, "w", encoding="utf-8") as sf:
                    for rec in _counting(tx, tx_n):
                        sf.write(json.dumps(rec, default=str) + "\n")
                # checks consume the spill (a file, cheap to re-iterate)
                def _spill_rows():
                    with open(spill_path, encoding="utf-8") as sf:
                        for line in sf:
                            yield json.loads(line)
                qreport = run_checks(_spill_rows(), checks)
            else:
                qreport = run_checks(iter(()), [])
            manifest["stages"]["quality"] = {
                "passed": qreport.passed, "ms": _ms(ts),
                "checks": qreport.as_dict()["results"]}
            if not qreport.passed and on_fail == "abort":
                manifest["status"] = "failed_quality"
                manifest["error"] = "quality gate failed: " + ", ".join(
                    r.name for r in qreport.errors)
                if spill_path:
                    manifest["stages"]["staging"] = {
                        "file": str(spill_path), "rows": tx_n.get("n")}
                self._finish_extract_quarantine(manifest, extract_n,
                                                val_n, q_n, qfile)
                self._write_manifest(manifest)
                return manifest

            # -- load -------------------------------------------------------
            ts = time.time()
            sink_cfg = config.get("sink") or {"type": "jsonl",
                                              "path": "out.jsonl"}
            sink = self._make_sink(sink_cfg)
            out_n = {"n": 0}
            if spill_path:
                def _spill_iter():
                    with open(spill_path, encoding="utf-8") as sf:
                        for line in sf:
                            yield json.loads(line)
                result = sink.load(_counting(_spill_iter(), out_n))
            else:
                result = sink.load(_counting(iter(load_source), out_n))
            if hasattr(sink, "close"):
                sink.close()
            manifest["stages"]["load"] = {**result, "ms": _ms(ts)}
            if spill_path and spill_path.exists():
                spill_path.unlink()

            self._finish_extract_quarantine(manifest, extract_n, val_n,
                                            q_n, qfile)
            manifest["stages"]["transform"] = {
                "rows": out_n["n"], "ms": _ms(ts_t)}
            manifest["status"] = "completed"
            manifest["summary"] = {
                "rows_in": extract_n["n"],
                "rows_out": out_n["n"],
                "quarantined": q_n["n"],
                "quality_passed": qreport.passed,
                "wall_ms": _ms(t0),
            }
            if incremental and state:
                self._save_state(name, state)
                manifest["state"] = {k: v for k, v in state.items()}
        except Exception as e:  # noqa: BLE001
            manifest["status"] = "failed"
            manifest["error"] = f"{type(e).__name__}: {e}"
            self._write_manifest(manifest)
            raise PipelineError(manifest["error"]) from e

        self._write_manifest(manifest)
        return manifest

    # -- internals ---------------------------------------------------------
    def _finish_extract_quarantine(self, manifest, extract_n, val_n,
                                   q_n, qfile) -> None:
        """Flush stage counts + quarantine file handle after consumption."""
        manifest["stages"]["extract"]["rows"] = extract_n["n"]
        manifest["stages"]["validate"] = {
            "rows": val_n["n"], "quarantined": q_n["n"]}
        manifest["quarantined"] = q_n["n"]
        if qfile is not None:
            qfile.close()
            manifest["quarantine_file"] = str(
                self.quarantine_dir / f"{manifest['run_id']}.jsonl")
        else:
            manifest["quarantine_file"] = None

    def _make_sink(self, cfg: dict):
        stype = cfg.get("type", "jsonl")
        if stype == "sqlite":
            return SqliteSink(cfg["path"], cfg.get("table", "records"),
                              cfg.get("primary_key") or [],
                              batch_size=int(cfg.get("batch_size", 500)))
        if stype == "jsonl":
            return JsonlSink(cfg["path"])
        raise PipelineError(f"unknown sink type {stype!r}")

    def _write_manifest(self, m: dict) -> None:
        m["finished_at"] = time.time()
        path = self.run_dir / f"{m['run_id']}.json"
        path.write_text(json.dumps(m, indent=2, default=str))

    def _last_manifest(self, name: str) -> Optional[dict]:
        files = sorted(self.run_dir.glob(f"{name}-*.json"),
                       key=lambda p: p.stat().st_mtime, reverse=True)
        for p in files[:5]:
            try:
                m = json.loads(p.read_text())
                if m.get("name") == name:
                    return m
            except json.JSONDecodeError:
                continue
        return None

    def history(self, name: Optional[str] = None) -> list[dict]:
        out = []
        for p in sorted(self.run_dir.glob("*.json")):
            try:
                m = json.loads(p.read_text())
            except json.JSONDecodeError:
                continue
            if name and m.get("name") != name:
                continue
            out.append({"run_id": m["run_id"], "name": m["name"],
                        "status": m["status"],
                        "rows_in": m.get("stages", {}).get(
                            "extract", {}).get("rows"),
                        "rows_out": m.get("summary", {}).get("rows_out"),
                        "quarantined": m.get("quarantined"),
                        "wall_ms": m.get("summary", {}).get("wall_ms"),
                        "finished_at": m.get("finished_at")})
        return out


def _ms(start: float) -> float:
    return round((time.time() - start) * 1000, 2)


def load_config(path: str) -> dict:
    p = Path(path)
    if not p.exists():
        raise PipelineError(f"config not found: {path}")
    return json.loads(p.read_text())
