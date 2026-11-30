"""Pipeline runner: source → transforms → schema → quality → sink → manifest.

Idempotency: sink upserts by primary key, so re-running the same input
produces identical table state. `input_hash` (sha256 of canonical config +
source bytes) is recorded in the manifest; `--if-changed` skips no-op runs.
"""
from __future__ import annotations

import hashlib
import json
import time
import uuid
from pathlib import Path
from typing import Any, Optional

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


class PipelineRunner:
    def __init__(self, run_dir: str | Path = "runs",
                 quarantine_dir: str | Path = "quarantine"):
        self.run_dir = Path(run_dir)
        self.quarantine_dir = Path(quarantine_dir)
        self.run_dir.mkdir(parents=True, exist_ok=True)
        self.quarantine_dir.mkdir(parents=True, exist_ok=True)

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

        try:
            # -- extract --------------------------------------------------
            ts = time.time()
            raw = read_records(config.get("source") or {},
                               stdin_text=stdin_text)
            records = list(raw)
            manifest["stages"]["extract"] = {
                "rows": len(records), "ms": _ms(ts)}

            # -- validate (raw records: coerce types, quarantine bad) ------
            ts = time.time()
            schema = Schema.from_dict(config.get("schema") or {})
            clean, quarantined = [], []
            for r in records:
                rec, viols = schema.validate(r)
                if viols:
                    quarantined.append({"record": r,
                                        "violations": [v.as_dict()
                                                       for v in viols]})
                else:
                    clean.append(rec)
            if quarantined:
                qpath = self.quarantine_dir / f"{run_id}.jsonl"
                with open(qpath, "w", encoding="utf-8") as f:
                    for q in quarantined:
                        f.write(json.dumps(q, default=str) + "\n")
            manifest["stages"]["validate"] = {
                "rows": len(clean), "quarantined": len(quarantined),
                "ms": _ms(ts)}
            manifest["quarantined"] = len(quarantined)
            manifest["quarantine_file"] = str(
                self.quarantine_dir / f"{run_id}.jsonl") \
                if quarantined else None

            # -- transform -------------------------------------------------
            ts = time.time()
            records = list(apply_transforms(iter(clean),
                                            config.get("transforms") or []))
            manifest["stages"]["transform"] = {
                "rows": len(records), "ms": _ms(ts)}

            # -- quality ----------------------------------------------------
            ts = time.time()
            qcfg = config.get("quality") or {}
            checks = qcfg.get("checks", []) if isinstance(qcfg, dict) \
                else qcfg
            on_fail = qcfg.get("on_fail", "abort") \
                if isinstance(qcfg, dict) else "abort"
            qreport = run_checks(records, checks)
            manifest["stages"]["quality"] = {
                "passed": qreport.passed, "ms": _ms(ts),
                "checks": qreport.as_dict()["results"]}
            if not qreport.passed and on_fail == "abort":
                manifest["status"] = "failed_quality"
                manifest["error"] = "quality gate failed: " + ", ".join(
                    r.name for r in qreport.errors)
                self._write_manifest(manifest)
                return manifest

            # -- load -------------------------------------------------------
            ts = time.time()
            sink_cfg = config.get("sink") or {"type": "jsonl",
                                              "path": "out.jsonl"}
            sink = self._make_sink(sink_cfg)
            result = sink.load(iter(records))
            if hasattr(sink, "close"):
                sink.close()
            manifest["stages"]["load"] = {**result, "ms": _ms(ts)}

            manifest["status"] = "completed"
            manifest["summary"] = {
                "rows_in": manifest["stages"]["extract"]["rows"],
                "rows_out": len(records),
                "quarantined": len(quarantined),
                "quality_passed": qreport.passed,
                "wall_ms": _ms(t0),
            }
        except Exception as e:  # noqa: BLE001
            manifest["status"] = "failed"
            manifest["error"] = f"{type(e).__name__}: {e}"
            self._write_manifest(manifest)
            raise PipelineError(manifest["error"]) from e

        self._write_manifest(manifest)
        return manifest

    # -- internals ---------------------------------------------------------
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
