"""forge CLI — run / validate / inspect / history."""
from __future__ import annotations

import argparse
import json
import sys

from .runner import PipelineError, PipelineRunner, load_config


def _print_manifest(m: dict) -> None:
    print(f"run: {m['run_id']}  status: {m['status']}")
    for stage, info in m.get("stages", {}).items():
        rows = info.get("rows", info.get("rows_written", ""))
        extra = f" quarantined={info['quarantined']}" \
            if "quarantined" in info else ""
        print(f"  {stage:<10} rows={rows}{extra}  {info.get('ms','')}ms")
    if m.get("summary"):
        s = m["summary"]
        print(f"  summary: in={s.get('rows_in')} out={s.get('rows_out')} "
              f"quarantined={s.get('quarantined')} "
              f"quality={'PASS' if s.get('quality_passed') else 'FAIL'} "
              f"wall={s.get('wall_ms')}ms")
    if m.get("error"):
        print(f"  error: {m['error']}")


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(prog="forge", description="data-forge ETL")
    sub = ap.add_subparsers(dest="cmd", required=True)

    r = sub.add_parser("run", help="execute a pipeline config")
    r.add_argument("config", help="pipeline JSON config path")
    r.add_argument("--run-dir", default="runs")
    r.add_argument("--quarantine-dir", default="quarantine")
    r.add_argument("--state-dir", default="state",
                   help="incremental cursor/offset state for http sources")
    r.add_argument("--if-changed", action="store_true",
                   help="skip when input hash matches last completed run")
    r.add_argument("--json", action="store_true", help="emit manifest JSON")

    v = sub.add_parser("validate", help="dry-run: schema+transform check only")
    v.add_argument("config")

    h = sub.add_parser("history", help="list past runs")
    h.add_argument("--run-dir", default="runs")
    h.add_argument("--name")
    h.add_argument("--json", action="store_true")

    q = sub.add_parser("quarantine", help="show quarantined rows for a run")
    q.add_argument("run_id")
    q.add_argument("--quarantine-dir", default="quarantine")

    args = ap.parse_args(argv)

    if args.cmd == "run":
        try:
            cfg = load_config(args.config)
            runner = PipelineRunner(args.run_dir, args.quarantine_dir,
                                    args.state_dir)
            m = runner.run(cfg, config_path=args.config,
                           if_changed=args.if_changed)
        except PipelineError as e:
            print(f"pipeline failed: {e}", file=sys.stderr)
            return 1
        except Exception as e:  # noqa: BLE001
            print(f"error: {type(e).__name__}: {e}", file=sys.stderr)
            return 1
        if args.json:
            print(json.dumps(m, indent=2, default=str))
        else:
            _print_manifest(m)
        return 0 if m["status"] in ("completed", "skipped_noop") else 1

    if args.cmd == "history":
        runner = PipelineRunner(args.run_dir, "quarantine")
        rows = runner.history(args.name)
        if args.json:
            print(json.dumps(rows, indent=2, default=str))
        else:
            for row in rows:
                print(f"{row['run_id']:<40} {row['status']:<16} "
                      f"in={row.get('rows_in')} out={row.get('rows_out')} "
                      f"q={row.get('quarantined')}")
        return 0

    if args.cmd == "quarantine":
        from pathlib import Path
        p = Path(args.quarantine_dir) / f"{args.run_id}.jsonl"
        if not p.exists():
            print(f"no quarantine file for {args.run_id}", file=sys.stderr)
            return 1
        for line in p.read_text().splitlines():
            print(line)
        return 0

    if args.cmd == "validate":
        try:
            cfg = load_config(args.config)
            # exercise schema + transforms on source without loading
            from .sources import read_records
            from .transforms import apply_transforms
            from .schema import Schema
            recs = list(read_records(cfg.get("source") or {}))
            recs = list(apply_transforms(iter(recs),
                                         cfg.get("transforms") or []))
            schema = Schema.from_dict(cfg.get("schema") or {})
            bad = sum(1 for r in recs
                      if schema.validate(r)[1])
            print(f"validate: {len(recs)} records, {bad} schema violations")
            return 0 if bad == 0 else 1
        except Exception as e:  # noqa: BLE001
            print(f"error: {type(e).__name__}: {e}", file=sys.stderr)
            return 1

    return 2
