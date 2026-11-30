"""Sources: jsonl / json-array / csv / stdin with retry+backoff."""
from __future__ import annotations

import csv
import io
import itertools
import json
import sys
import time
from pathlib import Path
from typing import Any, Iterator, Optional


class SourceError(Exception):
    pass


def _retry(fn, attempts: int = 3, backoff_ms: int = 100,
           retry_on: tuple = (OSError, SourceError)):
    last = None
    for i in range(attempts):
        try:
            return fn()
        except retry_on as e:
            last = e
            if i < attempts - 1:
                time.sleep(backoff_ms * (2 ** i) / 1000.0)
    raise SourceError(f"failed after {attempts} attempts: {last}")


def _rows_jsonl(path: Path) -> Iterator[dict]:
    with open(path, encoding="utf-8") as f:
        for i, line in enumerate(f, 1):
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError as e:
                raise SourceError(f"{path}:{i}: bad JSON: {e}")


def _rows_json_array(path: Path) -> Iterator[dict]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, list):
        raise SourceError(f"{path}: top-level JSON must be an array")
    for r in data:
        yield r


def _rows_csv(path: Path) -> Iterator[dict]:
    with open(path, encoding="utf-8", newline="") as f:
        yield from csv.DictReader(f)


def read_records(cfg: dict, stdin_text: Optional[str] = None
                 ) -> Iterator[dict]:
    """cfg: {type: jsonl|json|csv|stdin, path?, retry?{attempts,backoff_ms}}"""
    retry = cfg.get("retry") or {}
    attempts = int(retry.get("attempts", 3))
    backoff = int(retry.get("backoff_ms", 100))
    stype = cfg.get("type", "jsonl")

    def _open():
        if stype == "stdin":
            text = stdin_text if stdin_text is not None else sys.stdin.read()
            for line in io.StringIO(text):
                line = line.strip()
                if line:
                    yield json.loads(line)
            return
        path = Path(cfg["path"])
        if not path.exists():
            raise SourceError(f"source not found: {path}")
        if stype == "jsonl":
            yield from _rows_jsonl(path)
        elif stype == "json":
            yield from _rows_json_array(path)
        elif stype == "csv":
            yield from _rows_csv(path)
        else:
            raise SourceError(f"unknown source type {stype!r}")

    # _open is a generator: open-time errors (missing file) surface on first
    # next(); retry wraps a materializing probe so transient failures retry.
    def _probe():
        it = _open()
        try:
            first = next(it)
        except StopIteration:
            return iter(())
        return itertools.chain([first], it)

    it = _retry(_probe, attempts=attempts, backoff_ms=backoff)
    try:
        yield from it
    except SourceError:
        raise
    except json.JSONDecodeError as e:
        raise SourceError(f"bad JSON: {e}")
