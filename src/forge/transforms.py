"""Composable record transforms — the 'T' in ETL.

Ops (applied in order):
  filter(expr)            keep records where expr is truthy
  derive(field, expr)     add computed field
  select(fields)          keep only listed fields
  drop(fields)            remove fields
  rename({old:new})       rename fields
  dedup(key, keep=first)  deduplicate on key field(s)
  sort(field, desc)       stable sort
  limit(n)                truncate
  aggregate(group_by, aggs)  group + count/sum/avg/min/max/first/last
  lookup(from, on, fields)    join fields from a reference jsonl/csv
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Iterator

from .expr import compile_expr
from .sources import _rows_jsonl, _rows_json_array, _rows_csv


def _lookup_table(cfg: dict) -> dict:
    path = Path(cfg["path"])
    stype = cfg.get("type", "jsonl")
    rows = {"jsonl": _rows_jsonl, "json": _rows_json_array,
            "csv": _rows_csv}[stype](path)
    key = cfg["key"]
    fields = cfg.get("fields") or []
    table = {}
    for r in rows:
        k = str(r.get(key, ""))
        if fields:
            table[k] = {f: r.get(f) for f in fields}
        else:
            table[k] = {k2: v for k2, v in r.items() if k2 != key}
    return table


def _agg_value(recs: list[dict], spec: dict) -> Any:
    op = spec.get("op", "count")
    field = spec.get("field")
    vals = [r.get(field) for r in recs] if field else recs
    if op == "count":
        return len(recs)
    nums = [float(v) for v in vals if isinstance(v, (int, float))]
    if op == "sum":
        return sum(nums)
    if op == "avg":
        return sum(nums) / len(nums) if nums else None
    if op == "min":
        return min(nums) if nums else None
    if op == "max":
        return max(nums) if nums else None
    if op == "first":
        return vals[0] if vals else None
    if op == "last":
        return vals[-1] if vals else None
    if op == "collect":
        return vals
    raise ValueError(f"unknown aggregate op {op!r}")


def apply_transforms(records: Iterator[dict], specs: list[dict]
                     ) -> Iterator[dict]:
    it = records
    for spec in specs:
        op = spec.get("op")
        cur = it  # helpers take `cur` as an argument — no lazy closure bugs
        if op == "filter":
            it = _filter(cur, spec["expr"])
        elif op == "derive":
            it = _derive_op(cur, spec["field"], spec["expr"])
        elif op == "select":
            it = _select(cur, spec["fields"])
        elif op == "drop":
            it = _drop(cur, spec["fields"])
        elif op == "rename":
            it = _rename_op(cur, spec["fields"])
        elif op == "dedup":
            it = _dedup(cur, spec["key"], spec.get("keep", "first"))
        elif op == "sort":
            it = sorted(cur, key=lambda r: r.get(spec["field"]),
                        reverse=bool(spec.get("desc")))
        elif op == "limit":
            it = _limit(cur, int(spec["n"]))
        elif op == "aggregate":
            it = _aggregate(cur, spec)
        elif op == "lookup":
            it = _lookup_op(cur, spec)
        else:
            raise ValueError(f"unknown transform op {op!r}")
    return it


def _filter(it, expr: str):
    ev = compile_expr(expr)
    return (r for r in it if _truthy(ev(r)))


def _derive_op(it, field_name: str, expr: str):
    ev = compile_expr(expr)
    return (_derive(r, field_name, ev) for r in it)


def _select(it, fields):
    return ({k: r[k] for k in fields if k in r} for r in it)


def _drop(it, fields):
    drop = set(fields)
    return ({k: v for k, v in r.items() if k not in drop} for r in it)


def _rename_op(it, mapping: dict):
    return (_rename(r, mapping) for r in it)


def _lookup_op(it, spec: dict):
    table = _lookup_table(spec["from"])
    on, prefix = spec["on"], spec.get("prefix", "")
    return (_lookup(r, table, on, prefix) for r in it)


def _truthy(v: Any) -> bool:
    return bool(v)


def _derive(r: dict, field_name: str, ev) -> dict:
    out = dict(r)
    try:
        out[field_name] = ev(r)
    except (KeyError, ValueError, TypeError, ZeroDivisionError):
        out[field_name] = None
    return out


def _rename(r: dict, mapping: dict) -> dict:
    out = {}
    for k, v in r.items():
        out[mapping.get(k, k)] = v
    return out


def _dedup(it, key, keep: str) -> Iterator[dict]:
    keys = key if isinstance(key, list) else [key]
    seen = {}
    order = []
    for r in it:
        k = tuple(str(r.get(x)) for x in keys)
        if k not in seen:
            seen[k] = r
            order.append(k)
        elif keep == "last":
            seen[k] = r
    for k in order:
        yield seen[k]


def _limit(it, n: int) -> Iterator[dict]:
    for i, r in enumerate(it):
        if i >= n:
            return
        yield r


def _aggregate(it, spec: dict) -> Iterator[dict]:
    group_fields = spec.get("group_by") or []
    aggs = spec.get("aggregates") or {}
    groups: dict[tuple, list[dict]] = {}
    for r in it:
        k = tuple(str(r.get(f)) for f in group_fields)
        groups.setdefault(k, []).append(r)
    for k, recs in groups.items():
        out = {f: recs[0].get(f) for f in group_fields}
        for name, aspec in aggs.items():
            out[name] = _agg_value(recs, aspec)
        yield out


def _lookup(r: dict, table: dict, on: str, prefix: str) -> dict:
    out = dict(r)
    hit = table.get(str(r.get(on, "")))
    if hit:
        for k, v in hit.items():
            out[f"{prefix}{k}"] = v
    return out
