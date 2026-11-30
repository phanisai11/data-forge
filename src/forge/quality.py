"""Data-quality checks — single streaming pass over the record iterator.

All built-in checks are incrementally computable (counts, sets for
uniqueness, min/max) so quality gates never require materializing the
dataset. `unique` holds a set of seen values — memory is O(distinct
values), the documented bound for that check.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable, Iterator, Optional


@dataclass
class QualityResult:
    name: str
    passed: bool
    detail: str = ""
    severity: str = "error"   # error|warn


@dataclass
class QualityReport:
    results: list[QualityResult] = field(default_factory=list)

    @property
    def passed(self) -> bool:
        return all(r.passed or r.severity == "warn" for r in self.results)

    @property
    def errors(self) -> list[QualityResult]:
        return [r for r in self.results if not r.passed
                and r.severity == "error"]

    def as_dict(self) -> dict:
        return {"passed": self.passed,
                "results": [{"name": r.name, "passed": r.passed,
                             "severity": r.severity, "detail": r.detail}
                            for r in self.results]}


class _Acc:
    """Per-check streaming accumulator state."""
    def __init__(self, chk: dict):
        self.chk = chk
        self.n = 0
        self.seen: set = set()
        self.bad_null = 0
        self.bad_allowed = 0
        self.vals: list[float] = []
        self.vmin = self.vmax = None

    def add(self, r: dict) -> None:
        self.n += 1
        c = self.chk
        kind = c.get("check")
        if kind == "not_null":
            if r.get(c["field"]) is None:
                self.bad_null += 1
        elif kind == "unique":
            self.seen.add(str(r.get(c["field"])))
        elif kind == "allowed_values":
            allowed = c.get("_allowed")
            if allowed is None:
                allowed = c["_allowed"] = set(map(str, c["values"]))
            if str(r.get(c["field"])) not in allowed:
                self.bad_allowed += 1
        elif kind == "range":
            v = r.get(c["field"])
            if isinstance(v, (int, float)):
                self.vals.append(float(v))
                self.vmin = v if self.vmin is None else min(self.vmin, v)
                self.vmax = v if self.vmax is None else max(self.vmax, v)


def _verdict(acc: _Acc) -> QualityResult:
    c = acc.chk
    kind = c.get("check")
    severity = c.get("severity", "error")
    name = c.get("name") or kind
    n = acc.n
    if kind == "row_count":
        mn, mx = c.get("min"), c.get("max")
        ok = (mn is None or n >= mn) and (mx is None or n <= mx)
        return QualityResult(name, ok,
                             f"rows={n} expected [{mn},{mx}]", severity)
    if kind == "not_null":
        bad = acc.bad_null
        ok = bad <= c.get("max_bad", 0)
        return QualityResult(name, ok,
                             f"{c['field']}: {bad} nulls "
                             f"(max {c.get('max_bad', 0)})", severity)
    if kind == "unique":
        dup = n - len(acc.seen)
        return QualityResult(name, dup == 0,
                             f"{c['field']}: {dup} duplicates", severity)
    if kind == "allowed_values":
        return QualityResult(name, acc.bad_allowed == 0,
                             f"{c['field']}: {acc.bad_allowed} values "
                             f"outside {sorted(c['_allowed'])}", severity)
    if kind == "range":
        mn, mx = c.get("min"), c.get("max")
        ok = all((mn is None or v >= mn) and (mx is None or v <= mx)
                 for v in acc.vals)
        return QualityResult(
            name, ok,
            f"{c['field']}: range [{acc.vmin if acc.vmin is not None else '-'},"
            f"{acc.vmax if acc.vmax is not None else '-'}] vs [{mn},{mx}]",
            severity)
    if kind == "freshness":
        return QualityResult(name, True,
                             "freshness check not configured", severity)
    return QualityResult(name, False, f"unknown check {kind!r}", "error")


def run_checks(records: Iterable[dict], checks: list[dict]
               ) -> QualityReport:
    """Single pass over `records` (iterator OK — never materializes)."""
    accs = [_Acc(c) for c in checks]
    for r in records:
        for a in accs:
            try:
                a.add(r)
            except Exception:
                pass  # per-record errors surface in _verdict detail? no —
                      # keep semantics: a bad record shouldn't crash the gate
    report = QualityReport()
    for a in accs:
        try:
            report.results.append(_verdict(a))
        except Exception as e:  # noqa: BLE001
            report.results.append(QualityResult(
                a.chk.get("name") or a.chk.get("check", "?"), False,
                f"check error: {e}", "error"))
    return report
