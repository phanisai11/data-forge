"""Data-quality checks evaluated on the validated record stream."""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Optional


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


def _col(records: list[dict], field_name: str) -> list[Any]:
    return [r.get(field_name) for r in records]


def run_checks(records: list[dict], checks: list[dict]
               ) -> QualityReport:
    report = QualityReport()
    n = len(records)
    for chk in checks:
        kind = chk.get("check")
        severity = chk.get("severity", "error")
        name = chk.get("name") or kind
        try:
            if kind == "row_count":
                mn, mx = chk.get("min"), chk.get("max")
                ok = (mn is None or n >= mn) and (mx is None or n <= mx)
                report.results.append(QualityResult(
                    name, ok, f"rows={n} expected [{mn},{mx}]", severity))
            elif kind == "not_null":
                fname = chk["field"]
                bad = sum(1 for v in _col(records, fname) if v is None)
                max_bad = chk.get("max_bad", 0)
                ok = bad <= max_bad
                report.results.append(QualityResult(
                    name, ok, f"{fname}: {bad} nulls (max {max_bad})",
                    severity))
            elif kind == "unique":
                fname = chk["field"]
                vals = [str(v) for v in _col(records, fname)]
                dup = n - len(set(vals))
                ok = dup == 0
                report.results.append(QualityResult(
                    name, ok, f"{fname}: {dup} duplicates", severity))
            elif kind == "allowed_values":
                fname = chk["field"]
                allowed = set(map(str, chk["values"]))
                bad = sum(1 for v in _col(records, fname)
                          if str(v) not in allowed)
                ok = bad == 0
                report.results.append(QualityResult(
                    name, ok, f"{fname}: {bad} values outside "
                              f"{sorted(allowed)}", severity))
            elif kind == "range":
                fname = chk["field"]
                vals = [float(v) for v in _col(records, fname)
                        if isinstance(v, (int, float))]
                mn, mx = chk.get("min"), chk.get("max")
                ok = all((mn is None or v >= mn) and
                         (mx is None or v <= mx) for v in vals)
                report.results.append(QualityResult(
                    name, ok, f"{fname}: range [{min(vals) if vals else '-'},"
                              f"{max(vals) if vals else '-'}] vs "
                              f"[{mn},{mx}]", severity))
            elif kind == "freshness":
                # placeholder: real impl compares max timestamp to now
                report.results.append(QualityResult(
                    name, True, "freshness check not configured", severity))
            else:
                report.results.append(QualityResult(
                    name, False, f"unknown check {kind!r}", "error"))
        except Exception as e:  # noqa: BLE001
            report.results.append(QualityResult(
                name, False, f"check error: {e}", "error"))
    return report
