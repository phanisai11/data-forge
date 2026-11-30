# data-quality-audit

Audit pipeline data quality.

Checks available: row_count(min,max), unique(field), not_null(field,
max_bad), allowed_values(field,values), range(field,min,max).
Severity `warn` reports without failing; `error` (default) fails the gate.
`on_fail: abort` stops before load; `warn` loads anyway and records results.

When a gate fails:
1. Read the manifest `stages.quality.checks` for pass/fail + detail.
2. `forge quarantine <run_id>` for schema-level bad rows.
3. Distinguish upstream data bugs (fix source/config) from transform bugs
   (fix expr) — quality failures are post-transform, quarantine is pre-.
