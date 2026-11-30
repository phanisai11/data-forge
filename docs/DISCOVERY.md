# DISCOVERY — data-forge

## Design decisions & invariants

- **Validate-before-transform**: schema coercion runs on raw records so
  transforms see typed values. Trade-off: post-transform shapes aren't
  re-validated — quality checks cover output contracts instead.
- **Lazy transform chain**: each op is a bound generator helper (not an
  inline genexp) — Python closures capture loop vars lazily; helpers take
  args at call time. `sort`/`aggregate`/`dedup`/`limit` materialize eagerly.
- **Missing fields → None** in expressions (SQL NULL semantics) so sparse
  lookup results don't crash derives; `is not None` guards provide defaults.
- **Idempotency = upsert + hash-skip**: PK upsert makes reruns safe even
  without `--if-changed`; the flag is an optimization, not the guarantee.
- **Quarantine is first-class**: violations are data, not log lines —
  replayable via `forge quarantine <run_id>`.
- **Retry boundary**: only open-time and sink-batch transient errors retry;
  row-level parse errors and quality failures never retry (not transient).

## Extension points

- New source: add branch in `sources._open` (s3/kafka = same iterator iface)
- New transform: add `elif op ==` + helper in transforms.py
- New quality check: add branch in quality.run_checks
- New sink: implement `load(records) -> {rows_written, ...}` + `close()`
- Scheduling: run manifests are OpenLineage-shaped; wrap `forge run` in
  cron/Dagster/Prefect unchanged

## Known ceilings (honest)

- Source materializes to list — fine for portfolio scale; streaming
  sources need batch-wise validate/transform (v2)
- SQLite sink is the reference impl; partitioned columnar sinks are the
  production mapping, not implemented
- `freshness` quality check is a stub — needs a clock + timestamp field
