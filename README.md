# data-forge

Declarative ETL pipelines: extract → validate → transform → quality-gate →
idempotent load, with run manifests, quarantine, and retry. Pure stdlib
Python — the Palantir Foundry "pipeline as config" pattern in miniature.

## Quickstart

```bash
PYTHONPATH=src python -m forge run examples/pipeline.payments.json
# run: payments-etl-…  status: completed
#   extract    rows=7
#   validate   rows=4 quarantined=3
#   transform  rows=3
#   quality    PASS
#   load       rows=3 → out/payments.db
```

```bash
PYTHONPATH=src python -m forge validate examples/pipeline.payments.json   # dry-run
PYTHONPATH=src python -m forge history --run-dir runs                     # audit trail
PYTHONPATH=src python -m forge quarantine <run_id>                        # bad rows
PYTHONPATH=src python -m forge run cfg.json --if-changed                  # skip no-ops
```

## Pipeline config (JSON)

```json
{
  "name": "payments-etl",
  "source": {"type": "jsonl|json|csv|stdin|glob|http", "path": "...",
    // http: {"url","pagination":{type:cursor|offset|none,...},"auth":{...},"incremental":true}
    // glob: {"pattern":"logs/**/*.jsonl","annotate":true}
             "retry": {"attempts": 3, "backoff_ms": 100}},
  "schema": {"extra": "allow|drop|forbid",
             "fields": {"amount": {"type": "number", "required": true,
                                   "min": 0, "pattern": "...", "enum": [...]}}},
  "transforms": [
    {"op": "filter", "expr": "amount > 0 and currency == 'USD'"},
    {"op": "derive", "field": "usd", "expr": "amount * rate"},
    {"op": "lookup", "from": {"type": "jsonl", "path": "fx.jsonl",
                              "key": "currency", "fields": ["rate"]},
     "on": "currency", "prefix": "fx_"},
    {"op": "dedup", "key": ["txn_id"]},
    {"op": "aggregate", "group_by": ["currency"],
     "aggregates": {"total": {"op": "sum", "field": "usd"}}},
    {"op": "select|drop|rename|sort|limit", "...": "..."}
  ],
  "quality": {"on_fail": "abort|warn",
              "checks": [{"check": "unique|not_null|allowed_values|range|row_count",
                          "field": "...", "severity": "error|warn"}]},
  "sink": {"type": "sqlite|jsonl", "path": "...", "table": "...",
           "primary_key": ["txn_id"], "batch_size": 500}
}
```

Expressions are a **safe AST subset** (no calls/imports/dunder): arithmetic,
comparisons, `and/or/not`, ternary `x if c else y`, missing fields → `None`
(SQL NULL semantics).

## Guarantees

- **Idempotent loads** — SQLite sink upserts by primary key; rerunning the
  same input yields identical table state (verified: count stays 3).
- **Streaming pipeline** — lazy generator stages; quality gates spill to
  disk (staging) instead of materializing; `unique` check is O(distinct).
- **Incremental ingest** — http sources resume from `state/<name>.json`
  cursors; `--state-dir` configurable.
- **`--if-changed`** — sha256 of config+source skips no-op reruns.
- **Quarantine, don't drop silently** — schema violations land in
  `quarantine/<run_id>.jsonl` with per-field violation reasons.
- **Quality gates** — row_count/unique/not_null/allowed_values/range checks;
  `on_fail: abort` stops before load and marks the run `failed_quality`.
- **Every run is auditable** — `runs/<run_id>.json` manifest: per-stage row
  counts, timings, quarantine count, input hash, status.
- **Retries** — source open and sink batch writes retry with exponential
  backoff; only transient errors (OSError/SourceError/sqlite) retry.

## Production mapping

| Here | Production |
|---|---|
| JSON config | dbt models / Dagster assets / Prefect flows |
| SQLite sink | Snowflake/BigQuery/Postgres sink plugins |
| File/REST sources | S3 (via presigned-URL http)/Kafka/Kinesis connectors |
| Manifest JSONL | OpenLineage events → Marquez/DataHub |
| Quarantine JSONL | Dead-letter queue + replay tool |

Tests: `PYTHONPATH=src python -m pytest tests -q` (32 tests).
