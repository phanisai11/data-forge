# PRD — data-forge v1.1

## 1. Architecture

```
config.json ──► PipelineRunner.run()
  extract   read_records(source)          [retry: open errors, exp backoff]
  validate  Schema.validate per record    [violations → quarantine/*.jsonl]
  transform apply_transforms(specs)       [lazy generator chain, safe exprs]
  quality   run_checks(records)           [on_fail: abort|warn]
  load      Sink.load(records)            [batched upsert, retry on sqlite err]
  manifest  runs/<run_id>.json            [per-stage rows/ms, input_hash]
```

Pipeline order is deliberate: **validate raw → transform clean → gate
output**. Type coercion happens at validation so transforms operate on
typed values (`amount > 0` compares numbers, not strings).

## 2. Modules

| Module | Responsibility |
|---|---|
| `expr.py` | Safe AST evaluator: arithmetic, comparison, logic, ternary; missing fields → None |
| `schema.py` | FieldSpec (type/required/default/min/max/pattern/enum/coerce) + violation reporting |
| `sources.py` | jsonl/json/csv/stdin + **glob** (multi-file merge, `_source_file` lineage) + **http** (paginated REST: cursor/offset/none, bearer/header/basic auth via env, gzip responses, Retry-After honoring, per-page retry); transparent `.gz`; incremental cursors via runner state |
| `transforms.py` | 10 composable ops; aggregate + lookup join; per-op bound generator helpers |
| `quality.py` | row_count, unique, not_null, allowed_values, range; severity error/warn |
| `sink.py` | SqliteSink (PK upsert, batched, retry) + JsonlSink |
| `runner.py` | Orchestration, quarantine, manifests, `--if-changed`, history |
| `cli.py` | run / validate / history / quarantine |

## 3. Functional requirements

- **FR-1** Config-driven pipelines: one JSON file describes source,
  schema, transforms, quality, sink.
- **FR-2** Schema validation coerces types ("120.50"→120.5, "yes"→true,
  epoch→ISO timestamp) and reports per-field violations.
- **FR-3** Quarantined records preserve the raw record + violation list;
  run continues with valid rows (DLQ pattern).
- **FR-4** Transforms compose lazily in declared order; expressions are a
  safe subset (no calls/imports/dunders; `**` exponent capped).
- **FR-5** Quality checks run post-transform; `on_fail: abort` prevents
  load and marks run `failed_quality`.
- **FR-6** SqliteSink upserts on primary key — reruns are idempotent.
- **FR-7** `--if-changed` skips when sha256(config + source bytes) matches
  the last completed run for that pipeline name.
- **FR-8** Every run writes a manifest with stage timings and row counts;
  `history` lists runs; `quarantine` replays bad rows.

## 4. Non-functional

- **NFR-1** Pure stdlib — zero dependencies, runs anywhere Python 3.9+.
- **NFR-2** Bounded memory end-to-end: extract→validate→transform are lazy
  generator stages; quality checks stream in one pass; when checks are
  configured, transformed records spill to `<run>.spill.jsonl` (staging)
  so `on_fail: abort` still gates before load with O(1) memory. Only
  inherently materializing ops (sort/dedup/aggregate groups) hold data —
  proportional to their output, documented.
- **NFR-2b** Incremental ingest: `source.incremental: true` + http
  pagination persists cursor/offset in `state/<name>.json` after each
  completed run; next run resumes where the last stopped.
- **NFR-3** Retry only transient errors: OSError, SourceError, sqlite3 —
  data errors never retry.
- **NFR-4** Deterministic output: same input + config → same table state.

## 5. API / CLI

```
forge run <config.json> [--run-dir R] [--quarantine-dir Q]
                    [--if-changed] [--json]
forge validate <config.json>     # dry-run, exit 1 on violations
forge history [--name N] [--json]
forge quarantine <run_id>
```

Exit codes: 0 completed/skipped · 1 failed/validation errors · 2 usage.

## 6. Data model

Manifest (`runs/<run_id>.json`):
```json
{"run_id","name","status":"running|completed|failed|failed_quality|skipped_noop",
 "input_hash","started_at","finished_at",
 "stages":{"extract|validate|transform|quality|load": {rows, ms, ...}},
 "quarantined": int, "quarantine_file": path|null, "summary": {...},
 "error": str|null}
```

## 7. Production mapping

| Component | Production analogue |
|---|---|
| Pipeline config | dbt model DAG / Dagster asset spec / Prefect flow |
| Schema + violations | Great Expectations / Pandera / dbt tests |
| Quarantine JSONL | Dead-letter queue + replay |
| Quality checks | Monte Carlo / Soda data observability |
| Manifest | OpenLineage run events |
| SqliteSink | Snowflake/BigQuery merge (idempotent load pattern) |
