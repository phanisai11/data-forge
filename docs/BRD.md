# BRD — data-forge

## 1. Business problem

Every data team reinvents the same pipeline plumbing: read files, clean
records, join reference data, enforce contracts, load somewhere, and prove
what happened. Palantir Foundry's core bet is that **pipelines should be
declarative assets** — versioned, observable, retryable, and auditable —
not bespoke scripts. This project builds that asset model: a pipeline is a
JSON document; the runtime guarantees validation, quarantine, quality
gates, idempotent loads, and a per-run manifest.

## 2. Objectives

- **BO-1**: Define ETL as composable, declarative config (source → schema →
  transforms → quality → sink) executable by one command.
- **BO-2**: Never silently lose or corrupt data — bad records quarantine
  with reasons; quality gates can abort before load.
- **BO-3**: Safe reruns — idempotent upsert loads + `--if-changed` skip;
  pipelines can run on a schedule without duplicate rows.
- **BO-4**: Auditability — every run emits a manifest (rows per stage,
  timings, quarantine count, input hash) enabling history and replay.
- **BO-5**: Production-transferable patterns — the config schema maps 1:1
  onto dbt/Dagster/Prefect concepts an interviewer can probe.

## 3. Stakeholders

Data engineers (pipeline authors), platform teams (runtime owners),
analysts (consumers of loaded tables), compliance (audit trail).

## 4. Scope

**In**: JSON/JSONL/CSV/stdin sources; schema validation with coercion,
defaults, constraints (min/max/pattern/enum/required); 10 transform ops
(filter/derive/select/drop/rename/dedup/sort/limit/aggregate/lookup);
safe expression language; 5 quality checks; SQLite + JSONL sinks;
retries with backoff; run manifests; history/quarantine inspection.

**Out**: distributed execution, streaming backpressure, columnar sinks
(Parquet), orchestration UI, RBAC, exactly-once external systems.

## 5. Success criteria

- Example payments pipeline: 7 raw rows → 3 quarantined → 3 loaded,
  correct FX-converted amounts.
- Rerun produces identical table state (idempotent upsert verified).
- `--if-changed` skips no-op reruns via input hash.
- Quality gate failure → `failed_quality` status, no partial load.
- 32 tests green covering expr safety, transforms, sinks, runner E2E.

## 6. Risks

| Risk | Mitigation |
|---|---|
| Expression injection | AST whitelist; no calls/attributes/dunders |
| Silent data loss | Quarantine with violation reasons; quality gates |
| Duplicate loads | PK upsert + input-hash skip |
| Schema drift | `extra: forbid` mode; manifest records schema version |
