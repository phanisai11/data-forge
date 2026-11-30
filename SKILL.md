# data-forge

Declarative ETL: JSON pipeline config → extract → schema-validate →
transform → quality-gate → idempotent load, with manifests + quarantine.

## Commands

```bash
PYTHONPATH=src python -m forge run <config.json> [--if-changed] [--json]
PYTHONPATH=src python -m forge validate <config.json>
PYTHONPATH=src python -m forge history [--name N]
PYTHONPATH=src python -m forge quarantine <run_id>
PYTHONPATH=src python -m pytest tests -q
```

## Writing a pipeline

1. `source`: `{type: jsonl|json|csv|stdin|glob|http, path|pattern|url,
   retry:{attempts,backoff_ms}}` — http supports `pagination`
   (cursor/offset/none), `auth` (bearer/header/basic via *_env vars),
   `incremental:true` for cursor resume; glob merges files w/ annotate
2. `schema`: field specs — `type` (string/number/integer/boolean/timestamp/json),
   `required`, `default`, `min`, `max`, `pattern`, `enum`, `coerce`;
   `extra: allow|drop|forbid`
3. `transforms`: ordered ops — `filter`/`derive` (safe exprs), `select`,
   `drop`, `rename`, `dedup`, `sort`, `limit`, `aggregate`, `lookup`
4. `quality`: `{checks: [...], on_fail: abort|warn}` — row_count, unique,
   not_null, allowed_values, range
5. `sink`: `{type: sqlite|jsonl, path, table, primary_key, batch_size}`

Expressions: arithmetic/comparison/logic/ternary; missing fields → None;
no calls, imports, attributes, or dunder names.

## Invariants

- Validation runs BEFORE transforms (typed values downstream)
- Quarantined rows never reach the sink; reasons preserved in JSONL
- SqliteSink upserts by PK — reruns are idempotent
- `--if-changed` skips when input hash matches last completed run
- Quality `on_fail: abort` → status `failed_quality`, no load
