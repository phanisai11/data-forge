# TDD — data-forge

## Test strategy

Unit tests per module (expr safety, schema coercion, transforms, quality,
sinks) + end-to-end runner tests with tmp dirs + one shipped-example E2E.
32 tests, all offline, pure stdlib.

## Test cases

| ID | Module | Case | Expected |
|---|---|---|---|
| TC-E1 | expr | `amount * 2 > 100 and currency == 'USD'` | True/False per record |
| TC-E2 | expr | missing field in ternary guard | None → default branch |
| TC-E3 | expr | `__import__`, `.attr`, calls | ValueError rejected |
| TC-E4 | expr | ternary + arithmetic | correct value both branches |
| TC-S1 | schema | coercion "5.5"→5.5, "yes"→True, default fill | clean record, no violations |
| TC-S2 | schema | bad number, bad enum | per-field violations |
| TC-S3 | schema | extra drop/forbid/allow | field handling per mode |
| TC-R1 | sources | jsonl parse, blank lines skipped | records |
| TC-R2 | sources | csv DictReader | string records |
| TC-R3 | sources | missing file + retry attempts=2 | SourceError after retries |
| TC-R4 | sources | stdin JSONL | parsed records |
| TC-R5 | sources | glob multi-file + annotate | merged rows w/ lineage |
| TC-R6 | sources | .jsonl.gz | decompressed records |
| TC-R7 | sources | http cursor pagination (local server) | all pages, state.done |
| TC-R8 | sources | http incremental | cursor persisted to state/ |
| TC-R9 | quality | streaming run_checks on iterator | per-check verdicts |
| TC-R10 | runner | quality gate + spill staging | completed, spill cleaned |
| TC-R11 | runner | quality abort | failed_quality, no sink, spill kept |
| TC-T1 | transforms | filter→dedup→derive→sort→select chain | exact ordered output |
| TC-T2 | transforms | aggregate sum/count by group | per-group totals |
| TC-T3 | transforms | lookup join prefix | matched fields, unmatched absent |
| TC-T4 | transforms | unknown op / unsafe expr | ValueError |
| TC-Q1 | quality | unique+range fail, row_count pass, warn not_null | report.passed False, per-check verdicts |
| TC-K1 | sink | sqlite upsert rerun | 3 rows, updated value, no dupes |
| TC-K2 | sink | jsonl write | 2 lines |
| TC-P1 | runner | full pipeline E2E | completed; 1 quarantined; 1 loaded |
| TC-P2 | runner | quality abort | status failed_quality |
| TC-P3 | runner | --if-changed twice | second = skipped_noop, same run_id |
| TC-P4 | runner | history | 1 completed entry |
| TC-P5 | runner | missing config | PipelineError |
| TC-P6 | runner | shipped example E2E | 7→3 out, 3 quarantined |

## Input → output examples

**Example pipeline** (`examples/pipeline.payments.json`):

Input (`payments.jsonl`, 7 rows): txn_ids T001×2 (dup), T002 (negative),
T003 EUR, T004 (amount="bad"), T005 JPY, "" (pattern fail).

```
extract    rows=7
validate   rows=4 quarantined=3   ← T002(min), T004(coerce), T007(pattern)
transform  rows=3                 ← filter>0, dedup, FX lookup, amount_usd
quality    PASS                   ← unique/not_null/range/row_count
load       rows=3 → out/payments.db
```

Output rows:
```
T001 120.5 USD  fx=1.0   usd=120.5
T003 3400  EUR  fx=1.08  usd=3672.0
T005 75.25 JPY fx=0.0067 usd=0.504
```

**Quarantine** (`quarantine/<run>.jsonl`): raw record + violations, e.g.
`{"record": {..."amount":"bad"...}, "violations":[{"field":"amount",
"message":"cannot coerce to number: could not convert string to float"}]}`.
