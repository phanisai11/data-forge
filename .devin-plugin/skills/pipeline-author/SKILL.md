# pipeline-author

Author data-forge pipeline configs.

1. Start from `examples/pipeline.payments.json` — copy structure.
2. Source first: pick type (jsonl/json/csv/stdin), set retry policy.
3. Schema: list every field transforms will touch; mark `required`;
   use `pattern`/`enum`/`min`/`max` for contracts; `default` for sparse cols.
4. Transforms in dependency order: filter → derive → lookup → dedup →
   aggregate → select/drop. Expressions: no function calls — use ternary
   `x if c else y` and `is not None` guards for missing lookup fields.
5. Quality: at minimum `unique` on the business key + `row_count` sanity
   bounds; `not_null` on money/ID fields post-transform.
6. Sink: sqlite with `primary_key` = natural key for idempotent loads.
7. Verify: `forge validate` then `forge run` then inspect quarantine +
   `forge history`.
