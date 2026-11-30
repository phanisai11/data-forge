# etl-gated-change

Before merging a pipeline config change:

1. `forge validate <config>` — dry-run schema+transforms, expect 0 violations
   on the dev dataset (or document expected quarantines).
2. `forge run <config>` in a scratch run-dir — expect `completed`.
3. Compare manifests: rows_in/out deltas must be explained by the change.
4. Run the test suite: `PYTHONPATH=src python -m pytest tests -q`.
5. If the change touches the sink schema, verify idempotency: run twice,
   row count must not grow.
