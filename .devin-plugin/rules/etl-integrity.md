# etl-integrity

- Never bypass quarantine: schema violations must go to quarantine, not
  be silently dropped or auto-coerced past `coerce: false`.
- Never remove `primary_key` from a sqlite sink — idempotent loads depend on it.
- Never widen `extra: allow` silently; prefer `drop` for PII fields
  (see raw_card in the example) or `forbid` for strict contracts.
- Quality gates with severity `error` + `on_fail: abort` are the contract;
  do not downgrade to `warn` to make a run pass.
- Expressions must stay within the safe subset — no calls, no attribute
  access, no dunder names.
