# etl-run

Run and inspect data-forge pipelines.

- `forge run cfg.json` — execute; check `status` (completed /
  failed_quality / failed) and per-stage row counts in the manifest.
- `--if-changed` for scheduled reruns — skips when input hash unchanged.
- `forge history` — audit trail of runs (rows in/out, quarantined, wall ms).
- `forge quarantine <run_id>` — replay bad records with violation reasons.
- Exit codes: 0 ok/skipped · 1 pipeline or validation failure · 2 usage.
- A `failed_quality` run means gates caught bad OUTPUT — inspect the
  failing check names in the manifest before re-running.
