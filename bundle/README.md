# DnD Shops bundle (draft)

Two jobs, defined as code instead of one-off `dbrun.py` runs.

| Job | Tasks | Schedule |
|---|---|---|
| `daily_party_cycle` | 18 check-in → 16 checkout → T02 + T05 | 4:00 AM Pacific, **PAUSED** |
| `simulate_days` | 14 simulate (`days`, `seed` params) → T01 + T02 + T06 | manual |

Validated 2026-12-23: `databricks bundle validate --profile dnd-shops` → OK. All 7 notebook paths exist in `dnd-shops-wip`. Nothing deployed.

## Why
Workflows + Asset Bundles are on the Databricks DE Associate exam. Task DAG, job parameters, serverless notebook tasks, SQL notebooks on a warehouse, dev-mode target.

## Open items
- Deploy: `databricks bundle deploy --profile dnd-shops` (creates 2 jobs in the workspace)
- Nightly auto or by hand (pilot doc A4): Auto = set `schedule_status` to `UNPAUSED`
- `daily_party_cycle` needs WIP back on the party model first (16 checkout on the current day). WIP is on day 1 of the solo model right now
- Supabase half stays on THE-TOWER: `tower_sync.py pull` before check-in, `push` after checkout. Could become a Windows scheduled task timed around the job

## Gotchas
- `mode: development` prefixes job names with `[dev <user>]` and keeps schedules paused even if UNPAUSED. Switch to a `prod` target when it's real
- Free Edition can refuse job runs for the rest of a day (fair-use quota). The warehouse keeps working
