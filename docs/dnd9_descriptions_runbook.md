# DND-9 descriptions: runbook (drafted 2026-12-03, nothing run)

SRD text for items that match an SRD entry; T07-cleaned CSV text for the rest. Paul's picks (2026-11-25): no-SRD-text items keep their text, homebrew keeps its text, family matches use the base item's text, 2024 wording preferred, CC-BY attribution.

## What changed (local only)
- `wip/notebooks/03_load_items.py`: widget `description_source` (`srd` default, `current` = old behavior). T07 cleanup ported from SQL to PySpark (`t07_cleanup`), SRD merge on item_id after ids are assigned, guard that the staging table still lines up (746 rows, same name per id), CC-BY comment on the table. Prices are computed before the text swap, so they can't move. Backup of the pre-edit file: `wip/_backup/03_load_items.PRICEFIX_2026-11-25.py`
- `wip/tools/stage_srd.py`: loads `_sources/srd_descriptions.tsv` into `workspace.dnd_shops_wip.item_descriptions_srd`. Dry run checked: 746 rows → 15 statements (`wip/_runs/stage_srd/`)
- `wip/notebooks/T10_srd_descriptions - Test Notebook.sql`: 6 test cases, all PENDING

## Run (WIP only, needs Paul's OK, ~3 runs)
0. Databricks CLI login expired 12/3: Paul runs `! databricks auth login --profile dnd-shops` (browser)
1. `python -I wip/tools/stage_srd.py --apply`
2. `python -I wip/tools/dbsql.py "CREATE OR REPLACE TABLE workspace.dnd_shops_wip.items_pre_desc AS SELECT * FROM workspace.dnd_shops_wip.items"`
3. `dbrun.py import` 03 + T10 to the WIP folder, run 03 (target WIP, source srd)
4. Run T10, fill statuses (`fill_status.py`)

## After that
- One swap to default (Paul's OK): back up the Git-folder 03, replace under the same name, rebuild `default.items`
- Web page footer: add the attribution line (text in 03's `SRD_ATTRIBUTION`)
- Supabase refresh (after the project is restored, see `keepalive/README.md`)

## Untested risks
- `regexp_extract_all` via `F.expr` and the escaped regexes: written to match T07's SQL exactly, but only syntax-checked
- 1 known T07 miss carries over: "As" should be "Is" (Pile of Unidentifiable Slime). It stays wrong unless that item got SRD text; check it in T10 TC06 or fix by hand
