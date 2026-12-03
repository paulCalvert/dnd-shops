# DND-9 price fix: WIP rebuild runbook

Fix 03 → rebuild WIP from it → stock the newly priced items → T01–T06 + 30-day sim. WIP only. `default.items` and the Git-folder notebooks stay untouched until the swap at the end, which needs Paul's OK.

Decisions this runs on (Paul, 2026-11-24): price source **1c** (description `Cost:` text first, then the cost column), storage **A** (`DECIMAL(14,2)` gp). Descriptions stay as they are for now (`DESCRIPTION_SOURCE = "current"` in 03). The SRD re-source plugs in later.

## Before you start

- **This wipes the WIP kingdom.** 11 with `reset=true` drops every WIP table except `items`, so the clock goes from day 35 back to day 1. The party tables from 16 go too (`party_shops`, `sync_runs`, `holdings.party_id`). Supabase still holds day 35 and goes stale until the next `tower_sync checkout` + `push`.
- **Databricks job runs have to be allowed.** Free Edition refused them on 11/24 (fair-use quota). If any `dbrun.py run` comes back with "Triggering new runs ... disabled temporarily", stop and note it. Don't retry.
- Run commands one at a time from `Documents\Claude_Output\dnd-shops\wip\`.

## Steps

| # | What | Command | Expect | Stop if |
|---|---|---|---|---|
| 0 | Backup of original 03 | already done: `wip\_backup\03_load_items.ORIGINAL_2026-11-25.py` (copy of the `_reference` export) | file exists | |
| 1 | Fixed 03 into WIP | `python -I tools\dbrun.py run notebooks\03_load_items.py` | exit value `workspace.dnd_shops_wip.items: 746 items, ~547 priced, ~246 changed` | id/name mismatches > 0 (it refuses to write by itself), or priced/changed far from 547/246 |
| 2 | Rebuild the kingdom from the fixed items | `python -I tools\dbrun.py run notebooks\11_wip_setup.py reset=true items_source=wip` | `kingdom_items≈547`, holdings = 74,997 carried over + the new warehouse stock | it errors with "items doesn't exist" (step 1 didn't write) |
| 3 | Check the new stock | `python -I tools\dbsql.py "SELECT COUNT(DISTINCT item_id) items, COUNT(*) units FROM workspace.dnd_shops_wip.holdings WHERE holding_id > (SELECT MAX(inventory_id) FROM workspace.default.inventory)"` | ~81 items. Units = their baseline copies (Common 225, Uncommon 150, Rare 100, Very Rare 25, Legendary 1) | 0 items |
| 4 | Day 1 | `python -I tools\dbrun.py run notebooks\12_open_market.py` | shelves filled, prices set | |
| 5 | Trade demo | `python -I tools\dbrun.py run notebooks\13_trade_demo.py` | one buy, one sell, guard rails pass | |
| 6 | T01–T06 | `python -I tools\run_test_nb.py "notebooks\T01_market_prices - Test Notebook.sql"` and the same for T02…T06 | T01–T06 PASS, with T05 at 5/5 (Zem's −60 gp seed debt is allowed since 11/24) | any FAIL: note it and carry on to the next test, don't fix in place |
| 7 | 30-day sim | `python -I tools\dbrun.py run notebooks\14_simulate_days.py days=30 seed=7` | runs to day 31, no errors | |
| 8 | Re-run T02 + T06 | as in step 6 | still PASS after 30 days | |
| 9 | Write up | before/after: rarity counts (Legendary 47 → ~16, Common 159 → ~250), price spread, 30-day price paths for a few spot items (Holy Avenger 165,000 gp, Spyglass 1,000 gp, darts 0.05 gp) | | |

## Known gaps to watch

- **Stock under the old rarities.** The 74,997 carried-over units were seeded under the old (wrong) rarities. About 130 items change rarity, and their stock no longer matches their new baseline. Example: a fake Legendary that's really Common has 1 unit against a baseline of 225, so it opens at its price ceiling (3×). Step 3 only stocks items that have **no** units. If day-1 prices look off, there are two options (Paul's call): top every item up to its baseline, or regenerate all stock from the new rarities (closer to what a real rebuild of 04 would do).
- **T01's "original" side** still reads `default.items`. That's intended: T01 compares old 06 against the new pricing.
- **Unit abbreviations.** Fixed 03 also reads `cp`/`sp`/`pp` in `Cost:` text. T08 only read the full words, so the counts can drift slightly from 547/246. The 03 check cell prints both.
- **Descriptions:** unchanged (`DESCRIPTION_SOURCE = "current"`). The SRD hook is `apply_descriptions()` in 03.

## Results (2026-11-25, Paul's OK via HQ 13:5x)

All steps ran in WIP. Raw output is in `wip\_runs\2026-11-25\`.

| Step | Result |
|---|---|
| 1 fixed 03 | First run FAILED: `final.cache()` isn't supported on serverless (`NOT_SUPPORTED_WITH_SERVERLESS`). Fixed by removing it and guarding the number casts against ANSI mode. Rerun SUCCESS: **746 items, 547 priced, 246 changed**, an exact match to T08 1c |
| 2 rebuild | kingdom_items **613** (547 priced above 0 + 66 zero-cost, the same rule that gave 532 before). Holdings 74,997 → **82,751** |
| 3 new stock | **81 items / 7,754 units**, exactly at baseline (Common 14, Uncommon 11, Rare 22, Very Rare 30, Legendary 4) |
| 4–5 open + demo | SUCCESS. Fractional prices work (20 crossbow bolts = 1.00 gp, a 2-pack sells for 2.20). All guard rails fire |
| 6 tests, day 1 | T01 5/5, T02 PASS, T03 PASS, T04 ran clean, T05 PASS, T06 6/6. **T03: Legendary round-trip profit 256 trips → 0** (old best +412,500 gp on Holy Avenger) |
| 7 30-day sim | day 31, 650 NPC buys / 447 sells, events: The Grey Cough, Plate Shortage, Orc Warbands |
| 8 tests, day 31 | T02 PASS (82,751 units, gold reconciles), T05 PASS, T06 6/6 |

**Rarity:** Common 327 / Uncommon 50 / Rare 115 / Very Rare 105 / Legendary 16 (Legendary was 47).

**Spot prices at day 31:**

| Item | Rarity | Price | Note |
|---|---|---|---|
| Holy Avenger | Legendary | 165,000 gp | was 16.5M |
| Spyglass | Rare | 1,010 gp | was 10 |
| Potion of Healing | Common | 50.22 gp | |
| Crossbow Bolts (20) | Common | 1.00 gp | |
| Adamantine Breastplate | Uncommon | 1,500 gp | 3× ceiling: 25 old-seed units vs 150 baseline |

**The stock-mismatch gap is real:** 54 items sit at their price ceiling on day 31, and 275 are under baseline. Most are items whose rarity changed, still holding their old seed counts. This is Paul's call: top every item up to baseline, or regenerate stock from the new rarities.

**Runner fix:** `tools\run_test_nb.py` was renaming column aliases that share a temp view's name (T05 `AS event_days` → syntax error). It now renames only the view itself.

## After it checks out (each needs Paul's OK)

1. Replace `03_load_items` in the Git folder under the same name (backup first, per Paul), with `target_table=workspace.default.items`. **The 03 guard refuses `default` on purpose: remove that guard only for the swap.**
2. Re-run 04–10 or the WIP chain on the new `default.items`.
3. Re-run 16 checkout, then `tower_sync checkout` + `push` to refresh Supabase.
4. Jira DND-9 comment (draft first).
