# 10_run_simulation: dry-run review (2026-12-03, nothing run)

Reviewed the Git-folder 10 (via the `_reference\` export from 11/23) plus the 05/06/09 notebooks it depends on. WIP review copy with fixes: `wip\notebooks\10_run_simulation.py` (syntax-checked only).

## Verdict
The original 10 can't run: it fails on the first call with a `NameError`. Fixing that exposes a silent bug in 09 (return transactions never logged).

Bigger picture: WIP's `14_simulate_days` already does the daily cycle on the newer model (kingdom/holdings/ledger) and ran 30 days on 11/25. 10 is the old-model version. The "run 10 end to end" milestone is effectively met by 14. Fixing 10 matters only if the original `default` model stays in use.

## What it reads / writes (all `workspace.default.*` in the original)
| Phase | Reads | Writes |
|---|---|---|
| 1 return (09) | characters, character_type, groups, inventory | **UPDATE inventory** (owner → warehouse), **APPEND transactions** |
| 2 restock (05) | characters, groups, inventory, items | **UPDATE inventory** (warehouse → shop), **APPEND transactions** |
| 3 reprice (06) | characters, character_type, items, inventory | **MERGE inventory.current_value** (all rows) |

## Bugs found
1. **NameError:** the `# %run ./05...` lines are comments, so none of the three functions exist. Even as real `%run` cells: 05 has no `pull_items_to_shop()` (it's a top-level script with hard-coded constants), and 06/09 run themselves at the bottom. A `%run` would reprice and return stock as side effects
2. **09 logs 0 transactions:** `shop_inventory` is a lazy filter on `character_id IN shops`, read again *after* the UPDATE moved those rows to the warehouse. `items_returned` is counted before, so the message looks right while the log is empty
3. **06 MERGE on `item_subtype_id =`:** never matches NULL subtypes. default.inventory has 0 NULL subtypes today (74,997 rows), so it's latent
4. **06 `.cast("int")`:** fine while prices are INT. After the DND-9 swap, `items` prices are DECIMAL gp, but `inventory.current_value` and `transactions.transaction_value` are still INT, so sub-1 gp items (cp/sp) would price at 0
5. Minor: shop/group names go into f-string SQL (the copy uses parameters); the source has mojibake in comments (`ΓÇö` for em dashes)

## Observation (not a bug)
After DND-9 1c-A, `item_min_price = item_max_price` for every priced item, so 06's supply/demand formula collapses to the flat base price. The default model loses its price movement; WIP's market_prices engine is unaffected.

## 2026-12-03 round 3: 09 bug confirmed and fixed in WIP
- **Root cause:** `shop_inventory` is a lazy DataFrame (`inventory WHERE character_id IN shops`). `.count()` runs before the UPDATE, but the transaction select is only evaluated by `.write` after it, when Spark re-reads the Delta table and the rows belong to the warehouse. The empty append succeeds silently
- **Evidence in default:** `default.transactions` = 13 rows, 0 to the warehouse, ever
- **Test:** `wip\notebooks\T11_return_transactions - Test Notebook.py`. Original FAILS (0 of 8 fixture, 0 of 12 real-clone), proposed PASSES all 5 + real data (12 of 12)
- **Sandbox run of fixed 10** (`dnd_shops_wip.sim_*` clones of default, `clone_sandbox=yes`): returned 12, restocked 13, repriced 532. Transactions 13 → 38 (+12 returns, +13 restocks); to-warehouse 0 → 12. default untouched
- Extra fix found on the way: default.transactions has a `transaction_id` column the code must not select (it fills itself)

## Running the fixed copy
WIP has no tables for this model. Options: (a) clone the 6 default tables (characters, character_type, groups, inventory, items, transactions) into a sandbox schema `workspace.dnd_shops_sim` (CTAS, read from default only) and run there; (b) run on default with `allow_default=yes` (Paul's OK). Default pick: (a), when there's a reason to run it.
