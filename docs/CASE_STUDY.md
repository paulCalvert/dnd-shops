# DnD Shops: case study

A D&D kingdom's item economy, rebuilt from SQL Server into Databricks (PySpark + Delta Lake). Shops, a warehouse, adventurers, prices that move with supply, and a daily sync so several real parties can trade in the same kingdom.

It's a practice project. The point was to do real data engineering work on a domain I know well enough to tell when the numbers are wrong.

## The problem

The SQL Server version worked as a set of stored procedures: pull items, move stock from the warehouse to shops, calculate current values. Prices came from a min/max band per item.

Two things didn't carry over. The procedures assumed one writer and one kingdom. And the source data (746 items, loaded from several CSVs and a PDF extract) had never been checked against itself.

## Architecture

| Layer | What | Where |
|---|---|---|
| Source | 746 items from CSV + PDF extracts, characters, seed inventory (74,997 units) | `workspace.default.*` |
| Load | `03_load_items`: parse costs, assign rarity, dedupe, attach SRD descriptions | PySpark notebook |
| Kingdom model | kingdom items, holdings (one row per unit), ledger, shops, tills, sim clock | `workspace.dnd_shops_wip` (Delta) |
| Daily cycle | open market → trades → check-in → reprice → clock +1 | notebooks 12–18 |
| Multiplayer | each party checks out its own copy of the shops; trades in Postgres; check-in merges back | Supabase (`buy_item` / `sell_item` RPCs, row-level security) |
| Tests | 12 test notebooks, original vs proposed logic side by side | `wip/T01`–`T12` |
| Tooling | local CLI runners for SQL, notebooks, tests and the Supabase sync | `tools/` |

**Pricing:** `market = base × clamp((kingdom_qty / baseline_qty) ^ -elasticity, floor, ceiling) × event_mult`. Shops sell at a markup and buy back at a rate below market. Prices stay fixed all day and are recalculated once every shop has returned its stock.

## Design decisions

**One row per unit, not a quantity column.** Holdings track every copy of every item. It costs rows (~83K) but makes every trade a single owner change, and units + gold reconcile to the ledger exactly. T02 checks that after every run.

**item_ids never move.** Bad rows don't get deleted. They go not-for-sale (NULL price) and stay in the table, because shops, holdings and history all join on the id. The loader refuses to write if the row count or any id → name pair changes.

**WIP schema first, `default` last.** Every fix runs in `dnd_shops_wip` with tests, then gets swapped into `default` in one step, with a backup table made right before.

**Party checkout instead of live shared state.** Prices stay fixed all day. Each party gets its own till and its own slice of stock at the daily sync. Markets are closed during the sync, and the sync is re-runnable. This avoids two parties buying the same unit without needing locks in Databricks.

**Postgres for the live part, Databricks for the kingdom.** Databricks Free Edition can't serve a web page and can refuse job runs for the rest of a day. Supabase handles login, row-level security and the trade functions. Databricks owns the kingdom and runs the nightly math.

## Testing approach

Each test notebook runs the original logic and the proposed logic against the same data and shows both. Every case ends in a PASS/FAIL line that gets written back into the notebook.

A local runner executes test notebooks cell by cell on the SQL warehouse. Chained temp views get inlined as CTEs, so a test run writes nothing to the schema.

## What broke, and how I found it

**Prices were off by 100×.** 72 items disagreed with the `Cost:` line in their own description. Holy Avenger was priced at 16.5M gp instead of 165,000. The loader trusted the cost column, which mixed up copper and gold. Fix: read the description's `Cost:` text first, fall back to the column, store as `DECIMAL(14,2)` gp. 246 prices changed. Legendary items went from 47 to 16, because rarity is set from price bands.

**You could farm Legendaries.** T03 buys an item and immediately sells it back. Before the price fix, 256 Legendary round trips made a profit, the best one +412,500 gp on Holy Avenger. After: 0.

**Returns were never logged.** `09_return_to_warehouse` counted rows before an UPDATE and wrote the transaction log after it. The log came from a lazy DataFrame filtered on "owned by a shop". By the time Spark evaluated it, the UPDATE had moved those rows to the warehouse, so it appended 0 rows. The message said "12 returned" and `default.transactions` had 0 returns, ever. T11 reproduces it (original 0/12, fixed 12/12).

**Duplicate items.** 99 rows repeated another item. 43 were PDF page splits (a magic item's second half loaded as a 0 gp Common). 56 were the same item loaded from 2–3 CSVs. They go not-for-sale as aliases of the real row. For sale went 613 → 514, and 14,097 bogus warehouse units dropped out.

**A reset dropped the backups.** The WIP rebuild kept only `items` and dropped everything else in the schema, including the rollback backup for `default.items`. Delta's `UNDROP TABLE` got all 6 back, counts verified. The reset now drops only a named list of model tables and refuses to run if it sees a table it doesn't know.

## Platform gotchas

- Serverless compute has no `.cache()` / `.persist()`, and ANSI mode makes bad casts throw instead of returning NULL
- Free Edition can refuse job runs for the rest of a day. The SQL warehouse keeps working
- A free Supabase project pauses after a week idle. A daily GitHub Action calls a tiny `keepalive()` function as the anon role

## Where it stands

- Kingdom model, daily cycle and party sync built and tested in WIP (T01–T12 passing)
- DND-9 (prices + SRD descriptions) live in `default`
- Dup-item fix tested in WIP, swap to `default` pending
- Next: nightly sync as a Databricks Workflow, a pilot with real players

Item descriptions include material from the System Reference Document 5.2 and 5.1 by Wizards of the Coast LLC, licensed under [CC-BY-4.0](https://creativecommons.org/licenses/by/4.0/legalcode).
