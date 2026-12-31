# DnD Shops

A Databricks / PySpark simulation of a D&D kingdom's item economy. A warehouse, shops, adventurers, and prices that move with supply. Multiple parties trade on the same kingdom, synced once a day.

It started as a SQL Server project. This is the rebuild, done as deliberate PySpark and Delta Lake practice. The [case study](docs/CASE_STUDY.md) has the longer story.

## How it works

```
CSV item lists ──▶ 03 load items ──▶ items (746, 514 for sale)
                                        │
                     11 setup ──▶ holdings (one row per unit, ~83k) + shops + adventurers
                                        │
   daily:  16 checkout ─▶ party trades (17 / Supabase) ─▶ 18 check-in ─▶ reprice ─▶ price_history
   simulation only:  12 open market ─▶ 14 simulate days
```

**Price** = base × clamp((stock / baseline) ^ −elasticity, floor, ceiling) × event. Knobs are per rarity. Prices stay fixed all day and are recalculated once every shop has returned its stock. The full daily cycle: [OFFICIAL_MODEL.md](docs/OFFICIAL_MODEL.md).

**Databricks** owns the kingdom: catalog, every unit, prices, history, ledger. **Supabase** (Postgres) holds one market day: party shelves, purses, tills, trades. Buys and sells run as one locked transaction in Postgres; Databricks pulls the day back at check-in. Model diagram: [SCHEMA.md](docs/SCHEMA.md).

## Tests

| Layer | What | Run |
|---|---|---|
| Pricing math | 13 plain-Python unit tests, no Spark (curve, clamps, round trip never profits, parity with the engine) | `python -m unittest discover -s tests -v` |
| Pipeline | Test notebooks `T01`–`T13` in `wip/`: market prices, trade invariants, round-trip profit, gold, restock, party sync reconcile, catalog dedupe | In Databricks, or `tools/run_test_nb.py` |
| Live market | `supabase/T01_trade_functions_test.sql`: buy/sell, refusals, row-level security. Runs in one transaction and rolls back | Supabase SQL Editor |

CI runs the unit tests on every pull request (`.github/workflows/tests.yml`).

## Notebooks

**Current** (`wip/`):

| # | Does |
|---|---|
| 03 | Load and clean the catalog (prices, SRD descriptions, duplicate and fragment rows folded into aliases). Lives at root |
| 11 | Build or reset a schema: kingdom items, holdings, shops, adventurers |
| 12 | Simulation only. Open the day's market: restock shelves by shop specialty |
| 13 / 17 | Trade demo (simulation only) / party trades |
| 14 | Simulation only. Simulate N days: NPC traffic, events, reprice |
| 15 | Process a queued trade batch |
| 16 / 18 | Party checkout / check-in (the daily sync) |
| `econ_lib` | Shared pricing and trade functions |

**Legacy** (root `04`–`10`): the first pipeline, kept for its SQL Server → PySpark migration comments. Replaced as follows:

| Legacy | Replaced by |
|---|---|
| 04 populate inventory | 11 setup |
| 05 pull items to shops | 12 open market, `econ_lib.restock()` |
| 06 calculate prices | `econ_lib.reprice()` |
| 07 buy item, `run_buy_item` | `econ_lib.buy_item()` / `sell_item()`, 13, 17, Supabase `dnd.buy_item` |
| 08 clear inventory | 11 setup `reset=true` |
| 09 return to warehouse | `econ_lib.restock()`, 18 check-in |
| 10 run simulation | 14 simulate days; bundle job `daily_party_cycle` |

Don't run 04–10 against `workspace.default`: they write the old inventory model.

## Folders

| Folder | What's in it |
|---|---|
| root | Source-table setup (01, 02, 02b), the catalog loader (03), legacy notebooks 04–10 |
| `wip/` | Current notebooks and test notebooks |
| `tests/` | Plain-Python unit tests for the pricing math |
| `bundle/` | Databricks Asset Bundle: `daily_party_cycle` and `simulate_days` jobs |
| `tools/` | Local runners for SQL, notebooks and tests via the Databricks CLI; Supabase sync |
| `supabase/` | Live-market schema, row-level security, buy/sell functions, keep-alive, trade test |
| `docs/` | Case study, schema, runbooks, design notes, and [how this repo is kept up to date](docs/WORKFLOW.md) |

## Workflow

Every change goes to the `dnd_shops_wip` schema first, gets a test notebook, then swaps into `default` with a backup table taken first. Item ids never shift: bad catalog rows are priced NULL (not for sale), never deleted. Details in [WORKFLOW.md](docs/WORKFLOW.md).

---

Item descriptions include material from the System Reference Document 5.2 and 5.1 by Wizards of the Coast LLC, licensed under [CC-BY-4.0](https://creativecommons.org/licenses/by/4.0/legalcode), sourced via [5e-bits/5e-database](https://github.com/5e-bits/5e-database).
