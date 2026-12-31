# Databricks notebook source
# MAGIC %md
# MAGIC # DnD Shops WIP · kingdom economy
# MAGIC Built on top of notebooks 01–10 in `dnd-shops/`, which stay untouched. Everything here reads `workspace.default.*` and writes only to `workspace.dnd_shops_wip`.
# MAGIC
# MAGIC **Official model (Paul, 2026-12-30):** kingdom stock → random stock to each party's copy of the shops (`16_party_checkout`) → trades at fixed prices (`17_party_trades`) →
# MAGIC shops return all stock and values are recalculated (`18_party_checkin`). Everything below describes the older single-kingdom version, kept for **simulation only**.
# MAGIC
# MAGIC **The simulation loop:** an adventurer logs in → a shop offers what the kingdom has in stock → the shopkeeper prices it by supply and demand →
# MAGIC buying takes the unit out of the kingdom and the price goes up → selling brings it back and the price goes down.
# MAGIC
# MAGIC ## Run order
# MAGIC | Step | Notebook | What it does | Builds on |
# MAGIC |---|---|---|---|
# MAGIC | 1 | `11_wip_setup` | Schema, catalog (532 priced items), shops, parties, adventurers, 74,997 holdings carried over by id. `reset=true` rebuilds | 01–04 |
# MAGIC | 2 | `12_open_market` | Day 1: price everything, fill the shelves | 05, 06, 09 |
# MAGIC | 3 | `13_trade_demo` | One buy, one sell, the guard rails, and the trade queue | 07 |
# MAGIC | 4 | `14_simulate_days` | N market days: events, restock, NPC traffic, reprice, history (`days`, `seed` widgets) | 10 |
# MAGIC | 5 | `T01_market_prices - Test Notebook` | 06 logic (original) vs the new pricing (proposed) | |
# MAGIC | 6 | `T02_trade_invariants - Test Notebook` | Units, gold and bags all reconcile to the ledger | |
# MAGIC
# MAGIC `econ_lib` holds every function (`reprice`, `restock`, `buy_item`, `sell_item`, `submit_trade`, `process_trade_queue`, `simulate_day`). Load it with `%run ./econ_lib`.
# MAGIC
# MAGIC ## Pricing
# MAGIC `market = base × clamp((kingdom_qty / baseline_qty) ^ -elasticity, floor, ceiling) × event_mult`
# MAGIC - Kingdom = warehouse + shop shelves. Baseline = the copies 04 seeded per rarity (225 / 150 / 100 / 25 / 1)
# MAGIC - Band per rarity in `market_config` (floor 0.5–0.8×, ceiling 3–6×). 06's min/max band never worked because every item has min = max
# MAGIC - Shops sell at `market × (1 + markup)` and buy at `market × buy_rate`. Multi-unit trades re-price after every unit
# MAGIC
# MAGIC ## Website path
# MAGIC The private web page runs the same formula in the browser on a snapshot (`wip/tools/export_snapshot.py`). Its Ledger tab exports trades as
# MAGIC `trade_requests` rows. Insert those, then run `process_trade_queue()` to apply them in order. One writer means two buyers can't take the same unit.
# MAGIC
# MAGIC ## Open questions (Jira)
# MAGIC - **DND-8:** no supply source (prices never drop below base) and no gold sink (shop tills only grow)
# MAGIC - **DND-9:** source data: dropped letters in descriptions, 72 prices that disagree with their own "Cost:" text (mostly 100×)
