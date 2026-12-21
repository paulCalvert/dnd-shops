-- Databricks notebook source
-- MAGIC %md
-- MAGIC # price_history + restock - Test Notebook
-- MAGIC Regression guard for two more invariants T01–T05 don't cover:
-- MAGIC - **Price history is continuous:** every sim day present, every item priced every day, and the last day agrees with `market_prices` and `sim_clock`
-- MAGIC - **Restock stays within limits:** a shop never shelves more than its slots allow for a rarity, and never more units of an item than the warehouse held that morning
-- MAGIC
-- MAGIC Read only over `workspace.dnd_shops_wip`. Invariants on the current engine (`econ_lib.restock`, `snapshot_price_history`).

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Data (Temp View)

-- COMMAND ----------
-- Units restocked per day / shop / item, with that shop's shelf capacity for the item's rarity
CREATE OR REPLACE TEMP VIEW restock_lines AS
SELECT
     _l.sim_day
    ,_l.shop_id
    ,_l.item_id
    ,_ki.rarity_id
    ,_l.qty                                                     AS units
    ,_s.slots[_ki.rarity_id]                                    AS n_slots
    ,_s.units_per_slot[_ki.rarity_id]                           AS units_per_slot
FROM workspace.dnd_shops_wip.ledger _l
INNER JOIN workspace.dnd_shops_wip.kingdom_items _ki
    ON  _ki.item_id = _l.item_id
INNER JOIN workspace.dnd_shops_wip.shops _s
    ON  _s.shop_id = _l.shop_id
WHERE
    _l.txn_type = 'RESTOCK'

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Plan
-- MAGIC ### Test Case 01: Every Sim Day Present in price_history
-- MAGIC ### Test Case 02: Every Item Priced Every Day
-- MAGIC ### Test Case 03: Last History Day Agrees With market_prices and sim_clock
-- MAGIC ### Test Case 04: Restock Within Shelf Slots (per shop × rarity × day)
-- MAGIC ### Test Case 05: Restock Within Warehouse Stock (per item × day)
-- MAGIC ### Test Case 06: A Restock Every Day

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 01: Every Sim Day Present

-- COMMAND ----------
SELECT
     MIN(sim_day)                                               AS first_day
    ,MAX(sim_day)                                               AS last_day
    ,COUNT(DISTINCT sim_day)                                    AS days_present
    ,MAX(sim_day) - MIN(sim_day) + 1                            AS days_expected
    ,CASE WHEN COUNT(DISTINCT sim_day) = MAX(sim_day) - MIN(sim_day) + 1 THEN 'PASS' ELSE 'FAIL' END  AS result
FROM workspace.dnd_shops_wip.price_history

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - Days 1–33 all present (33 of 33)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 02: Every Item Priced Every Day
-- MAGIC Each day should hold exactly one row per catalog item, with no duplicates.

-- COMMAND ----------
SELECT
     COUNT(*)                                                   AS days
    ,MIN(rows_)                                                 AS min_rows_per_day
    ,MAX(rows_)                                                 AS max_rows_per_day
    ,MAX(catalog_items)                                         AS catalog_items
    ,SUM(CASE WHEN rows_ <> items_ THEN 1 ELSE 0 END)           AS days_with_duplicates
    ,CASE
        WHEN MIN(items_) = MAX(catalog_items) AND MAX(items_) = MAX(catalog_items)
         AND SUM(CASE WHEN rows_ <> items_ THEN 1 ELSE 0 END) = 0 THEN 'PASS'
        ELSE 'FAIL'
     END                                                        AS result
FROM (
    SELECT
         _ph.sim_day
        ,COUNT(*)                                               AS rows_
        ,COUNT(DISTINCT _ph.item_id)                            AS items_
        ,MAX(_c.catalog_items)                                  AS catalog_items
    FROM workspace.dnd_shops_wip.price_history _ph
    CROSS JOIN (
        SELECT
             COUNT(*)                                           AS catalog_items
        FROM workspace.dnd_shops_wip.kingdom_items
    ) _c
    GROUP BY
         _ph.sim_day
) _d

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - Every day holds exactly 532 rows = 532 catalog items, no duplicates

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 03: Last History Day Agrees With market_prices and sim_clock

-- COMMAND ----------
SELECT
     MAX(_clk.sim_day)                                          AS clock_day
    ,MAX(_last.last_day)                                        AS last_history_day
    ,COUNT(*)                                                   AS items_compared
    ,SUM(CASE WHEN _ph.market_price <> _mp.market_price THEN 1 ELSE 0 END)  AS price_mismatches
    ,SUM(CASE WHEN _ph.kingdom_qty <> _mp.kingdom_qty THEN 1 ELSE 0 END)    AS stock_mismatches
    ,CASE
        WHEN MAX(_clk.sim_day) = MAX(_last.last_day)
         AND SUM(CASE WHEN _ph.market_price <> _mp.market_price OR _ph.kingdom_qty <> _mp.kingdom_qty THEN 1 ELSE 0 END) = 0 THEN 'PASS'
        ELSE 'FAIL'
     END                                                        AS result
FROM workspace.dnd_shops_wip.market_prices _mp
CROSS JOIN (
    SELECT
         MAX(sim_day)                                           AS last_day
    FROM workspace.dnd_shops_wip.price_history
) _last
CROSS JOIN workspace.dnd_shops_wip.sim_clock _clk
INNER JOIN workspace.dnd_shops_wip.price_history _ph
    ON  _ph.item_id = _mp.item_id
    AND _ph.sim_day = _last.last_day

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - sim_clock day 33 = last history day 33; all 532 items match market_prices on price and stock

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 04: Restock Within Shelf Slots
-- MAGIC Per shop × rarity × day: distinct items shelved <= `slots[rarity]`, and units of each item <= `units_per_slot[rarity]`.

-- COMMAND ----------
SELECT
     COUNT(*)                                                                   AS shop_rarity_days
    ,SUM(CASE WHEN items_shelved > n_slots THEN 1 ELSE 0 END)                   AS over_slots
    ,SUM(CASE WHEN max_units_one_item > units_per_slot THEN 1 ELSE 0 END)       AS over_units_per_slot
    ,MAX(items_shelved)                                                         AS most_items_one_rarity
    ,CASE
        WHEN SUM(CASE WHEN items_shelved > n_slots OR max_units_one_item > units_per_slot THEN 1 ELSE 0 END) = 0 THEN 'PASS'
        ELSE 'FAIL'
     END                                                                        AS result
FROM (
    SELECT
         sim_day
        ,shop_id
        ,rarity_id
        ,COUNT(DISTINCT item_id)                                AS items_shelved
        ,MAX(units)                                             AS max_units_one_item
        ,MAX(n_slots)                                           AS n_slots
        ,MAX(units_per_slot)                                    AS units_per_slot
    FROM restock_lines
    GROUP BY
         sim_day
        ,shop_id
        ,rarity_id
) _g

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - 495 shop × rarity × day groups: 0 over their slot count, 0 over units-per-slot (most items in one rarity on one shelf: 8)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 05: Restock Within Warehouse Stock
-- MAGIC Restock runs after every shelf unit returns, so the morning warehouse = the kingdom stock at that moment.
-- MAGIC Upper bound from the same day's closing figures: `closing kingdom_qty + units bought out of the kingdom that day` (NPC + adventurer buys).
-- MAGIC Units restocked across all shops must stay within it.

-- COMMAND ----------
SELECT
     COUNT(*)                                                   AS item_days_restocked
    ,SUM(CASE WHEN _r.units > _ph.kingdom_qty + COALESCE(_b.units_bought, 0) THEN 1 ELSE 0 END)  AS over_warehouse
    ,MAX(_r.units - (_ph.kingdom_qty + COALESCE(_b.units_bought, 0)))                           AS worst_margin
    ,CASE
        WHEN SUM(CASE WHEN _r.units > _ph.kingdom_qty + COALESCE(_b.units_bought, 0) THEN 1 ELSE 0 END) = 0 THEN 'PASS'
        ELSE 'FAIL'
     END                                                        AS result
FROM (
    SELECT
         sim_day
        ,item_id
        ,SUM(units)                                             AS units
    FROM restock_lines
    GROUP BY
         sim_day
        ,item_id
) _r
INNER JOIN workspace.dnd_shops_wip.price_history _ph
    ON  _ph.item_id = _r.item_id
    AND _ph.sim_day = _r.sim_day
LEFT JOIN (
    SELECT
         sim_day
        ,item_id
        ,SUM(qty)                                               AS units_bought
    FROM workspace.dnd_shops_wip.ledger
    WHERE
        txn_type IN ('BUY', 'NPC_BUY')
    GROUP BY
         sim_day
        ,item_id
) _b
    ON  _b.item_id = _r.item_id
    AND _b.sim_day = _r.sim_day

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - 1,598 item-days restocked: 0 over the warehouse bound. Worst margin is exactly 0, i.e. some restocks took every unit available (thin Legendary/Very Rare stock), which is allowed

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 06: A Restock Every Day

-- COMMAND ----------
SELECT
     COUNT(*)                                                   AS sim_days
    ,SUM(CASE WHEN _r.sim_day IS NULL THEN 1 ELSE 0 END)        AS days_without_restock
    ,MIN(_r.lines)                                              AS fewest_restock_lines
    ,CASE WHEN SUM(CASE WHEN _r.sim_day IS NULL THEN 1 ELSE 0 END) = 0 THEN 'PASS' ELSE 'FAIL' END  AS result
FROM (
    SELECT DISTINCT
         sim_day
    FROM workspace.dnd_shops_wip.price_history
) _d
LEFT JOIN (
    SELECT
         sim_day
        ,COUNT(*)                                               AS lines
    FROM restock_lines
    GROUP BY
         sim_day
) _r
    ON  _r.sim_day = _d.sim_day

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - All 33 days have a restock (fewest: 50 shelf lines)
