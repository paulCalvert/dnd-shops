-- Databricks notebook source
-- MAGIC %md
-- MAGIC # market_prices - Test Notebook
-- MAGIC DND-3. Original = `06_calculate_prices` logic. Proposed = `econ_lib.reprice()`. Both read `dnd_shops_wip.holdings` at the same moment.

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Original Code (Temp View)

-- COMMAND ----------
CREATE OR REPLACE TEMP VIEW market_prices_original AS
WITH _items AS (
    SELECT
         item_id
        ,item_min_price
        ,item_max_price
        ,CASE
            WHEN item_max_price IS NULL THEN CAST(item_min_price AS DOUBLE)
            ELSE CAST((item_min_price + item_max_price) / 2 AS DOUBLE)
         END                                    AS base_value
    FROM workspace.default.items
)
,_counts AS (
    SELECT
         item_id
        ,COUNT(*)                                                       AS total_item_count
        ,SUM(CASE WHEN owner_kind <> 'ADVENTURER' THEN 1 ELSE 0 END)    AS shop_item_count
    FROM workspace.dnd_shops_wip.holdings
    GROUP BY
         item_id
)

SELECT
     _i.item_id
    ,CAST(CASE
        WHEN _i.item_max_price IS NULL THEN _i.base_value * (_c.shop_item_count / _c.total_item_count)
        WHEN _c.shop_item_count / _c.total_item_count < 0.5
            THEN _i.base_value + (_i.item_max_price - _i.base_value) * (1 - _c.shop_item_count / _c.total_item_count)
        ELSE _i.base_value - (_i.base_value - _i.item_min_price) * (1 - _c.shop_item_count / _c.total_item_count)
     END AS INT)                                AS current_value
FROM _items _i
INNER JOIN _counts _c
    ON  _c.item_id = _i.item_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Proposed Code (Temp View)

-- COMMAND ----------
CREATE OR REPLACE TEMP VIEW market_prices_proposed AS
WITH _stock AS (
    SELECT
         item_id
        ,SUM(CASE WHEN owner_kind IN ('WAREHOUSE', 'SHOP') THEN 1 ELSE 0 END)  AS kingdom_qty
    FROM workspace.dnd_shops_wip.holdings
    GROUP BY
         item_id
)
,_events AS (
    SELECT
         item_type_id
        ,EXP(SUM(LN(demand_mult)))       AS event_mult
    FROM workspace.dnd_shops_wip.kingdom_events
    WHERE
        (SELECT sim_day FROM workspace.dnd_shops_wip.sim_clock) BETWEEN start_day AND end_day
    GROUP BY
         item_type_id
)

SELECT
     _ki.item_id
    ,_ki.base_price
    ,_ki.rarity_id
    ,_mc.floor_mult
    ,_mc.ceiling_mult
    ,COALESCE(_s.kingdom_qty, 0)                AS kingdom_qty
    ,_ki.baseline_qty
    ,COALESCE(_e.event_mult, 1.0)               AS event_mult
    ,CAST(GREATEST(0.01, ROUND(_ki.base_price
        * CASE
            WHEN COALESCE(_s.kingdom_qty, 0) = 0 THEN _mc.ceiling_mult
            ELSE LEAST(_mc.ceiling_mult, GREATEST(_mc.floor_mult, POW(_s.kingdom_qty / _ki.baseline_qty, -_mc.elasticity)))
          END
        * COALESCE(_e.event_mult, 1.0), 2)) AS DECIMAL(14,2))  AS market_price
FROM workspace.dnd_shops_wip.kingdom_items _ki
INNER JOIN workspace.dnd_shops_wip.market_config _mc
    ON  _mc.rarity_id = _ki.rarity_id
LEFT JOIN _stock _s
    ON  _s.item_id = _ki.item_id
LEFT JOIN _events _e
    ON  _e.item_type_id = _ki.item_type_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Plan
-- MAGIC ### Test Case 01: Row Count Comparison
-- MAGIC ### Test Case 02: Items Only in One Side
-- MAGIC ### Test Case 03: Prices Off Base, by Rarity
-- MAGIC ### Test Case 04: Direction (scarce → above base, plentiful → below base)
-- MAGIC ### Test Case 05: Proposed View Matches the Stored market_prices Table

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 01: Row Count Comparison

-- COMMAND ----------
SELECT
     'Original'                 AS source
    ,COUNT(*)                   AS row_count
    ,COUNT(DISTINCT item_id)    AS distinct_items
FROM market_prices_original

UNION ALL

SELECT
     'Proposed'
    ,COUNT(*)
    ,COUNT(DISTINCT item_id)
FROM market_prices_proposed

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS
-- MAGIC ### 532 items on both sides, 532 distinct. Both read the same holdings (run after day 33)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 02: Items Only in One Side

-- COMMAND ----------
SELECT
     'Only in Original'         AS side
    ,COUNT(*)                   AS items
FROM market_prices_original _o
LEFT JOIN market_prices_proposed _p
    ON  _p.item_id = _o.item_id
WHERE
    _p.item_id IS NULL

UNION ALL

SELECT
     'Only in Proposed'
    ,COUNT(*)
FROM market_prices_proposed _p
LEFT JOIN market_prices_original _o
    ON  _o.item_id = _p.item_id
WHERE
    _o.item_id IS NULL

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS
-- MAGIC ### 0 items only in Original, 0 only in Proposed

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 03: Prices Off Base, by Rarity

-- COMMAND ----------
SELECT
     _p.rarity_id
    ,COUNT(*)                                                                   AS items
    ,SUM(CASE WHEN _o.current_value <> CAST(_p.base_price AS INT) THEN 1 ELSE 0 END)  AS original_off_base
    ,SUM(CASE WHEN _p.market_price <> _p.base_price THEN 1 ELSE 0 END)          AS proposed_off_base
    ,ROUND(MIN(_p.market_price / NULLIF(_p.base_price, 0)), 3)                  AS proposed_min_mult
    ,ROUND(MAX(_p.market_price / NULLIF(_p.base_price, 0)), 3)                  AS proposed_max_mult
FROM market_prices_proposed _p
INNER JOIN market_prices_original _o
    ON  _o.item_id = _p.item_id
GROUP BY
     _p.rarity_id
ORDER BY
     _p.rarity_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS
-- MAGIC ### Original: 0 of 532 prices off base (min = max on every item). Proposed: 204 off base; max 1.02–1.09× for Common to Very Rare, 6.0× (ceiling) for Legendary items the NPCs bought out. Check: nothing goes below base yet, because kingdom stock can't rise above baseline without a new supply source

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 04: Direction
-- MAGIC Ignoring event multipliers, an item with less than baseline stock should price at or above base, and one with more should price at or below. Expect 0 violations.

-- COMMAND ----------
SELECT
     SUM(CASE WHEN kingdom_qty < baseline_qty AND market_price / event_mult < base_price - 0.01 THEN 1 ELSE 0 END)  AS scarce_but_cheap
    ,SUM(CASE WHEN kingdom_qty > baseline_qty AND market_price / event_mult > base_price + 0.01 THEN 1 ELSE 0 END)  AS plentiful_but_dear
    ,SUM(CASE WHEN market_price / event_mult < base_price * floor_mult - 0.01
               OR  market_price / event_mult > base_price * ceiling_mult + 0.01 THEN 1 ELSE 0 END)                 AS outside_band
FROM market_prices_proposed
WHERE
    base_price > 0

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS
-- MAGIC ### 0 scarce-but-cheap, 0 plentiful-but-dear, 0 outside the floor/ceiling band

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 05: Proposed View Matches the Stored market_prices Table
-- MAGIC Confirms `reprice()` wrote what the formula says. Expect 0 mismatches (only true if nothing traded since the last reprice).

-- COMMAND ----------
SELECT
     COUNT(*)                                                           AS items
    ,SUM(CASE WHEN _p.market_price <> _mp.market_price THEN 1 ELSE 0 END)  AS mismatches
FROM market_prices_proposed _p
INNER JOIN workspace.dnd_shops_wip.market_prices _mp
    ON  _mp.item_id = _p.item_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS
-- MAGIC ### 0 of 532 differ from the stored market_prices table
