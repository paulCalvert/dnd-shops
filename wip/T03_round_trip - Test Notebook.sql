-- Databricks notebook source
-- MAGIC %md
-- MAGIC # round_trip (buy then sell back) - Test Notebook
-- MAGIC Checks that no buy-then-sell-back round trip makes gold, for every priced item × buy shop × sell shop × qty 1–3, at today's stock and event levels.
-- MAGIC
-- MAGIC - **Original:** sell priced at the stock level *before* the sold unit returns (`kingdom_qty`). This is the "Legendary exploit" from the pilot design doc (11/23)
-- MAGIC - **Proposed:** sell priced at the stock level *after* the unit returns (`kingdom_qty + 1`). This is what `econ_lib.sell_item` and the web page's `quoteSell` already do
-- MAGIC
-- MAGIC Read only: temp views over `workspace.dnd_shops_wip`, no writes.
-- MAGIC
-- MAGIC **Result (2026-11-23, sim day 33): 5/5 PASS. No code change needed.** The exploit only exists under the Original rule. `econ_lib` already prices sells the Proposed way, so this notebook is a regression guard: keep the `+ 1` in `sell_item` and the web `quoteSell`.

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Round Trip Units (Temp View)
-- MAGIC One row per unit per round trip. A trip buys `qty` units at `buy_shop`, then sells the same `qty` back to `sell_shop`.

-- COMMAND ----------
CREATE OR REPLACE TEMP VIEW round_trip_units AS
SELECT
     _ki.item_id
    ,_ki.item_name
    ,_ki.rarity_id
    ,_ki.rarity_name
    ,CAST(_ki.base_price AS DOUBLE)                         AS base_price
    ,_ki.baseline_qty
    ,CAST(_mc.elasticity AS DOUBLE)                         AS elasticity
    ,CAST(_mc.floor_mult AS DOUBLE)                         AS floor_mult
    ,CAST(_mc.ceiling_mult AS DOUBLE)                       AS ceiling_mult
    ,CAST(_mp.event_mult AS DOUBLE)                         AS event_mult
    ,_mp.kingdom_qty
    ,_bs.shop_id                                            AS buy_shop_id
    ,CAST(_bs.markup AS DOUBLE)                             AS markup
    ,_ss.shop_id                                            AS sell_shop_id
    ,CAST(_ss.buy_rate AS DOUBLE)                           AS buy_rate
    ,_q.qty
    ,_u.unit_no
    ,_mp.kingdom_qty - _u.unit_no                           AS buy_stock          -- buy_item: path from kingdom_qty, -1 per unit
    ,_mp.kingdom_qty - _q.qty + _u.unit_no                  AS sell_stock_before  -- original: sold unit not counted yet
    ,_mp.kingdom_qty - _q.qty + 1 + _u.unit_no              AS sell_stock_after   -- proposed: sell_item uses kingdom_qty + 1
FROM workspace.dnd_shops_wip.kingdom_items _ki
INNER JOIN workspace.dnd_shops_wip.market_config _mc
    ON  _mc.rarity_id = _ki.rarity_id
INNER JOIN workspace.dnd_shops_wip.market_prices _mp
    ON  _mp.item_id = _ki.item_id
CROSS JOIN workspace.dnd_shops_wip.shops _bs
CROSS JOIN workspace.dnd_shops_wip.shops _ss
LATERAL VIEW EXPLODE(SEQUENCE(1, 3)) _q AS qty
LATERAL VIEW EXPLODE(SEQUENCE(0, _q.qty - 1)) _u AS unit_no
WHERE
    _ki.base_price > 0
AND _mp.kingdom_qty >= _q.qty

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Original Code (Temp View)

-- COMMAND ----------
-- Sell priced before the unit returns: selling the kingdom's last unit prices it at stock 0 = the ceiling
CREATE OR REPLACE TEMP VIEW round_trip_original AS
SELECT
     item_id
    ,item_name
    ,rarity_id
    ,rarity_name
    ,kingdom_qty
    ,buy_shop_id
    ,sell_shop_id
    ,qty
    ,SUM(ROUND(GREATEST(0.01, ROUND(base_price * CASE WHEN buy_stock <= 0 THEN ceiling_mult ELSE LEAST(ceiling_mult, GREATEST(floor_mult, POW(buy_stock / baseline_qty, -elasticity))) END * event_mult, 2)) * (1 + markup), 2))                    AS buy_total
    ,SUM(ROUND(GREATEST(0.01, ROUND(base_price * CASE WHEN sell_stock_before <= 0 THEN ceiling_mult ELSE LEAST(ceiling_mult, GREATEST(floor_mult, POW(sell_stock_before / baseline_qty, -elasticity))) END * event_mult, 2)) * buy_rate, 2))    AS sell_total
FROM round_trip_units
GROUP BY
     item_id
    ,item_name
    ,rarity_id
    ,rarity_name
    ,kingdom_qty
    ,buy_shop_id
    ,sell_shop_id
    ,qty

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Proposed Code (Temp View)

-- COMMAND ----------
-- Sell priced after the unit returns (econ_lib.sell_item, web quoteSell): the sell walks back over the same stock levels the buy used
CREATE OR REPLACE TEMP VIEW round_trip_proposed AS
SELECT
     item_id
    ,item_name
    ,rarity_id
    ,rarity_name
    ,kingdom_qty
    ,buy_shop_id
    ,sell_shop_id
    ,qty
    ,SUM(ROUND(GREATEST(0.01, ROUND(base_price * CASE WHEN buy_stock <= 0 THEN ceiling_mult ELSE LEAST(ceiling_mult, GREATEST(floor_mult, POW(buy_stock / baseline_qty, -elasticity))) END * event_mult, 2)) * (1 + markup), 2))                    AS buy_total
    ,SUM(ROUND(GREATEST(0.01, ROUND(base_price * CASE WHEN sell_stock_after <= 0 THEN ceiling_mult ELSE LEAST(ceiling_mult, GREATEST(floor_mult, POW(sell_stock_after / baseline_qty, -elasticity))) END * event_mult, 2)) * buy_rate, 2))      AS sell_total
FROM round_trip_units
GROUP BY
     item_id
    ,item_name
    ,rarity_id
    ,rarity_name
    ,kingdom_qty
    ,buy_shop_id
    ,sell_shop_id
    ,qty

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Plan
-- MAGIC ### Test Case 01: Row Count Comparison
-- MAGIC ### Test Case 02: Round Trips That Make Gold
-- MAGIC ### Test Case 03: Summary Statistics by Rarity
-- MAGIC ### Test Case 04: Worst Original Cases, Side by Side
-- MAGIC ### Test Case 05: Shop Spread Check (cheapest markup vs richest buy rate)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 01: Row Count Comparison

-- COMMAND ----------
SELECT
     'Original'                     AS source
    ,COUNT(*)                       AS round_trips
    ,COUNT(DISTINCT item_id)        AS distinct_items
FROM round_trip_original

UNION ALL

SELECT
     'Proposed'                     AS source
    ,COUNT(*)                       AS round_trips
    ,COUNT(DISTINCT item_id)        AS distinct_items
FROM round_trip_proposed

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - 20,800 round trips over 462 items in both (4 buy shops × 4 sell shops × qty 1–3 where stock allows). Same population, so the comparison below is like for like

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 02: Round Trips That Make Gold
-- MAGIC Pass = 0 profitable trips under Proposed.

-- COMMAND ----------
SELECT
     'Original'                                                     AS source
    ,SUM(CASE WHEN sell_total > buy_total THEN 1 ELSE 0 END)        AS profitable_trips
    ,COUNT(DISTINCT CASE WHEN sell_total > buy_total THEN item_id END)  AS items_affected
    ,ROUND(MAX(sell_total - buy_total), 2)                          AS best_net_gold
FROM round_trip_original

UNION ALL

SELECT
     'Proposed'                                                     AS source
    ,SUM(CASE WHEN sell_total > buy_total THEN 1 ELSE 0 END)        AS profitable_trips
    ,COUNT(DISTINCT CASE WHEN sell_total > buy_total THEN item_id END)  AS items_affected
    ,ROUND(MAX(sell_total - buy_total), 2)                          AS best_net_gold
FROM round_trip_proposed

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - Proposed: 0 profitable trips, best net -0.50 gp. Original: 688 profitable trips across 43 Legendary items, best +41,250,000 gp in one trip

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 03: Summary Statistics by Rarity

-- COMMAND ----------
SELECT
     rarity_id
    ,rarity_name
    ,'Original'                                                     AS source
    ,COUNT(*)                                                       AS round_trips
    ,SUM(CASE WHEN sell_total > buy_total THEN 1 ELSE 0 END)        AS profitable_trips
    ,ROUND(MAX(sell_total / buy_total), 3)                          AS best_return_ratio
    ,ROUND(AVG(sell_total / buy_total), 3)                          AS avg_return_ratio
FROM round_trip_original
GROUP BY
     rarity_id
    ,rarity_name

UNION ALL

SELECT
     rarity_id
    ,rarity_name
    ,'Proposed'                                                     AS source
    ,COUNT(*)                                                       AS round_trips
    ,SUM(CASE WHEN sell_total > buy_total THEN 1 ELSE 0 END)        AS profitable_trips
    ,ROUND(MAX(sell_total / buy_total), 3)                          AS best_return_ratio
    ,ROUND(AVG(sell_total / buy_total), 3)                          AS avg_return_ratio
FROM round_trip_proposed
GROUP BY
     rarity_id
    ,rarity_name

ORDER BY
     rarity_id
    ,source

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - Under Original only Legendary leaks (every Legendary trip profitable, best 3.27× return), because baseline 1 means selling the last unit prices it at stock 0 = the 6× ceiling. Proposed: best return 0.545× in every rarity, i.e. a round trip always costs the shop spread

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 04: Worst Original Cases, Side by Side

-- COMMAND ----------
SELECT
     _o.item_name
    ,_o.rarity_name
    ,_o.kingdom_qty
    ,_o.qty
    ,_o.buy_shop_id
    ,_o.sell_shop_id
    ,_o.buy_total
    ,_o.sell_total                                  AS sell_total_original
    ,ROUND(_o.sell_total - _o.buy_total, 2)         AS net_original
    ,_p.sell_total                                  AS sell_total_proposed
    ,ROUND(_p.sell_total - _p.buy_total, 2)         AS net_proposed
FROM round_trip_original _o
INNER JOIN round_trip_proposed _p
    ON  _p.item_id = _o.item_id
    AND _p.buy_shop_id = _o.buy_shop_id
    AND _p.sell_shop_id = _o.sell_shop_id
    AND _p.qty = _o.qty
ORDER BY
     _o.sell_total - _o.buy_total DESC
LIMIT 10

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - Worst Original case: Holy Avenger, buy at Copper Scarab 18.15M, sell to Starfall 59.4M (+41.25M). Same trip under Proposed sells for 9.9M (-8.25M). (Holy Avenger's 16.5M base is the DND-9 100× price bug)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 05: Shop Spread Check
-- MAGIC Even with symmetric pricing, a round trip makes gold if some shop buys back above what another shop charges. Pass = lowest `1 + markup` > highest `buy_rate`.

-- COMMAND ----------
SELECT
     MIN(1 + CAST(markup AS DOUBLE))                AS lowest_sell_mult
    ,MAX(CAST(buy_rate AS DOUBLE))                  AS highest_buy_rate
    ,CASE
        WHEN MIN(1 + CAST(markup AS DOUBLE)) > MAX(CAST(buy_rate AS DOUBLE)) THEN 'PASS'
        ELSE 'FAIL'
     END                                            AS result
FROM workspace.dnd_shops_wip.shops

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - Lowest shop sell multiplier 1.10 > highest buy rate 0.60, so no cross-shop arbitrage. Keep this true if shop markups or buy rates change
