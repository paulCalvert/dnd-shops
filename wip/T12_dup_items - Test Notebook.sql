-- Databricks notebook source
-- MAGIC %md
-- MAGIC # items (duplicate + fragment rows) - Test Notebook
-- MAGIC
-- MAGIC **Change under test:** `03_load_items.py` with `dedupe_items = yes` (+ the holdings step in `11_wip_setup.py`).
-- MAGIC
-- MAGIC The PDF extraction wrote some items more than once:
-- MAGIC - **fragment**: a long item split across pages, one row per page. Only one row has the cost; the others have cost `0` (other_items) or blank (wondrous). The `0` rows priced as 0 gp Commons, and 04 stocked ~9,700 units of them
-- MAGIC - **duplicate**: the same item in two or three CSVs at the same price (Bag of Holding in wondrous_items and again in other_items as Misc Gear)
-- MAGIC
-- MAGIC Proposed: both keep their item_id, lose price + rarity (not for sale), and go in `item_aliases` (alias → canonical item). 11 moves adventurer/shop units to the canonical item and drops alias warehouse stock.
-- MAGIC
-- MAGIC **Part A runs read-only now** (proposed = temp views over `default.items`). **Part B** needs 03 run into WIP (Paul's OK). **Part C** needs an 11 reset (Paul's OK: resets the sim clock to day 1).
-- MAGIC
-- MAGIC Run order for B/C:
-- MAGIC 1. `CREATE OR REPLACE TABLE workspace.dnd_shops_wip.items_pre_dedupe AS SELECT * FROM workspace.dnd_shops_wip.items`
-- MAGIC 2. Run `03_load_items` (target_table = WIP, description_source = srd, dedupe_items = yes)
-- MAGIC 3. Run Part B
-- MAGIC 4. Run `11_wip_setup` (reset = true, items_source = wip), then Part C

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Proposed Code (Temp Views)

-- COMMAND ----------
-- Same rules as find_aliases() in 03, in SQL, over default.items.
-- The source CSV of each row comes from the id ranges 03 assigns (source by source, in SOURCES order).
CREATE OR REPLACE TEMP VIEW items_ranked_proposed AS
WITH _src_counts AS (
    SELECT 0 AS src_order, 'armor' AS src_name, COUNT(*) AS n FROM workspace.default.armor
    UNION ALL SELECT 1, 'weapons',          COUNT(*) FROM workspace.default.weapons
    UNION ALL SELECT 2, 'tools',            COUNT(*) FROM workspace.default.tools
    UNION ALL SELECT 3, 'wondrous_items',   COUNT(*) FROM workspace.default.wondrous_items
    UNION ALL SELECT 4, 'adventuring_gear', COUNT(*) FROM workspace.default.adventuring_gear
    UNION ALL SELECT 5, 'potions_and_oils', COUNT(*) FROM workspace.default.potions_and_oils
    UNION ALL SELECT 6, 'poisons',          COUNT(*) FROM workspace.default.poisons
    UNION ALL SELECT 7, 'other_items',      COUNT(*) FROM workspace.default.other_items
)
,_bounds AS (
    SELECT
         src_order
        ,src_name
        ,SUM(n) OVER (ORDER BY src_order) - n + 1           AS lo
        ,SUM(n) OVER (ORDER BY src_order)                   AS hi
    FROM _src_counts
)
SELECT
     i.item_id
    ,i.item_name
    ,LOWER(TRIM(REPLACE(i.item_name, CHAR(0), '')))         AS name_key
    ,b.src_name
    ,i.item_subtype_id
    ,i.item_min_price                                       AS gp
    ,CASE
        WHEN b.src_order IN (0, 1) AND i.item_subtype_id <> '63' THEN 1   -- armor / weapons with a class
        WHEN b.src_order = 3 THEN 2                                       -- wondrous_items
        WHEN b.src_order = 2 THEN 3                                       -- tools
        WHEN b.src_order = 5 THEN 4                                       -- potions_and_oils
        WHEN b.src_order = 6 THEN 5                                       -- poisons
        WHEN b.src_order = 4 THEN 6                                       -- adventuring_gear
        WHEN b.src_order = 7 THEN 7                                       -- other_items
        ELSE 8                                                            -- armor / weapons, no class
     END                                                    AS src_rank
    ,COUNT(*) OVER (PARTITION BY LOWER(TRIM(REPLACE(i.item_name, CHAR(0), ''))))  AS n_rows
FROM workspace.default.items i
INNER JOIN _bounds b
    ON  i.item_id BETWEEN b.lo AND b.hi;

CREATE OR REPLACE TEMP VIEW item_aliases_proposed AS
WITH _canon AS (
    SELECT
         name_key
        ,MIN_BY(item_id, src_rank * 100000 + item_id)       AS canonical_item_id
        ,COUNT(*)                                           AS n_priced
    FROM items_ranked_proposed
    WHERE gp > 0
    GROUP BY name_key
)
SELECT
     _i.item_id
    ,_c.canonical_item_id
    ,CASE WHEN _i.gp = 0 THEN 'fragment' ELSE 'duplicate' END  AS reason
FROM items_ranked_proposed _i
LEFT JOIN _canon _c
    ON  _c.name_key = _i.name_key
WHERE
    (_i.gp = 0 AND _i.n_rows > 1)
    OR (_i.gp > 0 AND _c.n_priced > 1 AND _i.item_id <> _c.canonical_item_id)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Plan
-- MAGIC **Part A (read-only, before any write)**
-- MAGIC ### Test Case 01: Alias counts by reason
-- MAGIC ### Test Case 02: Every canonical item is for sale, same name, not an alias itself
-- MAGIC ### Test Case 03: Duplicates agree on price with their canonical item
-- MAGIC ### Test Case 04: After dedupe, one for-sale row per name; 0 gp rows left are junk only
-- MAGIC ### Test Case 05: Units affected in default.inventory (moved vs dropped)
-- MAGIC **Part B (after 03 runs into WIP)**
-- MAGIC ### Test Case 06: item_aliases written by 03 = proposed
-- MAGIC ### Test Case 07: Only alias rows changed in items, ids/names fixed
-- MAGIC **Part C (after 11 reset)**
-- MAGIC ### Test Case 08: Holdings: nothing on an alias, adventurer/shop units kept

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 01: Alias counts by reason

-- COMMAND ----------
SELECT
     reason
    ,COUNT(*)                                               AS alias_rows
    ,COUNT(canonical_item_id)                               AS with_canonical
    ,COUNT(DISTINCT canonical_item_id)                      AS canonical_items
FROM item_aliases_proposed
GROUP BY
     reason
ORDER BY
     reason

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - duplicate 56 (all with canonical, 52 canonical items), fragment 43 (41 with canonical, 37 canonical items; Dagger of Wounding + Greatsword of Sharpness have no priced row anywhere). Same 99 ids as an independent Python pass over a default.items export (2026-12-23, read-only run)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 02: Every canonical item is for sale, same name, not an alias itself

-- COMMAND ----------
SELECT 'canonical not priced'           AS check_type, COUNT(*) AS count
FROM item_aliases_proposed a
INNER JOIN items_ranked_proposed c
    ON  c.item_id = a.canonical_item_id
WHERE
    NOT (c.gp > 0)
UNION ALL
SELECT 'canonical name differs', COUNT(*)
FROM item_aliases_proposed a
INNER JOIN items_ranked_proposed s
    ON  s.item_id = a.item_id
INNER JOIN items_ranked_proposed c
    ON  c.item_id = a.canonical_item_id
WHERE
    s.name_key <> c.name_key
UNION ALL
SELECT 'canonical is an alias', COUNT(*)
FROM item_aliases_proposed a
INNER JOIN item_aliases_proposed a2
    ON  a2.item_id = a.canonical_item_id
UNION ALL
SELECT 'alias is its own canonical', COUNT(*)
FROM item_aliases_proposed
WHERE
    item_id = canonical_item_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - 0 / 0 / 0 / 0 (2026-12-23)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 03: Duplicates agree on price with their canonical item

-- COMMAND ----------
-- If a copy were priced differently, picking the canonical row would also pick the price
SELECT
     s.src_name                                             AS alias_source
    ,c.src_name                                             AS canonical_source
    ,COUNT(*)                                               AS duplicates
    ,SUM(CASE WHEN s.gp <> c.gp THEN 1 ELSE 0 END)          AS price_differs
    ,ARRAY_JOIN(ARRAY_SORT(COLLECT_LIST(s.item_name)), ', ') AS items
FROM item_aliases_proposed a
INNER JOIN items_ranked_proposed s
    ON  s.item_id = a.item_id
INNER JOIN items_ranked_proposed c
    ON  c.item_id = a.canonical_item_id
WHERE
    a.reason = 'duplicate'
GROUP BY
     1, 2
ORDER BY
     1, 2

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - 0 price differences in all 56 (17 source pairs). Canonical picks read right: Bag of Holding → wondrous, Defender Greatsword → weapons, Acid (vial) → adventuring_gear, Poisoner's kit → tools, Oil of Sharpness → potions, Hide → armor (2026-12-23)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 04: After dedupe, one for-sale row per name; 0 gp rows left are junk only

-- COMMAND ----------
WITH _after AS (
    SELECT r.*
    FROM items_ranked_proposed r
    LEFT ANTI JOIN item_aliases_proposed a
        ON  a.item_id = r.item_id
    WHERE
        r.gp IS NOT NULL
)
SELECT 'names with > 1 for-sale row'        AS check_type, COUNT(*) AS count, NULL AS items
FROM (SELECT name_key FROM _after GROUP BY name_key HAVING COUNT(*) > 1)
UNION ALL
SELECT 'for sale before',  (SELECT COUNT(*) FROM items_ranked_proposed WHERE gp IS NOT NULL), NULL
UNION ALL
SELECT 'for sale after',   COUNT(*), NULL FROM _after
UNION ALL
SELECT '0 gp rows left', COUNT(*), ARRAY_JOIN(ARRAY_SORT(COLLECT_LIST(item_name)), ', ')
FROM _after
WHERE
    gp = 0

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - 0 names with more than one for-sale row. For sale (price not NULL) 613 → 514; priced > 0 547 → 491. 23 rows at 0 gp left, all one-of-a-kind junk trinkets (Dead Rat, River Stone, Wolf Teeth, Voodoo Doll...) (2026-12-23)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 05: Units affected in default.inventory (moved vs dropped)

-- COMMAND ----------
-- What 11 will do with each alias unit: character 2 = warehouse, 3 = The Copper Scarab, else adventurer
SELECT
     a.reason
    ,CASE inv.character_id WHEN 2 THEN 'WAREHOUSE' WHEN 3 THEN 'SHOP' ELSE 'ADVENTURER' END  AS owner_kind
    ,CASE
        WHEN inv.character_id = 2 THEN 'dropped'
        WHEN a.canonical_item_id IS NULL THEN 'dropped (no canonical)'
        ELSE 'moved to canonical'
     END                                                    AS outcome
    ,COUNT(*)                                               AS units
    ,COUNT(DISTINCT inv.item_id)                            AS alias_items
FROM workspace.default.inventory inv
INNER JOIN item_aliases_proposed a
    ON  a.item_id = inv.item_id
GROUP BY
     1, 2, 3
ORDER BY
     1, 2, 3

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - duplicate: 4,423 warehouse units on 55 items dropped. Fragment: 9,674 warehouse units on 43 items dropped, 1 Copper Scarab unit moved to its canonical item. No adventurer owns an alias unit in default.inventory. (The current WIP sim has 10 adventurer + 13 shop units on aliases from its trades; an 11 reset rebuilds from default.inventory, so those go either way) (2026-12-23)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Part B: after 03 runs into WIP

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 06: item_aliases written by 03 = proposed

-- COMMAND ----------
SELECT 'Rows only in 03 output' AS check_type, COUNT(*) AS count
FROM (
    SELECT item_id, COALESCE(canonical_item_id, -1), reason FROM workspace.dnd_shops_wip.item_aliases
    EXCEPT
    SELECT item_id, COALESCE(canonical_item_id, -1), reason FROM item_aliases_proposed
) _a
UNION ALL
SELECT 'Rows only in proposed', COUNT(*)
FROM (
    SELECT item_id, COALESCE(canonical_item_id, -1), reason FROM item_aliases_proposed
    EXCEPT
    SELECT item_id, COALESCE(canonical_item_id, -1), reason FROM workspace.dnd_shops_wip.item_aliases
) _b

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - 0 / 0. 03 run 16474017448012 wrote 99 aliases (duplicate 56, fragment 43) (2026-12-23)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 07: Only alias rows changed in items, ids/names fixed

-- COMMAND ----------
SELECT 'id/name mismatches vs default.items' AS check_type, COUNT(*) AS count
FROM workspace.default.items o
FULL OUTER JOIN workspace.dnd_shops_wip.items p
    ON  p.item_id = o.item_id
WHERE
    NOT (o.item_name <=> p.item_name)
UNION ALL
SELECT 'non-alias rows changed vs pre_dedupe', COUNT(*)
FROM (
    SELECT * FROM workspace.dnd_shops_wip.items_pre_dedupe WHERE item_id NOT IN (SELECT item_id FROM item_aliases_proposed)
    EXCEPT
    SELECT * FROM workspace.dnd_shops_wip.items
) _x
UNION ALL
SELECT 'alias rows still priced', COUNT(*)
FROM workspace.dnd_shops_wip.items p
INNER JOIN item_aliases_proposed a
    ON  a.item_id = p.item_id
WHERE
    p.item_min_price IS NOT NULL OR p.item_max_price IS NOT NULL OR p.item_rarity_id IS NOT NULL
UNION ALL
SELECT 'alias rows: other columns changed', COUNT(*)
FROM (
    SELECT * EXCEPT (item_min_price, item_max_price, item_rarity_id) FROM workspace.dnd_shops_wip.items_pre_dedupe
    WHERE item_id IN (SELECT item_id FROM item_aliases_proposed)
    EXCEPT
    SELECT * EXCEPT (item_min_price, item_max_price, item_rarity_id) FROM workspace.dnd_shops_wip.items
) _y

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - 0 / 0 / 0 / 0. 03 printed 746 items, 491 priced, 0 id/name changes vs default.items (2026-12-23)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Part C: after 11 reset (items_source = wip)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 08: Holdings: nothing on an alias, adventurer/shop units kept

-- COMMAND ----------
SELECT 'holdings on an alias item' AS check_type, COUNT(*) AS count
FROM workspace.dnd_shops_wip.holdings h
INNER JOIN item_aliases_proposed a
    ON  a.item_id = h.item_id
UNION ALL
-- every non-warehouse unit of an alias with a canonical item is still there, now on the canonical item
SELECT 'moved units missing or on the wrong item', COUNT(*)
FROM workspace.default.inventory inv
INNER JOIN item_aliases_proposed a
    ON  a.item_id = inv.item_id
LEFT JOIN workspace.dnd_shops_wip.holdings h
    ON  h.holding_id = inv.inventory_id
WHERE
    inv.character_id <> 2
    AND a.canonical_item_id IS NOT NULL
    AND NOT (h.item_id <=> a.canonical_item_id)
UNION ALL
SELECT 'for-sale items with no kingdom stock', COUNT(*)
FROM workspace.dnd_shops_wip.kingdom_items ki
LEFT ANTI JOIN (SELECT DISTINCT item_id FROM workspace.dnd_shops_wip.holdings WHERE owner_kind IN ('WAREHOUSE', 'SHOP')) h
    ON  h.item_id = ki.item_id
UNION ALL
SELECT 'kingdom_items rows', COUNT(*)
FROM workspace.dnd_shops_wip.kingdom_items

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - 0 / 0 / 0, kingdom_items = 514 (was 613). Holdings: 68,541 warehouse / 12 shop / 1 adventurer. First 11 reset FAILED this (1 unit): 11 dropped item_aliases before reading it. Fixed 11's keep list, re-ran (run 113924129726980), PASS. Then 12 + 13, T01-T06 all pass on day 1 (T03: 0 profitable round trips) (2026-12-23)
