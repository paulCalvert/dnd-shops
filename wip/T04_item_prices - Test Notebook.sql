-- Databricks notebook source
-- MAGIC %md
-- MAGIC # items (prices + rarity) - Test Notebook
-- MAGIC DND-9. Original = `workspace.default.items` as `03_load_items` built it. Proposed = the same 8 source tables re-read with currency units kept.
-- MAGIC
-- MAGIC **What's wrong in 03:** `clean_cost()` strips every non-digit, then treats the number as gold.
-- MAGIC - `armor`, `adventuring_gear` and `other_items` store cost as a bare number **in copper** (Bedroll `100` = 1 gp; Plate Armor of Etherealness `4800000` = 48,000 gp). 03 reads them as gold → **100× too high**
-- MAGIC - The other 5 tables store strings like `25 G`, `1 Silver`, `5 Copper`. 03 drops the unit → `1 Silver` and `5 Copper` load as 1 gp and 5 gp (**10× and 100× too high**)
-- MAGIC - `get_rarity_id()` bands the same wrong number, so rarity is off too (Crowbar = Uncommon, Holy Water = Rare)
-- MAGIC
-- MAGIC Read only. Nothing in `default` or `dnd_shops_wip` changes. Draft fix for 03 is in the last cell, for Paul to approve.

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Proposed Code (Temp View)

-- COMMAND ----------
-- Replaces: 03_load_items clean_cost() + get_rarity_id()
--   - bare numbers in armor / adventuring_gear / other_items are copper
--   - strings keep their unit: G / Gold = 100 cp, Silver = 10 cp, Copper = 1 cp, Platinum = 1000 cp
--   - rarity uses 03's same gp bands, applied to the corrected gp price
--   - item_id rebuilt in 03's union order (armor, weapons, tools, wondrous, gear, potions, poisons, other) so rows line up with default.items
CREATE OR REPLACE TEMP VIEW items_proposed AS
SELECT
     src_offset + ROW_NUMBER() OVER (PARTITION BY source_table ORDER BY mid)                AS item_id
    ,source_table
    ,item_name
    ,item_description
    ,cost_raw
    ,price_cp
    ,CAST(price_cp / 100.0 AS DECIMAL(14,2))                                                AS price_gp
    ,CASE
        WHEN price_cp IS NULL THEN NULL
        WHEN price_cp / 100.0 <= 100   THEN 1
        WHEN price_cp / 100.0 <= 500   THEN 2
        WHEN price_cp / 100.0 <= 5000  THEN 3
        WHEN price_cp / 100.0 <= 50000 THEN 4
        ELSE 5
     END                                                                                    AS item_rarity_id
FROM (
    SELECT
         source_table
        ,src_offset
        ,mid
        ,item_name
        ,item_description
        ,cost_raw
        ,CASE
            WHEN TRIM(cost_raw) RLIKE '^[0-9]'                                              -- starts with a number; trailing junk after the unit is ignored ("5 Silver l")
                THEN CAST(ROUND(
                        CAST(REPLACE(REGEXP_EXTRACT(TRIM(cost_raw), '^([0-9][0-9,]*(?:[.][0-9]+)?)', 1), ',', '') AS DOUBLE)
                      * CASE UPPER(REGEXP_EXTRACT(TRIM(cost_raw), '^[0-9][0-9,]*(?:[.][0-9]+)?\\s*([A-Za-z]*)', 1))
                            WHEN ''         THEN CASE WHEN bare_is_copper THEN 1 ELSE 100 END   -- bare number: copper in armor / gear / other, gold elsewhere
                            WHEN 'C'        THEN 1
                            WHEN 'CP'       THEN 1
                            WHEN 'COPPER'   THEN 1
                            WHEN 'S'        THEN 10
                            WHEN 'SP'       THEN 10
                            WHEN 'SILVER'   THEN 10
                            WHEN 'P'        THEN 1000
                            WHEN 'PP'       THEN 1000
                            WHEN 'PLATINUM' THEN 1000
                            ELSE 100                                                        -- G, GP, Gold
                        END) AS INT)
            ELSE NULL                                                                       -- empty, or text in the cost column (CSV shift)
         END                                                                                AS price_cp
    FROM (
        SELECT 'armor'            AS source_table,   0 AS src_offset, TRUE  AS bare_is_copper, MONOTONICALLY_INCREASING_ID() AS mid, armor_name        AS item_name, armor_description        AS item_description, CAST(actual_cost AS STRING) AS cost_raw FROM workspace.default.armor
        UNION ALL
        SELECT 'weapons',                           35,                FALSE,                  MONOTONICALLY_INCREASING_ID(),        weapon_name,                    CAST(NULL AS STRING),                               weapon_cost                     FROM workspace.default.weapons
        UNION ALL
        SELECT 'tools',                            131,                FALSE,                  MONOTONICALLY_INCREASING_ID(),        tool_name,                      tool_description,                                   tool_cost                       FROM workspace.default.tools
        UNION ALL
        SELECT 'wondrous_items',                   170,                FALSE,                  MONOTONICALLY_INCREASING_ID(),        wonder_item_name,               wonder_item_description,                            wonder_item_cost                FROM workspace.default.wondrous_items
        UNION ALL
        SELECT 'adventuring_gear',                 428,                TRUE,                   MONOTONICALLY_INCREASING_ID(),        adv_gear_name,                  adv_gear_description,                               actual_cost                     FROM workspace.default.adventuring_gear
        UNION ALL
        SELECT 'potions_and_oils',                 523,                FALSE,                  MONOTONICALLY_INCREASING_ID(),        potion_name,                    potion_description,                                 potion_cost                     FROM workspace.default.potions_and_oils
        UNION ALL
        SELECT 'poisons',                          546,                FALSE,                  MONOTONICALLY_INCREASING_ID(),        poison_name,                    poison_description,                                 poison_cost                     FROM workspace.default.poisons
        UNION ALL
        SELECT 'other_items',                      563,                TRUE,                   MONOTONICALLY_INCREASING_ID(),        other_item_name,                other_item_description,                             actual_cost                     FROM workspace.default.other_items
    ) _src
) _parsed

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Plan
-- MAGIC ### Test Case 01: Row Count Comparison (and item_id lines up)
-- MAGIC ### Test Case 02: Identify Any Differences (price changes by source table)
-- MAGIC ### Test Case 03: Summary Statistics by Rarity
-- MAGIC ### Test Case 04: Cross-check Against the "Cost:" Text in Descriptions
-- MAGIC ### Test Case 05: Spot Checks

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 01: Row Count Comparison

-- COMMAND ----------
SELECT
     'Original'                                         AS source
    ,COUNT(*)                                           AS row_count
    ,COUNT(DISTINCT item_id)                            AS distinct_items
    ,SUM(CASE WHEN item_min_price IS NOT NULL THEN 1 ELSE 0 END)   AS priced_items
    ,CAST(NULL AS BIGINT)                               AS name_matches_by_id
FROM workspace.default.items

UNION ALL

SELECT
     'Proposed'                                         AS source
    ,COUNT(*)                                           AS row_count
    ,COUNT(DISTINCT _p.item_id)                         AS distinct_items
    ,SUM(CASE WHEN _p.price_cp IS NOT NULL THEN 1 ELSE 0 END)      AS priced_items
    ,SUM(CASE WHEN _o.item_name <=> _p.item_name THEN 1 ELSE 0 END)    AS name_matches_by_id
FROM items_proposed _p
LEFT JOIN workspace.default.items _o
    ON  _o.item_id = _p.item_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - 746 rows in both, and all 746 rebuilt item_ids carry the same item_name as default.items, so every comparison below is row for row. 531 priced vs 532: Dinosaur Bacon's cost column holds description text (CSV column shift); 03 happened to pull "10" out of it, Proposed leaves it unpriced

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 02: Identify Any Differences

-- COMMAND ----------
SELECT
     source_table
    ,COUNT(*)                                                       AS items
    ,SUM(CASE WHEN change_type = 'unpriced both' THEN 1 ELSE 0 END) AS unpriced_both
    ,SUM(CASE WHEN change_type = 'zero both' THEN 1 ELSE 0 END)     AS zero_both
    ,SUM(CASE WHEN change_type = 'same' THEN 1 ELSE 0 END)          AS same_gp
    ,SUM(CASE WHEN change_type = 'was 100x' THEN 1 ELSE 0 END)      AS was_100x
    ,SUM(CASE WHEN change_type = 'was 10x' THEN 1 ELSE 0 END)       AS was_10x
    ,SUM(CASE WHEN change_type = 'other' THEN 1 ELSE 0 END)         AS other_change
    ,SUM(rarity_changed)                                            AS rarity_changed
FROM (
    SELECT
         _p.item_id
        ,_p.source_table
        ,CASE
            WHEN _o.item_min_price IS NULL AND _p.price_cp IS NULL THEN 'unpriced both'
            WHEN _o.item_min_price = 0 AND _p.price_cp = 0 THEN 'zero both'
            WHEN _o.item_min_price = _p.price_gp THEN 'same'
            WHEN _o.item_min_price = _p.price_gp * 100 THEN 'was 100x'
            WHEN _o.item_min_price = _p.price_gp * 10 THEN 'was 10x'
            ELSE 'other'
         END                                                        AS change_type
        ,CASE WHEN NOT (_o.item_rarity_id <=> _p.item_rarity_id) THEN 1 ELSE 0 END  AS rarity_changed
    FROM items_proposed _p
    INNER JOIN workspace.default.items _o
        ON  _o.item_id = _p.item_id
) _c
GROUP BY
     source_table
ORDER BY
     MIN(item_id)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ### Test Case 02b: The "other" Changes

-- COMMAND ----------
SELECT
     _p.item_id
    ,_p.source_table
    ,_p.item_name
    ,_p.cost_raw
    ,_o.item_min_price                          AS original_gp
    ,_p.price_gp                                AS proposed_gp
FROM items_proposed _p
INNER JOIN workspace.default.items _o
    ON  _o.item_id = _p.item_id
WHERE
    NOT (_o.item_min_price <=> _p.price_gp)
AND NOT (_o.item_min_price <=> _p.price_gp * 100)
AND NOT (_o.item_min_price <=> _p.price_gp * 10)
ORDER BY
     _p.item_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - Every change is explained by the unit bug. armor 30, adventuring_gear 92, other_items 114 were 100x (bare copper read as gold); weapons 6 + tools 3 were 10x ("N Silver"); weapons 1 + tools 1 were 100x ("N Copper"). Gold-string tables unchanged (wondrous 117, potions 16, poisons 14). Rarity moves for 134 items. other_items also has 66 items costed 0 (already excluded from the kingdom by base_price > 0)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - Only 1 item outside the unit explanation: Dinosaur Bacon (CSV shift, see TC01)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 03: Summary Statistics by Rarity

-- COMMAND ----------
SELECT
     item_rarity_id
    ,'Original'                                 AS source
    ,COUNT(*)                                   AS row_count
    ,MIN(item_min_price)                        AS min_gp
    ,PERCENTILE(item_min_price, 0.5)            AS median_gp
    ,MAX(item_min_price)                        AS max_gp
FROM workspace.default.items
WHERE
    item_min_price IS NOT NULL
GROUP BY
     item_rarity_id

UNION ALL

SELECT
     item_rarity_id
    ,'Proposed'                                 AS source
    ,COUNT(*)                                   AS row_count
    ,MIN(price_gp)                              AS min_gp
    ,PERCENTILE(price_gp, 0.5)                  AS median_gp
    ,MAX(price_gp)                              AS max_gp
FROM items_proposed
WHERE
    price_cp IS NOT NULL
GROUP BY
     item_rarity_id

ORDER BY
     item_rarity_id
    ,source

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - Rarity rebalances to what the gp bands were meant to do: Common 225 → 313 (mundane gear moves down), Legendary 47 → 11, top Legendary price 16.5M → 165,000 gp (Holy Avenger). Uncommon/Rare/Very Rare ranges unchanged

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 04: Cross-check Against the "Cost:" Text
-- MAGIC Some descriptions end with `Cost: 500 Gold` (often clipped to `ost:` by the dropped-letter bug). An independent second source for the price.

-- COMMAND ----------
SELECT
     'Original'                                                                         AS source
    ,COUNT(*)                                                                           AS items_with_cost_text
    ,SUM(CASE WHEN CAST(_o.item_min_price AS DOUBLE) * 100 = _t.text_cp THEN 1 ELSE 0 END)  AS price_matches_text
    ,SUM(CASE WHEN CAST(_o.item_min_price AS DOUBLE) * 100 <> _t.text_cp THEN 1 ELSE 0 END) AS price_disagrees
FROM (
    SELECT
         item_id
        ,ROUND(CAST(REPLACE(REGEXP_EXTRACT(item_description, '[Cc]?ost:\\s*([0-9][0-9,]*(?:[.][0-9]+)?)\\s*([A-Za-z]+)', 1), ',', '') AS DOUBLE)
         * CASE UPPER(REGEXP_EXTRACT(item_description, '[Cc]?ost:\\s*([0-9][0-9,]*(?:[.][0-9]+)?)\\s*([A-Za-z]+)', 2))
                WHEN 'COPPER' THEN 1 WHEN 'SILVER' THEN 10 WHEN 'PLATINUM' THEN 1000 ELSE 100 END)  AS text_cp
    FROM items_proposed
    WHERE
        item_description RLIKE '[Cc]?ost:\\s*[0-9]'
) _t
INNER JOIN workspace.default.items _o
    ON  _o.item_id = _t.item_id

UNION ALL

SELECT
     'Proposed'                                                                         AS source
    ,COUNT(*)                                                                           AS items_with_cost_text
    ,SUM(CASE WHEN _p.price_cp = _t.text_cp THEN 1 ELSE 0 END)                          AS price_matches_text
    ,SUM(CASE WHEN _p.price_cp <> _t.text_cp THEN 1 ELSE 0 END)                         AS price_disagrees
FROM (
    SELECT
         item_id
        ,ROUND(CAST(REPLACE(REGEXP_EXTRACT(item_description, '[Cc]?ost:\\s*([0-9][0-9,]*(?:[.][0-9]+)?)\\s*([A-Za-z]+)', 1), ',', '') AS DOUBLE)
         * CASE UPPER(REGEXP_EXTRACT(item_description, '[Cc]?ost:\\s*([0-9][0-9,]*(?:[.][0-9]+)?)\\s*([A-Za-z]+)', 2))
                WHEN 'COPPER' THEN 1 WHEN 'SILVER' THEN 10 WHEN 'PLATINUM' THEN 1000 ELSE 100 END)  AS text_cp
    FROM items_proposed
    WHERE
        item_description RLIKE '[Cc]?ost:\\s*[0-9]'
) _t
INNER JOIN items_proposed _p
    ON  _p.item_id = _t.item_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - Independent check against the "Cost:" text in 159 descriptions: Original matched 1 (77 disagree), Proposed matches 73 (5 disagree). The other 81 have an empty cost column but a price in the text (wondrous 58, tools 13, potions 7, poisons 3), so they're unpriced today and never stocked: see option 2 below

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ### Test Case 04b: What Still Disagrees Under Proposed

-- COMMAND ----------
SELECT
     _p.item_id
    ,_p.source_table
    ,_p.item_name
    ,_p.cost_raw
    ,_p.price_gp
    ,REGEXP_EXTRACT(_p.item_description, '([Cc]?ost:\\s*[0-9][^\\n]{0,25})', 1)        AS cost_text
FROM items_proposed _p
WHERE
    _p.item_description RLIKE '[Cc]?ost:\\s*[0-9]'
AND _p.price_cp <> ROUND(CAST(REPLACE(REGEXP_EXTRACT(_p.item_description, '[Cc]?ost:\\s*([0-9][0-9,]*(?:[.][0-9]+)?)\\s*([A-Za-z]+)', 1), ',', '') AS DOUBLE)
         * CASE UPPER(REGEXP_EXTRACT(_p.item_description, '[Cc]?ost:\\s*([0-9][0-9,]*(?:[.][0-9]+)?)\\s*([A-Za-z]+)', 2))
                WHEN 'COPPER' THEN 1 WHEN 'SILVER' THEN 10 WHEN 'PLATINUM' THEN 1000 ELSE 100 END)
ORDER BY
     _p.item_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: INFO - The 5 left are source-row errors, not parse errors: Spyglass (gear row 1000 = 10 gp, text and PHB say 1,000 gp), Arcane Focus Crystal (1 gp vs text 10 gp), Cloak of Displacement (6,000 vs 60,000), both Spellguard Shields (20,000 and 5,000 vs 50,000). Option: when a description has Cost: text, prefer it over the cost column (fixes all 5). Or hand-fix the 5 rows in the CSVs

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 05: Spot Checks

-- COMMAND ----------
SELECT
     _p.item_id
    ,_p.source_table
    ,_p.item_name
    ,_p.cost_raw
    ,_o.item_min_price                          AS original_gp
    ,_o.item_rarity_id                          AS original_rarity
    ,_p.price_gp                                AS proposed_gp
    ,_p.price_cp                                AS proposed_cp
    ,_p.item_rarity_id                          AS proposed_rarity
FROM items_proposed _p
INNER JOIN workspace.default.items _o
    ON  _o.item_id = _p.item_id
WHERE
    _p.item_name IN ('Holy Avenger Greatsword', 'Plate Armor of Etherealness', 'Adamantine Breastplate', 'Chain Mail', 'Plate', 'Crowbar', 'Bedroll', 'Blanket', 'Holy Water (flask)', 'Dagger', 'Longsword', 'Potion of Healing')
OR  _p.cost_raw RLIKE '(?i)(silver|copper)'
ORDER BY
     _p.item_id
LIMIT 40

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - Spot checks look right: Club 1 Silver → 0.10 gp, Dart 5 Copper → 0.05 gp, Bedroll 1 gp, Crowbar 2 gp (Common, was Uncommon), Chain Mail 75 gp, Plate 1,500 gp, Plate Armor of Etherealness 48,000 gp, Holy Avenger 165,000 gp. Note fractional gp (0.05) can't be stored in today's INT price column, see the storage choice below

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Draft fix for 03_load_items (not applied)
-- MAGIC **Choice 1: where the price comes from**
-- MAGIC - **1a. Cost column only, with units fixed** (what the Proposed view does): 531 priced, 5 rows still disagree with their own text
-- MAGIC - **1b. 1a, plus fall back to the description's `Cost:` text when the cost column is empty:** about 612 priced (+81, mostly wondrous items that are never stocked today)
-- MAGIC - **1c. 1b, plus prefer the text whenever both exist:** also fixes the 5 bad rows (Spyglass, Arcane Focus Crystal, Cloak of Displacement, 2× Spellguard Shield). Or hand-fix those 5 in the source CSVs
-- MAGIC
-- MAGIC **Choice 2: how to store the corrected price:**
-- MAGIC
-- MAGIC | | A: keep gold, allow fractions | B: store copper as INT |
-- MAGIC |---|---|---|
-- MAGIC | Column | `item_min_price DECIMAL(14,2)` (gp) | `item_min_price INT` (cp), `currency_id` = copper |
-- MAGIC | Schema change to `items` | yes: INT → DECIMAL | no: same INT column, values change |
-- MAGIC | Downstream | 06 / econ_lib read gp as today | everything that reads price divides by 100 (or `currency` table conversion) |
-- MAGIC | Rounding | 1 cp = 0.01 gp, exact | exact, integers only |
-- MAGIC
-- MAGIC ```python
-- MAGIC # Replaces clean_cost() / get_rarity_id(). bare_is_copper=True for armor, adventuring_gear, other_items
-- MAGIC UNIT_CP = {"C": 1, "CP": 1, "COPPER": 1, "S": 10, "SP": 10, "SILVER": 10, "P": 1000, "PP": 1000, "PLATINUM": 1000}
-- MAGIC
-- MAGIC def cost_to_cp(cost_col, bare_is_copper):
-- MAGIC     s = F.trim(cost_col.cast("string"))
-- MAGIC     num = F.regexp_replace(F.regexp_extract(s, r"^([0-9][0-9,]*(\.[0-9]+)?)", 1), ",", "")
-- MAGIC     unit = F.upper(F.regexp_extract(s, r"^[0-9][0-9,]*(?:\.[0-9]+)?\s*([A-Za-z]*)", 1))   # first word after the number
-- MAGIC     mult = F.lit(100)                                   # G / Gold
-- MAGIC     for u, m in UNIT_CP.items():
-- MAGIC         mult = F.when(unit == u, F.lit(m)).otherwise(mult)
-- MAGIC     mult = F.when(unit == "", F.lit(1 if bare_is_copper else 100)).otherwise(mult)
-- MAGIC     return F.when(s.rlike(r"^[0-9]"), F.round(num.cast("double") * mult).cast("int"))   # text in the cost column -> NULL
-- MAGIC
-- MAGIC def get_rarity_id(cp_col):                           # same gp bands as before, on the corrected price
-- MAGIC     gp = cp_col / 100.0
-- MAGIC     return (F.when(cp_col.isNull(), F.lit(None).cast("int"))
-- MAGIC              .when(gp <= 100, 1).when(gp <= 500, 2).when(gp <= 5000, 3).when(gp <= 50000, 4).otherwise(5))
-- MAGIC ```
