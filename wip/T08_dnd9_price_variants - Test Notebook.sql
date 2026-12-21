-- Databricks notebook source
-- MAGIC %md
-- MAGIC # items (DND-9 price fix: all 6 variants) - Test Notebook
-- MAGIC Every combination of Paul's two DND-9 decisions, side by side, so the choice is a pick. Builds on T04 (the unit-aware cost parse).
-- MAGIC
-- MAGIC | Decision | Options |
-- MAGIC |---|---|
-- MAGIC | **Price source** | **1a** cost column only · **1b** cost column, else the description's `Cost:` text · **1c** description's `Cost:` text, else the cost column |
-- MAGIC | **Storage** | **A** `DECIMAL(14,2)` gold · **B** `INT` copper |
-- MAGIC
-- MAGIC **Storage never changes a number.** A and B hold the same value exactly (1 cp = 0.01 gp), so every count, rarity and downstream figure is identical between `1x-A` and `1x-B`. What differs is what has to change around it, covered in the comparison at the end.
-- MAGIC
-- MAGIC Downstream figures re-price the **current** WIP kingdom (`dnd_shops_wip`, sim day 33) with each variant's base price and rarity. A real rebuild would also regenerate stock from the new rarities, so treat those as direction and size, not exact.
-- MAGIC
-- MAGIC Read only. Nothing in `default` or `dnd_shops_wip` changes.

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Proposed Code (Temp Views)

-- COMMAND ----------
-- Both price sources per item: the cost column (T04's unit-aware parse) and the description's "Cost:" text
CREATE OR REPLACE TEMP VIEW item_cost_sources AS
SELECT
     src_offset + ROW_NUMBER() OVER (PARTITION BY source_table ORDER BY mid)                AS item_id
    ,source_table
    ,item_name
    ,col_cp
    ,cost_raw
    ,CAST(ROUND(                                                                            -- text from the description, or from the cost column when a CSV shift put description text there (Dinosaur Bacon)
        TRY_CAST(REPLACE(REGEXP_EXTRACT(CONCAT_WS(' ', item_description, cost_raw), '[Cc]?ost:\\s*([0-9][0-9,]*(?:[.][0-9]+)?)\\s*([A-Za-z]+)', 1), ',', '') AS DOUBLE)
      * CASE UPPER(REGEXP_EXTRACT(CONCAT_WS(' ', item_description, cost_raw), '[Cc]?ost:\\s*([0-9][0-9,]*(?:[.][0-9]+)?)\\s*([A-Za-z]+)', 2))
            WHEN 'COPPER' THEN 1 WHEN 'SILVER' THEN 10 WHEN 'PLATINUM' THEN 1000 ELSE 100 END) AS INT)  AS text_cp
FROM (
    SELECT
         source_table
        ,src_offset
        ,mid
        ,item_name
        ,item_description
        ,cost_raw
        ,CASE
            WHEN TRIM(cost_raw) RLIKE '^[0-9]'
                THEN CAST(ROUND(
                        TRY_CAST(REPLACE(REGEXP_EXTRACT(TRIM(cost_raw), '^([0-9][0-9,]*(?:[.][0-9]+)?)', 1), ',', '') AS DOUBLE)
                      * CASE UPPER(REGEXP_EXTRACT(TRIM(cost_raw), '^[0-9][0-9,]*(?:[.][0-9]+)?\\s*([A-Za-z]*)', 1))
                            WHEN ''         THEN CASE WHEN bare_is_copper THEN 1 ELSE 100 END
                            WHEN 'C'        THEN 1
                            WHEN 'CP'       THEN 1
                            WHEN 'COPPER'   THEN 1
                            WHEN 'S'        THEN 10
                            WHEN 'SP'       THEN 10
                            WHEN 'SILVER'   THEN 10
                            WHEN 'P'        THEN 1000
                            WHEN 'PP'       THEN 1000
                            WHEN 'PLATINUM' THEN 1000
                            ELSE 100
                        END) AS INT)
         END                                                                                AS col_cp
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
-- One row per item per price-source variant (1a / 1b / 1c). Storage (A / B) is added in the comparison, since it doesn't change the value
CREATE OR REPLACE TEMP VIEW dnd9_variants AS
SELECT
     _v.source_variant
    ,_c.item_id
    ,_c.source_table
    ,_c.item_name
    ,_c.col_cp
    ,_c.text_cp
    ,CASE _v.source_variant
        WHEN '1a' THEN _c.col_cp
        WHEN '1b' THEN COALESCE(_c.col_cp, _c.text_cp)
        WHEN '1c' THEN COALESCE(_c.text_cp, _c.col_cp)
     END                                                                                    AS price_cp
    ,CASE
        WHEN _v.source_variant = '1a' THEN CASE WHEN _c.col_cp IS NOT NULL THEN 'column' END
        WHEN _v.source_variant = '1b' THEN CASE WHEN _c.col_cp IS NOT NULL THEN 'column' WHEN _c.text_cp IS NOT NULL THEN 'text' END
        ELSE CASE WHEN _c.text_cp IS NOT NULL THEN 'text' WHEN _c.col_cp IS NOT NULL THEN 'column' END
     END                                                                                    AS price_from
FROM item_cost_sources _c
CROSS JOIN (
    SELECT EXPLODE(ARRAY('1a', '1b', '1c')) AS source_variant
) _v

-- COMMAND ----------
-- Variant prices with rarity (03's gp bands on the corrected price) and the original for comparison
CREATE OR REPLACE TEMP VIEW dnd9_priced AS
SELECT
     _v.source_variant
    ,_v.item_id
    ,_v.source_table
    ,_v.item_name
    ,_v.price_from
    ,_v.price_cp
    ,CAST(_v.price_cp / 100.0 AS DECIMAL(14,2))                                             AS price_gp
    ,CASE
        WHEN _v.price_cp IS NULL THEN NULL
        WHEN _v.price_cp / 100.0 <= 100   THEN 1
        WHEN _v.price_cp / 100.0 <= 500   THEN 2
        WHEN _v.price_cp / 100.0 <= 5000  THEN 3
        WHEN _v.price_cp / 100.0 <= 50000 THEN 4
        ELSE 5
     END                                                                                    AS rarity_id
    ,_o.item_min_price                                                                      AS original_gp
    ,_o.item_rarity_id                                                                      AS original_rarity_id
FROM dnd9_variants _v
INNER JOIN workspace.default.items _o
    ON  _o.item_id = _v.item_id

-- COMMAND ----------
-- Re-price today's kingdom with each variant's base price + rarity. Baseline stock per rarity as in 11_wip_setup
CREATE OR REPLACE TEMP VIEW dnd9_market AS
SELECT
     _p.source_variant
    ,_p.item_id
    ,_p.price_gp
    ,_p.rarity_id
    ,COALESCE(_mp.kingdom_qty, 0)                                                           AS kingdom_qty
    ,_mp.item_id IS NULL                                                                    AS no_stock_today
    ,CAST(_mp.market_price AS DOUBLE)                                                       AS market_now
    ,GREATEST(0.01, ROUND(CAST(_p.price_gp AS DOUBLE)
        * CASE
            WHEN COALESCE(_mp.kingdom_qty, 0) = 0 THEN CAST(_mc.ceiling_mult AS DOUBLE)
            ELSE LEAST(CAST(_mc.ceiling_mult AS DOUBLE), GREATEST(CAST(_mc.floor_mult AS DOUBLE),
                    POW(_mp.kingdom_qty / ELEMENT_AT(MAP(1, 225, 2, 150, 3, 100, 4, 25, 5, 1), _p.rarity_id), -CAST(_mc.elasticity AS DOUBLE))))
          END
        * COALESCE(CAST(_mp.event_mult AS DOUBLE), 1.0), 2))                                AS market_new
FROM dnd9_priced _p
INNER JOIN workspace.dnd_shops_wip.market_config _mc
    ON  _mc.rarity_id = _p.rarity_id
LEFT JOIN workspace.dnd_shops_wip.market_prices _mp
    ON  _mp.item_id = _p.item_id
WHERE
    _p.price_cp > 0

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Plan
-- MAGIC ### Test Case 01: Items Priced and Changed, per Variant
-- MAGIC ### Test Case 02: Rarity Distribution, Before and After
-- MAGIC ### Test Case 03: Sample Rows Across Variants
-- MAGIC ### Test Case 04: Downstream: market_prices at Today's Stock
-- MAGIC ### Test Case 05: Downstream: Shop Shelf and Kingdom Stock Value
-- MAGIC ### Test Case 06: One-Table Comparison (all 6 variants)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 01: Items Priced and Changed, per Variant
-- MAGIC "Priced" = price > 0, the rule `11_wip_setup` uses to put an item in the kingdom.

-- COMMAND ----------
SELECT
     'Original'                                                                             AS source_variant
    ,SUM(CASE WHEN item_min_price > 0 THEN 1 ELSE 0 END)                                    AS items_priced
    ,0                                                                                      AS newly_priced
    ,0                                                                                      AS no_longer_priced
    ,0                                                                                      AS price_changed
    ,0                                                                                      AS priced_from_text
    ,0                                                                                      AS fractional_gp
    ,0                                                                                      AS rarity_changed
FROM workspace.default.items

UNION ALL

SELECT
     source_variant
    ,SUM(CASE WHEN price_cp > 0 THEN 1 ELSE 0 END)                                          AS items_priced
    ,SUM(CASE WHEN price_cp > 0 AND NOT COALESCE(original_gp > 0, FALSE) THEN 1 ELSE 0 END) AS newly_priced
    ,SUM(CASE WHEN original_gp > 0 AND NOT COALESCE(price_cp > 0, FALSE) THEN 1 ELSE 0 END) AS no_longer_priced
    ,SUM(CASE WHEN original_gp > 0 AND price_cp > 0 AND CAST(original_gp AS DECIMAL(14,2)) <> price_gp THEN 1 ELSE 0 END)  AS price_changed
    ,SUM(CASE WHEN price_cp > 0 AND price_from = 'text' THEN 1 ELSE 0 END)                  AS priced_from_text
    ,SUM(CASE WHEN price_cp > 0 AND price_cp % 100 <> 0 THEN 1 ELSE 0 END)                  AS fractional_gp
    ,SUM(CASE WHEN price_cp > 0 AND original_gp > 0 AND rarity_id <> original_rarity_id THEN 1 ELSE 0 END)  AS rarity_changed
FROM dnd9_priced
GROUP BY
     source_variant

ORDER BY
     source_variant

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: INFO - Today 466 items have a price above 0 (the kingdom's 532 also includes 66 items costed at 0). 1a: 465 (Dinosaur Bacon drops out, its cost column holds text). 1b and 1c: 547 (+81 items priced from their description, mostly wondrous items never stocked before, plus Dinosaur Bacon back at 10 gp). 247 prices change under 1a/1b, 246 under 1c. 87 corrected prices have fractions of a gp (0.05 gp darts), which today's INT gp column can't hold: both A and B fix that. Storage doesn't change any count

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 02: Rarity Distribution, Before and After

-- COMMAND ----------
SELECT
     _r.rarity_id
    ,_r.rarity_name
    ,SUM(CASE WHEN _x.src = 'Original' THEN 1 ELSE 0 END)                                   AS original
    ,SUM(CASE WHEN _x.src = '1a' THEN 1 ELSE 0 END)                                         AS v1a
    ,SUM(CASE WHEN _x.src = '1b' THEN 1 ELSE 0 END)                                         AS v1b
    ,SUM(CASE WHEN _x.src = '1c' THEN 1 ELSE 0 END)                                         AS v1c
FROM (
    SELECT DISTINCT
         rarity_id
        ,rarity_name
    FROM workspace.dnd_shops_wip.kingdom_items
) _r
LEFT JOIN (
    SELECT
         'Original'                                 AS src
        ,item_rarity_id                             AS rarity_id
    FROM workspace.default.items
    WHERE
        item_min_price > 0

    UNION ALL

    SELECT
         source_variant
        ,rarity_id
    FROM dnd9_priced
    WHERE
        price_cp > 0
) _x
    ON  _x.rarity_id = _r.rarity_id
GROUP BY
     _r.rarity_id
    ,_r.rarity_name
ORDER BY
     _r.rarity_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: INFO - Legendary falls from 47 to 11 (1a) / 15 (1b) / 16 (1c); Common rises from 159 to ~250, because mundane gear priced in copper had been banded as if it were gold. 1b/1c add ~30 Very Rare and ~20 Rare wondrous items. About 130 items change rarity under every variant

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 03: Sample Rows Across Variants
-- MAGIC Storage A = the gp value as shown. Storage B = the cp column (same value × 100, INT).

-- COMMAND ----------
SELECT
     _a.item_id
    ,_a.source_table
    ,_a.item_name
    ,_a.original_gp
    ,_a.original_rarity_id                          AS orig_rarity
    ,_a.price_gp                                    AS gp_1a
    ,_b.price_gp                                    AS gp_1b
    ,_c.price_gp                                    AS gp_1c
    ,_c.price_cp                                    AS cp_1c_storage_B
    ,_c.price_from                                  AS from_1c
    ,_c.rarity_id                                   AS rarity_1c
FROM dnd9_priced _a
INNER JOIN dnd9_priced _b
    ON  _b.item_id = _a.item_id
    AND _b.source_variant = '1b'
INNER JOIN dnd9_priced _c
    ON  _c.item_id = _a.item_id
    AND _c.source_variant = '1c'
WHERE
    _a.source_variant = '1a'
AND _a.item_name IN ('Holy Avenger Greatsword', 'Spyglass', 'Arcane Focus, Crystal', 'Cloak of Displacement', 'Spellguard Shield',
                     'Dart', 'Bedroll', 'Crowbar', 'Dinosaur Bacon', 'Boots of Elvenkind', 'Potion of Healing', 'Plate Armor of Etherealness', 'Alchemist''s supplies')
ORDER BY
     _a.item_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: INFO - Holy Avenger 16.5M → 165,000 gp in all three. Spyglass 10 gp (1a/1b, the bad source row) vs 1,000 gp (1c, matches the text and the Player's Handbook). Arcane Focus Crystal 1 vs 10 gp (1c matches the PHB). Spellguard Shield and Cloak of Displacement only reach their stated 50,000 / 60,000 gp under 1c. Storage B is the same value × 100 (Spyglass 100000 cp)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 04: Downstream: market_prices at Today's Stock
-- MAGIC Items newly priced by a variant have no stock in today's kingdom (they were never stocked), so they'd price at the rarity ceiling until a rebuild stocks them.

-- COMMAND ----------
SELECT
     'Original'                                                                             AS source_variant
    ,COUNT(*)                                                                               AS items_in_market
    ,0                                                                                      AS priced_but_no_stock
    ,ROUND(PERCENTILE(CAST(market_price AS DOUBLE), 0.5), 2)                                AS median_market_gp
    ,ROUND(MAX(CAST(market_price AS DOUBLE)), 2)                                            AS max_market_gp
    ,ROUND(SUM(CAST(market_price AS DOUBLE)), 0)                                            AS sum_of_prices_gp
FROM workspace.dnd_shops_wip.market_prices

UNION ALL

SELECT
     source_variant
    ,SUM(CASE WHEN NOT no_stock_today THEN 1 ELSE 0 END)                                    AS items_in_market
    ,SUM(CASE WHEN no_stock_today THEN 1 ELSE 0 END)                                        AS priced_but_no_stock
    ,ROUND(PERCENTILE(CASE WHEN NOT no_stock_today THEN market_new END, 0.5), 2)            AS median_market_gp
    ,ROUND(MAX(CASE WHEN NOT no_stock_today THEN market_new END), 2)                        AS max_market_gp
    ,ROUND(SUM(CASE WHEN NOT no_stock_today THEN market_new END), 0)                        AS sum_of_prices_gp
FROM dnd9_market
GROUP BY
     source_variant

ORDER BY
     source_variant

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: INFO - At today's stock, the median market price falls from 350 gp to 72–83 gp, the top from 16.5M to 810,000 gp (Holy Avenger at the Legendary ceiling), and the sum of all prices from 98.9M to 4.6–5.0M gp. The 81 newly priced items have no units in today's kingdom, so a rebuild has to stock them

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 05: Downstream: Shop Shelf and Kingdom Stock Value
-- MAGIC Units on hand × market price, against the gold sitting in the four shop tills (today's tills grew on the inflated prices, see DND-8).

-- COMMAND ----------
SELECT
     _v.source_variant
    ,ROUND(SUM(CASE WHEN _h.owner_kind = 'SHOP' THEN _v.market_gp ELSE 0 END), 0)          AS shelf_value_gp
    ,ROUND(SUM(CASE WHEN _h.owner_kind IN ('SHOP', 'WAREHOUSE') THEN _v.market_gp ELSE 0 END), 0)  AS kingdom_value_gp
    ,ROUND(SUM(CASE WHEN _h.owner_kind IN ('ADVENTURER', 'NPC') THEN _v.market_gp ELSE 0 END), 0)  AS held_outside_gp
    ,MAX(_t.tills_gp)                                                                       AS shop_tills_gp
FROM (
    SELECT
         'Original'                                 AS source_variant
        ,item_id
        ,CAST(market_price AS DOUBLE)               AS market_gp
    FROM workspace.dnd_shops_wip.market_prices

    UNION ALL

    SELECT
         source_variant
        ,item_id
        ,market_new
    FROM dnd9_market
    WHERE
        NOT no_stock_today
) _v
INNER JOIN workspace.dnd_shops_wip.holdings _h
    ON  _h.item_id = _v.item_id
CROSS JOIN (
    SELECT
         ROUND(SUM(CAST(gold AS DOUBLE)), 0)        AS tills_gp
    FROM workspace.dnd_shops_wip.shops
) _t
GROUP BY
     _v.source_variant
ORDER BY
     _v.source_variant

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: INFO - Kingdom stock value 142M → ~49M gp; NPC-held goods 23M → 1.1M gp; shelf value 147K → 124K gp. The 4 shop tills hold 1.95M gp, about 16× the corrected shelf value, so tills that grew on inflated prices would swamp the market. Rebuild WIP from scratch after the fix (11_wip_setup reset=true) rather than re-pricing in place, and size DND-8's gold sink on the corrected numbers

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 06: One-Table Comparison (all 6 variants)

-- COMMAND ----------
SELECT
     _s.source_variant || '-' || _st.storage                                                AS variant
    ,_st.stored_as
    ,_s.items_priced
    ,_s.newly_priced
    ,_s.from_text
    ,_s.legendary_items
    ,_s.top_price_gp
    ,_s.text_disagreements_kept
    ,_st.schema_change
    ,_st.reader_change
FROM (
    SELECT
         source_variant
        ,SUM(CASE WHEN price_cp > 0 THEN 1 ELSE 0 END)                                      AS items_priced
        ,SUM(CASE WHEN price_cp > 0 AND NOT COALESCE(original_gp > 0, FALSE) THEN 1 ELSE 0 END)  AS newly_priced
        ,SUM(CASE WHEN price_cp > 0 AND price_from = 'text' THEN 1 ELSE 0 END)              AS from_text
        ,SUM(CASE WHEN price_cp > 0 AND rarity_id = 5 THEN 1 ELSE 0 END)                    AS legendary_items
        ,MAX(price_gp)                                                                      AS top_price_gp
        ,SUM(CASE WHEN _c.col_cp IS NOT NULL AND _c.text_cp IS NOT NULL AND _c.col_cp <> _c.text_cp AND _p.price_from = 'column' THEN 1 ELSE 0 END)  AS text_disagreements_kept
    FROM dnd9_priced _p
    INNER JOIN item_cost_sources _c
        ON  _c.item_id = _p.item_id
    GROUP BY
         source_variant
) _s
CROSS JOIN (
    SELECT 'A' AS storage, 'DECIMAL(14,2) gp' AS stored_as, 'items.item_min/max_price INT -> DECIMAL (03 overwrite needs overwriteSchema)' AS schema_change, 'none: 06, econ_lib, web already work in gp' AS reader_change
    UNION ALL
    SELECT 'B', 'INT cp', 'none (values x100, currency_id -> copper)', 'every reader divides by 100: 06, 11_wip_setup, econ_lib, web snapshot'
) _st
ORDER BY
     variant

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: INFO - 1a vs 1b vs 1c differ in coverage (465 vs 547) and in the 5 rows where the column and the text disagree (1c is the only one that follows the text). A vs B never differ in value, only in what has to change: A changes the items price column type, B changes every reader

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Comparison and Recommendation
-- MAGIC
-- MAGIC | Variant | Items priced | From text | Legendary | Column-vs-text conflicts kept | Schema change | Reader changes |
-- MAGIC |---|---|---|---|---|---|---|
-- MAGIC | 1a-A | 465 | 0 | 11 | 5 | price column INT → DECIMAL | none |
-- MAGIC | 1a-B | 465 | 0 | 11 | 5 | none | 06, 11, econ_lib, web ÷ 100 |
-- MAGIC | 1b-A | 547 | 82 | 15 | 5 | price column INT → DECIMAL | none |
-- MAGIC | 1b-B | 547 | 82 | 15 | 5 | none | 06, 11, econ_lib, web ÷ 100 |
-- MAGIC | **1c-A** | **547** | **160** | **16** | **0** | **price column INT → DECIMAL** | **none** |
-- MAGIC | 1c-B | 547 | 160 | 16 | 0 | none | 06, 11, econ_lib, web ÷ 100 |
-- MAGIC
-- MAGIC Shared by all six: Holy Avenger 165,000 gp (was 16.5M); 87 prices below 1 gp handled exactly; kingdom stock value about 49M gp (was 142M).
-- MAGIC
-- MAGIC **Recommendation: 1c-A.**
-- MAGIC - **1c (description first, then column):**
-- MAGIC   - Where both sources exist, the text has been right: 73 of 78 agree, and in the 2 conflicts that can be checked against the Player's Handbook (Spyglass 1,000 gp, Arcane Focus Crystal 10 gp), the text is right and the column is wrong.
-- MAGIC   - It also prices 81 more items that 1a can't.
-- MAGIC   - Risk: the descriptions have dropped letters (T07), but the `Cost:` parse tolerates that ("ost:"), and every text price was checked for a number + unit.
-- MAGIC - **A (DECIMAL gp):**
-- MAGIC   - `kingdom_items.base_price`, `market_prices`, `econ_lib` and the web page already work in gp DECIMAL(14,2), so nothing downstream changes.
-- MAGIC   - The one cost is the column type in `default.items`. 03 already overwrites the table, so it's a one-line `overwriteSchema` option.
-- MAGIC   - B avoids that, but every reader has to divide by 100, and a missed reader is a silent 100× bug: the same class of bug DND-9 is fixing.
-- MAGIC
-- MAGIC **After either pick:**
-- MAGIC 1. Apply the fix in 03.
-- MAGIC 2. Rebuild WIP from scratch (`11_wip_setup` reset=true), not re-price in place. Today's 1.95M gp in shop tills is ~16× the corrected shelf value.
-- MAGIC 3. Stock the 81 newly priced items.
-- MAGIC 4. Re-run T01–T06 plus a 30-day sim as the new baseline for DND-8.
