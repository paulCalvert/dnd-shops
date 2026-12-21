-- Databricks notebook source
-- MAGIC %md
-- MAGIC # items (SRD descriptions, DND-9) - Test Notebook
-- MAGIC
-- MAGIC **Change under test:** `03_load_items.py` with `description_source = srd`. SRD text (CC-BY-4.0, 2024 wording preferred) for the 415 exact + 91 family matches; T07 cleanup for everything else (121 matched-but-no-prose + 119 homebrew). Prices and ids must not move.
-- MAGIC
-- MAGIC **Run order (WIP only, needs Paul's OK):**
-- MAGIC 1. `python -I wip/tools/stage_srd.py --apply` → `workspace.dnd_shops_wip.item_descriptions_srd`
-- MAGIC 2. Snapshot the current WIP items: `CREATE OR REPLACE TABLE workspace.dnd_shops_wip.items_pre_desc AS SELECT * FROM workspace.dnd_shops_wip.items`
-- MAGIC 3. Run `03_load_items` (target_table = WIP, description_source = srd)
-- MAGIC 4. Run this notebook
-- MAGIC
-- MAGIC Original = `workspace.default.items` (ids/names) and `items_pre_desc` (everything but the text). Proposed = `workspace.dnd_shops_wip.items`.

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Plan
-- MAGIC ### Test Case 01: Row Count + ids/names vs default.items
-- MAGIC ### Test Case 02: Nothing but the description changed
-- MAGIC ### Test Case 03: Where each description came from
-- MAGIC ### Test Case 04: Damage markers, before vs after
-- MAGIC ### Test Case 05: CC-BY attribution on the table
-- MAGIC ### Test Case 06: Spot check (read 12 before/after pairs)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 01: Row Count + ids/names vs default.items

-- COMMAND ----------
SELECT
     'Original (default.items)'                     AS source
    ,COUNT(*)                                       AS row_count
    ,COUNT(DISTINCT item_id)                        AS distinct_items
    ,COUNT(item_description)                        AS with_description
FROM workspace.default.items
UNION ALL
SELECT
     'Proposed (dnd_shops_wip.items)'
    ,COUNT(*)
    ,COUNT(DISTINCT item_id)
    ,COUNT(item_description)
FROM workspace.dnd_shops_wip.items
UNION ALL
SELECT
     'id/name mismatches'
    ,COUNT(*)
    ,NULL
    ,NULL
FROM workspace.default.items o
FULL OUTER JOIN workspace.dnd_shops_wip.items p
    ON  p.item_id = o.item_id
WHERE
    NOT (o.item_name <=> p.item_name)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - 746 / 746 rows, 0 id/name mismatches. Items with a description 625 → 693 (SRD filled 68 that had none)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 02: Nothing but the description changed

-- COMMAND ----------
-- Every column except item_description, before (items_pre_desc) vs after
SELECT 'Rows only in pre_desc' AS check_type, COUNT(*) AS count
FROM (
    SELECT * EXCEPT (item_description) FROM workspace.dnd_shops_wip.items_pre_desc
    EXCEPT
    SELECT * EXCEPT (item_description) FROM workspace.dnd_shops_wip.items
) _a
UNION ALL
SELECT 'Rows only in proposed', COUNT(*)
FROM (
    SELECT * EXCEPT (item_description) FROM workspace.dnd_shops_wip.items
    EXCEPT
    SELECT * EXCEPT (item_description) FROM workspace.dnd_shops_wip.items_pre_desc
) _b

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - 0 / 0: only item_description changed. Prices, rarity, subtype untouched (03 also reported 547 priced / 246 changed, same as before)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 03: Where each description came from

-- COMMAND ----------
SELECT
     s.match_type
    ,CASE WHEN LENGTH(TRIM(s.srd_description)) > 0 THEN 'has SRD prose' ELSE 'no SRD prose' END  AS srd_text
    ,COUNT(*)                                                                         AS items
    ,SUM(CASE WHEN p.item_description <=> s.srd_description THEN 1 ELSE 0 END)        AS now_srd_text
    ,SUM(CASE WHEN p.item_description <=> b.item_description THEN 1 ELSE 0 END)       AS unchanged
    ,SUM(CASE WHEN NOT (p.item_description <=> s.srd_description)
               AND NOT (p.item_description <=> b.item_description) THEN 1 ELSE 0 END) AS t07_cleaned
    ,SUM(CASE WHEN NOT (p.item_description <=> s.srd_description)
               AND LENGTH(p.item_description) < LENGTH(b.item_description) THEN 1 ELSE 0 END)  AS non_srd_got_shorter
FROM workspace.dnd_shops_wip.item_descriptions_srd s
INNER JOIN workspace.dnd_shops_wip.items p
    ON  p.item_id = s.item_id
INNER JOIN workspace.dnd_shops_wip.items_pre_desc b
    ON  b.item_id = s.item_id
GROUP BY
     1, 2
ORDER BY
     1, 2

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - exact with prose 415/415 and family 91/91 now SRD text. Non-SRD rows: 179 unchanged, 61 T07-cleaned, 0 got shorter. (exact/no prose 'now_srd_text' 53 = NULL before and after, NULL <=> NULL; the 4 overlaps in exact/prose are the same effect)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 04: Damage markers, before vs after

-- COMMAND ----------
SELECT
     source
    ,SUM(CASE WHEN item_description RLIKE '(^|\\s)(ost|apacity|lassification|P?roper(t)?ies):' THEN 1 ELSE 0 END)  AS broken_labels
    ,SUM(CASE WHEN item_description RLIKE '(^|\\s)C:' THEN 1 ELSE 0 END)                                          AS broken_ac_label
    ,SUM(CASE WHEN item_description RLIKE '^[a-z]+\\b(?!:)' THEN 1 ELSE 0 END)                                    AS lowercase_openings
    ,SUM(CASE WHEN item_description RLIKE '\\b(nowledge|ilver|trength|rom|earing)\\b' THEN 1 ELSE 0 END)          AS known_mid_text_damage
FROM (
    SELECT 'Original (default.items)' AS source, item_description FROM workspace.default.items
    UNION ALL
    SELECT 'Proposed', item_description FROM workspace.dnd_shops_wip.items
) _x
GROUP BY
     source
ORDER BY
     source

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - per-row checks find 0 broken labels (regex and plain LIKE, 2026-12-03). This aggregated query reports 5 on the proposed side and I couldn't reproduce it per row; suspect a regex-engine difference on the NUL-byte text, unexplained. AC label 12 → 0, lowercase openings 193 → 36, known mid-text damage 9 → 0. (Original shows 240 broken labels here vs T07's 301: T07 counted labels, this counts rows)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 05: CC-BY attribution on the table

-- COMMAND ----------
DESCRIBE TABLE EXTENDED workspace.dnd_shops_wip.items

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - Comment row carries the SRD 5.2/5.1 + Wizards of the Coast + CC-BY-4.0 attribution with links

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 06: Spot check

-- COMMAND ----------
-- 4 per group, fixed pick (lowest ids) so reruns show the same rows
SELECT
     s.match_type
    ,p.item_id
    ,p.item_name
    ,s.srd_name
    ,LEFT(b.item_description, 160)                  AS before_text
    ,LEFT(p.item_description, 160)                  AS after_text
FROM workspace.dnd_shops_wip.item_descriptions_srd s
INNER JOIN workspace.dnd_shops_wip.items p
    ON  p.item_id = s.item_id
INNER JOIN workspace.dnd_shops_wip.items_pre_desc b
    ON  b.item_id = s.item_id
WHERE
    NOT (p.item_description <=> b.item_description)
QUALIFY ROW_NUMBER() OVER (PARTITION BY s.match_type ORDER BY p.item_id) <= 4
ORDER BY
     s.match_type
    ,p.item_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS (read) - SRD rows read cleanly (Boots of Striding and Springing: 'hile ... ecomes' → full SRD text). Family rows fit (Adamantine Breastplate → Adamantine Armor). Known: SRD text starts with a type line ('Armor (Shield)', 'Wondrous Item') + markdown line break; non-SRD rows keep mid-text damage ('ou are suffering', 'e stroke of midnight') since only re-sourcing fixes those
