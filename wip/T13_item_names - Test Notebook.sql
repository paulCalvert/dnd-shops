-- Databricks notebook source
-- MAGIC %md
-- MAGIC # T13 · Item names that lost an "ff" (03 fix_names)
-- MAGIC **Original:** 22 names carry a NUL byte where the PDF had an "ff" ligature (`Sta\x00 of Fire`), 5 lost it entirely (`Sta of Power`).
-- MAGIC **Proposed:** 03 `fix_names=yes`: NUL → "ff", `^Sta of ` → "Staff of ". Names only; ids, prices, descriptions unchanged.
-- MAGIC
-- MAGIC Part A is read-only (runs on today's WIP items). Part B runs after 03 is re-run into WIP with fix_names=yes.
-- MAGIC
-- MAGIC | Test | What | Expect | Status |
-- MAGIC |---|---|---|---|
-- MAGIC | TC01 | Names the repair would change | 27 | PASS 2026-12-23 (27) |
-- MAGIC | TC02 | Repaired names that match their SRD name (exact matches) | all exact matches among the 27 | PASS 2026-12-23 (26 / 26; the 27th, Bronze Griffon, is a family match) |
-- MAGIC | TC03 | Repaired names still containing NUL or starting "Sta of " | 0 | PASS 2026-12-23 (0) |
-- MAGIC | TC04 (B) | WIP items after 03: NUL / "Sta of " names | 0 | PENDING (original, before 03: 27 = the bug) |
-- MAGIC | TC05 (B) | WIP items after 03: same ids and same count as default.items | 746, 0 id changes | PENDING (before 03: 746 / 746 / 0) |
-- MAGIC | TC06 (B) | WIP items after 03: names ending " Sta" (3rd pattern, added 2026-12-23 after PR #4: 438/622 "Druidic Focus, Wooden Sta", 495 "Arcane Focus, Sta") | 0 | PENDING (original, before the 03 re-run: 3 = the bug) |

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Part A (read-only)

-- COMMAND ----------
-- TC01 + TC03
SELECT
     COUNT_IF(item_name <> repaired)                                           AS tc01_would_change
    ,COUNT_IF(instr(repaired, char(0)) > 0 OR repaired LIKE 'Sta of %')        AS tc03_still_broken
FROM (
    SELECT
         item_name
        ,regexp_replace(regexp_replace(item_name, '\\x00', 'ff'), '^Sta of ', 'Staff of ') AS repaired
    FROM workspace.dnd_shops_wip.items
)

-- COMMAND ----------
-- TC02: exact SRD matches agree with the repaired name
SELECT
     COUNT(*)                                                                  AS tc02_exact_matches
    ,COUNT_IF(lower(_r.repaired) = lower(_s.srd_name))                         AS tc02_agree
FROM (
    SELECT
         item_id
        ,item_name
        ,regexp_replace(regexp_replace(item_name, '\\x00', 'ff'), '^Sta of ', 'Staff of ') AS repaired
    FROM workspace.dnd_shops_wip.items
) _r
INNER JOIN workspace.dnd_shops_wip.item_descriptions_srd _s
    ON  _s.item_id = _r.item_id
WHERE
    _r.item_name <> _r.repaired
AND _s.match_type = 'exact'

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Part B (after 03 runs into WIP with fix_names=yes)

-- COMMAND ----------
-- TC04
SELECT COUNT_IF(instr(item_name, char(0)) > 0 OR item_name LIKE 'Sta of %') AS tc04_broken_names
FROM workspace.dnd_shops_wip.items

-- COMMAND ----------
-- TC05
SELECT
     (SELECT COUNT(*) FROM workspace.dnd_shops_wip.items)                     AS wip_items
    ,(SELECT COUNT(*) FROM workspace.default.items)                           AS default_items
    ,COUNT_IF(_d.item_id IS NULL OR _w.item_id IS NULL)                       AS tc05_id_changes
FROM workspace.dnd_shops_wip.items _w
FULL OUTER JOIN workspace.default.items _d
    ON  _d.item_id = _w.item_id

-- COMMAND ----------
-- TC06
SELECT COUNT_IF(item_name LIKE '% Sta') AS tc06_trailing_sta
FROM workspace.dnd_shops_wip.items
