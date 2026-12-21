-- Databricks notebook source
-- MAGIC %md
-- MAGIC # items (descriptions) - Test Notebook
-- MAGIC DND-9, the half that doesn't wait on the price decisions. Original = `workspace.default.items.item_description`. Proposed = a cleanup pass on the same text.
-- MAGIC
-- MAGIC **What's wrong:** the descriptions look like wrapped text (from a PDF) whose lines were joined after **the first 1–2 characters of each line were lost**.
-- MAGIC Two-letter losses are almost always `th` / `ti`, typical PDF ligatures: "This suit" → "his suit", "the hardest" → "e hardest", "times" → "mes", "Cost:" → "ost:", "AC:" → "C:".
-- MAGIC
-- MAGIC **Proposed (read only, nothing written):**
-- MAGIC 1. **Field labels**, deterministic: `ost:` → `Cost:`, `roperies:` / `Properies:` → `Properties:`, `lassification:` → `Classification:`, `apacity:` → `Capacity:`, `C:` → `AC:`
-- MAGIC 2. **First word**, when a description starts lowercase: put back the one letter (or `th` / `ti`) that makes the most common *capitalized* word in the descriptions' own text, i.e. the likeliest sentence start ("his" → "This", "hile" → "While", "f" → "If")
-- MAGIC 3. **Mid-text words are NOT touched**: no position signal survives, so any guess risks breaking good words. Measured in TC05 instead

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Proposed Code (Temp Views)

-- COMMAND ----------
-- Vocabulary: every lowercase word in all descriptions, with its frequency
CREATE OR REPLACE TEMP VIEW desc_vocab AS
SELECT
     word
    ,COUNT(*)                                       AS freq
FROM (
    SELECT
         EXPLODE(SPLIT(LOWER(item_description), '[^a-z]+'))  AS word
    FROM workspace.default.items
    WHERE
        item_description IS NOT NULL
) _w
WHERE
    LENGTH(word) >= 2
GROUP BY
     word

-- COMMAND ----------
-- Sentence-start vocabulary: capitalized words as they appear in the text ("This", "While", "If", "In")
CREATE OR REPLACE TEMP VIEW desc_cap_vocab AS
SELECT
     word
    ,COUNT(*)                                       AS freq
FROM (
    SELECT
         EXPLODE(REGEXP_EXTRACT_ALL(item_description, '\\b([A-Z][a-z]+)\\b', 1))  AS word
    FROM workspace.default.items
    WHERE
        item_description IS NOT NULL
) _w
GROUP BY
     word

-- COMMAND ----------
-- Best repair for each description that starts with a lowercase word (labels like "ost:" are left to the label step)
CREATE OR REPLACE TEMP VIEW desc_first_word_fix AS
SELECT
     _b.item_id
    ,_b.first_word
    ,CASE
        WHEN _b.first_word = 'n' THEN 'An'                                          -- lone "n" is always "An" here ("An Ioun stone", "An old dead rat"); vocab alone picks "On"
        ELSE UPPER(SUBSTRING(_p.prefix, 1, 1)) || SUBSTRING(_p.prefix, 2) || _b.first_word
     END                                            AS repaired_word
    ,_v.freq
FROM (
    SELECT
         item_id
        ,REGEXP_EXTRACT(item_description, '^([a-z]+)\\b(?!:)', 1)  AS first_word
    FROM workspace.default.items
    WHERE
        item_description RLIKE '^[a-z]+\\b(?!:)'
) _b
CROSS JOIN (
    SELECT
         EXPLODE(ARRAY('a','b','c','d','e','f','g','h','i','j','k','l','m','n','o','p','q','r','s','t','u','v','w','x','y','z','th','ti'))  AS prefix
) _p
INNER JOIN desc_cap_vocab _v
    ON  _v.word = UPPER(SUBSTRING(_p.prefix, 1, 1)) || SUBSTRING(_p.prefix, 2) || _b.first_word
WHERE
    _v.freq >= 3
QUALIFY ROW_NUMBER() OVER (PARTITION BY _b.item_id ORDER BY _v.freq DESC, _p.prefix) = 1

-- COMMAND ----------
-- Replaces: item_description as loaded by 03_load_items (text passed through unchanged)
CREATE OR REPLACE TEMP VIEW items_desc_proposed AS
SELECT
     item_id
    ,item_name
    ,REGEXP_REPLACE(
     REGEXP_REPLACE(
     REGEXP_REPLACE(
     REGEXP_REPLACE(
     REGEXP_REPLACE(
         first_fixed
        ,'(^|\\s)C:', '$1AC:')
        ,'(^|\\s)apacity:', '$1Capacity:')
        ,'(^|\\s)lassification:', '$1Classification:')
        ,'(^|\\s)P?roper(t)?ies:', '$1Properties:')
        ,'(^|\\s)ost:', '$1Cost:')                    AS item_description
FROM (
    SELECT
         _i.item_id
        ,_i.item_name
        ,CASE
            WHEN _f.item_id IS NOT NULL
                THEN _f.repaired_word || SUBSTRING(_i.item_description, LENGTH(_f.first_word) + 1)
            ELSE _i.item_description
         END                                        AS first_fixed
    FROM workspace.default.items _i
    LEFT JOIN desc_first_word_fix _f
        ON  _f.item_id = _i.item_id
) _x

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Plan
-- MAGIC ### Test Case 01: Row Count Comparison
-- MAGIC ### Test Case 02: Identify Any Differences
-- MAGIC ### Test Case 03: Damage Markers, Original vs Proposed
-- MAGIC ### Test Case 04: First-Word Repairs (spot check)
-- MAGIC ### Test Case 05: What's Left (mid-text damage estimate)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 01: Row Count Comparison

-- COMMAND ----------
SELECT
     'Original'                                     AS source
    ,COUNT(*)                                       AS row_count
    ,COUNT(DISTINCT item_id)                        AS distinct_items
    ,COUNT(item_description)                        AS with_description
FROM workspace.default.items

UNION ALL

SELECT
     'Proposed'                                     AS source
    ,COUNT(*)                                       AS row_count
    ,COUNT(DISTINCT item_id)                        AS distinct_items
    ,COUNT(item_description)                        AS with_description
FROM items_desc_proposed

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - 746 rows and 625 descriptions on both sides

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 02: Identify Any Differences

-- COMMAND ----------
SELECT
     COUNT(*)                                                                               AS items_with_description
    ,SUM(CASE WHEN _o.item_description <> _p.item_description THEN 1 ELSE 0 END)            AS descriptions_changed
    ,SUM(CASE WHEN LENGTH(_p.item_description) < LENGTH(_o.item_description) THEN 1 ELSE 0 END)  AS got_shorter
    ,SUM(LENGTH(_p.item_description) - LENGTH(_o.item_description))                        AS chars_added
    ,SUM(CASE WHEN LEVENSHTEIN(_o.item_description, _p.item_description) <> LENGTH(_p.item_description) - LENGTH(_o.item_description)
              THEN 1 ELSE 0 END)                                                            AS not_pure_insertions
FROM workspace.default.items _o
INNER JOIN items_desc_proposed _p
    ON  _p.item_id = _o.item_id
WHERE
    _o.item_description IS NOT NULL

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - 277 descriptions changed, 506 characters added, 0 got shorter, and 0 edits are anything but pure insertions (Levenshtein distance = characters added), so no existing text was altered or lost

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 03: Damage Markers, Original vs Proposed

-- COMMAND ----------
SELECT
     'Original'                                                                         AS source
    ,SUM(CASE WHEN item_description RLIKE '^[a-z]' THEN 1 ELSE 0 END)                   AS starts_lowercase
    ,SUM(CASE WHEN item_description RLIKE '(^|\\s)ost:' THEN 1 ELSE 0 END)              AS broken_cost_label
    ,SUM(CASE WHEN item_description RLIKE '(^|\\s)(P?roperies|lassification|apacity|C):' THEN 1 ELSE 0 END)  AS other_broken_labels
    ,SUM(CASE WHEN item_description RLIKE '\\bCost:' THEN 1 ELSE 0 END)                 AS good_cost_label
FROM workspace.default.items

UNION ALL

SELECT
     'Proposed'                                                                         AS source
    ,SUM(CASE WHEN item_description RLIKE '^[a-z]' THEN 1 ELSE 0 END)                   AS starts_lowercase
    ,SUM(CASE WHEN item_description RLIKE '(^|\\s)ost:' THEN 1 ELSE 0 END)              AS broken_cost_label
    ,SUM(CASE WHEN item_description RLIKE '(^|\\s)(P?roperies|lassification|apacity|C):' THEN 1 ELSE 0 END)  AS other_broken_labels
    ,SUM(CASE WHEN item_description RLIKE '\\bCost:' THEN 1 ELSE 0 END)                 AS good_cost_label
FROM items_desc_proposed

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - Broken labels 301 → 0 (Cost 159, others 142), and all 159 "Cost:" labels now parse, which DND-9 price option 1b/1c needs. Lowercase openings 209 → 57; the 57 left lost a whole word ("shield is made" was "A shield is made") and are left as-is rather than guessed

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 04: First-Word Repairs
-- MAGIC Every distinct repair, most used first. Wrong-looking rows here are the ones to reject or hand-fix.

-- COMMAND ----------
SELECT
     first_word
    ,repaired_word
    ,COUNT(*)                                       AS descriptions
    ,MAX(freq)                                      AS vocab_freq
FROM desc_first_word_fix
GROUP BY
     first_word
    ,repaired_word
ORDER BY
     descriptions DESC
    ,first_word
LIMIT 60

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - 152 openings repaired, all reading right on review except 1 known miss: "s this goblin snort?" → "As" should be "Is" (Pile of Unidentifiable Slime). "n" is pinned to "An" (13 descriptions, all "An Ioun stone" / "An arcane focus" style); vocabulary alone picked "On"

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 05: What's Left
-- MAGIC Rough size of the damage the proposal doesn't touch: words of 3+ letters in the proposed text that appear only once in the whole vocabulary, but become a common word (freq >= 10) with one letter or `th`/`ti` put back in front.

-- COMMAND ----------
SELECT
     COUNT(*)                                       AS suspect_words
    ,COUNT(DISTINCT _w.item_id)                     AS items_affected
    ,CONCAT_WS(' | ', SLICE(COLLECT_SET(_w.word || ' → ' || _c.fixed), 1, 15))  AS examples
FROM (
    SELECT
         item_id
        ,EXPLODE(SPLIT(LOWER(item_description), '[^a-z]+'))  AS word
    FROM items_desc_proposed
    WHERE
        item_description IS NOT NULL
) _w
INNER JOIN desc_vocab _v
    ON  _v.word = _w.word
INNER JOIN (
    SELECT
         _v1.word
        ,MAX_BY(_p.prefix || _v1.word, _v2.freq)    AS fixed
    FROM desc_vocab _v1
    CROSS JOIN (
        SELECT
             EXPLODE(ARRAY('a','b','c','d','e','f','g','h','i','j','k','l','m','n','o','p','q','r','s','t','u','v','w','x','y','z','th','ti'))  AS prefix
    ) _p
    INNER JOIN desc_vocab _v2
        ON  _v2.word = _p.prefix || _v1.word
    WHERE
        _v1.freq = 1
    AND LENGTH(_v1.word) >= 3
    AND _v2.freq >= 10
    GROUP BY
         _v1.word
) _c
    ON  _c.word = _w.word

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: INFO - Not fixed, by design: at least 46 broken mid-text words in 38 items (nowledge, ilver, trength, rom…). This is a LOWER bound: it only counts broken forms that appear exactly once; repeated ones ("earing" for "wearing") are invisible to it. The overnight count of 262 damaged descriptions is the better size estimate. Only re-sourcing the text fixes these

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Options for Paul (not applied)
-- MAGIC 1. **Re-source the descriptions** (best): re-export the text from wherever the CSVs came from, without the PDF line-wrap step. Fixes every word
-- MAGIC 2. **Apply this cleanup in 03** (labels + first word), and accept the mid-text damage TC05 measures
-- MAGIC 3. **Labels only:** the deterministic part, zero risk of a wrong guess. Enough for `Cost:` parsing (DND-9 price option 1b/1c)
