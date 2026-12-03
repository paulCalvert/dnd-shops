-- Databricks notebook source
-- MAGIC %md
-- MAGIC # gold + kingdom_events - Test Notebook
-- MAGIC Regression guard for two invariants T01–T03 don't cover:
-- MAGIC - **No trade ever pushes an adventurer's gold negative**, now or at any point in the ledger history (`buy_item` checks gold before writing; this proves it held).
-- MAGIC   Seeded debt is allowed only when it's on the deliberate-debt list below (Paul, 2026-11-24: Zem Urzug's −60 gp is intentional), and a trade may never make that debt deeper
-- MAGIC - **Kingdom events stay bounded:** one event at a time, 3–6 days long, multipliers from the event deck (0.7–1.8), and the `event_mult` priced into history matches the active event
-- MAGIC
-- MAGIC Read only over `workspace.dnd_shops_wip`. No original vs proposed: these are invariants on the current engine (`econ_lib`).

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Data (Temp View)

-- COMMAND ----------
-- Adventurer gold walked forward through the ledger: opening = gold now minus every ledger delta, then a running balance per row
CREATE OR REPLACE TEMP VIEW adventurer_gold_path AS
SELECT
     _a.adventurer_id
    ,_a.adventurer_name
    ,CAST(_a.gold AS DECIMAL(14,2))                                                         AS gold_now
    ,CAST(_a.gold AS DECIMAL(14,2))
        - SUM(COALESCE(_l.gold_delta, 0)) OVER (PARTITION BY _a.adventurer_id)              AS opening_gold
    ,_l.txn_id
    ,_l.sim_day
    ,_l.txn_type
    ,CAST(_a.gold AS DECIMAL(14,2))
        - SUM(COALESCE(_l.gold_delta, 0)) OVER (PARTITION BY _a.adventurer_id)
        + SUM(COALESCE(_l.gold_delta, 0)) OVER (PARTITION BY _a.adventurer_id ORDER BY _l.txn_id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
                                                                                            AS running_gold
FROM workspace.dnd_shops_wip.adventurers _a
LEFT JOIN workspace.dnd_shops_wip.ledger _l
    ON  _l.adventurer_id = _a.adventurer_id
    AND _l.txn_type IN ('BUY', 'SELL')

-- COMMAND ----------
-- Every sim day with the events active on it
CREATE OR REPLACE TEMP VIEW event_days AS
SELECT
     _d.sim_day
    ,_e.event_id
    ,_e.event_name
    ,_e.item_type_id
    ,CAST(_e.demand_mult AS DOUBLE)                 AS demand_mult
FROM (
    SELECT DISTINCT
         sim_day
    FROM workspace.dnd_shops_wip.price_history
) _d
LEFT JOIN workspace.dnd_shops_wip.kingdom_events _e
    ON  _d.sim_day BETWEEN _e.start_day AND _e.end_day

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Plan
-- MAGIC ### Test Case 01: No Negative Adventurer Gold Now (except deliberate seeded debt)
-- MAGIC ### Test Case 02: No Trade Takes Gold Below min(seed, 0) at Any Point in the Ledger
-- MAGIC ### Test Case 03: One Event at a Time
-- MAGIC ### Test Case 04: Event Shape (length, multiplier, item type)
-- MAGIC ### Test Case 05: Priced event_mult Matches the Active Event

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 01: No Negative Adventurer Gold Now (except deliberate seeded debt)
-- MAGIC Deliberate-debt list: adventurer + the seeded amount Paul set. FAIL if anyone else is negative, or if a listed debt is deeper than its seed.
-- MAGIC The listed row is also checked against the source seed (`default.character_money`), so a changed or removed seed shows up here instead of passing silently.

-- COMMAND ----------
WITH _deliberate_debt AS (
    -- Paul, 2026-11-24: Zem Urzug starts in debt on purpose (02b_seed_character_money row (5, 4, -60))
    SELECT * FROM VALUES
         (5, 'Zem Urzug', CAST(-60.00 AS DECIMAL(14,2)))
    AS t(adventurer_id, adventurer_name, seeded_gold)
)
,_seed AS (
    SELECT
         character_id                                           AS adventurer_id
        ,CAST(SUM(amount) AS DECIMAL(14,2))                     AS source_gold
    FROM workspace.default.character_money
    WHERE
        currency_id = 4
    GROUP BY
         character_id
)

SELECT
     COUNT(*)                                                                                       AS adventurers
    ,SUM(CASE WHEN _a.gold < 0 AND _dd.adventurer_id IS NULL THEN 1 ELSE 0 END)                     AS unexpected_negative
    ,SUM(CASE WHEN _dd.adventurer_id IS NOT NULL AND _a.gold < _dd.seeded_gold THEN 1 ELSE 0 END)   AS debt_deeper_than_seed
    ,SUM(CASE WHEN _dd.adventurer_id IS NOT NULL AND COALESCE(_s.source_gold, 0) <> _dd.seeded_gold THEN 1 ELSE 0 END)  AS seed_changed
    ,MIN(_a.gold)                                                                                   AS lowest_gold
    ,CASE
        WHEN SUM(CASE WHEN _a.gold < 0 AND _dd.adventurer_id IS NULL THEN 1 ELSE 0 END) = 0
         AND SUM(CASE WHEN _dd.adventurer_id IS NOT NULL AND _a.gold < _dd.seeded_gold THEN 1 ELSE 0 END) = 0
         AND SUM(CASE WHEN _dd.adventurer_id IS NOT NULL AND COALESCE(_s.source_gold, 0) <> _dd.seeded_gold THEN 1 ELSE 0 END) = 0
        THEN 'PASS' ELSE 'FAIL'
     END                                                                                            AS result
FROM workspace.dnd_shops_wip.adventurers _a
LEFT JOIN _deliberate_debt _dd
    ON  _dd.adventurer_id = _a.adventurer_id
LEFT JOIN _seed _s
    ON  _s.adventurer_id = _a.adventurer_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS (2026-11-24, query run read-only on the SQL warehouse; notebook not re-run, job runs disabled by the Free Edition quota): 8 adventurers, 0 unexpected negative, 0 debts deeper than seed, 0 seed changes, lowest -60.00. Zem Urzug's −60 gp is deliberate seed data (Paul confirmed 2026-11-24), all other 7 adventurers are >= 0. Previous run (2026-11-23): FAIL on Zem only, under the old "nobody below 0" rule

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 02: No Trade Takes Gold Below min(seed, 0) at Any Point
-- MAGIC Floor = 0 for everyone who started at or above 0; a seeded debt (Zem) may stay but never get deeper

-- COMMAND ----------
SELECT
     adventurer_id
    ,adventurer_name
    ,COUNT(txn_id)                                              AS trades
    ,MAX(opening_gold)                                          AS opening_gold
    ,MIN(running_gold)                                          AS lowest_running_gold
    ,MAX(gold_now)                                              AS gold_now
    ,CASE WHEN COALESCE(MIN(running_gold), MAX(opening_gold)) >= LEAST(MAX(opening_gold), 0) THEN 'PASS' ELSE 'FAIL' END  AS result
FROM adventurer_gold_path
GROUP BY
     adventurer_id
    ,adventurer_name
ORDER BY
     adventurer_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: NOT YET RE-RUN under the min(seed, 0) floor (2026-11-24, job runs disabled). Expected PASS. Previous run: PASS except Zem's seed - No trade ever took anyone below zero. Pip Thistledown (4 trades) bottomed out at 339.76 gp; everyone else's running balance equals their seed. buy_item's gold check held

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 03: One Event at a Time
-- MAGIC `maybe_start_event` only rolls a new event when none is active, so no day should have two.

-- COMMAND ----------
SELECT
     COUNT(*)                                                   AS sim_days
    ,SUM(CASE WHEN active_events = 0 THEN 1 ELSE 0 END)         AS quiet_days
    ,SUM(CASE WHEN active_events = 1 THEN 1 ELSE 0 END)         AS event_days
    ,SUM(CASE WHEN active_events > 1 THEN 1 ELSE 0 END)         AS overlap_days
    ,CASE WHEN SUM(CASE WHEN active_events > 1 THEN 1 ELSE 0 END) = 0 THEN 'PASS' ELSE 'FAIL' END  AS result
FROM (
    SELECT
         sim_day
        ,COUNT(event_id)                                        AS active_events
    FROM event_days
    GROUP BY
         sim_day
) _d

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - 33 sim days: 19 quiet, 14 with one event, 0 with overlapping events

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 04: Event Shape
-- MAGIC Deck rules: 3–6 days, `end_day >= start_day`, multiplier one of 0.7 / 0.8 / 1.4 / 1.5 / 1.6 / 1.8, item type exists in the catalog.

-- COMMAND ----------
SELECT
     _e.event_id
    ,_e.event_name
    ,_e.start_day
    ,_e.end_day
    ,_e.end_day - _e.start_day + 1                              AS length_days
    ,_e.demand_mult
    ,_e.item_type_id
    ,CASE
        WHEN _e.end_day < _e.start_day THEN 'FAIL: ends before it starts'
        WHEN _e.end_day - _e.start_day + 1 NOT BETWEEN 3 AND 6 THEN 'FAIL: length'
        WHEN CAST(_e.demand_mult AS DOUBLE) NOT IN (0.7, 0.8, 1.4, 1.5, 1.6, 1.8) THEN 'FAIL: multiplier not in deck'
        WHEN _t.item_type_id IS NULL THEN 'FAIL: unknown item type'
        ELSE 'PASS'
     END                                                        AS result
FROM workspace.dnd_shops_wip.kingdom_events _e
LEFT JOIN (
    SELECT DISTINCT
         item_type_id
    FROM workspace.dnd_shops_wip.kingdom_items
) _t
    ON  _t.item_type_id = _e.item_type_id
ORDER BY
     _e.event_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - All 3 events fit the deck: 4–5 days long, multipliers 1.8 / 1.4 / 1.6, valid item types

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 05: Priced event_mult Matches the Active Event
-- MAGIC For every item on every day, `price_history.event_mult` should be the active event's multiplier for that item's type, else 1.0.

-- COMMAND ----------
SELECT
     COUNT(*)                                                                           AS item_days
    ,SUM(CASE WHEN _ed.event_id IS NOT NULL AND _ed.item_type_id = _ki.item_type_id THEN 1 ELSE 0 END)  AS item_days_under_event
    ,SUM(CASE WHEN ABS(CAST(_ph.event_mult AS DOUBLE)
                       - CASE WHEN _ed.item_type_id = _ki.item_type_id THEN _ed.demand_mult ELSE 1.0 END) > 0.0001
              THEN 1 ELSE 0 END)                                                        AS mismatches
    ,MIN(CAST(_ph.event_mult AS DOUBLE))                                                AS min_event_mult
    ,MAX(CAST(_ph.event_mult AS DOUBLE))                                                AS max_event_mult
    ,CASE
        WHEN SUM(CASE WHEN ABS(CAST(_ph.event_mult AS DOUBLE)
                       - CASE WHEN _ed.item_type_id = _ki.item_type_id THEN _ed.demand_mult ELSE 1.0 END) > 0.0001
                  THEN 1 ELSE 0 END) = 0 THEN 'PASS'
        ELSE 'FAIL'
     END                                                                                AS result
FROM workspace.dnd_shops_wip.price_history _ph
INNER JOIN workspace.dnd_shops_wip.kingdom_items _ki
    ON  _ki.item_id = _ph.item_id
LEFT JOIN event_days _ed
    ON  _ed.sim_day = _ph.sim_day

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS - 17,556 item-days checked, 396 under an event: 0 mismatches between the priced event_mult and the active event. Range 1.0–1.8
