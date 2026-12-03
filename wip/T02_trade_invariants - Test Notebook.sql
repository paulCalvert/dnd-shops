-- Databricks notebook source
-- MAGIC %md
-- MAGIC # trade invariants - Test Notebook
-- MAGIC DND-5 / DND-6. Whatever happens in the market, these must hold:
-- MAGIC units are never created or destroyed, every adventurer's gold and bag reconcile to the ledger, and shop gold reconciles to its trades.
-- MAGIC No original/proposed pair here: the "original" is the seed state from `11_wip_setup`.

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Seed State (Temp View)

-- COMMAND ----------
CREATE OR REPLACE TEMP VIEW seed_balances AS
SELECT
     'ADVENTURER'                               AS party_kind
    ,c.character_id                             AS party_id
    ,CAST(COALESCE(SUM(cm.amount), 200) AS DECIMAL(14,2))  AS gold
FROM workspace.default.characters c
LEFT JOIN workspace.default.character_money cm
    ON  cm.character_id = c.character_id
    AND cm.currency_id = 4
WHERE
    c.character_type_id = 1
AND c.character_name <> 'The Curator'
GROUP BY
     c.character_id

UNION ALL

SELECT * FROM VALUES
     ('ADVENTURER', 101, 450.00)
    ,('ADVENTURER', 102, 700.00)
    ,('ADVENTURER', 103, 1200.00)
    ,('SHOP',       3,   20235.00)
    ,('SHOP',       11,  15000.00)
    ,('SHOP',       12,  8000.00)
    ,('SHOP',       13,  60000.00)
AS t(party_kind, party_id, gold)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Plan
-- MAGIC ### Test Case 01: Unit Conservation (74,997 units, unique ids)
-- MAGIC ### Test Case 02: Adventurer Gold Reconciles to Ledger
-- MAGIC ### Test Case 03: Shop Gold Reconciles to Ledger
-- MAGIC ### Test Case 04: Adventurer Bags Reconcile to Ledger
-- MAGIC ### Test Case 05: No Negative Shop Tills

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 01: Unit Conservation

-- COMMAND ----------
SELECT
     COUNT(*)                                                    AS units
    ,COUNT(DISTINCT holding_id)                                  AS distinct_ids
    ,(SELECT COUNT(*) FROM workspace.default.inventory)           AS original_inventory_rows
    ,SUM(CASE WHEN owner_kind = 'WAREHOUSE' THEN 1 ELSE 0 END)   AS warehouse
    ,SUM(CASE WHEN owner_kind = 'SHOP' THEN 1 ELSE 0 END)        AS shelves
    ,SUM(CASE WHEN owner_kind = 'ADVENTURER' THEN 1 ELSE 0 END)  AS adventurers
    ,SUM(CASE WHEN owner_kind = 'NPC' THEN 1 ELSE 0 END)         AS npc
FROM workspace.dnd_shops_wip.holdings

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS
-- MAGIC ### 74,997 units, 74,997 distinct ids, same as default.inventory. Warehouse 74,692 / shelves 87 / adventurers 1 / NPC 217

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 02: Adventurer Gold Reconciles to Ledger
-- MAGIC `seed gold + SUM(ledger.gold_delta)` should equal `adventurers.gold`. Expect 0 rows with a difference.

-- COMMAND ----------
WITH _ledger AS (
    SELECT
         adventurer_id
        ,SUM(gold_delta)        AS ledger_delta
    FROM workspace.dnd_shops_wip.ledger
    WHERE
        txn_type IN ('BUY', 'SELL')
    GROUP BY
         adventurer_id
)

SELECT
     a.adventurer_id
    ,a.adventurer_name
    ,_sg.gold                                       AS seed_gold
    ,COALESCE(_l.ledger_delta, 0)                   AS ledger_delta
    ,a.gold                                         AS current_gold
    ,a.gold - _sg.gold - COALESCE(_l.ledger_delta, 0)  AS difference
FROM workspace.dnd_shops_wip.adventurers a
INNER JOIN seed_balances _sg
    ON  _sg.party_kind = 'ADVENTURER'
    AND _sg.party_id = a.adventurer_id
LEFT JOIN _ledger _l
    ON  _l.adventurer_id = a.adventurer_id
ORDER BY
     ABS(a.gold - _sg.gold - COALESCE(_l.ledger_delta, 0)) DESC
    ,a.adventurer_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS
-- MAGIC ### All 8 adventurers reconcile to 0.00 (Pip: 450.00 − 60.13 = 389.87). Nytalion starts at 195, not 200: 07_buy_item already charged him 5 gp for the piton

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 03: Shop Gold Reconciles to Ledger
-- MAGIC Shop takes in what adventurers and NPCs pay, and pays out what it buys. `BUY`/`SELL` rows carry the adventurer's side, so the shop's side is the negative. `NPC_BUY` gold_delta is money in, `NPC_SELL` is money out.

-- COMMAND ----------
WITH _ledger AS (
    SELECT
         shop_id
        ,SUM(CASE
            WHEN txn_type IN ('BUY', 'SELL') THEN -gold_delta
            WHEN txn_type = 'NPC_BUY'       THEN gold_delta
            WHEN txn_type = 'NPC_SELL'      THEN -gold_delta
            ELSE 0
         END)                   AS ledger_delta
    FROM workspace.dnd_shops_wip.ledger
    GROUP BY
         shop_id
)

SELECT
     s.shop_id
    ,s.shop_name
    ,_sg.gold                                          AS seed_gold
    ,COALESCE(_l.ledger_delta, 0)                      AS ledger_delta
    ,s.gold                                            AS current_gold
    ,s.gold - _sg.gold - COALESCE(_l.ledger_delta, 0)  AS difference
FROM workspace.dnd_shops_wip.shops s
INNER JOIN seed_balances _sg
    ON  _sg.party_kind = 'SHOP'
    AND _sg.party_id = s.shop_id
LEFT JOIN _ledger _l
    ON  _l.shop_id = s.shop_id
ORDER BY
     s.shop_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS
-- MAGIC ### All 4 shops reconcile to 0.00. Check: Starfall Curios grew 60,000 → 1,518,805 gp from NPC buys at the Legendary ceiling; NPC money comes from outside the kingdom, so shop gold inflates

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 04: Adventurer Bags Reconcile to Ledger
-- MAGIC Units held = seed units (Nytalion's piton from 07) + buys − sells. Expect 0 rows with a difference.

-- COMMAND ----------
WITH _held AS (
    SELECT
         owner_id               AS adventurer_id
        ,item_id
        ,COUNT(*)               AS held
    FROM workspace.dnd_shops_wip.holdings
    WHERE
        owner_kind = 'ADVENTURER'
    GROUP BY
         owner_id
        ,item_id
)
,_seed AS (
    SELECT
         character_id           AS adventurer_id
        ,item_id
        ,COUNT(*)               AS seeded
    FROM workspace.default.inventory
    WHERE
        character_id NOT IN (2, 3)
    GROUP BY
         character_id
        ,item_id
)
,_traded AS (
    SELECT
         adventurer_id
        ,item_id
        ,SUM(CASE WHEN txn_type = 'BUY' THEN qty ELSE -qty END)  AS net_traded
    FROM workspace.dnd_shops_wip.ledger
    WHERE
        txn_type IN ('BUY', 'SELL')
    GROUP BY
         adventurer_id
        ,item_id
)
,_keys AS (
    SELECT adventurer_id, item_id FROM _held

    UNION

    SELECT adventurer_id, item_id FROM _seed

    UNION

    SELECT adventurer_id, item_id FROM _traded
)

SELECT
     _k.adventurer_id
    ,_k.item_id
    ,COALESCE(_s.seeded, 0)                                                 AS seeded
    ,COALESCE(_t.net_traded, 0)                                             AS net_traded
    ,COALESCE(_h.held, 0)                                                   AS held
    ,COALESCE(_h.held, 0) - COALESCE(_s.seeded, 0) - COALESCE(_t.net_traded, 0)  AS difference
FROM _keys _k
LEFT JOIN _held _h
    ON  _h.adventurer_id = _k.adventurer_id
    AND _h.item_id = _k.item_id
LEFT JOIN _seed _s
    ON  _s.adventurer_id = _k.adventurer_id
    AND _s.item_id = _k.item_id
LEFT JOIN _traded _t
    ON  _t.adventurer_id = _k.adventurer_id
    AND _t.item_id = _k.item_id
ORDER BY
     ABS(COALESCE(_h.held, 0) - COALESCE(_s.seeded, 0) - COALESCE(_t.net_traded, 0)) DESC
    ,_k.adventurer_id
    ,_k.item_id

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS
-- MAGIC ### Every bag matches seed + buys − sells (Nytalion's piton, Pip's net 0 clothes)

-- COMMAND ----------
-- MAGIC %md
-- MAGIC # Test Case 05: No Negative Shop Tills

-- COMMAND ----------
SELECT
     shop_name
    ,gold
FROM workspace.dnd_shops_wip.shops
WHERE
    gold < 0

-- COMMAND ----------
-- MAGIC %md
-- MAGIC ## Test Status: PASS
-- MAGIC ### No shop has negative gold
