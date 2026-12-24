# Databricks notebook source
# MAGIC %md
# MAGIC # 11 · WIP setup: the kingdom economy schema
# MAGIC Builds `workspace.dnd_shops_wip` from the original tables in `workspace.default` (read only).
# MAGIC
# MAGIC | Table | What it holds |
# MAGIC |---|---|
# MAGIC | `kingdom_items` | Priced catalog (532 of 746 items have a price), with type, rarity and baseline supply |
# MAGIC | `market_config` | Pricing knobs per rarity: elasticity, price floor and ceiling |
# MAGIC | `holdings` | One row per physical unit (carried over from `default.inventory`, same ids). Owner is the warehouse, a shop, or an adventurer |
# MAGIC | `shops` | Shopkeepers, specialties, shelf slots, markup and buy-back rate, gold |
# MAGIC | `parties`, `adventurers` | Who can log in and trade |
# MAGIC | `ledger` | Every buy, sell, restock and return, with price before and after |
# MAGIC | `kingdom_events`, `sim_clock` | Demand shocks and the current simulated day |
# MAGIC
# MAGIC Kingdom-owned = warehouse + shop shelves. A unit an adventurer buys leaves the kingdom; a unit they sell comes back.

# COMMAND ----------
dbutils.widgets.dropdown("reset", "false", ["false", "true"])
RESET = dbutils.widgets.get("reset") == "true"

# DND-9: "wip" = build the kingdom from the fixed 03's output (workspace.dnd_shops_wip.items, 1c-A prices)
# instead of default.items. The items table survives reset in that mode.
dbutils.widgets.dropdown("items_source", "default", ["default", "wip"])
ITEMS_SOURCE = dbutils.widgets.get("items_source")

SRC = "workspace.default"
WIP = "workspace.dnd_shops_wip"
ITEMS = f"{WIP}.items" if ITEMS_SOURCE == "wip" else f"{SRC}.items"
# Written next to the items table by 03 (dedupe_items=yes): duplicate/fragment rows → canonical item
ALIASES = ITEMS.rsplit(".", 1)[0] + ".item_aliases"

WAREHOUSE_CHAR_ID = 2   # DnD_Warehouse in default.characters
COPPER_SCARAB_ID  = 3   # The Copper Scarab, Paul's original shop

# Seed copies per rarity from 04_populate_inventory: this is the "normal" supply each price is measured against
BASELINE_COPIES = {1: 225, 2: 150, 3: 100, 4: 25, 5: 1}

# COMMAND ----------
existing = [r.tableName for r in spark.sql(f"SHOW TABLES IN {WIP}").collect() if not r.isTemporary]
if existing and not RESET:
    dbutils.notebook.exit(f"skipped: {len(existing)} tables already in {WIP} (run with reset=true to rebuild)")

if ITEMS_SOURCE == "wip" and "items" not in existing:
    raise ValueError(f"items_source=wip but {WIP}.items doesn't exist: run the fixed 03 first")
if existing:
    # Keep the fixed 03's output (items, item_aliases), its SRD staging, and backups/snapshots; rebuild everything else.
    # 2026-12-23: wip mode used to keep only "items" (so a reset dropped item_aliases + the bak_* backups, restored via
    # UNDROP), and default mode dropped the whole schema. Both modes now drop only tables they rebuild or scratch.
    KEEP_TABLES = {"items", "item_aliases", "item_descriptions_srd"}
    KEEP_PREFIXES = ("bak_", "items_pre_")
    # Model tables 11-18 + tower_sync rebuild, and scratch from test runs / 10's sandbox: safe to drop
    MODEL_TABLES = {"adventurers", "currency", "holdings", "item_rarity", "item_subtype", "item_type", "kingdom_events",
                    "kingdom_items", "ledger", "market_config", "market_prices", "parties", "party_shops", "price_history",
                    "shops", "sim_clock", "sync_runs", "trade_requests", "_checkout_batch"}
    # 2026-12-23 draft: + exam practice scratch (PE pe_holdings, PA pa_bronze_trades). Not pb_: pipeline-owned tables go
    # when the pipeline is deleted, so 11 still refuses on those (delete pb_price_history in the UI first)
    SCRATCH_PREFIXES = ("t_", "t11", "sim_", "_pull_", "pe_", "pa_")
    to_drop = [t for t in existing if t not in KEEP_TABLES and not t.startswith(KEEP_PREFIXES)]
    unknown = [t for t in to_drop if t not in MODEL_TABLES and not t.startswith(SCRATCH_PREFIXES)]
    if unknown:   # refuse instead of silently dropping something nobody listed (backups, staging, a new table)
        raise ValueError(f"reset would drop tables it doesn't rebuild: {unknown}. Add them to KEEP_TABLES or MODEL_TABLES first")
    for t in to_drop:
        spark.sql(f"DROP TABLE {WIP}.{t}")
    print(f"dropped {len(to_drop)}: {sorted(to_drop)}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {WIP} COMMENT 'DnD Shops WIP: kingdom economy build. Source data read from workspace.default.'")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Reference tables (straight copies)

# COMMAND ----------
for t in ["item_rarity", "item_type", "item_subtype", "currency"]:
    spark.sql(f"CREATE OR REPLACE TABLE {WIP}.{t} AS SELECT * FROM {SRC}.{t}")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Kingdom catalog
# MAGIC Items without a price (and so without a rarity) were never stocked by 04, so they stay out of the economy.

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW _kingdom_items_stage AS
WITH _first_subtype AS (
    SELECT
         i.item_id
        ,CAST(TRIM(SPLIT(i.item_subtype_id, ',')[0]) AS INT)  AS item_subtype_id
    FROM {ITEMS} i
)

SELECT
     i.item_id
    ,i.item_name
    ,NULLIF(TRIM(i.item_description), '')                   AS item_description
    ,t.item_type_id
    ,t.item_type_name
    ,s.item_subtype_name
    ,i.item_rarity_id                                       AS rarity_id
    ,r.item_rarity_name                                     AS rarity_name
    ,CAST(i.item_min_price AS DECIMAL(14,2))                AS base_price
    ,i.item_damage
    ,i.item_ac
FROM {ITEMS} i
INNER JOIN _first_subtype _fs
    ON  _fs.item_id = i.item_id
LEFT JOIN {SRC}.item_subtype s
    ON  s.item_subtype_id = _fs.item_subtype_id
LEFT JOIN {SRC}.item_type t
    ON  t.item_type_id = s.item_type_id
INNER JOIN {SRC}.item_rarity r
    ON  r.item_rarity_id = i.item_rarity_id
WHERE
    i.item_min_price IS NOT NULL
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Market config
# MAGIC `price = base × clamp((kingdom_qty / baseline_qty) ^ -elasticity, floor, ceiling) × event multiplier`
# MAGIC
# MAGIC Rarer items get a higher ceiling: a kingdom with its only Vorpal Sword gone should feel it.

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {WIP}.market_config AS
SELECT * FROM VALUES
     (1, 'Common',    1.00, 0.50, 3.00)
    ,(2, 'Uncommon',  1.00, 0.50, 3.00)
    ,(3, 'Rare',      1.00, 0.60, 4.00)
    ,(4, 'Very Rare', 1.00, 0.70, 5.00)
    ,(5, 'Legendary', 1.00, 0.80, 6.00)
AS t(rarity_id, rarity_name, elasticity, floor_mult, ceiling_mult)
""")

baseline_rows = ", ".join(f"({k}, {v})" for k, v in BASELINE_COPIES.items())
spark.sql(f"""
CREATE OR REPLACE TABLE {WIP}.kingdom_items AS
SELECT
     _ki.*
    ,_b.baseline_qty
FROM _kingdom_items_stage _ki
INNER JOIN (SELECT * FROM VALUES {baseline_rows} AS b(rarity_id, baseline_qty)) _b
    ON  _b.rarity_id = _ki.rarity_id
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Shops
# MAGIC The Copper Scarab keeps Paul's slot counts from `10_run_simulation`. Three new shops give the kingdom some variety.

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {WIP}.shops AS
SELECT
     shop_id
    ,shop_name
    ,shopkeeper_name
    ,shopkeeper_blurb
    ,district
    ,specialty_type_ids
    ,CAST(specialty_weight AS DOUBLE)      AS specialty_weight
    ,slots
    ,units_per_slot
    ,CAST(markup AS DECIMAL(5,3))          AS markup
    ,CAST(buy_rate AS DECIMAL(5,3))        AS buy_rate
    ,CAST(gold AS DECIMAL(14,2))           AS gold
FROM VALUES
     ({COPPER_SCARAB_ID}, 'The Copper Scarab', 'Odile Tenpenny', 'Sells a bit of everything and remembers every face. Fair, if you are.', 'Market Square'
        ,ARRAY(5), 2.0, MAP(1, 8, 2, 3, 3, 2, 4, 0, 5, 0), MAP(1, 3, 2, 2, 3, 1, 4, 1, 5, 1), 0.10, 0.50, 20235)
    ,(11, 'Ironvein Armory', 'Brask Ironvein', 'A dwarf smith who tests every blade on a ham before selling it.', 'Forge Row'
        ,ARRAY(2, 3), 6.0, MAP(1, 6, 2, 3, 3, 2, 4, 1, 5, 0), MAP(1, 2, 2, 1, 3, 1, 4, 1, 5, 1), 0.15, 0.55, 15000)
    ,(12, 'The Bubbling Cauldron', 'Widow Hesk', 'Her potions work. Mostly. Do not ask about the jars on the top shelf.', 'Lantern Alley'
        ,ARRAY(1), 8.0, MAP(1, 6, 2, 4, 3, 2, 4, 0, 5, 0), MAP(1, 3, 2, 2, 3, 1, 4, 1, 5, 1), 0.20, 0.45, 8000)
    ,(13, 'Starfall Curios', 'Ilyra Moonwhisper', 'An elf who prices by how loudly an item hums. Buys anything with a story.', 'Old Observatory'
        ,ARRAY(4, 6), 6.0, MAP(1, 2, 2, 4, 3, 4, 4, 2, 5, 1), MAP(1, 1, 2, 1, 3, 1, 4, 1, 5, 1), 0.25, 0.60, 60000)
AS t(shop_id, shop_name, shopkeeper_name, shopkeeper_blurb, district, specialty_type_ids, specialty_weight, slots, units_per_slot, markup, buy_rate, gold)
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Parties and adventurers
# MAGIC Paul's Thedas Campaign characters keep their `character_id` and gold from `default.character_money` (200 gp if they had no row).
# MAGIC The Lantern Guild is a demo party for testing. Passcodes are a demo convenience for the private web page, not real auth.

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {WIP}.parties AS
SELECT * FROM VALUES
     (1, 'Thedas Campaign', 'PaulC')
    ,(2, 'The Lantern Guild', 'PaulC')
AS t(party_id, party_name, user_name)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {WIP}.adventurers AS
WITH _gold AS (
    SELECT
         character_id
        ,SUM(amount)                AS gold
    FROM {SRC}.character_money
    WHERE
        currency_id = 4
    GROUP BY
         character_id
)

SELECT
     c.character_id                                     AS adventurer_id
    ,c.character_name                                   AS adventurer_name
    ,1                                                  AS party_id
    ,CAST(NULL AS STRING)                               AS class_name
    ,CAST(NULL AS INT)                                  AS level
    ,CAST(COALESCE(_g.gold, 200) AS DECIMAL(14,2))      AS gold
    ,'1234'                                             AS passcode
    ,c.character_id                                     AS source_character_id
FROM {SRC}.characters c
LEFT JOIN _gold _g
    ON  _g.character_id = c.character_id
WHERE
    c.character_type_id = 1
AND c.character_name <> 'The Curator'

UNION ALL

SELECT
     adventurer_id
    ,adventurer_name
    ,2
    ,class_name
    ,level
    ,CAST(gold AS DECIMAL(14,2))
    ,'1234'
    ,CAST(NULL AS INT)
FROM VALUES
     (101, 'Pip Thistledown', 'Rogue',   3, 450)
    ,(102, 'Sister Maren',    'Cleric',  4, 700)
    ,(103, 'Korrin Ashfall',  'Fighter', 5, 1200)
AS t(adventurer_id, adventurer_name, class_name, level, gold)
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Holdings
# MAGIC Carried over from `default.inventory`, keeping `inventory_id` as `holding_id` so every unit can be traced back.
# MAGIC Only priced items come across (unpriced items were never stocked anyway).
# MAGIC
# MAGIC **Duplicate items (2026-12-23).** If 03 wrote `item_aliases`, a unit of an alias item:
# MAGIC - owned by an adventurer or a shop → moves to the canonical item (same holding_id; it's the same thing they already had)
# MAGIC - in the warehouse, or with no canonical item → dropped. Warehouse stock of a duplicate was seeded on top of the canonical item's own stock, so keeping it would double the supply
# MAGIC
# MAGIC No `item_aliases` table → same as before.

# COMMAND ----------
if spark.catalog.tableExists(ALIASES):
    spark.sql(f"CREATE OR REPLACE TEMP VIEW _item_aliases AS SELECT item_id, canonical_item_id FROM {ALIASES}")
else:
    spark.sql("CREATE OR REPLACE TEMP VIEW _item_aliases AS SELECT CAST(NULL AS INT) AS item_id, CAST(NULL AS INT) AS canonical_item_id WHERE 1 = 0")

spark.sql(f"""
CREATE OR REPLACE TEMP VIEW _inventory_mapped AS
SELECT
     inv.*
    ,CASE
        WHEN _a.item_id IS NULL THEN inv.item_id
        WHEN inv.character_id <> {WAREHOUSE_CHAR_ID} THEN _a.canonical_item_id   -- NULL canonical → dropped below
     END                                                AS mapped_item_id
    ,_a.item_id IS NOT NULL                             AS is_remapped
FROM {SRC}.inventory inv
LEFT JOIN _item_aliases _a
    ON  _a.item_id = inv.item_id
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {WIP}.holdings AS
SELECT
     inv.inventory_id                                   AS holding_id
    ,inv.mapped_item_id                                 AS item_id
    ,CASE
        WHEN inv.character_id = {WAREHOUSE_CHAR_ID} THEN 'WAREHOUSE'
        WHEN inv.character_id = {COPPER_SCARAB_ID}  THEN 'SHOP'
        ELSE 'ADVENTURER'
     END                                                AS owner_kind
    ,CASE
        WHEN inv.character_id = {WAREHOUSE_CHAR_ID} THEN 0
        ELSE inv.character_id
     END                                                AS owner_id
    ,COALESCE(inv.inventory_added_date, CURRENT_TIMESTAMP())  AS acquired_at
FROM _inventory_mapped inv
INNER JOIN {WIP}.kingdom_items _ki
    ON  _ki.item_id = inv.mapped_item_id
""")

# DND-9: items priced for the first time by the fix (~81, mostly wondrous items) have no units in
# default.inventory. Stock each with its rarity's baseline copies in the warehouse, so it doesn't sit
# at the price ceiling forever. New holding_ids start above the carried-over inventory_ids.
if ITEMS_SOURCE == "wip":
    spark.sql(f"""
    INSERT INTO {WIP}.holdings
    SELECT
         _mx.max_id + ROW_NUMBER() OVER (ORDER BY _ki.item_id, _n.copy_no)   AS holding_id
        ,_ki.item_id
        ,'WAREHOUSE'                                                         AS owner_kind
        ,0                                                                   AS owner_id
        ,CURRENT_TIMESTAMP()                                                 AS acquired_at
    FROM {WIP}.kingdom_items _ki
    LEFT ANTI JOIN (
        -- units moved over from an alias don't count: a canonical item with only those still gets its warehouse stock
        SELECT item_id FROM {WIP}.holdings
        WHERE holding_id NOT IN (SELECT inventory_id FROM _inventory_mapped WHERE is_remapped)
    ) _h
        ON  _h.item_id = _ki.item_id
    CROSS JOIN (SELECT COALESCE(MAX(holding_id), 0) AS max_id FROM {WIP}.holdings) _mx
    INNER JOIN (SELECT EXPLODE(SEQUENCE(1, {max(BASELINE_COPIES.values())})) AS copy_no) _n
        ON  _n.copy_no <= _ki.baseline_qty
    """)

# Carry over what Paul already bought in 07_buy_item, so Nytalion keeps the piton
spark.sql(f"""
CREATE OR REPLACE TABLE {WIP}.ledger (
     txn_id          BIGINT GENERATED ALWAYS AS IDENTITY
    ,txn_ts          TIMESTAMP
    ,sim_day         INT
    ,txn_type        STRING
    ,adventurer_id   INT
    ,shop_id         INT
    ,item_id         INT
    ,holding_id      BIGINT
    ,qty             INT
    ,unit_price      DECIMAL(14,2)
    ,gold_delta      DECIMAL(14,2)
    ,price_before    DECIMAL(14,2)
    ,price_after     DECIMAL(14,2)
    ,source          STRING
    ,note            STRING
)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {WIP}.kingdom_events (
     event_id        INT
    ,event_name      STRING
    ,event_blurb     STRING
    ,item_type_id    INT
    ,demand_mult     DECIMAL(5,2)
    ,start_day       INT
    ,end_day         INT
)
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {WIP}.sim_clock AS
SELECT 1 AS sim_day, CURRENT_TIMESTAMP() AS updated_at
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Summary

# COMMAND ----------
summary = spark.sql(f"""
SELECT
     owner_kind
    ,COUNT(*)                   AS units
    ,COUNT(DISTINCT item_id)    AS items
FROM {WIP}.holdings
GROUP BY
     owner_kind
ORDER BY
     owner_kind
""")
display(summary)

counts = {r.owner_kind: r.units for r in summary.collect()}
n_items = spark.table(f"{WIP}.kingdom_items").count()
dbutils.notebook.exit(f"kingdom_items={n_items} holdings={counts}")
