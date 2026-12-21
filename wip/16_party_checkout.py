# Databricks notebook source
# MAGIC %md
# MAGIC # 16 · Party checkout: open the day's markets, one copy of each shop per party
# MAGIC Multiplayer v1 (design agreed with Paul 2026-11-23):
# MAGIC - At the daily sync, kingdom units are **checked out per party**: `party_id` = the party, `owner_kind/owner_id` = SHOP / shop_id
# MAGIC - A buy moves the unit to the adventurer; `party_id` stays the party
# MAGIC - At check-in (notebook 18) unsold units go back: `party_id` = NULL, WAREHOUSE / 0. Then prices are recalculated
# MAGIC - Prices are **fixed all day**: nothing reprices between checkout and check-in
# MAGIC - Every party's copy of a shop opens with that shop's **default till** (`shops.gold`), full reset every day (partial recovery = later iteration)
# MAGIC - No special rule for scarce items: all party shops draw from one warehouse at random, so a 1-unit Legendary lands in at most one party's shop. Odds decide
# MAGIC - Markets are closed during the sync, and the sync is safe to re-run
# MAGIC
# MAGIC Replaces: `econ_lib.restock()` (single kingdom, one copy of each shop) for the multiplayer path.
# MAGIC Same pick logic (weighted `POW(RAND(seed), 1/weight)` key, `ROW_NUMBER` per item to hand out units), with `party_id` added to the partition.
# MAGIC
# MAGIC Writes only to `workspace.dnd_shops_wip`.

# COMMAND ----------
dbutils.widgets.text("sim_day", "")
dbutils.widgets.text("seed", "")

WIP = "workspace.dnd_shops_wip"

# COMMAND ----------
# MAGIC %md
# MAGIC ## Schema changes (idempotent)
# MAGIC | Change | Why |
# MAGIC |---|---|
# MAGIC | `holdings.party_id` | The "adventure group" half of the owner. NULL = kingdom |
# MAGIC | `ledger.party_id` | Every trade and sync step is tagged with its party |
# MAGIC | `party_shops` | Per-party tills: one row per (day, party, shop). `opening_gold` is the default till, `gold` moves with trades |
# MAGIC | `sync_runs` | One row per (day, phase). `market_open` is the switch the trade path checks. Lets a re-run skip finished phases |

# COMMAND ----------
def _has_column(table, column):
    return column in [f.name for f in spark.table(f"{WIP}.{table}").schema.fields]

for _t in ["holdings", "ledger"]:
    if not _has_column(_t, "party_id"):
        spark.sql(f"ALTER TABLE {WIP}.{_t} ADD COLUMNS (party_id INT)")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {WIP}.party_shops (
     sim_day         INT
    ,party_id        INT
    ,shop_id         INT
    ,opening_gold    DECIMAL(14,2)
    ,gold            DECIMAL(14,2)
    ,opened_at       TIMESTAMP
)
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {WIP}.sync_runs (
     sim_day         INT
    ,phase           STRING      -- CHECKOUT | CHECKIN
    ,status          STRING      -- STARTED | DONE
    ,seed            BIGINT
    ,market_open     BOOLEAN
    ,started_at      TIMESTAMP
    ,finished_at     TIMESTAMP
    ,note            STRING
)
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Guards
# MAGIC - Day defaults to `sim_clock`
# MAGIC - CHECKOUT already DONE for the day → exit, nothing changes (re-run safe)
# MAGIC - Any unit still checked out to a party on a shelf → stop: yesterday's check-in hasn't run

# COMMAND ----------
import random

_w_day = dbutils.widgets.get("sim_day").strip()
_w_seed = dbutils.widgets.get("seed").strip()
SIM_DAY = int(_w_day) if _w_day else spark.table(f"{WIP}.sim_clock").first()["sim_day"]
SEED = int(_w_seed) if _w_seed else random.randint(1, 10**9)

done = spark.sql(f"""
SELECT COUNT(*) AS n
FROM {WIP}.sync_runs
WHERE
    sim_day = {SIM_DAY}
AND phase = 'CHECKOUT'
AND status = 'DONE'
""").first()["n"]
if done:
    dbutils.notebook.exit(f"skipped: day {SIM_DAY} checkout already done")

still_out = spark.sql(f"""
SELECT COUNT(*) AS n
FROM {WIP}.holdings
WHERE
    party_id IS NOT NULL
AND owner_kind = 'SHOP'
""").first()["n"]
if still_out:
    raise Exception(f"{still_out} units are still on party shelves. Run check-in (18) before day {SIM_DAY} checkout.")

# Single-kingdom shelves from the old restock() go back to the warehouse first
spark.sql(f"""
UPDATE {WIP}.holdings
SET  owner_kind = 'WAREHOUSE'
    ,owner_id   = 0
WHERE
    owner_kind = 'SHOP'
AND party_id IS NULL
""")

# Clear a half-finished run for this day (STARTED, never DONE) so the re-run starts clean
spark.sql(f"DELETE FROM {WIP}.party_shops WHERE sim_day = {SIM_DAY}")
spark.sql(f"DELETE FROM {WIP}.sync_runs WHERE sim_day = {SIM_DAY} AND phase = 'CHECKOUT'")
spark.sql(f"""
INSERT INTO {WIP}.sync_runs
VALUES ({SIM_DAY}, 'CHECKOUT', 'STARTED', {SEED}, FALSE, CURRENT_TIMESTAMP(), NULL, NULL)
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Pick items for every (party, shop, rarity) slot
# MAGIC Each party shop picks its items independently, weighted by warehouse stock and the shop's specialty.
# MAGIC Two party shops can pick the same item; the next step decides who actually gets units.

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TEMP VIEW _checkout_pick AS
WITH _wh AS (
    SELECT
         item_id
        ,COUNT(*)                       AS wh_units
    FROM {WIP}.holdings
    WHERE
        owner_kind = 'WAREHOUSE'
    GROUP BY
         item_id
)
,_slots AS (
    SELECT
         p.party_id
        ,s.shop_id
        ,_sl.rarity_id
        ,_sl.n_slots
        ,s.units_per_slot[_sl.rarity_id]  AS units_per_slot
        ,s.specialty_type_ids
        ,s.specialty_weight
    FROM {WIP}.shops s
    CROSS JOIN {WIP}.parties p
    LATERAL VIEW EXPLODE(s.slots) _sl AS rarity_id, n_slots
    WHERE
        _sl.n_slots > 0
)
,_candidates AS (
    SELECT
         _sl.party_id
        ,_sl.shop_id
        ,_sl.rarity_id
        ,_sl.n_slots
        ,_sl.units_per_slot
        ,_ki.item_id
        ,_wh.wh_units
        ,_wh.wh_units * CASE WHEN ARRAY_CONTAINS(_sl.specialty_type_ids, _ki.item_type_id) THEN _sl.specialty_weight ELSE 1.0 END  AS weight
    FROM _slots _sl
    INNER JOIN {WIP}.kingdom_items _ki
        ON  _ki.rarity_id = _sl.rarity_id
    INNER JOIN _wh
        ON  _wh.item_id = _ki.item_id
)
,_keyed AS (
    SELECT
         *
        ,POW(RAND({SEED}), 1.0 / weight)  AS pick_key
    FROM _candidates
)

SELECT
     party_id
    ,shop_id
    ,rarity_id
    ,item_id
    ,LEAST(units_per_slot, wh_units)    AS units_wanted
    ,pick_key
FROM _keyed
QUALIFY ROW_NUMBER() OVER (PARTITION BY party_id, shop_id, rarity_id ORDER BY pick_key DESC) <= n_slots
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Hand out units
# MAGIC Every requested unit gets a sequence number per item, ordered by the pick key (random). Warehouse units are numbered the same way.
# MAGIC Request N gets unit N, so an item never hands out more units than the warehouse has, and no unit goes to two parties.
# MAGIC A 1-unit Legendary picked by three party shops goes to whichever drew the highest key.

# COMMAND ----------
spark.sql(f"""
CREATE OR REPLACE TABLE {WIP}._checkout_batch AS
WITH _requests AS (
    SELECT
         _cp.party_id
        ,_cp.shop_id
        ,_cp.item_id
        ,ROW_NUMBER() OVER (PARTITION BY _cp.item_id ORDER BY _cp.pick_key DESC, _cp.party_id, _cp.shop_id, _u.u)  AS unit_seq
    FROM _checkout_pick _cp
    LATERAL VIEW EXPLODE(SEQUENCE(1, _cp.units_wanted)) _u AS u
)
,_units AS (
    SELECT
         holding_id
        ,item_id
        ,ROW_NUMBER() OVER (PARTITION BY item_id ORDER BY holding_id)  AS unit_seq
    FROM {WIP}.holdings
    WHERE
        owner_kind = 'WAREHOUSE'
)

SELECT
     _u.holding_id
    ,_r.party_id
    ,_r.shop_id
    ,_r.item_id
FROM _requests _r
INNER JOIN _units _u
    ON  _u.item_id = _r.item_id
    AND _u.unit_seq = _r.unit_seq
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Apply: shelves, tills, ledger
# MAGIC One MERGE moves every unit, so a failure leaves holdings either fully checked out or untouched.

# COMMAND ----------
spark.sql(f"""
MERGE INTO {WIP}.holdings _h
USING {WIP}._checkout_batch _b
    ON  _h.holding_id = _b.holding_id
WHEN MATCHED THEN UPDATE SET
     owner_kind  = 'SHOP'
    ,owner_id    = _b.shop_id
    ,party_id    = _b.party_id
""")

# Full reset: every party's copy of a shop opens at the shop's default till
spark.sql(f"""
INSERT INTO {WIP}.party_shops
SELECT
     {SIM_DAY}
    ,p.party_id
    ,s.shop_id
    ,s.gold
    ,s.gold
    ,CURRENT_TIMESTAMP()
FROM {WIP}.shops s
CROSS JOIN {WIP}.parties p
""")

spark.sql(f"""
INSERT INTO {WIP}.ledger (txn_ts, sim_day, txn_type, adventurer_id, shop_id, item_id, holding_id, qty, unit_price, gold_delta, price_before, price_after, source, note, party_id)
SELECT
     CURRENT_TIMESTAMP()
    ,{SIM_DAY}
    ,'CHECKOUT'
    ,NULL
    ,shop_id
    ,item_id
    ,NULL
    ,COUNT(*)
    ,NULL
    ,NULL
    ,NULL
    ,NULL
    ,'sync'
    ,'warehouse to party shelf'
    ,party_id
FROM {WIP}._checkout_batch
GROUP BY
     party_id
    ,shop_id
    ,item_id
""")

shelved = spark.table(f"{WIP}._checkout_batch").count()
spark.sql(f"DROP TABLE IF EXISTS {WIP}._checkout_batch")

spark.sql(f"""
UPDATE {WIP}.sync_runs
SET  status      = 'DONE'
    ,market_open = TRUE
    ,finished_at = CURRENT_TIMESTAMP()
    ,note        = '{shelved} units shelved'
WHERE
    sim_day = {SIM_DAY}
AND phase = 'CHECKOUT'
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Summary: what each party's shops opened with

# COMMAND ----------
display(spark.sql(f"""
SELECT
     _h.party_id
    ,_h.owner_id                    AS shop_id
    ,COUNT(*)                       AS units
    ,COUNT(DISTINCT _h.item_id)     AS items
    ,MAX(_ki.rarity_id)             AS top_rarity
    ,MAX(_ps.opening_gold)          AS opening_gold
FROM {WIP}.holdings _h
INNER JOIN {WIP}.kingdom_items _ki
    ON  _ki.item_id = _h.item_id
INNER JOIN {WIP}.party_shops _ps
    ON  _ps.party_id = _h.party_id
    AND _ps.shop_id = _h.owner_id
    AND _ps.sim_day = {SIM_DAY}
WHERE
    _h.owner_kind = 'SHOP'
GROUP BY
     _h.party_id
    ,_h.owner_id
ORDER BY
     _h.party_id
    ,_h.owner_id
"""))

dbutils.notebook.exit(f"day {SIM_DAY} checkout done: {shelved} units shelved, seed {SEED}")
