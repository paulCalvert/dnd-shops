# Databricks notebook source
# MAGIC %md
# MAGIC # 18 · Party check-in: close the markets, bring unsold stock home, set tomorrow's prices
# MAGIC Order matters (design agreed with Paul 2026-11-23):
# MAGIC 1. **Close** every party's market (`market_open = FALSE`). Trades are refused from here on
# MAGIC 2. **Check in** every unit still on a party shelf: `party_id` = NULL, WAREHOUSE / 0
# MAGIC 3. **Reprice** only now, once every party is back: supply and demand from the whole kingdom's stock
# MAGIC 4. **Snapshot** the day's prices into `price_history`, advance `sim_clock` to day + 1
# MAGIC
# MAGIC Party tills (`party_shops`) are left as they closed, for the record. Tomorrow's checkout opens fresh ones at the default till.
# MAGIC
# MAGIC Re-run safe: CHECKIN already DONE → exit. Every step is idempotent (moving units already home is a no-op, the clock is *set* to day + 1, not incremented),
# MAGIC so a run that crashed halfway can just be run again. That also covers a checkout that crashed before marking itself DONE.
# MAGIC
# MAGIC Replaces: the "shelves back to the warehouse" half of `econ_lib.restock()` (from `09_return_to_warehouse`), plus the end-of-day reprice in `simulate_day()`.

# COMMAND ----------
# MAGIC %run ./econ_lib

# COMMAND ----------
dbutils.widgets.text("sim_day", "")
_w_day = dbutils.widgets.get("sim_day").strip()
SIM_DAY = int(_w_day) if _w_day else spark.table(f"{WIP}.sim_clock").first()["sim_day"]

done = spark.sql(f"""
SELECT COUNT(*) AS n
FROM {WIP}.sync_runs
WHERE
    sim_day = {SIM_DAY}
AND phase = 'CHECKIN'
AND status = 'DONE'
""").first()["n"]
if done:
    dbutils.notebook.exit(f"skipped: day {SIM_DAY} check-in already done")

checkout = spark.sql(f"SELECT COUNT(*) AS n FROM {WIP}.sync_runs WHERE sim_day = {SIM_DAY} AND phase = 'CHECKOUT'").first()["n"]
if not checkout:
    raise Exception(f"No checkout for day {SIM_DAY}: nothing to check in.")

spark.sql(f"DELETE FROM {WIP}.sync_runs WHERE sim_day = {SIM_DAY} AND phase = 'CHECKIN'")
spark.sql(f"""
INSERT INTO {WIP}.sync_runs
VALUES ({SIM_DAY}, 'CHECKIN', 'STARTED', NULL, FALSE, CURRENT_TIMESTAMP(), NULL, NULL)
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 1 · Close the markets

# COMMAND ----------
spark.sql(f"UPDATE {WIP}.sync_runs SET market_open = FALSE WHERE sim_day = {SIM_DAY} AND phase = 'CHECKOUT'")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 2 · Check in unsold stock
# MAGIC Ledger first (one CHECKIN row per party / shop / item), then the units, so a crash between the two re-runs cleanly:
# MAGIC the ledger insert is replaced for the day, and the move only touches units still out.

# COMMAND ----------
spark.sql(f"DELETE FROM {WIP}.ledger WHERE sim_day = {SIM_DAY} AND txn_type = 'CHECKIN'")
spark.sql(f"""
INSERT INTO {WIP}.ledger (txn_ts, sim_day, txn_type, adventurer_id, shop_id, item_id, holding_id, qty, unit_price, gold_delta, price_before, price_after, source, note, party_id)
SELECT
     CURRENT_TIMESTAMP()
    ,{SIM_DAY}
    ,'CHECKIN'
    ,NULL
    ,owner_id
    ,item_id
    ,NULL
    ,COUNT(*)
    ,NULL
    ,NULL
    ,NULL
    ,NULL
    ,'sync'
    ,'party shelf to warehouse'
    ,party_id
FROM {WIP}.holdings
WHERE
    owner_kind = 'SHOP'
AND party_id IS NOT NULL
GROUP BY
     party_id
    ,owner_id
    ,item_id
""")

returned = spark.sql(f"SELECT COUNT(*) AS n FROM {WIP}.holdings WHERE owner_kind = 'SHOP' AND party_id IS NOT NULL").first()["n"]
spark.sql(f"""
UPDATE {WIP}.holdings
SET  owner_kind = 'WAREHOUSE'
    ,owner_id   = 0
    ,party_id   = NULL
WHERE
    owner_kind = 'SHOP'
AND party_id IS NOT NULL
""")

# COMMAND ----------
# MAGIC %md
# MAGIC ## 3 · Reprice, 4 · snapshot + advance the clock

# COMMAND ----------
priced = reprice()
snapshot_price_history(SIM_DAY)

spark.sql(f"""
UPDATE {WIP}.sim_clock
SET  sim_day    = {SIM_DAY + 1}
    ,updated_at = CURRENT_TIMESTAMP()
""")

spark.sql(f"""
UPDATE {WIP}.sync_runs
SET  status      = 'DONE'
    ,finished_at = CURRENT_TIMESTAMP()
    ,note        = '{returned} units checked in, {priced} items repriced'
WHERE
    sim_day = {SIM_DAY}
AND phase = 'CHECKIN'
""")

dbutils.notebook.exit(f"day {SIM_DAY} check-in done: {returned} units back, {priced} items repriced, clock now {SIM_DAY + 1}")
