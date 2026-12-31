# Databricks notebook source
# MAGIC %md
# MAGIC # 14 · Simulate market days
# MAGIC **Simulation only.** One kingdom, no parties. The official daily cycle is 16 → 17 → 18.
# MAGIC
# MAGIC Runs `simulate_day()` N times: maybe a kingdom event, restock, NPC buying and selling, reprice, price history.
# MAGIC This is the daily cycle `10_run_simulation` was building toward, with NPC traffic added so the market moves between real sessions.

# COMMAND ----------
# MAGIC %run ./econ_lib

# COMMAND ----------
dbutils.widgets.text("days", "30")
dbutils.widgets.text("seed", "7")
DAYS = int(dbutils.widgets.get("days"))
SEED = int(dbutils.widgets.get("seed"))

results = []
for i in range(DAYS):
    r = simulate_day(seed=(SEED * 1000 + i) if SEED else None)  # seed 0 = fresh randomness (the scheduled job)
    results.append(r)
    print(r)

# COMMAND ----------
# MAGIC %md
# MAGIC ## How far did prices move?

# COMMAND ----------
display(spark.sql(f"""
WITH _last AS (
    SELECT
         _mp.item_id
        ,_mp.market_price
        ,_mp.supply_ratio
        ,_ki.base_price
        ,_ki.rarity_id
        ,_ki.rarity_name
    FROM {WIP}.market_prices _mp
    INNER JOIN {WIP}.kingdom_items _ki
        ON  _ki.item_id = _mp.item_id
    WHERE
        _ki.base_price > 0
)

SELECT
     rarity_id
    ,rarity_name
    ,COUNT(*)                                                       AS items
    ,ROUND(MIN(market_price / base_price), 3)                       AS min_mult
    ,ROUND(AVG(market_price / base_price), 3)                       AS avg_mult
    ,ROUND(MAX(market_price / base_price), 3)                       AS max_mult
    ,SUM(CASE WHEN market_price <> base_price THEN 1 ELSE 0 END)    AS items_moved
FROM _last
GROUP BY
     rarity_id
    ,rarity_name
ORDER BY
     rarity_id
"""))

events = [r["event"] for r in results if r["event"]]
n_buys = sum(r["npc_buys"] for r in results)
n_sells = sum(r["npc_sells"] for r in results)
moved = spark.sql(f"""
SELECT COUNT(*) AS n
FROM {WIP}.market_prices _mp
INNER JOIN {WIP}.kingdom_items _ki
    ON  _ki.item_id = _mp.item_id
WHERE
    _mp.market_price <> _ki.base_price
""").first()["n"]
dbutils.notebook.exit(f"days={DAYS} last_day={results[-1]['day']} npc_buys={n_buys} npc_sells={n_sells} items_off_base={moved} events={events}")
