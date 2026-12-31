# Databricks notebook source
# MAGIC %md
# MAGIC # 12 · Open the market (day 1)
# MAGIC **Simulation only.** One kingdom, no parties. The official daily cycle is 16 → 17 → 18.
# MAGIC
# MAGIC Prices every item from kingdom stock, fills the shop shelves, and saves day 1 to `price_history`.
# MAGIC Replaces running 09 → 05 → 06 by hand (what `10_run_simulation` was heading toward).

# COMMAND ----------
# MAGIC %run ./econ_lib

# COMMAND ----------
dbutils.widgets.text("seed", "20261119")
SEED = int(dbutils.widgets.get("seed"))

n_priced = reprice()
stock = restock(seed=SEED)
reprice()
snapshot_price_history()

# COMMAND ----------
# MAGIC %md
# MAGIC ## What's on the shelves

# COMMAND ----------
shelves = spark.sql(f"""
SELECT
     s.shop_name
    ,_ki.rarity_name
    ,_ki.item_name
    ,COUNT(*)                                           AS units
    ,_mp.market_price
    ,ROUND(_mp.market_price * (1 + s.markup), 2)        AS shop_sells_at
    ,ROUND(_mp.market_price * s.buy_rate, 2)            AS shop_buys_at
FROM {WIP}.holdings _h
INNER JOIN {WIP}.shops s
    ON  s.shop_id = _h.owner_id
INNER JOIN {WIP}.kingdom_items _ki
    ON  _ki.item_id = _h.item_id
INNER JOIN {WIP}.market_prices _mp
    ON  _mp.item_id = _h.item_id
WHERE
    _h.owner_kind = 'SHOP'
GROUP BY
     s.shop_name
    ,_ki.rarity_id
    ,_ki.rarity_name
    ,_ki.item_name
    ,_mp.market_price
    ,s.markup
    ,s.buy_rate
ORDER BY
     s.shop_name
    ,_ki.rarity_id
    ,_ki.item_name
""")
display(shelves)

dbutils.notebook.exit(f"priced={n_priced} returned={stock['returned']} shelved={stock['shelved']} lines={shelves.count()}")
