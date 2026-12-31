# Databricks notebook source
# MAGIC %md
# MAGIC # 13 · Trade demo: buy, sell, and the trade queue
# MAGIC **Simulation only.** One kingdom, no parties. The official daily cycle is 16 → 17 → 18.
# MAGIC
# MAGIC Walks Pip Thistledown (Lantern Guild, demo party) through one of each trade, printing the market price before and after.
# MAGIC Expected: buying lowers kingdom stock, so the price goes **up**; selling raises stock, so the price goes **down**.

# COMMAND ----------
# MAGIC %run ./econ_lib

# COMMAND ----------
PIP = 101
PASS = "1234"
log = []


def show(label, res):
    line = f"{label}: {res['message']}"
    if res.get("success"):
        line += f" | market {res['market_before']:.2f} → {res['market_after']:.2f}"
    print(line)
    log.append(line)
    return res


# Cheapest-looking common item on the Copper Scarab's shelf with at least 2 units
pick = spark.sql(f"""
SELECT
     _h.item_id
    ,_ki.item_name
    ,COUNT(*)           AS units
FROM {WIP}.holdings _h
INNER JOIN {WIP}.kingdom_items _ki
    ON  _ki.item_id = _h.item_id
WHERE
    _h.owner_kind = 'SHOP'
AND _h.owner_id = 3
AND _ki.rarity_id = 1
AND _ki.base_price > 0
GROUP BY
     _h.item_id
    ,_ki.item_name
HAVING
    COUNT(*) >= 2
ORDER BY
     units DESC
    ,_h.item_id
LIMIT 1
""").first()
print(f"Test item: {pick['item_name']} (item_id {pick['item_id']}, {pick['units']} on the shelf)")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Buy 2, sell 1 back, then the guard rails

# COMMAND ----------
b = show("BUY x2", buy_item(PIP, PASS, 3, pick["item_id"], qty=2))
s = show("SELL x1", sell_item(PIP, PASS, 3, pick["item_id"], qty=1))
show("Wrong passcode", buy_item(PIP, "0000", 3, pick["item_id"]))
show("Not on shelf", buy_item(PIP, PASS, 3, -1))
show("Too poor", buy_item(5, PASS, 3, pick["item_id"]))
show("Sell what you don't have", sell_item(PIP, PASS, 3, pick["item_id"], qty=99))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Trade queue (the website path)

# COMMAND ----------
submit_trade(PIP, PASS, "SELL", 3, pick["item_id"], qty=1, client_ref="demo-sell-1")
submit_trade(PIP, PASS, "BUY", 3, pick["item_id"], qty=1, price_limit=0.01, client_ref="demo-price-limit")
for rid, status, msg in process_trade_queue():
    line = f"queue #{rid} {status}: {msg}"
    print(line)
    log.append(line)

# COMMAND ----------
display(spark.sql(f"SELECT * FROM {WIP}.ledger WHERE adventurer_id = {PIP} ORDER BY txn_id"))

ok = b["success"] and s["success"] and b["market_after"] > b["market_before"] and s["market_after"] < s["market_before"]
dbutils.notebook.exit(("PASS " if ok else "CHECK ") + " || ".join(log))
