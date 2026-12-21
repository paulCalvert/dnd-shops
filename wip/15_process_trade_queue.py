# Databricks notebook source
# MAGIC %md
# MAGIC # 15 · Process the trade queue
# MAGIC Applies pending `trade_requests` (from the web page's Ledger export) oldest first, then shows what happened.
# MAGIC Runs before the market day in the `dnd-shops-wip: daily market day` job, so web trades land at yesterday's closing prices.

# COMMAND ----------
# MAGIC %run ./econ_lib

# COMMAND ----------
results = process_trade_queue(limit=500)
for rid, status, msg in results:
    print(f"#{rid} {status}: {msg}")

display(spark.sql(f"""
SELECT
     status
    ,COUNT(*)                   AS requests
    ,SUM(result_total)          AS gold
FROM {WIP}.trade_requests
GROUP BY
     status
ORDER BY
     status
"""))

done = sum(1 for r in results if r[1] == "DONE")
dbutils.notebook.exit(f"processed={len(results)} done={done} rejected={len(results) - done}")
