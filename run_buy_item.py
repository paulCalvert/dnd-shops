# Databricks notebook source
# LEGACY (2026-12). Kept for history and the SQL Server -> PySpark migration comments.
# Replaced by econ_lib.buy_item() / 13_trade_demo in wip/ (README "Legacy" table). Do not run against workspace.default:
# it writes the old inventory model.

# MAGIC %run ./07_buy_item

# COMMAND ----------

result = buy_item(
    character_name = "Nytalion",
    group_name     = "Thedas Campaign",
    user_name      = "PaulC",
    inventory_id   = 511,
    item_amount    = 5,
    currency_abbrv = "GP"
)

print(f"Success:     {result['success']}")
print(f"Message:     {result['message']}")
print(f"New balance: {result['new_balance']} GP")