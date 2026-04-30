# Databricks notebook source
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