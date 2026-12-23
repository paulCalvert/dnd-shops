# Databricks notebook source
# LEGACY (2026-12). Kept for history and the SQL Server -> PySpark migration comments.
# Replaced by econ_lib.buy_item() / 13_trade_demo in wip/ (README "Legacy" table). Do not run against workspace.default:
# it writes the old inventory model.

# ================================================
# 07_buy_item.py
# DnD Shops ΓÇö Player purchase function
# Cell 1: defines buy_item() ΓÇö run once to load
# Cell 2: test runner ΓÇö set parameters and run
# ================================================

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, LongType, IntegerType, TimestampType
from datetime import datetime, timezone


def buy_item(character_name, group_name, user_name, inventory_id, item_amount, currency_abbrv="GP"):
    """
    Executes a player purchase from a shop.
    Returns: { "success": bool, "message": str, "new_balance": int or None }
    """

    now = datetime.now(timezone.utc)

    # Look up player IDs
    player_rows = spark.sql(f"""
        SELECT c.character_id, g.group_id, u.user_id
        FROM default.characters c
        JOIN default.groups g ON g.user_id IS NOT NULL
        JOIN default.users u  ON g.user_id = u.user_id
        WHERE c.character_name = '{character_name}'
        AND   g.group_name     = '{group_name}'
        AND   u.user_name      = '{user_name}'
    """).collect()

    if not player_rows:
        return {"success": False, "message": f"Character '{character_name}' not found.", "new_balance": None}

    player_character_id = player_rows[0][0]
    player_group_id     = player_rows[0][1]

    # Look up shop that owns the inventory item
    shop_rows = spark.sql(f"""
        SELECT inv.character_id
        FROM default.inventory inv
        JOIN default.characters c      ON inv.character_id = c.character_id
        JOIN default.character_type ct ON c.character_type_id = ct.character_type_id
        WHERE inv.inventory_id       = {inventory_id}
        AND   ct.character_type_name = 'Shop'
    """).collect()

    if not shop_rows:
        return {"success": False, "message": f"Inventory ID {inventory_id} not found or not owned by a Shop.", "new_balance": None}

    shop_character_id = shop_rows[0][0]

    # Look up currency ID
    currency_rows = spark.sql(
        f"SELECT currency_id FROM default.currency WHERE currency_abbrv_name = '{currency_abbrv}'"
    ).collect()

    if not currency_rows:
        return {"success": False, "message": f"Currency '{currency_abbrv}' not found.", "new_balance": None}

    currency_id = currency_rows[0][0]

    # Check buyer has enough money
    balance_rows = spark.sql(f"""
        SELECT amount FROM default.character_money
        WHERE character_id = {player_character_id}
        AND   currency_id  = {currency_id}
    """).collect()

    if not balance_rows:
        return {"success": False, "message": f"{character_name} has no {currency_abbrv} record. Initialize character_money first.", "new_balance": None}

    current_balance = balance_rows[0][0]

    if current_balance < item_amount:
        return {"success": False, "message": f"Insufficient funds. {character_name} has {current_balance} {currency_abbrv} but needs {item_amount}.", "new_balance": current_balance}

    delta_money = DeltaTable.forName(spark, "default.character_money")
    delta_inv   = DeltaTable.forName(spark, "default.inventory")

    # Look up item details before any writes
    item_row = spark.sql(
        f"SELECT item_id, item_subtype_id FROM default.inventory WHERE inventory_id = {inventory_id}"
    ).collect()[0]

    schema = StructType([
        StructField("inventory_id",      LongType(),      False),
        StructField("item_id",           IntegerType(),   True),
        StructField("item_subtype_id",   IntegerType(),   True),
        StructField("from_character_id", IntegerType(),   True),
        StructField("to_character_id",   IntegerType(),   True),
        StructField("transaction_value", IntegerType(),   True),
        StructField("transaction_date",  TimestampType(), True),
    ])

    try:
        # Deduct from player
        delta_money.update(
            condition=(F.col("character_id") == player_character_id) & (F.col("currency_id") == currency_id),
            set={"amount": F.col("amount") - F.lit(item_amount)}
        )

        # Add to shop
        delta_money.update(
            condition=(F.col("character_id") == shop_character_id) & (F.col("currency_id") == currency_id),
            set={"amount": F.col("amount") + F.lit(item_amount)}
        )

        # Transfer item to player
        delta_inv.update(
            condition=F.col("inventory_id") == inventory_id,
            set={"character_id": F.lit(player_character_id), "group_id": F.lit(player_group_id)}
        )

        # Log transaction
        spark.createDataFrame([{
            "inventory_id":      int(inventory_id),
            "item_id":           int(item_row[0]),
            "item_subtype_id":   int(item_row[1]) if item_row[1] else None,
            "from_character_id": int(shop_character_id),
            "to_character_id":   int(player_character_id),
            "transaction_value": int(item_amount),
            "transaction_date":  now
        }], schema=schema).write.format("delta").mode("append").saveAsTable("default.transactions")

    except Exception as e:
        # Best-effort rollback ΓÇö reverse money and item transfer
        try:
            delta_money.update(
                condition=(F.col("character_id") == player_character_id) & (F.col("currency_id") == currency_id),
                set={"amount": F.col("amount") + F.lit(item_amount)}
            )
            delta_money.update(
                condition=(F.col("character_id") == shop_character_id) & (F.col("currency_id") == currency_id),
                set={"amount": F.col("amount") - F.lit(item_amount)}
            )
            delta_inv.update(
                condition=F.col("inventory_id") == inventory_id,
                set={"character_id": F.lit(shop_character_id), "group_id": F.lit(shop_character_id)}
            )
        except:
            pass  # rollback best-effort only

        return {"success": False, "message": f"Purchase failed and rolled back: {str(e)}", "new_balance": current_balance}

    return {
        "success":     True,
        "message":     f"{character_name} purchased item {inventory_id} for {item_amount} {currency_abbrv}.",
        "new_balance": current_balance - item_amount
    }

# COMMAND ----------

# ------------------------------------------------
# Test Runner ΓÇö set parameters here and run this cell
# ------------------------------------------------

CHARACTER_NAME  = "Nytalion"
GROUP_NAME      = "Thedas Campaign"
USER_NAME       = "PaulC"
INVENTORY_ID    = 511       # Piton
ITEM_AMOUNT     = 5         # GP
CURRENCY_ABBRV  = "GP"

result = buy_item(
    character_name = CHARACTER_NAME,
    group_name     = GROUP_NAME,
    user_name      = USER_NAME,
    inventory_id   = INVENTORY_ID,
    item_amount    = ITEM_AMOUNT,
    currency_abbrv = CURRENCY_ABBRV
)

print(f"Success:     {result['success']}")
print(f"Message:     {result['message']}")
print(f"New balance: {result['new_balance']} GP")