# Databricks notebook source
# LEGACY (2026-12). Kept for history and the SQL Server -> PySpark migration comments.
# Replaced by econ_lib.restock() + 18_party_checkin in wip/ (README "Legacy" table). Do not run against workspace.default:
# it writes the old inventory model.

# ================================================
# 09_return_to_warehouse.py
# DnD Shops ΓÇö Return unsold shop items to warehouse
# End-of-day process (reverse of 05_pull_items_to_shops)
#
# Usage:
#   return_to_warehouse()              # returns all shops
#   return_to_warehouse("The Copper Scarab")  # one shop only
# ================================================

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from datetime import datetime, timezone


def return_to_warehouse(shop_name=None):
    """
    Transfers all unsold items from shops back to the warehouse.
    Logs each transfer as a transaction.
    Returns: { "success": bool, "message": str, "items_returned": int }
    """

    now = datetime.now(timezone.utc)

    # Look up warehouse
    warehouse_row = spark.sql("""
        SELECT c.character_id, g.group_id
        FROM default.characters c
        JOIN default.groups g ON g.group_name = 'DnD_Warehouse Internal'
        WHERE c.character_name = 'DnD_Warehouse'
    """).collect()

    if not warehouse_row:
        return {"success": False, "message": "Warehouse character not found.", "items_returned": 0}

    warehouse_char_id  = warehouse_row[0][0]
    warehouse_group_id = warehouse_row[0][1]

    # Build list of shop character_ids to return from
    # Excludes warehouse itself and all players
    shop_filter = ""
    if shop_name:
        shop_filter = f"AND c.character_name = '{shop_name}'"

    shop_rows = spark.sql(f"""
        SELECT c.character_id, c.character_name
        FROM default.characters c
        JOIN default.character_type ct ON c.character_type_id = ct.character_type_id
        WHERE ct.character_type_name = 'Shop'
        AND   c.character_id        != {warehouse_char_id}
        {shop_filter}
    """).collect()

    if not shop_rows:
        return {"success": False, "message": "No shops found to return items from.", "items_returned": 0}

    shop_ids = [row[0] for row in shop_rows]
    shop_names = [row[1] for row in shop_rows]
    print(f"Returning items from: {shop_names}")

    # Get all inventory rows owned by those shops
    shop_inventory = spark.table("default.inventory").filter(
        F.col("character_id").isin(shop_ids)
    )

    items_to_return = shop_inventory.count()

    if items_to_return == 0:
        return {"success": True, "message": "No items to return ΓÇö shops are already empty.", "items_returned": 0}

    # Collect inventory_ids for transaction log
    inventory_ids = [row[0] for row in shop_inventory.select("inventory_id").collect()]

    # Log transactions ΓÇö one row per item returned
    from pyspark.sql.types import StructType, StructField, LongType, IntegerType, TimestampType

    schema = StructType([
        StructField("inventory_id",      LongType(),      False),
        StructField("item_id",           IntegerType(),   True),
        StructField("item_subtype_id",   IntegerType(),   True),
        StructField("from_character_id", IntegerType(),   True),
        StructField("to_character_id",   IntegerType(),   True),
        StructField("transaction_value", IntegerType(),   True),
        StructField("transaction_date",  TimestampType(), True),
    ])

    # FIX (2026-12-03): build the log rows BEFORE the update and materialize them.
    # shop_inventory is lazy: read after the update, the rows already belong to the
    # warehouse, the filter matches nothing, and 0 transactions were ever logged.
    transaction_rows = shop_inventory.select(
        F.col("inventory_id"),
        F.col("item_id").cast("int"),
        F.col("item_subtype_id").cast("int"),
        F.col("character_id").cast("int").alias("from_character_id"),
        F.lit(warehouse_char_id).cast("int").alias("to_character_id"),
        F.lit(0).cast("int").alias("transaction_value"),  # no money changes on return
        F.lit(now).alias("transaction_date")
    )
    transaction_rows = spark.createDataFrame(transaction_rows.collect(), schema)

    # Transfer all shop items back to warehouse
    delta_inv = DeltaTable.forName(spark, "default.inventory")

    delta_inv.update(
        condition=F.col("character_id").isin(shop_ids),
        set={
            "character_id": F.lit(warehouse_char_id),
            "group_id":     F.lit(warehouse_group_id)
        }
    )

    transaction_rows.write.format("delta").mode("append").saveAsTable("default.transactions")

    return {
        "success":       True,
        "message":       f"Returned {items_to_return} items to warehouse from {shop_names}.",
        "items_returned": items_to_return
    }

# COMMAND ----------

# ------------------------------------------------
# Runner ΓÇö set shop_name to target one shop,
# or leave as None to return all shops
# ------------------------------------------------

SHOP_NAME = None   # e.g. "The Copper Scarab" or None for all

result = return_to_warehouse(shop_name=SHOP_NAME)

print(f"Success:        {result['success']}")
print(f"Message:        {result['message']}")
print(f"Items returned: {result['items_returned']}")