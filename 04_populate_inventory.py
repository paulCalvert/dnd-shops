# LEGACY (2026-12). Kept for history and the SQL Server -> PySpark migration comments.
# Replaced by 11_wip_setup in wip/ (README "Legacy" table). Do not run against workspace.default:
# it writes the old inventory model.

# ================================================
# 04_populate_inventory.py
# DnD Shops ΓÇö Seed the warehouse inventory
# Translated from DnDShop_PopulateInventory stored proc
# ================================================

from pyspark.sql import functions as F
from datetime import datetime, timezone

# ------------------------------------------------
# Parameters ΓÇö adjust counts as needed
# ------------------------------------------------
CLEAR_INVENTORY     = True
WAREHOUSE_CHAR_ID   = 2   # DnD_Warehouse character
GROUP_ID            = 1   # DnD_Warehouse Internal group

RARITY_COUNTS = {
    1: 225,   # Common
    2: 150,   # Uncommon
    3: 100,   # Rare
    4: 25,    # Very Rare
    5: 1,     # Legendary
}

now = datetime.now(timezone.utc)

# ------------------------------------------------
# Clear inventory if requested
# ------------------------------------------------
if CLEAR_INVENTORY:
    spark.sql("DELETE FROM default.inventory")
    print("Inventory cleared.")

# ------------------------------------------------
# Load items and split multi-subtype items
# Items with comma-separated subtype_ids get one
# inventory entry per subtype (matches original logic)
# ------------------------------------------------
items = spark.table("default.items").select(
    "item_id",
    F.explode(
        F.split(F.col("item_subtype_id"), ",")
    ).alias("item_subtype_id_raw")
).select(
    "item_id",
    F.trim(F.col("item_subtype_id_raw")).cast("int").alias("item_subtype_id")
).join(
    spark.table("default.items").select("item_id", "item_rarity_id"),
    on="item_id"
)

# ------------------------------------------------
# For each rarity tier, create N copies per item
# and insert into inventory owned by warehouse
# ------------------------------------------------
for rarity_id, count in RARITY_COUNTS.items():
    rarity_items = items.filter(F.col("item_rarity_id") == rarity_id).select(
        "item_id", "item_subtype_id"
    )

    # Cross join with range(1, count+1) to create N copies per item
    copies = spark.range(1, count + 1).select(F.col("id").alias("copy_num"))

    inventory_rows = rarity_items.crossJoin(copies).select(
        F.col("item_id"),
        F.col("item_subtype_id"),
        F.lit(WAREHOUSE_CHAR_ID).alias("character_id"),
        F.lit(GROUP_ID).alias("group_id"),
        F.lit(None).cast("int").alias("current_value"),
        F.lit(now).alias("inventory_added_date")
    )

    inventory_rows.write.format("delta").mode("append").saveAsTable("default.inventory")

    item_count = rarity_items.count()
    print(f"Rarity {rarity_id}: {item_count} items x {count} copies = {item_count * count} rows inserted")

# ------------------------------------------------
# Summary
# ------------------------------------------------
total = spark.table("default.inventory").count()
print(f"\nTotal inventory rows: {total}")
