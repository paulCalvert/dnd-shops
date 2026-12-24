# LEGACY (2026-12). Kept for history and the SQL Server -> PySpark migration comments.
# Replaced by 12_open_market + econ_lib.restock() in wip/ (README "Legacy" table). Do not run against workspace.default:
# it writes the old inventory model.

# ================================================
# 05_pull_items_to_shops.py
# DnD Shops ΓÇö Transfer items from warehouse to a shop
# Translated from DnDShop_PullItems + DnDShop_WarehouseToShops
# ================================================

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from datetime import datetime, timezone

# ------------------------------------------------
# Parameters ΓÇö adjust per shop and session
# ------------------------------------------------
SHOP_NAME  = "The Copper Scarab"
GROUP_NAME = "Imperial Guard"

RARITY_PULL_COUNTS = {
    1: 8,   # Common
    2: 3,   # Uncommon
    3: 2,   # Rare
    4: 0,   # Very Rare
    5: 0,   # Legendary
}

now = datetime.now(timezone.utc)

# ------------------------------------------------
# Look up character and group IDs
# ------------------------------------------------
warehouse_id = spark.sql(
    "SELECT character_id FROM default.characters WHERE character_name = 'DnD_Warehouse'"
).collect()[0][0]

shop_id = spark.sql(
    f"SELECT character_id FROM default.characters WHERE character_name = '{SHOP_NAME}'"
).collect()[0][0]

shop_group_id = spark.sql(
    f"SELECT group_id FROM default.groups WHERE group_name = '{GROUP_NAME}'"
).collect()[0][0]

warehouse_group_id = spark.sql(
    "SELECT group_id FROM default.groups WHERE group_name = 'DnD_Warehouse Internal'"
).collect()[0][0]

print(f"Warehouse ID: {warehouse_id} | Shop: {SHOP_NAME} (ID: {shop_id}) | Group: {GROUP_NAME} (ID: {shop_group_id})")

# ------------------------------------------------
# Check if shop already has items
# ------------------------------------------------
shop_item_count = spark.table("default.inventory").filter(
    (F.col("character_id") == shop_id) & (F.col("group_id") == shop_group_id)
).count()

if shop_item_count > 0:
    print(f"\n{SHOP_NAME} already has {shop_item_count} items ΓÇö no transfer needed.")

else:
    # ------------------------------------------------
    # Randomly select N items per rarity from warehouse
    # ORDER BY RAND() replaces SQL Server's ORDER BY NEWID()
    # ------------------------------------------------
    warehouse_inv = spark.table("default.inventory").filter(
        F.col("character_id") == warehouse_id
    ).join(
        spark.table("default.items").select("item_id", "item_rarity_id"),
        on="item_id"
    )

    selected_ids = []

    for rarity_id, count in RARITY_PULL_COUNTS.items():
        if count == 0:
            continue

        selected = (warehouse_inv
            .filter(F.col("item_rarity_id") == rarity_id)
            .orderBy(F.rand())
            .limit(count)
            .select("inventory_id")
        )

        ids = [row[0] for row in selected.collect()]
        selected_ids.extend(ids)
        print(f"Rarity {rarity_id}: selected {len(ids)} items")

    # ------------------------------------------------
    # Update inventory rows ΓÇö transfer warehouse ΓåÆ shop
    # ------------------------------------------------
    if selected_ids:
        delta_inv = DeltaTable.forName(spark, "default.inventory")
        delta_inv.update(
            condition=F.col("inventory_id").isin(selected_ids),
            set={
                "character_id": F.lit(shop_id),
                "group_id":     F.lit(shop_group_id)
            }
        )

        # ------------------------------------------------
        # Log transactions
        # ------------------------------------------------
        transferred = spark.table("default.inventory").filter(
            F.col("inventory_id").isin(selected_ids)
        ).select(
            F.col("inventory_id"),
            F.col("item_id"),
            F.col("item_subtype_id"),
            F.lit(warehouse_id).alias("from_character_id"),
            F.lit(shop_id).alias("to_character_id"),
            F.col("current_value").alias("transaction_value"),
            F.lit(now).alias("transaction_date")
        )

        transferred.write.format("delta").mode("append").saveAsTable("default.transactions")

        print(f"\nTransferred {len(selected_ids)} items to {SHOP_NAME}")
        print(f"Transactions logged: {len(selected_ids)}")

# ------------------------------------------------
# Show current shop inventory
# ------------------------------------------------
print(f"\n--- {SHOP_NAME} Current Inventory ---")
spark.table("default.inventory").filter(
    (F.col("character_id") == shop_id) & (F.col("group_id") == shop_group_id)
).join(
    spark.table("default.items").select("item_id", "item_name", "item_rarity_id"),
    on="item_id"
).join(
    spark.table("default.item_rarity").select("item_rarity_id", "item_rarity_name"),
    on="item_rarity_id"
).select("inventory_id", "item_name", "item_rarity_name", "current_value").show(20, truncate=False)