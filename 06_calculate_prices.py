# ================================================
# 06_calculate_prices.py
# DnD Shops ΓÇö Calculate current item values
# Translated from DnDShop_CalculateCurrentValues
#
# Pricing logic:
#   base_value = (min + max) / 2  (or just min if no max)
#   pct_shop_owned = shop_count / total_count
#
#   If no max price:
#     current = base * pct_shop_owned
#   If pct < 0.5 (scarce ΓåÆ price rises toward max):
#     current = base + (max - base) * (1 - pct)
#   If pct >= 0.5 (abundant ΓåÆ price falls toward min):
#     current = base - (base - min) * (1 - pct)
# ================================================

from delta.tables import DeltaTable
from pyspark.sql import functions as F

# ------------------------------------------------
# Step 1: Get player character IDs (excluded from shop counts)
# ------------------------------------------------
player_ids = [
    row[0] for row in spark.table("default.characters").join(
        spark.table("default.character_type").filter(
            F.col("character_type_name") == "Player"
        ),
        on="character_type_id"
    ).select("character_id").collect()
]

print(f"Player IDs (excluded from shop counts): {player_ids}")

# ------------------------------------------------
# Step 2: Build item price reference
# ------------------------------------------------
item_prices = spark.table("default.items").select(
    "item_id",
    "item_min_price",
    "item_max_price",
    "currency_id"
).withColumn(
    "base_value",
    F.when(F.col("item_max_price").isNull(), F.col("item_min_price").cast("double"))
     .otherwise(((F.col("item_min_price") + F.col("item_max_price")) / 2).cast("double"))
)

# ------------------------------------------------
# Step 3: Count total inventory per item + subtype
# ------------------------------------------------
total_counts = (
    spark.table("default.inventory")
    .groupBy("item_id", "item_subtype_id")
    .agg(F.count("inventory_id").alias("total_item_count"))
)

# ------------------------------------------------
# Step 4: Count shop-owned inventory per item + subtype
# (excludes player-owned items)
# ------------------------------------------------
shop_counts = (
    spark.table("default.inventory")
    .filter(~F.col("character_id").isin(player_ids))
    .groupBy("item_id", "item_subtype_id")
    .agg(F.count("inventory_id").alias("shop_item_count"))
)

# ------------------------------------------------
# Step 5: Join and calculate percentage + current value
# ------------------------------------------------
price_calc = (
    item_prices
    .join(total_counts, on="item_id", how="inner")
    .join(shop_counts,  on=["item_id", "item_subtype_id"], how="left")
    .withColumn("shop_item_count", F.coalesce(F.col("shop_item_count"), F.lit(0)))
    .withColumn(
        "pct_shop_owned",
        (F.col("shop_item_count") / F.col("total_item_count")).cast("double")
    )
    .withColumn(
        "current_value",
        F.when(
            F.col("item_max_price").isNull(),
            (F.col("base_value") * F.col("pct_shop_owned")).cast("int")
        ).when(
            F.col("pct_shop_owned") < 0.5,
            (F.col("base_value") + (F.col("item_max_price") - F.col("base_value")) * (1 - F.col("pct_shop_owned"))).cast("int")
        ).otherwise(
            (F.col("base_value") - (F.col("base_value") - F.col("item_min_price")) * (1 - F.col("pct_shop_owned"))).cast("int")
        )
    )
    .select("item_id", "item_subtype_id", "current_value")
    .distinct()
)

# ------------------------------------------------
# Step 6: Update inventory with calculated prices
# ------------------------------------------------
delta_inv = DeltaTable.forName(spark, "default.inventory")

delta_inv.alias("inv").merge(
    price_calc.alias("prices"),
    "inv.item_id = prices.item_id AND inv.item_subtype_id = prices.item_subtype_id"
).whenMatchedUpdate(
    set={"current_value": "prices.current_value"}
).execute()

print(f"Prices updated for {price_calc.count()} item+subtype combinations")

# ------------------------------------------------
# Show The Copper Scarab's priced inventory
# ------------------------------------------------
shop_id = spark.sql(
    "SELECT character_id FROM default.characters WHERE character_name = 'The Copper Scarab'"
).collect()[0][0]

items_ref = spark.table("default.items").select(
    "item_id", "item_name", "item_rarity_id", "item_min_price", "item_max_price"
)
rarity_ref = spark.table("default.item_rarity").select("item_rarity_id", "item_rarity_name")

print("\n--- The Copper Scarab Priced Inventory ---")
(spark.table("default.inventory")
    .filter(F.col("character_id") == shop_id)
    .join(items_ref, on="item_id")
    .join(rarity_ref, on="item_rarity_id")
    .select("item_name", "item_rarity_name", "item_min_price", "item_max_price", "current_value")
    .show(20, truncate=False)
)
