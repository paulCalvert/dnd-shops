# ================================================
# 03_load_items.py
# DnD Shops ΓÇö Load all CSV item tables into unified items table
# ================================================

from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Helper: strip non-numeric characters from cost strings (e.g. "8000 G" -> 8000)
def clean_cost(cost_col):
    cleaned = F.regexp_replace(cost_col.cast("string"), r'[^0-9]', '')
    return F.when(cleaned == '', F.lit(None)).otherwise(cleaned).cast("int")

# Helper: derive item_rarity_id from cost (treated as GP)
def get_rarity_id(cost_col):
    c = clean_cost(cost_col)
    return (
        F.when(c.isNull(),    F.lit(None).cast("int"))
         .when(c <= 100,      F.lit(1))   # Common
         .when(c <= 500,      F.lit(2))   # Uncommon
         .when(c <= 5000,     F.lit(3))   # Rare
         .when(c <= 50000,    F.lit(4))   # Very Rare
         .otherwise(          F.lit(5))   # Legendary
    )

# ---- ARMOR ----
armor = spark.table("default.armor").select(
    F.col("armor_name").alias("item_name"),
    F.col("armor_description").alias("item_description"),
    F.lit(None).cast("double").alias("item_weight"),
    F.col("armor_ac").alias("item_ac"),
    F.lit(False).alias("item_stealth_disadv"),
    F.lit(None).cast("string").alias("item_damage"),
    F.lit(None).cast("int").alias("damage_type_id"),
    F.lit(None).cast("int").alias("weapon_property_id1"),
    F.lit(None).cast("int").alias("weapon_property_id2"),
    F.lit(None).cast("int").alias("weapon_property_id3"),
    F.lit(None).cast("int").alias("weapon_property_id4"),
    F.lit(None).cast("int").alias("weapon_property_id5"),
    F.when(F.col("armor_class") == "Light",  F.lit("9"))
     .when(F.col("armor_class") == "Medium", F.lit("12"))
     .when(F.col("armor_class") == "Heavy",  F.lit("57"))
     .when(F.col("armor_class") == "Shield", F.lit("61"))
     .otherwise(F.lit("63")).alias("item_subtype_id"),
    get_rarity_id(F.col("actual_cost")).alias("item_rarity_id"),
    F.lit(4).alias("currency_id"),
    clean_cost(F.col("actual_cost")).alias("item_min_price"),
    clean_cost(F.col("actual_cost")).alias("item_max_price"),
    F.lit(None).cast("int").alias("item_min_extra_cost"),
    F.lit(None).cast("int").alias("item_max_extra_cost")
)

# ---- WEAPONS ----
weapons = spark.table("default.weapons").select(
    F.col("weapon_name").alias("item_name"),
    F.lit(None).cast("string").alias("item_description"),
    F.lit(None).cast("double").alias("item_weight"),
    F.lit(None).cast("int").alias("item_ac"),
    F.lit(False).alias("item_stealth_disadv"),
    F.col("weapon_damage").alias("item_damage"),
    F.lit(None).cast("int").alias("damage_type_id"),
    F.lit(None).cast("int").alias("weapon_property_id1"),
    F.lit(None).cast("int").alias("weapon_property_id2"),
    F.lit(None).cast("int").alias("weapon_property_id3"),
    F.lit(None).cast("int").alias("weapon_property_id4"),
    F.lit(None).cast("int").alias("weapon_property_id5"),
    F.when(F.col("weapon_class") == "Simple Melee",   F.lit("4"))
     .when(F.col("weapon_class") == "Simple Ranged",  F.lit("6"))
     .when(F.col("weapon_class") == "Martial Melee",  F.lit("7"))
     .when(F.col("weapon_class") == "Martial Ranged", F.lit("8"))
     .otherwise(F.lit("63")).alias("item_subtype_id"),
    get_rarity_id(F.col("weapon_cost")).alias("item_rarity_id"),
    F.lit(4).alias("currency_id"),
    clean_cost(F.col("weapon_cost")).alias("item_min_price"),
    clean_cost(F.col("weapon_cost")).alias("item_max_price"),
    F.lit(None).cast("int").alias("item_min_extra_cost"),
    F.lit(None).cast("int").alias("item_max_extra_cost")
)

# ---- TOOLS ----
tools = spark.table("default.tools").select(
    F.col("tool_name").alias("item_name"),
    F.col("tool_description").alias("item_description"),
    F.lit(None).cast("double").alias("item_weight"),
    F.lit(None).cast("int").alias("item_ac"),
    F.lit(False).alias("item_stealth_disadv"),
    F.lit(None).cast("string").alias("item_damage"),
    F.lit(None).cast("int").alias("damage_type_id"),
    F.lit(None).cast("int").alias("weapon_property_id1"),
    F.lit(None).cast("int").alias("weapon_property_id2"),
    F.lit(None).cast("int").alias("weapon_property_id3"),
    F.lit(None).cast("int").alias("weapon_property_id4"),
    F.lit(None).cast("int").alias("weapon_property_id5"),
    F.lit("15").alias("item_subtype_id"),  # Tool
    get_rarity_id(F.col("tool_cost")).alias("item_rarity_id"),
    F.lit(4).alias("currency_id"),
    clean_cost(F.col("tool_cost")).alias("item_min_price"),
    clean_cost(F.col("tool_cost")).alias("item_max_price"),
    F.lit(None).cast("int").alias("item_min_extra_cost"),
    F.lit(None).cast("int").alias("item_max_extra_cost")
)

# ---- WONDROUS ITEMS ----
wondrous = spark.table("default.wondrous_items").select(
    F.col("wonder_item_name").alias("item_name"),
    F.col("wonder_item_description").alias("item_description"),
    F.lit(None).cast("double").alias("item_weight"),
    F.lit(None).cast("int").alias("item_ac"),
    F.lit(False).alias("item_stealth_disadv"),
    F.lit(None).cast("string").alias("item_damage"),
    F.lit(None).cast("int").alias("damage_type_id"),
    F.lit(None).cast("int").alias("weapon_property_id1"),
    F.lit(None).cast("int").alias("weapon_property_id2"),
    F.lit(None).cast("int").alias("weapon_property_id3"),
    F.lit(None).cast("int").alias("weapon_property_id4"),
    F.lit(None).cast("int").alias("weapon_property_id5"),
    F.lit("63").alias("item_subtype_id"),  # Misc Wondrous
    get_rarity_id(F.col("wonder_item_cost")).alias("item_rarity_id"),
    F.lit(4).alias("currency_id"),
    clean_cost(F.col("wonder_item_cost")).alias("item_min_price"),
    clean_cost(F.col("wonder_item_cost")).alias("item_max_price"),
    F.lit(None).cast("int").alias("item_min_extra_cost"),
    F.lit(None).cast("int").alias("item_max_extra_cost")
)

# ---- ADVENTURING GEAR ----
adv_gear = spark.table("default.adventuring_gear").select(
    F.col("adv_gear_name").alias("item_name"),
    F.col("adv_gear_description").alias("item_description"),
    F.lit(None).cast("double").alias("item_weight"),
    F.lit(None).cast("int").alias("item_ac"),
    F.lit(False).alias("item_stealth_disadv"),
    F.lit(None).cast("string").alias("item_damage"),
    F.lit(None).cast("int").alias("damage_type_id"),
    F.lit(None).cast("int").alias("weapon_property_id1"),
    F.lit(None).cast("int").alias("weapon_property_id2"),
    F.lit(None).cast("int").alias("weapon_property_id3"),
    F.lit(None).cast("int").alias("weapon_property_id4"),
    F.lit(None).cast("int").alias("weapon_property_id5"),
    F.lit("16").alias("item_subtype_id"),  # Misc Gear
    get_rarity_id(F.col("actual_cost")).alias("item_rarity_id"),
    F.lit(4).alias("currency_id"),
    clean_cost(F.col("actual_cost")).alias("item_min_price"),
    clean_cost(F.col("actual_cost")).alias("item_max_price"),
    F.lit(None).cast("int").alias("item_min_extra_cost"),
    F.lit(None).cast("int").alias("item_max_extra_cost")
)

# ---- POTIONS AND OILS ----
potions = spark.table("default.potions_and_oils").select(
    F.col("potion_name").alias("item_name"),
    F.col("potion_description").alias("item_description"),
    F.lit(None).cast("double").alias("item_weight"),
    F.lit(None).cast("int").alias("item_ac"),
    F.lit(False).alias("item_stealth_disadv"),
    F.lit(None).cast("string").alias("item_damage"),
    F.lit(None).cast("int").alias("damage_type_id"),
    F.lit(None).cast("int").alias("weapon_property_id1"),
    F.lit(None).cast("int").alias("weapon_property_id2"),
    F.lit(None).cast("int").alias("weapon_property_id3"),
    F.lit(None).cast("int").alias("weapon_property_id4"),
    F.lit(None).cast("int").alias("weapon_property_id5"),
    F.lit("3").alias("item_subtype_id"),  # Alteration (default for potions)
    get_rarity_id(F.col("potion_cost")).alias("item_rarity_id"),
    F.lit(4).alias("currency_id"),
    clean_cost(F.col("potion_cost")).alias("item_min_price"),
    clean_cost(F.col("potion_cost")).alias("item_max_price"),
    F.lit(None).cast("int").alias("item_min_extra_cost"),
    F.lit(None).cast("int").alias("item_max_extra_cost")
)

# ---- POISONS ----
poisons = spark.table("default.poisons").select(
    F.col("poison_name").alias("item_name"),
    F.col("poison_description").alias("item_description"),
    F.lit(None).cast("double").alias("item_weight"),
    F.lit(None).cast("int").alias("item_ac"),
    F.lit(False).alias("item_stealth_disadv"),
    F.lit(None).cast("string").alias("item_damage"),
    F.lit(None).cast("int").alias("damage_type_id"),
    F.lit(None).cast("int").alias("weapon_property_id1"),
    F.lit(None).cast("int").alias("weapon_property_id2"),
    F.lit(None).cast("int").alias("weapon_property_id3"),
    F.lit(None).cast("int").alias("weapon_property_id4"),
    F.lit(None).cast("int").alias("weapon_property_id5"),
    F.lit("2").alias("item_subtype_id"),  # Poison
    get_rarity_id(F.col("poison_cost")).alias("item_rarity_id"),
    F.lit(4).alias("currency_id"),
    clean_cost(F.col("poison_cost")).alias("item_min_price"),
    clean_cost(F.col("poison_cost")).alias("item_max_price"),
    F.lit(None).cast("int").alias("item_min_extra_cost"),
    F.lit(None).cast("int").alias("item_max_extra_cost")
)

# ---- OTHER ITEMS ----
other = spark.table("default.other_items").select(
    F.col("other_item_name").alias("item_name"),
    F.col("other_item_description").alias("item_description"),
    F.lit(None).cast("double").alias("item_weight"),
    F.lit(None).cast("int").alias("item_ac"),
    F.lit(False).alias("item_stealth_disadv"),
    F.lit(None).cast("string").alias("item_damage"),
    F.lit(None).cast("int").alias("damage_type_id"),
    F.lit(None).cast("int").alias("weapon_property_id1"),
    F.lit(None).cast("int").alias("weapon_property_id2"),
    F.lit(None).cast("int").alias("weapon_property_id3"),
    F.lit(None).cast("int").alias("weapon_property_id4"),
    F.lit(None).cast("int").alias("weapon_property_id5"),
    F.lit("16").alias("item_subtype_id"),  # Misc Gear
    get_rarity_id(F.col("actual_cost")).alias("item_rarity_id"),
    F.lit(4).alias("currency_id"),
    clean_cost(F.col("actual_cost")).alias("item_min_price"),
    clean_cost(F.col("actual_cost")).alias("item_max_price"),
    F.lit(None).cast("int").alias("item_min_extra_cost"),
    F.lit(None).cast("int").alias("item_max_extra_cost")
)

# ---- UNION ALL & assign sequential item_ids ----
all_items = (armor
    .union(weapons)
    .union(tools)
    .union(wondrous)
    .union(adv_gear)
    .union(potions)
    .union(poisons)
    .union(other)
)

w = Window.orderBy(F.monotonically_increasing_id())
all_items_with_id = all_items.withColumn("item_id", F.row_number().over(w))

final = all_items_with_id.select(
    F.col("item_id").cast("int"),
    F.col("item_name").cast("string"),
    F.col("item_description").cast("string"),
    F.col("item_weight").cast("double"),
    F.col("item_ac").cast("int"),
    F.col("item_stealth_disadv").cast("boolean"),
    F.col("item_damage").cast("string"),
    F.col("damage_type_id").cast("int"),
    F.col("weapon_property_id1").cast("int"),
    F.col("weapon_property_id2").cast("int"),
    F.col("weapon_property_id3").cast("int"),
    F.col("weapon_property_id4").cast("int"),
    F.col("weapon_property_id5").cast("int"),
    F.col("item_subtype_id").cast("string"),
    F.col("item_rarity_id").cast("int"),
    F.col("currency_id").cast("int"),
    F.col("item_min_price").cast("int"),
    F.col("item_max_price").cast("int"),
    F.col("item_min_extra_cost").cast("int"),
    F.col("item_max_extra_cost").cast("int")
)

final.write.format("delta").mode("overwrite").saveAsTable("default.items")

print(f"Items loaded: {spark.table('default.items').count()}")
