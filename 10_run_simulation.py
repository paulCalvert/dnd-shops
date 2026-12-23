# Databricks notebook source
# LEGACY (2026-12). Kept for history and the SQL Server -> PySpark migration comments.
# Replaced by 14_simulate_days in wip/ (README "Legacy" table). Do not run against workspace.default:
# it writes the old inventory model.

# MAGIC %md
# MAGIC # 10_run_simulation (WIP review copy, 2026-12-03, NOT RUN)
# MAGIC Daily cycle on the original model (`characters` / `groups` / `inventory` / `transactions`): return unsold → restock shops → reprice.
# MAGIC
# MAGIC **Fixes vs the Git-folder 10** (review notes: `docs/10_run_simulation_review.md`):
# MAGIC 1. The original's `# %run ./05...` lines are plain comments, so `return_to_warehouse()` / `pull_items_to_shop()` / `calculate_prices()` were never defined → `NameError` on the first phase. And `%run` wouldn't have worked as-is anyway: 05 has no `pull_items_to_shop()` function (it's a top-level script), and 06/09 run themselves at the bottom (a %run would reprice + return stock as a side effect). This copy defines all three functions inline
# MAGIC 2. 09 logged **zero** return transactions: it built the log from `inventory WHERE character_id IN shops` *after* the UPDATE had moved those rows to the warehouse (lazy DataFrame read after the write). Now the rows are collected before the move
# MAGIC 3. 06's MERGE joined on `item_subtype_id =`, which never matches NULL subtypes. Now null-safe (`<=>`). (default.inventory has no NULL subtypes today, so this is hardening)
# MAGIC 4. 06 cast prices with `.cast("int")`. Now it casts to whatever type `inventory.current_value` is, so a DECIMAL gp column (DND-9) keeps its cents
# MAGIC 5. Schema is a widget. Writing `default` needs `allow_default = yes` (Paul's OK); WIP has no tables for this model
# MAGIC
# MAGIC Replaces: DnDShop_PullItems + DnDShop_WarehouseToShops (05), DnDShop_CalculateCurrentValues (06), the return-to-warehouse step (09)

# COMMAND ----------
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from datetime import datetime, timezone

# Default target = a sandbox in WIP: sim_* clones of the 6 default tables (made by clone_sandbox below)
dbutils.widgets.text("schema", "workspace.dnd_shops_wip")
dbutils.widgets.text("table_prefix", "sim_")
dbutils.widgets.dropdown("clone_sandbox", "no", ["no", "yes"])   # yes = (re)build sim_* from default first
dbutils.widgets.dropdown("allow_default", "no", ["no", "yes"])
SCHEMA = dbutils.widgets.get("schema").strip()
PREFIX = dbutils.widgets.get("table_prefix").strip()
if SCHEMA.split(".")[-1] == "default" and dbutils.widgets.get("allow_default") != "yes":
    raise ValueError(f"Refusing to write {SCHEMA}: set allow_default=yes only with Paul's OK")
T = lambda name: f"{SCHEMA}.{PREFIX}{name}"

if dbutils.widgets.get("clone_sandbox") == "yes":
    if SCHEMA.split(".")[-1] == "default" or not PREFIX:
        raise ValueError("clone_sandbox needs a non-default schema and a table_prefix")
    for t in ["characters", "character_type", "groups", "inventory", "items", "transactions"]:
        spark.sql(f"CREATE OR REPLACE TABLE {T(t)} AS SELECT * FROM workspace.default.{t}")
    print(f"sandbox rebuilt from default: {T('*')}")

WAREHOUSE_CHARACTER = "DnD_Warehouse"
WAREHOUSE_GROUP = "DnD_Warehouse Internal"

# COMMAND ----------
# Shop configuration: edit to change stock levels
SHOPS = [
    {
        "shop_name":  "The Copper Scarab",
        "group_name": "Imperial Guard",
        "rarity_counts": {1: 8, 2: 3, 3: 2, 4: 0, 5: 0},  # Common, Uncommon, Rare, Very Rare, Legendary
    },
]

# COMMAND ----------
def _one(sql, args=None):
    rows = spark.sql(sql, args=args or {}).collect()
    return rows[0] if rows else None

def _warehouse():
    r = _one(f"""SELECT c.character_id, g.group_id
                 FROM {T('characters')} c JOIN {T('groups')} g ON g.group_name = :grp
                 WHERE c.character_name = :name""", {"grp": WAREHOUSE_GROUP, "name": WAREHOUSE_CHARACTER})
    return (r[0], r[1]) if r else (None, None)

def _log(rows_df):
    rows_df.write.format("delta").mode("append").saveAsTable(T("transactions"))

# COMMAND ----------
# MAGIC %md
# MAGIC ## Phase 1: return unsold stock (was 09)

# COMMAND ----------
def return_to_warehouse(shop_name=None):
    now = datetime.now(timezone.utc)
    wh_char, wh_group = _warehouse()
    if wh_char is None:
        return {"success": False, "message": "Warehouse character not found.", "items_returned": 0}

    shops = spark.sql(f"""
        SELECT c.character_id, c.character_name
        FROM {T('characters')} c
        JOIN {T('character_type')} ct ON c.character_type_id = ct.character_type_id
        WHERE ct.character_type_name = 'Shop' AND c.character_id != :wh""",
        args={"wh": wh_char}).collect()
    if shop_name:
        shops = [r for r in shops if r[1] == shop_name]
    if not shops:
        return {"success": False, "message": "No shops found to return items from.", "items_returned": 0}
    shop_ids = [r[0] for r in shops]

    # FIX 2: materialize the log rows BEFORE the update. The original read this lazily afterwards,
    # when the rows already belonged to the warehouse, so it always logged 0 transactions
    log_rows = (spark.table(T("inventory")).filter(F.col("character_id").isin(shop_ids))
                .select("inventory_id", "item_id", "item_subtype_id",
                        F.col("character_id").alias("from_character_id")).collect())
    if not log_rows:
        return {"success": True, "message": "No items to return: shops are already empty.", "items_returned": 0}

    DeltaTable.forName(spark, T("inventory")).update(
        condition=F.col("character_id").isin(shop_ids),
        set={"character_id": F.lit(wh_char), "group_id": F.lit(wh_group)})

    tx_schema = spark.table(T("transactions")).schema
    log = (spark.createDataFrame(log_rows)
           .select(F.col("inventory_id"), F.col("item_id"), F.col("item_subtype_id"), F.col("from_character_id"),
                   F.lit(wh_char).alias("to_character_id"),
                   F.lit(0).alias("transaction_value"),          # no money changes on return
                   F.lit(now).alias("transaction_date")))
    _log(log.select(*[F.col(f.name).cast(f.dataType) for f in tx_schema if f.name in log.columns]))
    return {"success": True, "message": f"Returned {len(log_rows)} items from {[r[1] for r in shops]}.",
            "items_returned": len(log_rows)}

# COMMAND ----------
# MAGIC %md
# MAGIC ## Phase 2: restock a shop (was 05, a script; now a function)

# COMMAND ----------
def pull_items_to_shop(shop_name, group_name, rarity_counts):
    now = datetime.now(timezone.utc)
    wh_char, _ = _warehouse()
    shop = _one(f"SELECT character_id FROM {T('characters')} WHERE character_name = :n", {"n": shop_name})
    grp = _one(f"SELECT group_id FROM {T('groups')} WHERE group_name = :n", {"n": group_name})
    if wh_char is None or shop is None or grp is None:
        return {"success": False, "message": f"Missing warehouse/shop/group for {shop_name}.", "items_transferred": 0}
    shop_id, group_id = shop[0], grp[0]

    inv = spark.table(T("inventory"))
    already = inv.filter((F.col("character_id") == shop_id) & (F.col("group_id") == group_id)).count()
    if already > 0:   # same idempotency rule as the stored proc
        return {"success": True, "message": f"{shop_name} already has {already} items: no transfer.", "items_transferred": 0}

    wh_inv = inv.filter(F.col("character_id") == wh_char).join(
        spark.table(T("items")).select("item_id", "item_rarity_id"), "item_id")
    selected = []
    for rarity_id, count in rarity_counts.items():
        if count:
            # ORDER BY NEWID() → F.rand() (same idea, Spark-native)
            selected += [r[0] for r in wh_inv.filter(F.col("item_rarity_id") == rarity_id)
                                              .orderBy(F.rand()).limit(count).select("inventory_id").collect()]
    if not selected:
        return {"success": True, "message": f"Warehouse had nothing to pull for {shop_name}.", "items_transferred": 0}

    DeltaTable.forName(spark, T("inventory")).update(
        condition=F.col("inventory_id").isin(selected),
        set={"character_id": F.lit(shop_id), "group_id": F.lit(group_id)})

    # Reading after the update is correct here: filtered by inventory_id, not owner
    tx_schema = spark.table(T("transactions")).schema
    log = (spark.table(T("inventory")).filter(F.col("inventory_id").isin(selected))
           .select("inventory_id", "item_id", "item_subtype_id",
                   F.lit(wh_char).alias("from_character_id"), F.lit(shop_id).alias("to_character_id"),
                   F.col("current_value").alias("transaction_value"), F.lit(now).alias("transaction_date")))
    _log(log.select(*[F.col(f.name).cast(f.dataType) for f in tx_schema if f.name in log.columns]))
    return {"success": True, "message": f"Transferred {len(selected)} items to {shop_name}.", "items_transferred": len(selected)}

# COMMAND ----------
# MAGIC %md
# MAGIC ## Phase 3: reprice (was 06)

# COMMAND ----------
def calculate_prices():
    player_ids = [r[0] for r in spark.table(T("characters"))
                  .join(spark.table(T("character_type")).filter(F.col("character_type_name") == "Player"), "character_type_id")
                  .select("character_id").collect()]
    item_prices = spark.table(T("items")).select("item_id", "item_min_price", "item_max_price").withColumn(
        "base_value",
        F.when(F.col("item_max_price").isNull(), F.col("item_min_price").cast("double"))
         .otherwise(((F.col("item_min_price") + F.col("item_max_price")) / 2).cast("double")))
    inv = spark.table(T("inventory"))
    total = inv.groupBy("item_id", "item_subtype_id").agg(F.count("inventory_id").alias("total_item_count"))
    shop = (inv.filter(~F.col("character_id").isin(player_ids))
               .groupBy("item_id", "item_subtype_id").agg(F.count("inventory_id").alias("shop_item_count")))

    value_type = inv.schema["current_value"].dataType   # FIX 4: was .cast("int")
    pct = F.col("pct_shop_owned")
    prices = (item_prices.join(total, "item_id")
              .join(shop, ["item_id", "item_subtype_id"], "left")
              .withColumn("shop_item_count", F.coalesce("shop_item_count", F.lit(0)))
              .withColumn("pct_shop_owned", (F.col("shop_item_count") / F.col("total_item_count")).cast("double"))
              .withColumn("current_value",
                  F.when(F.col("item_max_price").isNull(), F.col("base_value") * pct)
                   .when(pct < 0.5, F.col("base_value") + (F.col("item_max_price") - F.col("base_value")) * (1 - pct))
                   .otherwise(F.col("base_value") - (F.col("base_value") - F.col("item_min_price")) * (1 - pct))
                   .cast(value_type))
              .select("item_id", "item_subtype_id", "current_value").distinct())

    (DeltaTable.forName(spark, T("inventory")).alias("inv")
       .merge(prices.alias("p"), "inv.item_id = p.item_id AND inv.item_subtype_id <=> p.item_subtype_id")  # FIX 3
       .whenMatchedUpdate(set={"current_value": "p.current_value"}).execute())
    n = prices.count()
    return {"success": True, "message": f"Prices recalculated for {n} item+subtype combinations.", "combinations_updated": n}

# COMMAND ----------
# MAGIC %md
# MAGIC ## Runner

# COMMAND ----------
def run_simulation(shops=None):
    shops = shops or SHOPS
    summary = {"return": None, "restock": [], "prices": None}

    print("PHASE 1: return unsold items to the warehouse")
    summary["return"] = r = return_to_warehouse()
    print(f"  {r}")
    if not r["success"]:
        print("Phase 1 failed: stopping.")
        return summary

    print("PHASE 2: restock shops")
    for s in shops:
        r = pull_items_to_shop(s["shop_name"], s["group_name"], s["rarity_counts"])
        summary["restock"].append({"shop": s["shop_name"], "result": r})
        print(f"  {s['shop_name']}: {r}")

    print("PHASE 3: recalculate prices")
    summary["prices"] = r = calculate_prices()
    print(f"  {r}")
    return summary

result = run_simulation()
dbutils.notebook.exit(str({"returned": result["return"]["items_returned"] if result["return"] else None,
                           "restocked": sum(x["result"]["items_transferred"] for x in result["restock"]),
                           "prices": result["prices"]["combinations_updated"] if result["prices"] else None}))
