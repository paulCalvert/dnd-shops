# Databricks notebook source
# MAGIC %md
# MAGIC # return_to_warehouse (09) transactions - Test Notebook
# MAGIC
# MAGIC **Bug:** 09 reports "Returned N items" but logs **0** rows to `transactions`. `default.transactions` has 13 rows total and none to the warehouse, so no return has ever been logged.
# MAGIC
# MAGIC **Root cause:** `shop_inventory = inventory.filter(character_id IN shops)` is a lazy DataFrame. `items_to_return = shop_inventory.count()` runs before the UPDATE, but `transaction_rows = shop_inventory.select(...)` is only evaluated by the `.write` *after* the UPDATE has moved those rows to the warehouse. Spark re-reads the Delta table at that point, the filter matches nothing, and an empty append succeeds silently.
# MAGIC
# MAGIC **Fix (proposed):** collect the log rows before the UPDATE, then write them from the collected list (same code as `wip/notebooks/10_run_simulation.py`).
# MAGIC
# MAGIC Writes only `workspace.dnd_shops_wip.t11*_` tables (rebuilt each run).
# MAGIC
# MAGIC ## Results (2026-12-03, run 2; run 1 hit `transaction_id`, a column default.transactions fills itself, fixed in the proposed code)
# MAGIC | Test | Status | Actual |
# MAGIC |---|---|---|
# MAGIC | TC01 original logs every return | **FAIL (expected: the bug)** | 0 of 8 logged |
# MAGIC | TC02 proposed logs every return | PASS | 8 of 8 |
# MAGIC | TC03 proposed log rows correct | PASS | 8 rows, from shops 2 + 3, to warehouse, value 0, same ids |
# MAGIC | TC04 inventory after | PASS | warehouse 11, player 1, shops 0 |
# MAGIC | TC05 re-run is a no-op | PASS | 0 returned, still 8 logged |
# MAGIC | TC06 real data (default clone) | PASS | original 0 of 12 logged, proposed 12 of 12 |

# COMMAND ----------
from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, LongType, IntegerType, TimestampType
from datetime import datetime, timezone

W = "workspace.dnd_shops_wip"
RESULTS = []

def record(tc, name, expected, actual, ok):
    RESULTS.append((tc, name, str(expected), str(actual), "PASS" if ok else "FAIL"))
    print(f"{tc} {'PASS' if ok else 'FAIL'}: {name}: expected {expected}, got {actual}")

TX_SCHEMA = StructType([
    StructField("inventory_id",      LongType(),      False),
    StructField("item_id",           IntegerType(),   True),
    StructField("item_subtype_id",   IntegerType(),   True),
    StructField("from_character_id", IntegerType(),   True),
    StructField("to_character_id",   IntegerType(),   True),
    StructField("transaction_value", IntegerType(),   True),
    StructField("transaction_date",  TimestampType(), True),
])

# COMMAND ----------
# MAGIC %md
# MAGIC ## Original logic (09, verbatim apart from table names)

# COMMAND ----------
def return_original(T, shop_name=None):
    now = datetime.now(timezone.utc)
    warehouse_row = spark.sql(f"""
        SELECT c.character_id, g.group_id
        FROM {T('characters')} c
        JOIN {T('groups')} g ON g.group_name = 'DnD_Warehouse Internal'
        WHERE c.character_name = 'DnD_Warehouse'
    """).collect()
    if not warehouse_row:
        return {"success": False, "message": "Warehouse character not found.", "items_returned": 0}
    warehouse_char_id, warehouse_group_id = warehouse_row[0][0], warehouse_row[0][1]
    shop_filter = f"AND c.character_name = '{shop_name}'" if shop_name else ""
    shop_rows = spark.sql(f"""
        SELECT c.character_id, c.character_name
        FROM {T('characters')} c
        JOIN {T('character_type')} ct ON c.character_type_id = ct.character_type_id
        WHERE ct.character_type_name = 'Shop'
        AND   c.character_id        != {warehouse_char_id}
        {shop_filter}
    """).collect()
    if not shop_rows:
        return {"success": False, "message": "No shops found to return items from.", "items_returned": 0}
    shop_ids = [row[0] for row in shop_rows]
    shop_inventory = spark.table(T("inventory")).filter(F.col("character_id").isin(shop_ids))
    items_to_return = shop_inventory.count()
    if items_to_return == 0:
        return {"success": True, "message": "No items to return.", "items_returned": 0}
    DeltaTable.forName(spark, T("inventory")).update(
        condition=F.col("character_id").isin(shop_ids),
        set={"character_id": F.lit(warehouse_char_id), "group_id": F.lit(warehouse_group_id)})
    transaction_rows = shop_inventory.select(          # <-- evaluated AFTER the update
        F.col("inventory_id"),
        F.col("item_id").cast("int"),
        F.col("item_subtype_id").cast("int"),
        F.col("character_id").cast("int").alias("from_character_id"),
        F.lit(warehouse_char_id).cast("int").alias("to_character_id"),
        F.lit(0).cast("int").alias("transaction_value"),
        F.lit(now).alias("transaction_date"))
    transaction_rows.write.format("delta").mode("append").saveAsTable(T("transactions"))
    return {"success": True, "message": f"Returned {items_to_return} items.", "items_returned": items_to_return}

# COMMAND ----------
# MAGIC %md
# MAGIC ## Proposed logic (same as 10_run_simulation.py)

# COMMAND ----------
def return_proposed(T, shop_name=None):
    now = datetime.now(timezone.utc)
    r = spark.sql(f"""SELECT c.character_id, g.group_id
                      FROM {T('characters')} c JOIN {T('groups')} g ON g.group_name = :grp
                      WHERE c.character_name = :name""",
                  args={"grp": "DnD_Warehouse Internal", "name": "DnD_Warehouse"}).collect()
    if not r:
        return {"success": False, "message": "Warehouse character not found.", "items_returned": 0}
    wh_char, wh_group = r[0][0], r[0][1]
    shops = spark.sql(f"""
        SELECT c.character_id, c.character_name
        FROM {T('characters')} c
        JOIN {T('character_type')} ct ON c.character_type_id = ct.character_type_id
        WHERE ct.character_type_name = 'Shop' AND c.character_id != :wh""", args={"wh": wh_char}).collect()
    if shop_name:
        shops = [s for s in shops if s[1] == shop_name]
    if not shops:
        return {"success": False, "message": "No shops found to return items from.", "items_returned": 0}
    shop_ids = [s[0] for s in shops]
    log_rows = (spark.table(T("inventory")).filter(F.col("character_id").isin(shop_ids))
                .select("inventory_id", "item_id", "item_subtype_id",
                        F.col("character_id").alias("from_character_id")).collect())   # materialized BEFORE the update
    if not log_rows:
        return {"success": True, "message": "No items to return.", "items_returned": 0}
    DeltaTable.forName(spark, T("inventory")).update(
        condition=F.col("character_id").isin(shop_ids),
        set={"character_id": F.lit(wh_char), "group_id": F.lit(wh_group)})
    tx_schema = spark.table(T("transactions")).schema
    log = (spark.createDataFrame(log_rows)
           .select("inventory_id", "item_id", "item_subtype_id", "from_character_id",
                   F.lit(wh_char).alias("to_character_id"), F.lit(0).alias("transaction_value"),
                   F.lit(now).alias("transaction_date")))
    # Only the log's columns: default.transactions also has transaction_id, which it fills itself
    log.select(*[F.col(f.name).cast(f.dataType) for f in tx_schema if f.name in log.columns]) \
       .write.format("delta").mode("append").saveAsTable(T("transactions"))
    return {"success": True, "message": f"Returned {len(log_rows)} items.", "items_returned": len(log_rows)}

# COMMAND ----------
# MAGIC %md
# MAGIC ## Fixture: warehouse + 2 shops + 1 player
# MAGIC Shop A holds 5 units, Shop B 3, the warehouse 3, the player 1. A correct return moves and logs exactly 8.

# COMMAND ----------
def build_fixture(prefix):
    T = lambda n: f"{W}.{prefix}{n}"
    spark.createDataFrame([(1, "Shop"), (2, "Player")], "character_type_id INT, character_type_name STRING") \
         .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("character_type"))
    spark.createDataFrame([(1, "DnD_Warehouse", 1), (2, "Shop A", 1), (3, "Shop B", 1), (4, "Player P", 2)],
                          "character_id INT, character_name STRING, character_type_id INT") \
         .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("characters"))
    spark.createDataFrame([(10, "DnD_Warehouse Internal"), (11, "Imperial Guard")], "group_id INT, group_name STRING") \
         .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("groups"))
    owners = [2] * 5 + [3] * 3 + [1] * 3 + [4]
    groups = {1: 10, 2: 11, 3: 11, 4: 11}
    spark.createDataFrame([(i + 1, c, groups[c], 100 + i, 1, 50) for i, c in enumerate(owners)],
                          "inventory_id LONG, character_id INT, group_id INT, item_id INT, item_subtype_id INT, current_value INT") \
         .write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("inventory"))
    spark.createDataFrame([], TX_SCHEMA).write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(T("transactions"))
    return T

# COMMAND ----------
# MAGIC %md
# MAGIC # Test Plan
# MAGIC ### Test Case 01: Original logic logs every returned unit (expected to FAIL: this is the bug)
# MAGIC ### Test Case 02: Proposed logic logs every returned unit
# MAGIC ### Test Case 03: Proposed log rows are right (from = the shop, to = warehouse, value 0, same inventory_ids)
# MAGIC ### Test Case 04: Inventory after the return (shops empty, warehouse 11, player untouched)
# MAGIC ### Test Case 05: Re-run returns and logs nothing
# MAGIC ### Test Case 06: Real data (clone of default), original vs proposed

# COMMAND ----------
T = build_fixture("t11o_")
res = return_original(T)
logged = spark.table(T("transactions")).count()
record("TC01", "original: logged rows = reported returns", res["items_returned"], logged, logged == res["items_returned"] == 8)

# COMMAND ----------
T = build_fixture("t11p_")
moving = {r[0]: r[1] for r in spark.table(T("inventory")).filter("character_id IN (2, 3)").select("inventory_id", "character_id").collect()}
res = return_proposed(T)
tx = spark.table(T("transactions"))
logged = tx.count()
record("TC02", "proposed: logged rows = reported returns", res["items_returned"], logged, logged == res["items_returned"] == 8)

rows = tx.collect()
ok = (len(rows) == 8 and {r.inventory_id: r.from_character_id for r in rows} == moving
      and all(r.to_character_id == 1 and r.transaction_value == 0 and r.transaction_date is not None for r in rows))
record("TC03", "proposed: from=shop, to=warehouse, value 0, same ids", "8 correct rows",
       f"{len(rows)} rows, from {sorted(set(r.from_character_id for r in rows))}", ok)

after = {r[0]: r[1] for r in spark.table(T("inventory")).groupBy("character_id").count().collect()}
record("TC04", "inventory after: warehouse 11, player 1, shops 0", {1: 11, 4: 1}, after, after == {1: 11, 4: 1})

res2 = return_proposed(T)
record("TC05", "re-run: nothing returned, nothing logged", (0, 8), (res2["items_returned"], spark.table(T("transactions")).count()),
       res2["items_returned"] == 0 and spark.table(T("transactions")).count() == 8)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Test Case 06: Real data
# MAGIC Fresh clones of the 5 default tables 09 touches (read from default only), once per version. Default is never written.

# COMMAND ----------
def clone_default(prefix):
    for t in ["characters", "character_type", "groups", "inventory", "transactions"]:
        spark.sql(f"CREATE OR REPLACE TABLE {W}.{prefix}{t} AS SELECT * FROM workspace.default.{t}")
    return lambda n: f"{W}.{prefix}{n}"

real = {}
for label, fn, prefix in [("original", return_original, "t11ro_"), ("proposed", return_proposed, "t11rp_")]:
    T = clone_default(prefix)
    before = spark.table(T("transactions")).count()
    r = fn(T)
    real[label] = (r["items_returned"], spark.table(T("transactions")).count() - before)
    print(f"real data, {label}: returned {real[label][0]}, logged {real[label][1]}")
record("TC06", "real data: proposed logs what it returns (original shown for contrast)",
       f"proposed {real['proposed'][0]} = {real['proposed'][0]}",
       f"original {real['original'][1]}/{real['original'][0]} logged, proposed {real['proposed'][1]}/{real['proposed'][0]}",
       real["proposed"][0] == real["proposed"][1] and real["proposed"][0] == real["original"][0])

# COMMAND ----------
display(spark.createDataFrame(RESULTS, "test_case STRING, check STRING, expected STRING, actual STRING, status STRING"))
dbutils.notebook.exit(" | ".join(f"{r[0]} {r[4]} ({r[3]})" for r in RESULTS))
