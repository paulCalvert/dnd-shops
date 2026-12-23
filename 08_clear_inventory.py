# LEGACY (2026-12). Kept for history and the SQL Server -> PySpark migration comments.
# Replaced by 11_wip_setup reset=true in wip/ (README "Legacy" table). Do not run against workspace.default:
# it writes the old inventory model.

# ================================================
# 08_clear_inventory.py
# DnD Shops ΓÇö Reset inventory and transactions
# Translated from DnDShop_ClearInventory stored proc
#
# WARNING: This wipes all inventory and transaction
# data. Re-run 04_populate_inventory.py afterwards
# to reseed the warehouse.
# ================================================

CONFIRM = False  # Set to True to actually run

if not CONFIRM:
    inventory_count    = spark.table("default.inventory").count()
    transaction_count  = spark.table("default.transactions").count()
    print(f"DRY RUN ΓÇö no changes made.")
    print(f"Would delete: {inventory_count} inventory rows, {transaction_count} transaction rows.")
    print(f"\nSet CONFIRM = True to execute.")
else:
    spark.sql("DELETE FROM default.inventory")
    spark.sql("DELETE FROM default.transactions")
    print("Inventory and transactions cleared.")
    print("Re-run 04_populate_inventory.py to reseed the warehouse.")