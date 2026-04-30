# Databricks notebook source
# ================================================
# 10_run_simulation.py
# DnD Shops ΓÇö Daily simulation orchestrator
#
# Runs the full daily shop cycle:
#   1. Return all unsold items to warehouse
#   2. Pull fresh stock into each shop
#   3. Recalculate prices based on supply/demand
#
# Usage:
#   run_simulation()              # uses default shop config below
#   run_simulation(shops=[...])   # override shops at call time
# ================================================

# %run ./05_pull_items_to_shops
# %run ./06_calculate_prices
# %run ./09_return_to_warehouse

# NOTE: In Databricks Free Edition, paste the bodies of
# pull_items_to_shop(), calculate_prices(), and return_to_warehouse()
# into this notebook (or use %run if your workspace supports it).
# The runner cell below assumes those functions are already defined.

# COMMAND ----------

# ------------------------------------------------
# Shop configuration ΓÇö edit this to change stock levels
# ------------------------------------------------

SHOPS = [
    {
        "shop_name":  "The Copper Scarab",
        "group_name": "Imperial Guard",
        "rarity_counts": {
            1: 8,   # Common
            2: 3,   # Uncommon
            3: 2,   # Rare
            4: 0,   # Very Rare
            5: 0,   # Legendary
        },
    },
    # Add more shops here as they are created, e.g.:
    # {
    #     "shop_name":  "Zem's Oddities",
    #     "group_name": "Imperial Guard",
    #     "rarity_counts": {1: 5, 2: 2, 3: 1, 4: 0, 5: 0},
    # },
]

# COMMAND ----------

# ------------------------------------------------
# Runner ΓÇö run this cell to execute the daily cycle
# ------------------------------------------------

def run_simulation(shops=None):
    """
    Executes the full daily shop simulation cycle.
    Returns a summary dict with results for each phase.
    """
    if shops is None:
        shops = SHOPS

    summary = {
        "return":  None,
        "restock": [],
        "prices":  None,
    }

    # ΓöÇΓöÇ Phase 1: Return unsold items to warehouse ΓöÇΓöÇ
    print("=" * 50)
    print("PHASE 1 ΓÇö Returning unsold items to warehouse")
    print("=" * 50)
    result = return_to_warehouse()
    summary["return"] = result
    print(f"  Success:        {result['success']}")
    print(f"  Message:        {result['message']}")
    print(f"  Items returned: {result['items_returned']}")

    if not result["success"]:
        print("\nPhase 1 failed ΓÇö stopping simulation.")
        return summary

    # ΓöÇΓöÇ Phase 2: Pull fresh stock into each shop ΓöÇΓöÇ
    print()
    print("=" * 50)
    print("PHASE 2 ΓÇö Restocking shops")
    print("=" * 50)
    for shop_config in shops:
        result = pull_items_to_shop(
            shop_name     = shop_config["shop_name"],
            group_name    = shop_config["group_name"],
            rarity_counts = shop_config["rarity_counts"],
        )
        summary["restock"].append({
            "shop":   shop_config["shop_name"],
            "result": result,
        })
        print(f"  {shop_config['shop_name']}")
        print(f"    Success:          {result['success']}")
        print(f"    Message:          {result['message']}")
        print(f"    Items transferred: {result['items_transferred']}")

    # ΓöÇΓöÇ Phase 3: Recalculate prices ΓöÇΓöÇ
    print()
    print("=" * 50)
    print("PHASE 3 ΓÇö Recalculating prices")
    print("=" * 50)
    result = calculate_prices()
    summary["prices"] = result
    print(f"  Success:              {result['success']}")
    print(f"  Message:              {result['message']}")
    print(f"  Combinations updated: {result['combinations_updated']}")

    print()
    print("=" * 50)
    print("Simulation complete.")
    print("=" * 50)

    return summary


result = run_simulation()