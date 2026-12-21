# Databricks notebook source
# MAGIC %md
# MAGIC # 17 · Party trades: buy and sell inside your own party's market
# MAGIC Function definitions, plus an optional demo (`demo=true`). Load from other notebooks with `%run ./17_party_trades`.
# MAGIC
# MAGIC | Rule | How |
# MAGIC |---|---|
# MAGIC | Market must be open | `sync_runs` CHECKOUT row for the day has `market_open = TRUE` (check-in flips it off) |
# MAGIC | You only see your party's shops | Shelf units must have `party_id` = the adventurer's party |
# MAGIC | Prices are fixed all day | `market_prices.market_price` from the last check-in. No reprice per trade |
# MAGIC | Shop gold is per party | Buys and sells move `party_shops.gold` for (day, party, shop), never `shops.gold` (that's the default till) |
# MAGIC
# MAGIC Replaces: `econ_lib.buy_item()` / `sell_item()` for the multiplayer path.
# MAGIC Dropped: `unit_price_path()` and the per-trade `reprice()`. With prices fixed for the day, every unit in a trade costs the same,
# MAGIC and the sell-back exploit guard (pricing a sell at `kingdom_qty + 1`) isn't needed: buy = market × (1 + markup) is always above sell = market × buy_rate.
# MAGIC
# MAGIC Same write order as 07 / econ_lib (holdings → gold → ledger), compensating on failure, since Delta has no multi-table transactions.
# MAGIC In Postgres this becomes one `buy_item` function in one transaction.

# COMMAND ----------
# MAGIC %run ./econ_lib

# COMMAND ----------
# Units adventurers already carried before multiplayer belong to their party
spark.sql(f"""
MERGE INTO {WIP}.holdings _h
USING {WIP}.adventurers _a
    ON  _h.owner_kind = 'ADVENTURER'
    AND _h.owner_id = _a.adventurer_id
WHEN MATCHED AND (_h.party_id IS NULL OR _h.party_id <> _a.party_id) THEN UPDATE SET
     party_id = _a.party_id
""")

# COMMAND ----------
def market_day():
    """The day whose market is open, or None."""
    row = spark.sql(f"""
SELECT MAX(sim_day) AS d
FROM {WIP}.sync_runs
WHERE
    phase = 'CHECKOUT'
AND status = 'DONE'
AND market_open
""").first()
    return row["d"]


def _party_shop(day, party_id, shop_id):
    return spark.sql(f"""
SELECT
     _ps.*
    ,s.shop_name
    ,s.shopkeeper_name
    ,CAST(s.markup AS DOUBLE)       AS markup
    ,CAST(s.buy_rate AS DOUBLE)     AS buy_rate
FROM {WIP}.party_shops _ps
INNER JOIN {WIP}.shops s
    ON  s.shop_id = _ps.shop_id
WHERE
    _ps.sim_day = {int(day)}
AND _ps.party_id = {int(party_id)}
AND _ps.shop_id = {int(shop_id)}
""").first()


def _fixed_price(item_id):
    return spark.sql(f"""
SELECT
     _ki.item_name
    ,CAST(_mp.market_price AS DOUBLE)   AS market_price
FROM {WIP}.kingdom_items _ki
INNER JOIN {WIP}.market_prices _mp
    ON  _mp.item_id = _ki.item_id
WHERE
    _ki.item_id = {int(item_id)}
""").first()


def _party_trade(txn_type, adventurer_id, passcode, shop_id, item_id, qty, limit, source, note):
    day = market_day()
    if day is None:
        return {"success": False, "message": "Markets are closed (sync in progress or not opened yet)."}
    adv, err = _adventurer(adventurer_id, passcode)
    if err:
        return {"success": False, "message": err}
    party = int(adv["party_id"])
    ps = _party_shop(day, party, shop_id)
    if ps is None:
        return {"success": False, "message": f"Shop {shop_id} isn't open for your party today."}
    m = _fixed_price(item_id)
    if m is None:
        return {"success": False, "message": f"Item {item_id} is not in the kingdom catalog."}

    if txn_type == "BUY":
        where = f"owner_kind = 'SHOP' AND owner_id = {int(shop_id)} AND party_id = {party}"
        unit = round(m["market_price"] * (1 + ps["markup"]), 2)
    else:
        where = f"owner_kind = 'ADVENTURER' AND owner_id = {int(adventurer_id)}"
        unit = round(m["market_price"] * ps["buy_rate"], 2)

    units = [r[0] for r in spark.sql(f"""
SELECT holding_id FROM {WIP}.holdings
WHERE
    {where}
AND item_id = {int(item_id)}
ORDER BY holding_id
LIMIT {int(qty)}
""").collect()]
    if len(units) < qty:
        who = ps["shop_name"] if txn_type == "BUY" else adv["adventurer_name"]
        return {"success": False, "message": f"{who} only has {len(units)} {m['item_name']}."}

    total = round(unit * qty, 2)
    if txn_type == "BUY":
        if limit is not None and total > float(limit):
            return {"success": False, "message": f"Total is {total} gp, above your limit of {limit} gp."}
        if float(adv["gold"]) < total:
            return {"success": False, "message": f"{adv['adventurer_name']} has {float(adv['gold']):.2f} gp but needs {total:.2f} gp."}
        new_kind, new_owner, adv_delta = "ADVENTURER", int(adventurer_id), -total
    else:
        if limit is not None and total < float(limit):
            return {"success": False, "message": f"Offer is {total} gp, below your minimum of {limit} gp."}
        if float(ps["gold"]) < total:
            return {"success": False, "message": f"{ps['shopkeeper_name']} can't afford it: the till has {float(ps['gold']):.2f} gp."}
        new_kind, new_owner, adv_delta = "SHOP", int(shop_id), total

    ids = ", ".join(str(int(h)) for h in units)
    back_kind, back_owner = ("SHOP", int(shop_id)) if txn_type == "BUY" else ("ADVENTURER", int(adventurer_id))
    spark.sql(f"UPDATE {WIP}.holdings SET owner_kind = '{new_kind}', owner_id = {new_owner}, party_id = {party}, acquired_at = CURRENT_TIMESTAMP() WHERE holding_id IN ({ids})")
    try:
        spark.sql(f"UPDATE {WIP}.adventurers SET gold = gold + {adv_delta} WHERE adventurer_id = {int(adventurer_id)}")
        spark.sql(f"UPDATE {WIP}.party_shops SET gold = gold - {adv_delta} WHERE sim_day = {day} AND party_id = {party} AND shop_id = {int(shop_id)}")
        ts = _now().strftime("%Y-%m-%d %H:%M:%S")
        rows = ", ".join(
            f"(TIMESTAMP'{ts}', {day}, '{txn_type}', {int(adventurer_id)}, {int(shop_id)}, {int(item_id)}, {int(h)}, 1, {unit}, {(-unit if txn_type == 'BUY' else unit)}, {m['market_price']}, {m['market_price']}, {_q(source)}, {_q(note)}, {party})"
            for h in units)
        spark.sql(f"""
INSERT INTO {WIP}.ledger (txn_ts, sim_day, txn_type, adventurer_id, shop_id, item_id, holding_id, qty, unit_price, gold_delta, price_before, price_after, source, note, party_id)
VALUES {rows}
""")
    except Exception:
        spark.sql(f"UPDATE {WIP}.holdings SET owner_kind = '{back_kind}', owner_id = {back_owner} WHERE holding_id IN ({ids})")
        raise

    verb = "bought" if txn_type == "BUY" else "sold"
    return {"success": True, "total": total, "unit_price": unit,
            "message": f"{adv['adventurer_name']} {verb} {qty} × {m['item_name']} at {ps['shop_name']} for {total:.2f} gp."}


def party_buy(adventurer_id, passcode, shop_id, item_id, qty=1, max_total=None, source="notebook", note=None):
    return _party_trade("BUY", adventurer_id, passcode, shop_id, item_id, qty, max_total, source, note)


def party_sell(adventurer_id, passcode, shop_id, item_id, qty=1, min_total=None, source="notebook", note=None):
    return _party_trade("SELL", adventurer_id, passcode, shop_id, item_id, qty, min_total, source, note)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Demo (only with `demo=true`)
# MAGIC Each party: the richest adventurer buys the cheapest item on their party's shelves, then sells one back.
# MAGIC Plus one cross-party check: an adventurer trying to buy a unit that's only on the other party's shelf must be refused.

# COMMAND ----------
dbutils.widgets.dropdown("demo", "false", ["false", "true"])
if dbutils.widgets.get("demo") == "true":
    day = market_day()
    if day is None:
        r0 = party_buy(*spark.sql(f"SELECT adventurer_id, passcode FROM {WIP}.adventurers LIMIT 1").first(), 3, 1, source="demo")
        dbutils.notebook.exit(f"demo: refused ({r0['message']})" if not r0["success"] else "demo: FAIL, a trade went through on a closed market")
    out = []
    for p in spark.table(f"{WIP}.parties").collect():
        adv = spark.sql(f"SELECT * FROM {WIP}.adventurers WHERE party_id = {p.party_id} ORDER BY gold DESC LIMIT 1").first()
        pick = spark.sql(f"""
SELECT _h.owner_id AS shop_id, _h.item_id
FROM {WIP}.holdings _h
INNER JOIN {WIP}.market_prices _mp
    ON  _mp.item_id = _h.item_id
WHERE
    _h.owner_kind = 'SHOP'
AND _h.party_id = {p.party_id}
ORDER BY _mp.market_price, _h.holding_id
LIMIT 1
""").first()
        r1 = party_buy(adv.adventurer_id, adv.passcode, pick.shop_id, pick.item_id, source="demo")
        r2 = party_sell(adv.adventurer_id, adv.passcode, pick.shop_id, pick.item_id, source="demo")
        out += [(p.party_id, "BUY", r1["success"], r1["message"]), (p.party_id, "SELL", r2["success"], r2["message"])]

    # Cross-party: an item on party 2's shelf that party 1 doesn't have
    cross = spark.sql(f"""
SELECT _h.owner_id AS shop_id, _h.item_id
FROM {WIP}.holdings _h
WHERE
    _h.owner_kind = 'SHOP'
AND _h.party_id = 2
AND NOT EXISTS (
    SELECT 1 FROM {WIP}.holdings _o
    WHERE _o.owner_kind = 'SHOP' AND _o.party_id = 1 AND _o.owner_id = _h.owner_id AND _o.item_id = _h.item_id
)
LIMIT 1
""").first()
    adv1 = spark.sql(f"SELECT * FROM {WIP}.adventurers WHERE party_id = 1 ORDER BY gold DESC LIMIT 1").first()
    r3 = party_buy(adv1.adventurer_id, adv1.passcode, cross.shop_id, cross.item_id, source="demo")
    out.append((1, "CROSS-PARTY BUY (must fail)", not r3["success"], r3["message"]))

    display(spark.createDataFrame(out, "party_id INT, step STRING, ok BOOLEAN, message STRING"))
    ok = all(o[2] for o in out)
    dbutils.notebook.exit(f"demo day {day}: {'PASS' if ok else 'FAIL'} ({sum(o[2] for o in out)}/{len(out)})")
