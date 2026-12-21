# Databricks notebook source
# MAGIC %md
# MAGIC # econ_lib · kingdom economy functions
# MAGIC Function definitions only, no side effects. Load with `%run ./econ_lib`.
# MAGIC
# MAGIC | Function | Builds on | What it does |
# MAGIC |---|---|---|
# MAGIC | `reprice()` | `06_calculate_prices` | Supply/demand price per item from kingdom stock vs baseline |
# MAGIC | `restock()` | `05_pull_items_to_shops` + `09_return_to_warehouse` | Shelves go back to the warehouse, then each shop pulls fresh stock (weighted by availability + specialty) |
# MAGIC | `buy_item()` | `07_buy_item` | Adventurer buys from a shop: unit leaves the kingdom, price goes up |
# MAGIC | `sell_item()` | (new) | Adventurer sells to a shop: unit returns to the kingdom, price goes down |
# MAGIC | `submit_trade()` / `process_trade_queue()` | (new) | The website path: requests are appended to a queue and one processor applies them in order |
# MAGIC | `simulate_day()` | `10_run_simulation` | One day: events, restock, NPC buying/selling, reprice, history snapshot |
# MAGIC
# MAGIC **Why 06 needed replacing:** every item has `item_min_price = item_max_price` (03 loads one cost into both), so 06's
# MAGIC "move toward min/max" formula always lands on the base price. In the original tables no price has ever moved.
# MAGIC Here the band comes from `market_config` (floor/ceiling multipliers per rarity) instead of the item's own min/max.

# COMMAND ----------
import math
import random
from datetime import datetime, timezone

from pyspark.sql import functions as F
from pyspark.sql import Window

WIP = "workspace.dnd_shops_wip"
KINGDOM_KINDS = ("WAREHOUSE", "SHOP")


def _now():
    return datetime.now(timezone.utc)


def current_day():
    return spark.table(f"{WIP}.sim_clock").first()["sim_day"]


def _q(v):
    """SQL literal for a Python value (ints, floats, strings, None)."""
    if v is None:
        return "NULL"
    if isinstance(v, (int, float)):
        return str(v)
    return "'" + str(v).replace("'", "''") + "'"

# COMMAND ----------
# MAGIC %md
# MAGIC ## Pricing
# MAGIC `supply_ratio = kingdom_qty / baseline_qty` (kingdom = warehouse + shop shelves)
# MAGIC
# MAGIC `market_price = base × clamp(supply_ratio ^ -elasticity, floor, ceiling) × event_mult`
# MAGIC
# MAGIC Fewer units in the kingdom → ratio below 1 → price above base. More units → price below base.
# MAGIC Shops then add their own spread: they sell at `market × (1 + markup)` and buy at `market × buy_rate`.

# COMMAND ----------
def _price_sql(item_filter="", day=None):
    day = current_day() if day is None else day
    return f"""
WITH _stock AS (
    SELECT
         item_id
        ,SUM(CASE WHEN owner_kind IN ('WAREHOUSE', 'SHOP') THEN 1 ELSE 0 END)  AS kingdom_qty
        ,SUM(CASE WHEN owner_kind = 'ADVENTURER' THEN 1 ELSE 0 END)            AS adventurer_qty
        ,SUM(CASE WHEN owner_kind = 'NPC' THEN 1 ELSE 0 END)                   AS npc_qty
    FROM {WIP}.holdings
    GROUP BY
         item_id
)
,_events AS (
    SELECT
         item_type_id
        ,EXP(SUM(LN(demand_mult)))       AS event_mult
    FROM {WIP}.kingdom_events
    WHERE
        {day} BETWEEN start_day AND end_day
    GROUP BY
         item_type_id
)
,_calc AS (
    SELECT
         _ki.item_id
        ,_ki.base_price
        ,_ki.baseline_qty
        ,COALESCE(_s.kingdom_qty, 0)                                    AS kingdom_qty
        ,COALESCE(_s.adventurer_qty, 0)                                 AS adventurer_qty
        ,COALESCE(_s.npc_qty, 0)                                        AS npc_qty
        ,COALESCE(_s.kingdom_qty, 0) / _ki.baseline_qty                 AS supply_ratio
        ,CASE
            WHEN COALESCE(_s.kingdom_qty, 0) = 0 THEN _mc.ceiling_mult
            ELSE LEAST(_mc.ceiling_mult, GREATEST(_mc.floor_mult, POW(COALESCE(_s.kingdom_qty, 0) / _ki.baseline_qty, -_mc.elasticity)))
         END                                                            AS supply_mult
        ,COALESCE(_e.event_mult, 1.0)                                   AS event_mult
    FROM {WIP}.kingdom_items _ki
    INNER JOIN {WIP}.market_config _mc
        ON  _mc.rarity_id = _ki.rarity_id
    LEFT JOIN _stock _s
        ON  _s.item_id = _ki.item_id
    LEFT JOIN _events _e
        ON  _e.item_type_id = _ki.item_type_id
    {item_filter}
)

SELECT
     item_id
    ,kingdom_qty
    ,adventurer_qty
    ,npc_qty
    ,baseline_qty
    ,CAST(supply_ratio AS DECIMAL(10,4))                                AS supply_ratio
    ,CAST(supply_mult AS DECIMAL(10,4))                                 AS supply_mult
    ,CAST(event_mult AS DECIMAL(10,4))                                  AS event_mult
    ,CAST(GREATEST(0.01, ROUND(base_price * supply_mult * event_mult, 2)) AS DECIMAL(14,2))  AS market_price
    ,{day}                                                              AS sim_day
    ,CURRENT_TIMESTAMP()                                                AS priced_at
FROM _calc
"""


def reprice(item_ids=None):
    """Recompute market_price. All items when item_ids is None, else just those items (MERGE)."""
    if item_ids is None:
        spark.sql(f"CREATE OR REPLACE TABLE {WIP}.market_prices AS {_price_sql()}")
        return spark.table(f"{WIP}.market_prices").count()

    ids = ", ".join(str(int(i)) for i in set(item_ids))
    spark.sql(f"CREATE OR REPLACE TEMP VIEW _reprice AS {_price_sql(f'WHERE _ki.item_id IN ({ids})')}")
    spark.sql(f"""
MERGE INTO {WIP}.market_prices _mp
USING _reprice _r
    ON  _mp.item_id = _r.item_id
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""")
    return len(set(item_ids))


def snapshot_price_history(day=None):
    day = current_day() if day is None else day
    if not spark.catalog.tableExists(f"{WIP}.price_history"):
        spark.sql(f"CREATE TABLE {WIP}.price_history AS SELECT * FROM {WIP}.market_prices WHERE 1 = 0")
    spark.sql(f"DELETE FROM {WIP}.price_history WHERE sim_day = {day}")
    spark.sql(f"INSERT INTO {WIP}.price_history SELECT * FROM {WIP}.market_prices")


def unit_price_path(market_now, kingdom_qty, baseline_qty, base_price, elasticity, floor_mult, ceiling_mult, event_mult, qty, direction):
    """Per-unit market prices for a multi-unit trade, re-pricing after each unit.
    direction = -1 for a buy (kingdom stock falls), +1 for a sell (stock rises)."""
    prices = []
    k = int(kingdom_qty)
    baseline_qty, base_price, elasticity = float(baseline_qty), float(base_price), float(elasticity)
    floor_mult, ceiling_mult, event_mult = float(floor_mult), float(ceiling_mult), float(event_mult)
    for _ in range(qty):
        if k <= 0:
            mult = ceiling_mult
        else:
            mult = min(ceiling_mult, max(floor_mult, (k / baseline_qty) ** (-elasticity)))
        prices.append(max(0.01, round(base_price * mult * event_mult, 2)))
        k += direction
    return prices

# COMMAND ----------
# MAGIC %md
# MAGIC ## Restock
# MAGIC 1. Every unit on a shop shelf goes back to the warehouse (09's end-of-day return)
# MAGIC 2. Each shop fills its slots per rarity. Items are chosen by weighted random sampling without replacement:
# MAGIC    `key = rand() ^ (1 / weight)`, keep the top N keys, where `weight = warehouse units × specialty_weight` for the shop's item types.
# MAGIC    Plenty of stock → more likely to show up, which is the "shop offers X things based on kingdom stock" rule
# MAGIC 3. Requested units are matched to real warehouse units by row number, so two shops can't both shelve the last unit

# COMMAND ----------
def restock(day=None, seed=None):
    day = current_day() if day is None else day
    seed = random.randint(1, 10**9) if seed is None else seed
    now = _now()

    returned = spark.sql(f"SELECT COUNT(*) AS n FROM {WIP}.holdings WHERE owner_kind = 'SHOP'").first()["n"]
    spark.sql(f"UPDATE {WIP}.holdings SET owner_kind = 'WAREHOUSE', owner_id = 0 WHERE owner_kind = 'SHOP'")

    spark.sql(f"""
CREATE OR REPLACE TEMP VIEW _restock_pick AS
WITH _wh AS (
    SELECT
         item_id
        ,COUNT(*)                       AS wh_units
    FROM {WIP}.holdings
    WHERE
        owner_kind = 'WAREHOUSE'
    GROUP BY
         item_id
)
,_slots AS (
    SELECT
         s.shop_id
        ,_sl.rarity_id
        ,_sl.n_slots
        ,s.units_per_slot[_sl.rarity_id]  AS units_per_slot
        ,s.specialty_type_ids
        ,s.specialty_weight
    FROM {WIP}.shops s
    LATERAL VIEW EXPLODE(s.slots) _sl AS rarity_id, n_slots
    WHERE
        _sl.n_slots > 0
)
,_candidates AS (
    SELECT
         _sl.shop_id
        ,_sl.rarity_id
        ,_sl.n_slots
        ,_sl.units_per_slot
        ,_ki.item_id
        ,_wh.wh_units
        ,_wh.wh_units * CASE WHEN ARRAY_CONTAINS(_sl.specialty_type_ids, _ki.item_type_id) THEN _sl.specialty_weight ELSE 1.0 END  AS weight
    FROM _slots _sl
    INNER JOIN {WIP}.kingdom_items _ki
        ON  _ki.rarity_id = _sl.rarity_id
    INNER JOIN _wh
        ON  _wh.item_id = _ki.item_id
)
,_keyed AS (
    SELECT
         *
        ,POW(RAND({seed}), 1.0 / weight)  AS pick_key
    FROM _candidates
)

SELECT
     shop_id
    ,rarity_id
    ,item_id
    ,LEAST(units_per_slot, wh_units)    AS units_wanted
    ,pick_key
FROM _keyed
QUALIFY ROW_NUMBER() OVER (PARTITION BY shop_id, rarity_id ORDER BY pick_key DESC) <= n_slots
""")

    spark.sql(f"""
CREATE OR REPLACE TEMP VIEW _restock_assign AS
WITH _requests AS (
    SELECT
         _rp.shop_id
        ,_rp.item_id
        ,ROW_NUMBER() OVER (PARTITION BY _rp.item_id ORDER BY _rp.pick_key DESC, _rp.shop_id, _u.u)  AS unit_seq
    FROM _restock_pick _rp
    LATERAL VIEW EXPLODE(SEQUENCE(1, _rp.units_wanted)) _u AS u
)
,_units AS (
    SELECT
         holding_id
        ,item_id
        ,ROW_NUMBER() OVER (PARTITION BY item_id ORDER BY holding_id)  AS unit_seq
    FROM {WIP}.holdings
    WHERE
        owner_kind = 'WAREHOUSE'
)

SELECT
     _u.holding_id
    ,_r.shop_id
    ,_r.item_id
FROM _requests _r
INNER JOIN _units _u
    ON  _u.item_id = _r.item_id
    AND _u.unit_seq = _r.unit_seq
""")

    spark.sql(f"""
CREATE OR REPLACE TABLE {WIP}._restock_batch AS SELECT * FROM _restock_assign
""")
    spark.sql(f"""
MERGE INTO {WIP}.holdings _h
USING {WIP}._restock_batch _b
    ON  _h.holding_id = _b.holding_id
WHEN MATCHED THEN UPDATE SET
     owner_kind  = 'SHOP'
    ,owner_id    = _b.shop_id
""")
    spark.sql(f"""
INSERT INTO {WIP}.ledger (txn_ts, sim_day, txn_type, adventurer_id, shop_id, item_id, holding_id, qty, unit_price, gold_delta, price_before, price_after, source, note)
SELECT
     TIMESTAMP'{now.strftime("%Y-%m-%d %H:%M:%S")}'
    ,{day}
    ,'RESTOCK'
    ,NULL
    ,shop_id
    ,item_id
    ,NULL
    ,COUNT(*)
    ,NULL
    ,NULL
    ,NULL
    ,NULL
    ,'restock'
    ,'warehouse to shelf'
FROM {WIP}._restock_batch
GROUP BY
     shop_id
    ,item_id
""")
    shelved = spark.table(f"{WIP}._restock_batch").count()
    spark.sql(f"DROP TABLE IF EXISTS {WIP}._restock_batch")
    return {"returned": returned, "shelved": shelved, "seed": seed}

# COMMAND ----------
# MAGIC %md
# MAGIC ## Trades
# MAGIC Delta has no multi-table transactions, so each trade validates everything first, then writes in a fixed order
# MAGIC (holdings → gold → ledger) and compensates on failure, like 07 did. The website path goes through the trade queue
# MAGIC so there's only ever one writer.

# COMMAND ----------
def _adventurer(adventurer_id, passcode):
    rows = spark.sql(f"SELECT * FROM {WIP}.adventurers WHERE adventurer_id = {int(adventurer_id)}").collect()
    if not rows:
        return None, f"Adventurer {adventurer_id} not found."
    a = rows[0]
    if passcode is not None and str(passcode) != a["passcode"]:
        return None, "Wrong passcode."
    return a, None


def _item_market(item_id):
    rows = spark.sql(f"""
SELECT
     _ki.item_id
    ,_ki.item_name
    ,CAST(_ki.base_price AS DOUBLE)     AS base_price
    ,_ki.baseline_qty
    ,_ki.item_type_id
    ,CAST(_mc.elasticity AS DOUBLE)     AS elasticity
    ,CAST(_mc.floor_mult AS DOUBLE)     AS floor_mult
    ,CAST(_mc.ceiling_mult AS DOUBLE)   AS ceiling_mult
    ,CAST(_mp.event_mult AS DOUBLE)     AS event_mult
    ,_mp.kingdom_qty
    ,CAST(_mp.market_price AS DOUBLE)   AS market_price
FROM {WIP}.kingdom_items _ki
INNER JOIN {WIP}.market_config _mc
    ON  _mc.rarity_id = _ki.rarity_id
INNER JOIN {WIP}.market_prices _mp
    ON  _mp.item_id = _ki.item_id
WHERE
    _ki.item_id = {int(item_id)}
""").collect()
    return rows[0] if rows else None


def _write_trade(txn_type, adv, shop, m, holding_ids, unit_prices, shop_mult, day, source, note):
    """Apply a validated trade. Buy: shop → adventurer. Sell: adventurer → shop."""
    now = _now()
    qty = len(holding_ids)
    ids = ", ".join(str(int(h)) for h in holding_ids)
    paid = [round(p * shop_mult, 2) for p in unit_prices]
    total = round(sum(paid), 2)

    if txn_type == "BUY":
        new_kind, new_owner = "ADVENTURER", adv["adventurer_id"]
        adv_delta, shop_delta = -total, total
    else:
        new_kind, new_owner = "SHOP", shop["shop_id"]
        adv_delta, shop_delta = total, -total

    spark.sql(f"UPDATE {WIP}.holdings SET owner_kind = '{new_kind}', owner_id = {new_owner}, acquired_at = CURRENT_TIMESTAMP() WHERE holding_id IN ({ids})")
    try:
        spark.sql(f"UPDATE {WIP}.adventurers SET gold = gold + {adv_delta} WHERE adventurer_id = {adv['adventurer_id']}")
        spark.sql(f"UPDATE {WIP}.shops SET gold = gold + {shop_delta} WHERE shop_id = {shop['shop_id']}")
        rows = []
        for h, p, mp in zip(holding_ids, paid, unit_prices):
            rows.append(f"(TIMESTAMP'{now.strftime('%Y-%m-%d %H:%M:%S')}', {day}, '{txn_type}', {adv['adventurer_id']}, {shop['shop_id']}, {m['item_id']}, {int(h)}, 1, {p}, {(-p if txn_type == 'BUY' else p)}, {mp}, NULL, {_q(source)}, {_q(note)})")
        spark.sql(f"""
INSERT INTO {WIP}.ledger (txn_ts, sim_day, txn_type, adventurer_id, shop_id, item_id, holding_id, qty, unit_price, gold_delta, price_before, price_after, source, note)
VALUES {", ".join(rows)}
""")
    except Exception as e:
        back_kind, back_owner = ("SHOP", shop["shop_id"]) if txn_type == "BUY" else ("ADVENTURER", adv["adventurer_id"])
        spark.sql(f"UPDATE {WIP}.holdings SET owner_kind = '{back_kind}', owner_id = {back_owner} WHERE holding_id IN ({ids})")
        raise

    reprice([m["item_id"]])
    new_market = float(spark.sql(f"SELECT market_price FROM {WIP}.market_prices WHERE item_id = {m['item_id']}").first()[0])
    spark.sql(f"UPDATE {WIP}.ledger SET price_after = {new_market} WHERE price_after IS NULL AND txn_type = '{txn_type}' AND item_id = {m['item_id']} AND holding_id IN ({ids})")
    return total, new_market


def buy_item(adventurer_id, passcode, shop_id, item_id, qty=1, max_total=None, source="notebook", note=None):
    """Adventurer buys qty units of item_id off shop_id's shelf. Returns a result dict."""
    day = current_day()
    adv, err = _adventurer(adventurer_id, passcode)
    if err:
        return {"success": False, "message": err}
    shop = spark.sql(f"SELECT * FROM {WIP}.shops WHERE shop_id = {int(shop_id)}").first()
    if shop is None:
        return {"success": False, "message": f"Shop {shop_id} not found."}
    m = _item_market(item_id)
    if m is None:
        return {"success": False, "message": f"Item {item_id} is not in the kingdom catalog."}

    shelf = [r[0] for r in spark.sql(f"""
SELECT holding_id FROM {WIP}.holdings
WHERE
    owner_kind = 'SHOP'
AND owner_id = {int(shop_id)}
AND item_id = {int(item_id)}
ORDER BY holding_id
LIMIT {int(qty)}
""").collect()]
    if len(shelf) < qty:
        return {"success": False, "message": f"{shop['shop_name']} only has {len(shelf)} {m['item_name']} on the shelf."}

    path = unit_price_path(None, m["kingdom_qty"], m["baseline_qty"], m["base_price"], m["elasticity"], m["floor_mult"], m["ceiling_mult"], m["event_mult"], qty, -1)
    mult = 1 + float(shop["markup"])
    total = round(sum(round(p * mult, 2) for p in path), 2)
    if max_total is not None and total > float(max_total):
        return {"success": False, "message": f"Price moved: total is {total} gp, above your limit of {max_total} gp."}
    if float(adv["gold"]) < total:
        return {"success": False, "message": f"{adv['adventurer_name']} has {float(adv['gold']):.2f} gp but needs {total:.2f} gp."}

    paid, new_market = _write_trade("BUY", adv, shop, m, shelf, path, mult, day, source, note)
    return {"success": True, "message": f"{adv['adventurer_name']} bought {qty} × {m['item_name']} from {shop['shop_name']} for {paid:.2f} gp.",
            "total": paid, "market_before": m["market_price"], "market_after": new_market}


def sell_item(adventurer_id, passcode, shop_id, item_id, qty=1, min_total=None, source="notebook", note=None):
    """Adventurer sells qty units of item_id from their bag to shop_id."""
    day = current_day()
    adv, err = _adventurer(adventurer_id, passcode)
    if err:
        return {"success": False, "message": err}
    shop = spark.sql(f"SELECT * FROM {WIP}.shops WHERE shop_id = {int(shop_id)}").first()
    if shop is None:
        return {"success": False, "message": f"Shop {shop_id} not found."}
    m = _item_market(item_id)
    if m is None:
        return {"success": False, "message": f"Item {item_id} is not in the kingdom catalog."}

    bag = [r[0] for r in spark.sql(f"""
SELECT holding_id FROM {WIP}.holdings
WHERE
    owner_kind = 'ADVENTURER'
AND owner_id = {int(adventurer_id)}
AND item_id = {int(item_id)}
ORDER BY holding_id
LIMIT {int(qty)}
""").collect()]
    if len(bag) < qty:
        return {"success": False, "message": f"{adv['adventurer_name']} only has {len(bag)} {m['item_name']}."}

    path = unit_price_path(None, m["kingdom_qty"] + 1, m["baseline_qty"], m["base_price"], m["elasticity"], m["floor_mult"], m["ceiling_mult"], m["event_mult"], qty, 1)
    mult = float(shop["buy_rate"])
    total = round(sum(round(p * mult, 2) for p in path), 2)
    if min_total is not None and total < float(min_total):
        return {"success": False, "message": f"Price moved: offer is {total} gp, below your minimum of {min_total} gp."}
    if float(shop["gold"]) < total:
        return {"success": False, "message": f"{shop['shopkeeper_name']} can't afford it: the till has {float(shop['gold']):.2f} gp."}

    paid, new_market = _write_trade("SELL", adv, shop, m, bag, path, mult, day, source, note)
    return {"success": True, "message": f"{adv['adventurer_name']} sold {qty} × {m['item_name']} to {shop['shop_name']} for {paid:.2f} gp.",
            "total": paid, "market_before": m["market_price"], "market_after": new_market}

# COMMAND ----------
# MAGIC %md
# MAGIC ## Trade queue (the website path)
# MAGIC The web page doesn't write to holdings directly. It appends a request row; `process_trade_queue()` applies
# MAGIC pending requests one at a time, oldest first, and writes the outcome back. One writer means no two buyers can grab the same unit.

# COMMAND ----------
def ensure_trade_queue():
    spark.sql(f"""
CREATE TABLE IF NOT EXISTS {WIP}.trade_requests (
     request_id      BIGINT GENERATED ALWAYS AS IDENTITY
    ,requested_at    TIMESTAMP
    ,adventurer_id   INT
    ,passcode        STRING
    ,action          STRING
    ,shop_id         INT
    ,item_id         INT
    ,qty             INT
    ,price_limit     DECIMAL(14,2)
    ,client_ref      STRING
    ,status          STRING
    ,result_message  STRING
    ,result_total    DECIMAL(14,2)
    ,processed_at    TIMESTAMP
)
""")


def submit_trade(adventurer_id, passcode, action, shop_id, item_id, qty=1, price_limit=None, client_ref=None):
    ensure_trade_queue()
    spark.sql(f"""
INSERT INTO {WIP}.trade_requests (requested_at, adventurer_id, passcode, action, shop_id, item_id, qty, price_limit, client_ref, status)
VALUES (CURRENT_TIMESTAMP(), {int(adventurer_id)}, {_q(passcode)}, {_q(action.upper())}, {int(shop_id)}, {int(item_id)}, {int(qty)}, {_q(price_limit)}, {_q(client_ref)}, 'PENDING')
""")


def process_trade_queue(limit=100):
    ensure_trade_queue()
    pending = spark.sql(f"SELECT * FROM {WIP}.trade_requests WHERE status = 'PENDING' ORDER BY request_id LIMIT {int(limit)}").collect()
    results = []
    for r in pending:
        fn = buy_item if r["action"] == "BUY" else sell_item
        kw = {"max_total": r["price_limit"]} if r["action"] == "BUY" else {"min_total": r["price_limit"]}
        try:
            res = fn(r["adventurer_id"], r["passcode"], r["shop_id"], r["item_id"], r["qty"], source="queue", note=r["client_ref"], **kw)
        except Exception as e:
            res = {"success": False, "message": f"error: {str(e)[:300]}"}
        status = "DONE" if res["success"] else "REJECTED"
        spark.sql(f"""
UPDATE {WIP}.trade_requests
SET
     status = '{status}'
    ,result_message = {_q(res['message'])}
    ,result_total = {_q(res.get('total'))}
    ,processed_at = CURRENT_TIMESTAMP()
WHERE
    request_id = {r['request_id']}
""")
        results.append((r["request_id"], status, res["message"]))
    return results

# COMMAND ----------
# MAGIC %md
# MAGIC ## NPC market day
# MAGIC NPC adventurers keep the market moving between real logins. Set-based (one pass per step, no per-unit loops):
# MAGIC - **Buys:** each shelf unit is bought with probability `p_buy × (base / market)² × event_mult`. Cheap goods move, pricey goods sit
# MAGIC - **Sells:** NPC-held units come back with probability `p_sell × (market / base)²`, sold to a random shop that can afford them
# MAGIC - **Events:** a few days of extra demand (war, plague, festival) or a glut for one item type
# MAGIC
# MAGIC Trades within a day use that morning's price; the reprice at the end of the day settles the new prices.

# COMMAND ----------
EVENT_DECK = [
    ("Orc Warbands on the Border", "The border forts want steel. Weapon demand is up.", 2, 1.6),
    ("Plate Shortage",              "The capital's guard is re-armoring. Armor is scarce.", 3, 1.4),
    ("The Grey Cough",              "A sickness spreads through the lower city. Potions fly off shelves.", 1, 1.8),
    ("Midsummer Fair",              "Traders flood in. Gear is cheap and plentiful.", 5, 0.8),
    ("Arcane Convocation",          "Wizards from three kingdoms are in town, buying anything that glows.", 4, 1.5),
    ("Dragon Hoard Recovered",      "A hoard hits the market. Treasure prices slump.", 6, 0.7),
]


def maybe_start_event(day, rng, chance=0.25):
    active = spark.sql(f"SELECT COUNT(*) AS n FROM {WIP}.kingdom_events WHERE {day} BETWEEN start_day AND end_day").first()["n"]
    if active > 0 or rng.random() > chance:
        return None
    name, blurb, type_id, mult = rng.choice(EVENT_DECK)
    length = rng.randint(3, 6)
    next_id = spark.sql(f"SELECT COALESCE(MAX(event_id), 0) + 1 AS n FROM {WIP}.kingdom_events").first()["n"]
    spark.sql(f"INSERT INTO {WIP}.kingdom_events VALUES ({next_id}, {_q(name)}, {_q(blurb)}, {type_id}, {mult}, {day}, {day + length - 1})")
    return name


def npc_trading(day, seed, p_buy=0.30, p_sell=0.10):
    now = _now().strftime("%Y-%m-%d %H:%M:%S")

    spark.sql(f"""
CREATE OR REPLACE TABLE {WIP}._npc_buys AS
SELECT
     _h.holding_id
    ,_h.item_id
    ,_h.owner_id                                            AS shop_id
    ,ROUND(_mp.market_price * (1 + s.markup), 2)            AS unit_price
    ,_mp.market_price
FROM {WIP}.holdings _h
INNER JOIN {WIP}.market_prices _mp
    ON  _mp.item_id = _h.item_id
INNER JOIN {WIP}.kingdom_items _ki
    ON  _ki.item_id = _h.item_id
INNER JOIN {WIP}.shops s
    ON  s.shop_id = _h.owner_id
WHERE
    _h.owner_kind = 'SHOP'
AND RAND({seed}) < LEAST(0.9, {p_buy} * POW(_ki.base_price / _mp.market_price, 2) * _mp.event_mult)
""")

    spark.sql(f"""
CREATE OR REPLACE TABLE {WIP}._npc_sells AS
WITH _offers AS (
    SELECT
         _h.holding_id
        ,_h.item_id
        ,_mp.market_price
        ,CAST(FLOOR(RAND({seed + 1}) * (SELECT COUNT(*) FROM {WIP}.shops)) AS INT)  AS shop_pick
    FROM {WIP}.holdings _h
    INNER JOIN {WIP}.market_prices _mp
        ON  _mp.item_id = _h.item_id
    INNER JOIN {WIP}.kingdom_items _ki
        ON  _ki.item_id = _h.item_id
    WHERE
        _h.owner_kind = 'NPC'
    AND RAND({seed + 2}) < LEAST(0.9, {p_sell} * POW(_mp.market_price / _ki.base_price, 2))
)
,_shop_order AS (
    SELECT
         shop_id
        ,gold
        ,buy_rate
        ,ROW_NUMBER() OVER (ORDER BY shop_id) - 1   AS shop_pick
    FROM {WIP}.shops
)
,_priced AS (
    SELECT
         _o.holding_id
        ,_o.item_id
        ,_so.shop_id
        ,_so.gold
        ,ROUND(_o.market_price * _so.buy_rate, 2)    AS unit_price
        ,_o.market_price
    FROM _offers _o
    INNER JOIN _shop_order _so
        ON  _so.shop_pick = _o.shop_pick
)

SELECT
     holding_id
    ,item_id
    ,shop_id
    ,unit_price
    ,market_price
FROM _priced
QUALIFY SUM(unit_price) OVER (PARTITION BY shop_id ORDER BY unit_price, holding_id) <= gold
""")

    spark.sql(f"""
MERGE INTO {WIP}.holdings _h
USING (
    SELECT holding_id, 'NPC' AS new_kind, 0 AS new_owner FROM {WIP}._npc_buys
    UNION ALL
    SELECT holding_id, 'SHOP', shop_id FROM {WIP}._npc_sells
) _t
    ON  _h.holding_id = _t.holding_id
WHEN MATCHED THEN UPDATE SET
     owner_kind  = _t.new_kind
    ,owner_id    = _t.new_owner
    ,acquired_at = CURRENT_TIMESTAMP()
""")

    spark.sql(f"""
MERGE INTO {WIP}.shops s
USING (
    SELECT
         shop_id
        ,SUM(gold_change)   AS gold_change
    FROM (
        SELECT shop_id, unit_price AS gold_change FROM {WIP}._npc_buys
        UNION ALL
        SELECT shop_id, -unit_price FROM {WIP}._npc_sells
    )
    GROUP BY
         shop_id
) _g
    ON  s.shop_id = _g.shop_id
WHEN MATCHED THEN UPDATE SET
     gold = s.gold + _g.gold_change
""")

    spark.sql(f"""
INSERT INTO {WIP}.ledger (txn_ts, sim_day, txn_type, adventurer_id, shop_id, item_id, holding_id, qty, unit_price, gold_delta, price_before, price_after, source, note)
SELECT
     TIMESTAMP'{now}'
    ,{day}
    ,txn_type
    ,NULL
    ,shop_id
    ,item_id
    ,NULL
    ,COUNT(*)
    ,CAST(AVG(unit_price) AS DECIMAL(14,2))
    ,CAST(SUM(unit_price) AS DECIMAL(14,2))
    ,CAST(AVG(market_price) AS DECIMAL(14,2))
    ,NULL
    ,'npc'
    ,NULL
FROM (
    SELECT 'NPC_BUY' AS txn_type, shop_id, item_id, unit_price, market_price FROM {WIP}._npc_buys
    UNION ALL
    SELECT 'NPC_SELL', shop_id, item_id, unit_price, market_price FROM {WIP}._npc_sells
)
GROUP BY
     txn_type
    ,shop_id
    ,item_id
""")

    n_buys = spark.table(f"{WIP}._npc_buys").count()
    n_sells = spark.table(f"{WIP}._npc_sells").count()
    spark.sql(f"DROP TABLE IF EXISTS {WIP}._npc_buys")
    spark.sql(f"DROP TABLE IF EXISTS {WIP}._npc_sells")
    return {"npc_buys": n_buys, "npc_sells": n_sells}


def simulate_day(seed=None, event_chance=0.25):
    """Advance the clock one day and run the full cycle. Returns a summary dict."""
    seed = random.randint(1, 10**9) if seed is None else seed
    rng = random.Random(seed)
    spark.sql(f"UPDATE {WIP}.sim_clock SET sim_day = sim_day + 1, updated_at = CURRENT_TIMESTAMP()")
    day = current_day()

    event = maybe_start_event(day, rng, event_chance)
    reprice()
    stock = restock(day, seed)
    npc = npc_trading(day, seed)
    reprice()
    snapshot_price_history(day)
    return {"day": day, "event": event, **stock, **npc}
