"""Export a read-only snapshot of dnd_shops_wip for the web page → wip/web/data.json."""
import json
import os
import subprocess
import tempfile
import time
from datetime import datetime, timezone

PROFILE = "dnd-shops"
_CFG = __import__("json").load(open(__import__("os").path.join(__import__("os").path.dirname(__import__("os").path.abspath(__file__)), "local_config.json")))  # gitignored: warehouse_id, wip_folder
WAREHOUSE = _CFG["warehouse_id"]
DBX = r"C:\Users\Paul\AppData\Local\Microsoft\WinGet\Links\databricks.exe"
W = "workspace.dnd_shops_wip"
OUT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "web", "data.json")


def cli(args):
    p = subprocess.run([DBX] + args + ["--profile", PROFILE], capture_output=True, text=True, timeout=180)
    if p.returncode != 0:
        raise SystemExit(p.stderr or p.stdout)
    return json.loads(p.stdout)


def q(sql):
    body = {"warehouse_id": WAREHOUSE, "statement": sql, "wait_timeout": "50s", "on_wait_timeout": "CONTINUE", "format": "JSON_ARRAY", "disposition": "INLINE"}
    fd, path = tempfile.mkstemp(suffix=".json")
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(body, fh)
    try:
        res = cli(["api", "post", "/api/2.0/sql/statements", "--json", "@" + path])
    finally:
        os.remove(path)
    sid = res["statement_id"]
    while res["status"]["state"] in ("PENDING", "RUNNING"):
        time.sleep(3)
        res = cli(["api", "get", f"/api/2.0/sql/statements/{sid}"])
    if res["status"]["state"] != "SUCCEEDED":
        raise SystemExit(res["status"])
    cols = [c["name"] for c in res["manifest"]["schema"]["columns"]]
    types = [c["type_name"] for c in res["manifest"]["schema"]["columns"]]
    rows = list(res.get("result", {}).get("data_array", []) or [])
    nxt = res.get("result", {}).get("next_chunk_index")
    while nxt is not None:
        ch = cli(["api", "get", f"/api/2.0/sql/statements/{sid}/result/chunks/{nxt}"])
        rows += ch.get("data_array", []) or []
        nxt = ch.get("next_chunk_index")

    def conv(v, t):
        if v is None:
            return None
        if t in ("INT", "LONG", "SHORT", "BYTE"):
            return int(v)
        if t in ("DECIMAL", "DOUBLE", "FLOAT"):
            return float(v)
        if t == "BOOLEAN":
            return v in (True, "true")
        if t in ("ARRAY", "MAP"):
            return json.loads(v)
        return v

    return [{c: conv(v, t) for c, v, t in zip(cols, r, types)} for r in rows]


snap = {"generated_at": datetime.now(timezone.utc).isoformat(timespec="seconds")}
snap["sim_day"] = q(f"SELECT sim_day FROM {W}.sim_clock")[0]["sim_day"]
snap["config"] = q(f"SELECT rarity_id, rarity_name, CAST(elasticity AS DOUBLE) AS elasticity, CAST(floor_mult AS DOUBLE) AS floor_mult, CAST(ceiling_mult AS DOUBLE) AS ceiling_mult FROM {W}.market_config ORDER BY rarity_id")
snap["items"] = q(f"""
SELECT
     _ki.item_id AS id
    ,_ki.item_name AS name
    ,LEFT(_ki.item_description, 320) AS description
    ,_ki.item_type_id AS type_id
    ,_ki.item_type_name AS type
    ,_ki.item_subtype_name AS subtype
    ,_ki.rarity_id
    ,CAST(_ki.base_price AS DOUBLE) AS base
    ,_ki.baseline_qty AS baseline
    ,_ki.item_damage AS damage
    ,_ki.item_ac AS ac
    ,_mp.kingdom_qty
    ,CAST(_mp.market_price AS DOUBLE) AS market
FROM {W}.kingdom_items _ki
INNER JOIN {W}.market_prices _mp
    ON  _mp.item_id = _ki.item_id
ORDER BY _ki.item_id
""")
snap["shops"] = q(f"SELECT shop_id AS id, shop_name AS name, shopkeeper_name AS keeper, shopkeeper_blurb AS blurb, district, specialty_type_ids AS specialty, CAST(markup AS DOUBLE) AS markup, CAST(buy_rate AS DOUBLE) AS buy_rate, CAST(gold AS DOUBLE) AS gold FROM {W}.shops ORDER BY shop_id")
snap["shelves"] = q(f"SELECT owner_id AS shop_id, item_id, COUNT(*) AS units FROM {W}.holdings WHERE owner_kind = 'SHOP' GROUP BY 1, 2 ORDER BY 1, 2")
snap["parties"] = q(f"SELECT party_id AS id, party_name AS name FROM {W}.parties ORDER BY party_id")
snap["adventurers"] = q(f"SELECT adventurer_id AS id, adventurer_name AS name, party_id, class_name, level, CAST(gold AS DOUBLE) AS gold, passcode FROM {W}.adventurers ORDER BY party_id, adventurer_id")
snap["bags"] = q(f"SELECT owner_id AS adventurer_id, item_id, COUNT(*) AS units FROM {W}.holdings WHERE owner_kind = 'ADVENTURER' GROUP BY 1, 2 ORDER BY 1, 2")
snap["events"] = q(f"SELECT event_id AS id, event_name AS name, event_blurb AS blurb, item_type_id AS type_id, CAST(demand_mult AS DOUBLE) AS mult, start_day, end_day FROM {W}.kingdom_events ORDER BY start_day")

hist = q(f"""
WITH _moved AS (
    SELECT item_id FROM {W}.price_history GROUP BY item_id HAVING MIN(market_price) <> MAX(market_price)
)
SELECT
     _ph.item_id
    ,_ph.sim_day
    ,CAST(_ph.market_price AS DOUBLE) AS p
FROM {W}.price_history _ph
INNER JOIN _moved _m
    ON  _m.item_id = _ph.item_id
ORDER BY _ph.item_id, _ph.sim_day
""")
history = {}
for r in hist:
    history.setdefault(str(r["item_id"]), []).append([r["sim_day"], r["p"]])
snap["history"] = history

snap["index"] = q(f"""
SELECT
     _ph.sim_day
    ,_ki.rarity_id
    ,ROUND(AVG(_ph.market_price / _ki.base_price), 4) AS mult
FROM {W}.price_history _ph
INNER JOIN {W}.kingdom_items _ki
    ON  _ki.item_id = _ph.item_id
WHERE
    _ki.base_price > 0
GROUP BY 1, 2
ORDER BY 1, 2
""")
snap["recent"] = q(f"""
SELECT
     _l.sim_day
    ,_l.txn_type
    ,_l.shop_id
    ,_l.item_id
    ,_l.qty
    ,CAST(_l.unit_price AS DOUBLE) AS unit_price
FROM {W}.ledger _l
WHERE
    _l.txn_type IN ('NPC_BUY', 'NPC_SELL', 'BUY', 'SELL')
ORDER BY _l.sim_day DESC, _l.txn_id DESC
LIMIT 60
""")

os.makedirs(os.path.dirname(OUT), exist_ok=True)
with open(OUT, "w", encoding="utf-8") as fh:
    json.dump(snap, fh, separators=(",", ":"), ensure_ascii=False)
print(f"wrote {OUT}: {os.path.getsize(OUT):,} bytes | items {len(snap['items'])} shelves {len(snap['shelves'])} history {len(history)} events {len(snap['events'])} day {snap['sim_day']}")
