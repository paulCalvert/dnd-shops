"""DnD Shops sync, run from THE-TOWER (Databricks SQL warehouse <-> Supabase Postgres).

Usage:
  python -I tower_sync.py checkout <day> [seed]   Databricks: open day <day> for every party (mirrors 16_party_checkout)
  python -I tower_sync.py push <day>              Supabase: load day <day>'s market (shelves, bags, gold, tills, prices)
  python -I tower_sync.py status                  Row counts on both sides

Why this exists: Free Edition shut job runs off for the day (quota), but the SQL warehouse still answers.
16's SQL runs here as warehouse statements instead of a notebook job. Same logic, same seed behavior.

Supabase password: read from C:\\Users\\Paul\\.dnd-shops\\supabase_password.txt (one line, Paul creates it).
Never printed. Writes on the Databricks side are limited to workspace.dnd_shops_wip.
"""
import json
import os
import random
import subprocess
import sys
import tempfile
import time

PROFILE = "dnd-shops"
_CFG = __import__("json").load(open(__import__("os").path.join(__import__("os").path.dirname(__import__("os").path.abspath(__file__)), "local_config.json")))  # gitignored: warehouse_id, wip_folder
WAREHOUSE = _CFG["warehouse_id"]
DBX = r"C:\Users\Paul\AppData\Local\Microsoft\WinGet\Links\databricks.exe"
WIP = "workspace.dnd_shops_wip"
SUPA_REF = "ypipkordvwrrwjwmivrv"
PW_FILE = r"C:\Users\Paul\.dnd-shops\supabase_password.txt"


# ---------- Databricks (statements API) ----------
def _cli(args):
    p = subprocess.run([DBX] + args + ["--profile", PROFILE], capture_output=True, text=True, timeout=180)
    if p.returncode != 0:
        raise SystemExit(f"CLI error: {p.stderr.strip() or p.stdout.strip()}")
    return json.loads(p.stdout) if p.stdout.strip() else {}


def dbx(sql):
    """Run one statement, return list of dicts (all chunks)."""
    sql = sql.strip().rstrip(";")
    head = sql.lstrip().split(None, 1)[0].upper()
    if head not in ("SELECT", "WITH") and "dnd_shops_wip" not in sql.lower():
        raise SystemExit("Refused: write outside dnd_shops_wip")
    body = {"warehouse_id": WAREHOUSE, "statement": sql, "wait_timeout": "50s", "on_wait_timeout": "CONTINUE"}
    fd, path = tempfile.mkstemp(suffix=".json")
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(body, fh)
    try:
        res = _cli(["api", "post", "/api/2.0/sql/statements", "--json", "@" + path])
    finally:
        os.remove(path)
    sid = res.get("statement_id")
    deadline = time.time() + 600
    while res.get("status", {}).get("state") in ("PENDING", "RUNNING"):
        if time.time() > deadline:
            raise SystemExit(f"Timed out on statement {sid}")
        time.sleep(3)
        res = _cli(["api", "get", f"/api/2.0/sql/statements/{sid}"])
    if res.get("status", {}).get("state") != "SUCCEEDED":
        raise SystemExit(f"{res.get('status', {}).get('state')}: {res.get('status', {}).get('error', {}).get('message', '')[:500]}")
    cols = [c["name"] for c in res.get("manifest", {}).get("schema", {}).get("columns", [])]
    rows = list(res.get("result", {}).get("data_array", []) or [])
    nxt = res.get("result", {}).get("next_chunk_internal_link")
    while nxt:
        chunk = _cli(["api", "get", nxt])
        rows += chunk.get("data_array", []) or []
        nxt = chunk.get("next_chunk_internal_link")
    # Postgres text can't hold NUL bytes; some item descriptions carry them from the PDF import (DND-9). Strip on the way out only
    return [dict(zip(cols, [v.replace("\x00", "") if isinstance(v, str) else v for v in r])) for r in rows]


def one(sql):
    rows = dbx(sql)
    return list(rows[0].values())[0] if rows else None


# ---------- checkout (mirrors 16_party_checkout.py) ----------
def checkout(day, seed):
    if int(one(f"SELECT COUNT(*) FROM {WIP}.sync_runs WHERE sim_day = {day} AND phase = 'CHECKOUT' AND status = 'DONE'")):
        print(f"skipped: day {day} checkout already done")
        return
    out = int(one(f"SELECT COUNT(*) FROM {WIP}.holdings WHERE party_id IS NOT NULL AND owner_kind = 'SHOP'"))
    if out:
        raise SystemExit(f"{out} units still on party shelves. Check in first.")

    dbx(f"UPDATE {WIP}.holdings SET owner_kind = 'WAREHOUSE', owner_id = 0 WHERE owner_kind = 'SHOP' AND party_id IS NULL")
    dbx(f"DELETE FROM {WIP}.party_shops WHERE sim_day = {day}")
    dbx(f"DELETE FROM {WIP}.sync_runs WHERE sim_day = {day} AND phase = 'CHECKOUT'")
    dbx(f"INSERT INTO {WIP}.sync_runs VALUES ({day}, 'CHECKOUT', 'STARTED', {seed}, FALSE, CURRENT_TIMESTAMP(), NULL, 'tower_sync')")

    dbx(f"""
CREATE OR REPLACE TABLE {WIP}._checkout_batch AS
WITH _wh AS (
    SELECT item_id, COUNT(*) AS wh_units
    FROM {WIP}.holdings
    WHERE owner_kind = 'WAREHOUSE'
    GROUP BY item_id
)
,_slots AS (
    SELECT
         p.party_id
        ,s.shop_id
        ,_sl.rarity_id
        ,_sl.n_slots
        ,s.units_per_slot[_sl.rarity_id]  AS units_per_slot
        ,s.specialty_type_ids
        ,s.specialty_weight
    FROM {WIP}.shops s
    CROSS JOIN {WIP}.parties p
    LATERAL VIEW EXPLODE(s.slots) _sl AS rarity_id, n_slots
    WHERE _sl.n_slots > 0
)
,_keyed AS (
    SELECT
         _sl.party_id
        ,_sl.shop_id
        ,_sl.rarity_id
        ,_sl.n_slots
        ,_sl.units_per_slot
        ,_ki.item_id
        ,_wh.wh_units
        ,POW(RAND({seed}), 1.0 / (_wh.wh_units * CASE WHEN ARRAY_CONTAINS(_sl.specialty_type_ids, _ki.item_type_id) THEN _sl.specialty_weight ELSE 1.0 END))  AS pick_key
    FROM _slots _sl
    INNER JOIN {WIP}.kingdom_items _ki
        ON  _ki.rarity_id = _sl.rarity_id
    INNER JOIN _wh
        ON  _wh.item_id = _ki.item_id
)
,_pick AS (
    SELECT party_id, shop_id, item_id, LEAST(units_per_slot, wh_units) AS units_wanted, pick_key
    FROM _keyed
    QUALIFY ROW_NUMBER() OVER (PARTITION BY party_id, shop_id, rarity_id ORDER BY pick_key DESC) <= n_slots
)
,_requests AS (
    SELECT
         _p.party_id
        ,_p.shop_id
        ,_p.item_id
        ,ROW_NUMBER() OVER (PARTITION BY _p.item_id ORDER BY _p.pick_key DESC, _p.party_id, _p.shop_id, _u.u)  AS unit_seq
    FROM _pick _p
    LATERAL VIEW EXPLODE(SEQUENCE(1, _p.units_wanted)) _u AS u
)
,_units AS (
    SELECT holding_id, item_id, ROW_NUMBER() OVER (PARTITION BY item_id ORDER BY holding_id) AS unit_seq
    FROM {WIP}.holdings
    WHERE owner_kind = 'WAREHOUSE'
)

SELECT _u.holding_id, _r.party_id, _r.shop_id, _r.item_id
FROM _requests _r
INNER JOIN _units _u
    ON  _u.item_id = _r.item_id
    AND _u.unit_seq = _r.unit_seq
""")
    dbx(f"""
MERGE INTO {WIP}.holdings _h
USING {WIP}._checkout_batch _b
    ON  _h.holding_id = _b.holding_id
WHEN MATCHED THEN UPDATE SET owner_kind = 'SHOP', owner_id = _b.shop_id, party_id = _b.party_id
""")
    dbx(f"""
INSERT INTO {WIP}.party_shops
SELECT {day}, p.party_id, s.shop_id, s.gold, s.gold, CURRENT_TIMESTAMP()
FROM {WIP}.shops s
CROSS JOIN {WIP}.parties p
""")
    dbx(f"""
INSERT INTO {WIP}.ledger (txn_ts, sim_day, txn_type, adventurer_id, shop_id, item_id, holding_id, qty, unit_price, gold_delta, price_before, price_after, source, note, party_id)
SELECT CURRENT_TIMESTAMP(), {day}, 'CHECKOUT', NULL, shop_id, item_id, NULL, COUNT(*), NULL, NULL, NULL, NULL, 'sync', 'warehouse to party shelf', party_id
FROM {WIP}._checkout_batch
GROUP BY party_id, shop_id, item_id
""")
    shelved = int(one(f"SELECT COUNT(*) FROM {WIP}._checkout_batch"))
    dbx(f"DROP TABLE IF EXISTS {WIP}._checkout_batch")
    dbx(f"""
UPDATE {WIP}.sync_runs
SET status = 'DONE', market_open = TRUE, finished_at = CURRENT_TIMESTAMP(), note = 'tower_sync: {shelved} units shelved'
WHERE sim_day = {day} AND phase = 'CHECKOUT'
""")
    print(f"day {day} checkout done: {shelved} units shelved, seed {seed}")


# ---------- Supabase ----------
def pg():
    import psycopg
    with open(PW_FILE, encoding="utf-8") as fh:
        pw = fh.read().strip()
    return psycopg.connect(host=f"db.{SUPA_REF}.supabase.co", port=5432, dbname="postgres", user="postgres",
                           password=pw, sslmode="require", connect_timeout=15)


def push(day):
    if not int(one(f"SELECT COUNT(*) FROM {WIP}.sync_runs WHERE sim_day = {day} AND phase = 'CHECKOUT' AND status = 'DONE' AND market_open")):
        raise SystemExit(f"Day {day} isn't checked out and open in Databricks.")

    parties = dbx(f"SELECT party_id, party_name FROM {WIP}.parties")
    shops = dbx(f"SELECT shop_id, shop_name, shopkeeper_name, shopkeeper_blurb, district, markup, buy_rate, gold FROM {WIP}.shops")
    advs = dbx(f"SELECT adventurer_id, adventurer_name, party_id, class_name, level, gold FROM {WIP}.adventurers")
    tills = dbx(f"SELECT party_id, shop_id, opening_gold, gold FROM {WIP}.party_shops WHERE sim_day = {day}")
    units = dbx(f"""
SELECT holding_id, item_id, party_id, owner_kind, owner_id, acquired_at
FROM {WIP}.holdings
WHERE party_id IS NOT NULL AND owner_kind IN ('SHOP', 'ADVENTURER')
""")
    items = dbx(f"""
SELECT _ki.item_id, _ki.item_name, _ki.item_description, _ki.item_type_name, _ki.rarity_name, _mp.market_price
FROM {WIP}.kingdom_items _ki
INNER JOIN {WIP}.market_prices _mp
    ON  _mp.item_id = _ki.item_id
WHERE _ki.item_id IN (SELECT item_id FROM {WIP}.holdings WHERE party_id IS NOT NULL AND owner_kind IN ('SHOP', 'ADVENTURER'))
""")

    with pg() as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM dnd.market_day WHERE is_open")
        if cur.fetchone()[0]:
            raise SystemExit("Supabase already has an open market day. Pull + close it first.")
        cur.execute("SELECT COUNT(*) FROM dnd.trades")
        if cur.fetchone()[0]:
            raise SystemExit("Supabase still has un-pulled trades. Pull them first.")

        # Today's market replaces yesterday's. Reference rows are upserted (profiles point at adventurers)
        cur.execute("DELETE FROM dnd.holdings")
        cur.execute("DELETE FROM dnd.party_shops")
        cur.execute("DELETE FROM dnd.items")
        cur.executemany("""INSERT INTO dnd.parties VALUES (%(party_id)s, %(party_name)s)
            ON CONFLICT (party_id) DO UPDATE SET party_name = EXCLUDED.party_name""", parties)
        cur.executemany("""INSERT INTO dnd.shops VALUES (%(shop_id)s, %(shop_name)s, %(shopkeeper_name)s, %(shopkeeper_blurb)s, %(district)s, %(markup)s, %(buy_rate)s, %(gold)s)
            ON CONFLICT (shop_id) DO UPDATE SET shop_name = EXCLUDED.shop_name, shopkeeper_name = EXCLUDED.shopkeeper_name,
            shopkeeper_blurb = EXCLUDED.shopkeeper_blurb, district = EXCLUDED.district, markup = EXCLUDED.markup,
            buy_rate = EXCLUDED.buy_rate, default_gold = EXCLUDED.default_gold""", shops)
        cur.executemany("""INSERT INTO dnd.adventurers VALUES (%(adventurer_id)s, %(adventurer_name)s, %(party_id)s, %(class_name)s, %(level)s, %(gold)s)
            ON CONFLICT (adventurer_id) DO UPDATE SET adventurer_name = EXCLUDED.adventurer_name, party_id = EXCLUDED.party_id,
            class_name = EXCLUDED.class_name, level = EXCLUDED.level, gold = EXCLUDED.gold""", advs)
        cur.executemany("INSERT INTO dnd.items VALUES (%(item_id)s, %(item_name)s, %(item_description)s, %(item_type_name)s, %(rarity_name)s, %(market_price)s)", items)
        cur.execute("""INSERT INTO dnd.market_day (sim_day, is_open, opened_at) VALUES (%s, TRUE, now())
            ON CONFLICT (sim_day) DO UPDATE SET is_open = TRUE, opened_at = now(), closed_at = NULL""", (day,))
        cur.executemany(f"INSERT INTO dnd.party_shops VALUES ({day}, %(party_id)s, %(shop_id)s, %(opening_gold)s, %(gold)s)", tills)
        cur.executemany("INSERT INTO dnd.holdings VALUES (%(holding_id)s, %(item_id)s, %(party_id)s, %(owner_kind)s, %(owner_id)s, %(acquired_at)s)", units)
    print(f"day {day} pushed: {len(parties)} parties, {len(shops)} shops, {len(advs)} adventurers, {len(tills)} tills, {len(items)} items, {len(units)} units")


def status():
    print("databricks:", dbx(f"""
SELECT
     (SELECT sim_day FROM {WIP}.sim_clock)                                                          AS clock
    ,(SELECT COUNT(*) FROM {WIP}.holdings WHERE owner_kind = 'SHOP' AND party_id IS NOT NULL)        AS party_shelf_units
    ,(SELECT COUNT(*) FROM {WIP}.holdings WHERE owner_kind = 'ADVENTURER')                           AS bag_units
    ,(SELECT MAX(sim_day) FROM {WIP}.sync_runs WHERE phase = 'CHECKOUT' AND market_open)            AS open_day
""")[0])
    with pg() as conn, conn.cursor() as cur:
        out = {}
        for t in ["market_day", "parties", "shops", "items", "adventurers", "party_shops", "holdings", "trades", "profiles"]:
            cur.execute(f"SELECT COUNT(*) FROM dnd.{t}")
            out[t] = cur.fetchone()[0]
        cur.execute("SELECT MAX(sim_day) FROM dnd.market_day WHERE is_open")
        out["open_day"] = cur.fetchone()[0]
    print("supabase:", out)


if __name__ == "__main__":
    cmd = sys.argv[1] if len(sys.argv) > 1 else ""
    if cmd == "checkout":
        checkout(int(sys.argv[2]), int(sys.argv[3]) if len(sys.argv) > 3 else random.randint(1, 10**9))
    elif cmd == "push":
        push(int(sys.argv[2]))
    elif cmd == "status":
        status()
    else:
        print(__doc__)
