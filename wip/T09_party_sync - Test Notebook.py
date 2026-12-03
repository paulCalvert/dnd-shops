# Databricks notebook source
# MAGIC %md
# MAGIC # T09 · Party sync - Test Notebook
# MAGIC Proves the multiplayer v1 sync (16 checkout → 17 trades → 18 check-in) keeps the kingdom consistent.
# MAGIC
# MAGIC **Not read-only.** Unlike T01–T08 this runs the real cycle in `workspace.dnd_shops_wip`: it closes the open day, runs one more full day, and advances `sim_clock` by 2.
# MAGIC
# MAGIC | # | Check |
# MAGIC |---|---|
# MAGIC | 1 | Check-in returns every party shelf unit, total units unchanged |
# MAGIC | 2 | Check-in re-run = skipped, holdings + gold unchanged |
# MAGIC | 3 | Checkout: every shelf unit belongs to a party, and its (day, party, shop) till exists |
# MAGIC | 4 | Checkout: no item shelved past what the warehouse had |
# MAGIC | 5 | Checkout: every party till opens at the shop's default (full daily reset) |
# MAGIC | 6 | Checkout re-run = skipped, holdings + tills unchanged |
# MAGIC | 7 | Prices don't move while the market is open (trades leave `market_prices` untouched) |
# MAGIC | 8 | Party tills = opening + that party's ledger for the day |
# MAGIC | 9 | Adventurer gold change = their ledger gold over the cycle |
# MAGIC | 10 | Every adventurer-held unit is tagged with that adventurer's party |
# MAGIC | 11 | Trades refused once check-in closes the market |
# MAGIC | 12 | Units conserved over the whole cycle |

# COMMAND ----------
WIP = "workspace.dnd_shops_wip"
results = []

def check(n, name, ok, detail=""):
    results.append((n, name, "PASS" if ok else "FAIL", str(detail)))

def q1(sql):
    return spark.sql(sql).first()[0]

def holdings_fp():
    return q1(f"SELECT CONCAT(COUNT(*), ':', SUM(HASH(holding_id, owner_kind, owner_id, COALESCE(party_id, -1)))) FROM {WIP}.holdings")

def gold_fp():
    return q1(f"SELECT CAST(SUM(gold) AS STRING) FROM {WIP}.adventurers")

def tills_fp(day):
    return q1(f"SELECT CONCAT(COUNT(*), ':', COALESCE(CAST(SUM(gold) AS STRING), '0')) FROM {WIP}.party_shops WHERE sim_day = {day}")

start_units = q1(f"SELECT COUNT(*) FROM {WIP}.holdings")
start_txn = q1(f"SELECT COALESCE(MAX(txn_id), 0) FROM {WIP}.ledger")
start_gold = {r.adventurer_id: float(r.gold) for r in spark.table(f"{WIP}.adventurers").collect()}
day0 = q1(f"SELECT sim_day FROM {WIP}.sim_clock")

# COMMAND ----------
# MAGIC %md
# MAGIC ## Close the open day (check-in)

# COMMAND ----------
was_out = q1(f"SELECT COUNT(*) FROM {WIP}.holdings WHERE owner_kind = 'SHOP' AND party_id IS NOT NULL")
r = dbutils.notebook.run("./18_party_checkin", 1200, {"sim_day": str(day0)})
left = q1(f"SELECT COUNT(*) FROM {WIP}.holdings WHERE owner_kind = 'SHOP' AND party_id IS NOT NULL")
check(1, "check-in returns every party shelf unit, units unchanged",
      left == 0 and q1(f"SELECT COUNT(*) FROM {WIP}.holdings") == start_units, f"{was_out} out → {left} left. {r}")

h, g = holdings_fp(), gold_fp()
r = dbutils.notebook.run("./18_party_checkin", 1200, {"sim_day": str(day0)})
check(2, "check-in re-run is skipped, nothing changes", r.startswith("skipped") and holdings_fp() == h and gold_fp() == g, r)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Open the next day (checkout)

# COMMAND ----------
day1 = day0 + 1
wh_before = {r.item_id: r.n for r in spark.sql(f"SELECT item_id, COUNT(*) AS n FROM {WIP}.holdings WHERE owner_kind = 'WAREHOUSE' GROUP BY item_id").collect()}
r = dbutils.notebook.run("./16_party_checkout", 1200, {"sim_day": str(day1), "seed": "2311"})

orphans = q1(f"""
SELECT COUNT(*)
FROM {WIP}.holdings _h
LEFT JOIN {WIP}.party_shops _ps
    ON  _ps.sim_day = {day1}
    AND _ps.party_id = _h.party_id
    AND _ps.shop_id = _h.owner_id
WHERE
    _h.owner_kind = 'SHOP'
AND _ps.shop_id IS NULL
""")
shelved = q1(f"SELECT COUNT(*) FROM {WIP}.holdings WHERE owner_kind = 'SHOP'")
check(3, "every shelf unit belongs to a party with an open till", orphans == 0 and shelved > 0, f"{shelved} shelved, {orphans} orphans. {r}")

over = [(i, n, wh_before.get(i, 0)) for i, n in
        ((x.item_id, x.n) for x in spark.sql(f"SELECT item_id, COUNT(*) AS n FROM {WIP}.holdings WHERE owner_kind = 'SHOP' GROUP BY item_id").collect())
        if n > wh_before.get(i, 0)]
check(4, "no item shelved past warehouse stock", not over, over[:5])

bad_till = q1(f"""
SELECT COUNT(*)
FROM {WIP}.party_shops _ps
INNER JOIN {WIP}.shops s
    ON  s.shop_id = _ps.shop_id
WHERE
    _ps.sim_day = {day1}
AND (_ps.opening_gold <> s.gold OR _ps.gold <> s.gold)
""")
n_tills = q1(f"SELECT COUNT(*) FROM {WIP}.party_shops WHERE sim_day = {day1}")
n_expected = q1(f"SELECT COUNT(*) FROM {WIP}.shops") * q1(f"SELECT COUNT(*) FROM {WIP}.parties")
check(5, "every party till opens at the default", bad_till == 0 and n_tills == n_expected, f"{n_tills}/{n_expected} tills, {bad_till} off")

h, t = holdings_fp(), tills_fp(day1)
r = dbutils.notebook.run("./16_party_checkout", 1200, {"sim_day": str(day1), "seed": "999"})
check(6, "checkout re-run is skipped, nothing changes", r.startswith("skipped") and holdings_fp() == h and tills_fp(day1) == t, r)

# COMMAND ----------
# MAGIC %md
# MAGIC ## Trade (17 demo), then the reconciles

# COMMAND ----------
prices_fp = q1(f"SELECT SUM(HASH(item_id, market_price)) FROM {WIP}.market_prices")
r = dbutils.notebook.run("./17_party_trades", 1200, {"demo": "true"})
check(7, "prices fixed while the market is open", q1(f"SELECT SUM(HASH(item_id, market_price)) FROM {WIP}.market_prices") == prices_fp, r)

till_off = spark.sql(f"""
WITH _l AS (
    SELECT
         party_id
        ,shop_id
        ,SUM(-gold_delta)                AS shop_gold_change
    FROM {WIP}.ledger
    WHERE
        sim_day = {day1}
    AND txn_type IN ('BUY', 'SELL')
    GROUP BY
         party_id
        ,shop_id
)

SELECT
     _ps.party_id
    ,_ps.shop_id
    ,_ps.opening_gold
    ,_ps.gold
    ,COALESCE(_l.shop_gold_change, 0)    AS ledger_change
FROM {WIP}.party_shops _ps
LEFT JOIN _l
    ON  _l.party_id = _ps.party_id
    AND _l.shop_id = _ps.shop_id
WHERE
    _ps.sim_day = {day1}
AND _ps.gold <> _ps.opening_gold + COALESCE(_l.shop_gold_change, 0)
""").collect()
n_trades = q1(f"SELECT COUNT(*) FROM {WIP}.ledger WHERE sim_day = {day1} AND txn_type IN ('BUY', 'SELL')")
check(8, "party tills = opening + party ledger", not till_off and n_trades > 0, f"{n_trades} trade rows, {len(till_off)} tills off. {r}")

# COMMAND ----------
r = dbutils.notebook.run("./18_party_checkin", 1200, {"sim_day": str(day1)})

ledger_gold = {x.adventurer_id: float(x.g) for x in spark.sql(f"""
SELECT adventurer_id, SUM(gold_delta) AS g
FROM {WIP}.ledger
WHERE
    txn_id > {start_txn}
AND adventurer_id IS NOT NULL
GROUP BY adventurer_id
""").collect()}
gold_off = [(a, start_gold[a], float(x.gold), ledger_gold.get(a, 0.0))
            for a, x in ((x.adventurer_id, x) for x in spark.table(f"{WIP}.adventurers").collect())
            if round(float(x.gold) - start_gold[a] - ledger_gold.get(a, 0.0), 2) != 0]
check(9, "adventurer gold change = ledger", not gold_off, gold_off[:5])

mistag = q1(f"""
SELECT COUNT(*)
FROM {WIP}.holdings _h
INNER JOIN {WIP}.adventurers _a
    ON  _a.adventurer_id = _h.owner_id
WHERE
    _h.owner_kind = 'ADVENTURER'
AND (_h.party_id IS NULL OR _h.party_id <> _a.party_id)
""")
check(10, "adventurer units tagged with their party", mistag == 0, f"{mistag} mistagged")

# Notebook 17's functions, loaded here only to try a trade on a closed market
r17 = dbutils.notebook.run("./17_party_trades", 600, {"demo": "true"})
check(11, "trades refused once the market closes", r17.startswith("demo: refused (Markets are closed"), r17)

check(12, "units conserved over the whole cycle",
      q1(f"SELECT COUNT(*) FROM {WIP}.holdings") == start_units and q1(f"SELECT sim_day FROM {WIP}.sim_clock") == day0 + 2,
      f"{start_units} units, clock {day0} → {q1(f'SELECT sim_day FROM {WIP}.sim_clock')}. {r}")

# COMMAND ----------
display(spark.createDataFrame(results, "n INT, check STRING, status STRING, detail STRING"))
passed = sum(1 for x in results if x[2] == "PASS")
dbutils.notebook.exit(f"T09: {passed}/{len(results)} PASS" + ("" if passed == len(results) else " | FAIL: " + ", ".join(str(x[0]) for x in results if x[2] == "FAIL")))
