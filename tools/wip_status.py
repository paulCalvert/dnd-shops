"""One read-only look at the WIP build: sim day, row counts, backups present, last job runs.

Usage: python -I -X utf8 wip_status.py [--runs N]
Reads only (SHOW TABLES, SELECT, jobs list-runs). Prints a short text report.
"""
import json
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
WIP = "workspace.dnd_shops_wip"
DBX = r"C:\Users\Paul\AppData\Local\Microsoft\WinGet\Links\databricks.exe"
CORE = ["items", "item_aliases", "kingdom_items", "holdings", "ledger", "market_prices", "price_history",
        "adventurers", "shops", "parties", "party_shops", "sync_runs"]


def sql(q):
    p = subprocess.run([sys.executable, "-I", "-X", "utf8", os.path.join(HERE, "dbsql.py"), q],
                       capture_output=True, text=True, encoding="utf-8", timeout=300)
    if p.returncode != 0:
        raise SystemExit(f"query failed: {(p.stderr or p.stdout).strip()[:500]}")
    rows = [l.split("\t") for l in p.stdout.strip().splitlines()]
    return rows[1:] if rows else []


def main():
    nruns = int(sys.argv[sys.argv.index("--runs") + 1]) if "--runs" in sys.argv else 8
    tables = sorted(r[1] for r in sql(f"SHOW TABLES IN {WIP}") if len(r) > 1 and r[2].lower() == "false")
    print(f"== {WIP}: {len(tables)} tables")

    if "sim_clock" in tables:
        day = sql(f"SELECT sim_day, updated_at FROM {WIP}.sim_clock")
        print(f"sim day: {day[0][0]} (clock updated {day[0][1]})" if day else "sim day: (sim_clock empty)")
    if "sync_runs" in tables:
        last = sql(f"SELECT * FROM {WIP}.sync_runs ORDER BY 1 DESC LIMIT 1")
        print(f"last sync_runs row: {last[0] if last else '(none)'}")
    else:
        print("party model: not set up (no sync_runs; run 16 checkout before tower_sync)")

    have = [t for t in CORE if t in tables]
    if have:
        q = " UNION ALL ".join(f"SELECT '{t}', COUNT(*) FROM {WIP}.{t}" for t in have)
        print("\n-- row counts")
        for name, n in sql(q):
            print(f"  {name:<16}{int(n):>10,}")
    missing = [t for t in CORE if t not in tables]
    if missing:
        print(f"  (not present: {', '.join(missing)})")

    if "holdings" in tables:
        print("\n-- holdings by owner")
        for kind, n in sql(f"SELECT owner_kind, COUNT(*) FROM {WIP}.holdings GROUP BY 1 ORDER BY 1"):
            print(f"  {kind:<16}{int(n):>10,}")

    keep = [t for t in tables if t.startswith(("bak_", "items_pre_")) or t == "item_descriptions_srd"]
    print("\n-- backups/snapshots kept by 11's reset: " + (", ".join(keep) if keep else "NONE"))
    scratch = [t for t in tables if t.startswith(("t_", "t11", "sim_", "_pull_")) and t != "sim_clock"]
    if scratch:
        print(f"-- scratch tables/views: {len(scratch)} ({', '.join(scratch[:6])}{'...' if len(scratch) > 6 else ''})")

    p = subprocess.run([DBX, "jobs", "list-runs", "--limit", str(nruns), "--output", "json", "--profile", "dnd-shops"],
                       capture_output=True, text=True, timeout=120)
    print(f"\n-- last {nruns} job runs")
    if p.returncode != 0:
        print(f"  (couldn't list runs: {(p.stderr or p.stdout).strip()[:200]})")
        return
    runs = json.loads(p.stdout or "[]")
    runs = runs.get("runs", runs) if isinstance(runs, dict) else runs
    for r in runs:
        st = r.get("state", {})
        res = st.get("result_state") or st.get("life_cycle_state", "?")
        print(f"  {r.get('run_id')}  {res:<10} {r.get('run_name', '')}")


if __name__ == "__main__":
    main()
