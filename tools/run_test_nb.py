"""Run a SQL test notebook's cells through dbsql.py and print each result.

TEMP VIEWs are rewritten as real views in dnd_shops_wip (prefix t_) because the statements API
doesn't keep session state between calls. Usage: python -I run_test_nb.py "<notebook.sql>"
"""
import os
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
WIP = "workspace.dnd_shops_wip"


def main(path):
    src = open(path, encoding="utf-8").read()
    cells = [c.strip() for c in src.split("-- COMMAND ----------")]
    views = re.findall(r"CREATE OR REPLACE TEMP VIEW (\w+)", src)
    n = 0
    for cell in cells:
        lines = [l for l in cell.splitlines() if not l.startswith("-- MAGIC") and not l.startswith("-- Databricks notebook source")]
        sql = "\n".join(lines).strip()
        if not sql:
            continue
        for v in views:
            # Skip column aliases ("AS event_days") and qualified names ("_d.event_days"): only rename the view itself
            sql = re.sub(rf"(?<![\w.])(?<!AS )(?<!as ){v}\b", f"{WIP}.t_{v}", sql)
        sql = sql.replace("CREATE OR REPLACE TEMP VIEW", "CREATE OR REPLACE VIEW")
        n += 1
        title = re.search(r"# (Test Case \d+[^\n]*|Original[^\n]*|Proposed[^\n]*|Seed[^\n]*)", cell)
        print(f"\n===== cell {n} =====")
        p = subprocess.run([sys.executable, "-I", os.path.join(HERE, "dbsql.py"), sql], capture_output=True, text=True, timeout=400)
        print((p.stdout or "").strip()[:4000] or "(no rows)")
        if p.returncode != 0:
            print("ERROR:", (p.stderr or p.stdout).strip()[:1500])


if __name__ == "__main__":
    main(sys.argv[1])
