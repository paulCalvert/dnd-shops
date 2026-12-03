"""Run one SQL statement on the DnD Shops workspace via the statements API.

Usage: python -I dbsql.py "<SQL>"            (or)   python -I dbsql.py -f query.sql
Prints columns + rows as tab-separated text. Uses CLI profile dnd-shops and the
Serverless Starter Warehouse. Writes are guarded: only statements against
dnd_shops_wip (or read-only statements) are allowed.
"""
import json
import os
import re
import subprocess
import sys
import tempfile
import time

PROFILE = "dnd-shops"
_CFG = __import__("json").load(open(__import__("os").path.join(__import__("os").path.dirname(__import__("os").path.abspath(__file__)), "local_config.json")))  # gitignored: warehouse_id, wip_folder
WAREHOUSE = _CFG["warehouse_id"]
DBX = r"C:\Users\Paul\AppData\Local\Microsoft\WinGet\Links\databricks.exe"
WRITE_WORDS = re.compile(r"^\s*(CREATE|ALTER|DROP|INSERT|UPDATE|DELETE|MERGE|TRUNCATE|REPLACE|RESTORE|OPTIMIZE|VACUUM)\b", re.I)


def run_cli(args):
    p = subprocess.run([DBX] + args + ["--profile", PROFILE], capture_output=True, text=True, timeout=180)
    if p.returncode != 0:
        raise SystemExit(f"CLI error: {p.stderr.strip() or p.stdout.strip()}")
    return json.loads(p.stdout)


def main():
    if len(sys.argv) >= 3 and sys.argv[1] == "-f":
        with open(sys.argv[2], encoding="utf-8") as fh:
            sql = fh.read()
    else:
        sql = " ".join(sys.argv[1:])
    sql = sql.strip().rstrip(";")
    if WRITE_WORDS.match(sql) and "dnd_shops_wip" not in sql.lower():
        raise SystemExit("Refused: write statement outside dnd_shops_wip")

    body = {"warehouse_id": WAREHOUSE, "statement": sql, "wait_timeout": "50s", "on_wait_timeout": "CONTINUE"}
    fd, path = tempfile.mkstemp(suffix=".json")
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(body, fh)
    try:
        res = run_cli(["api", "post", "/api/2.0/sql/statements", "--json", "@" + path])
    finally:
        os.remove(path)

    sid = res.get("statement_id")
    deadline = time.time() + 300
    while res.get("status", {}).get("state") in ("PENDING", "RUNNING"):
        if time.time() > deadline:
            raise SystemExit(f"Timed out waiting on statement {sid}")
        time.sleep(3)
        res = run_cli(["api", "get", f"/api/2.0/sql/statements/{sid}"])

    state = res.get("status", {}).get("state")
    if state != "SUCCEEDED":
        err = res.get("status", {}).get("error", {})
        raise SystemExit(f"{state}: {err.get('message', res)}")

    cols = [c["name"] for c in res.get("manifest", {}).get("schema", {}).get("columns", [])]
    rows = res.get("result", {}).get("data_array", []) or []
    if cols:
        print("\t".join(cols))
    for r in rows:
        print("\t".join("" if v is None else str(v) for v in r))
    total = res.get("manifest", {}).get("total_row_count")
    if total is not None and total > len(rows):
        print(f"... ({total} rows total, first chunk shown)")


if __name__ == "__main__":
    main()
