"""Load wip/_sources/srd_descriptions.tsv into workspace.dnd_shops_wip.item_descriptions_srd (DND-9 descriptions).

Usage:
  python -I stage_srd.py            dry run: writes the SQL batches to wip/_runs/stage_srd/ and prints counts
  python -I stage_srd.py --apply    same, then runs them through dbsql.py (WIP schema only; needs Paul's OK)

The TSV comes from match_srd.py (one row per default.items item_id, 746 rows). 03_load_items.py reads the
table when description_source = "srd". Re-runnable: CREATE OR REPLACE, then INSERT in batches.
"""
import csv
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
WIP = os.path.dirname(HERE)
TSV = os.path.join(WIP, "_sources", "srd_descriptions.tsv")
OUT = os.path.join(WIP, "_runs", "stage_srd")
TABLE = "workspace.dnd_shops_wip.item_descriptions_srd"
BATCH = 60
EXPECTED_ROWS = 746


def lit(s):
    """Spark SQL string literal (default escaping: backslash escapes are processed)."""
    if s is None or s == "":
        return "NULL"
    s = s.replace("\x00", "")  # PDF text carried NUL bytes before (tower_sync strips them too)
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"


def main():
    apply = "--apply" in sys.argv[1:]
    csv.field_size_limit(10 ** 8)
    with open(TSV, encoding="utf-8", newline="") as fh:
        rows = list(csv.DictReader(fh, delimiter="\t"))
    ids = {r["item_id"] for r in rows}
    if len(rows) != EXPECTED_ROWS or len(ids) != EXPECTED_ROWS:
        raise SystemExit(f"Expected {EXPECTED_ROWS} unique item_ids, got {len(rows)} rows / {len(ids)} ids")

    os.makedirs(OUT, exist_ok=True)
    stmts = [f"""CREATE OR REPLACE TABLE {TABLE} (
  item_id INT NOT NULL, item_name STRING, srd_source STRING, srd_name STRING,
  match_type STRING, srd_description STRING
) COMMENT 'DND-9: SRD 5.1/5.2 text matched to default.items by match_srd.py. CC-BY-4.0 (Wizards of the Coast), via 5e-bits/5e-database'"""]
    for i in range(0, len(rows), BATCH):
        vals = ",\n".join(
            f"({int(r['item_id'])}, {lit(r['item_name'])}, {lit(r['srd_source'])}, {lit(r['srd_name'])}, "
            f"{lit(r['match_type'])}, {lit(r['srd_description'])})" for r in rows[i:i + BATCH])
        stmts.append(f"INSERT INTO {TABLE} VALUES\n{vals}")
    stmts.append(f"SELECT match_type, COUNT(*) AS n, COUNT(srd_description) AS with_text FROM {TABLE} GROUP BY match_type ORDER BY match_type")

    paths = []
    for n, s in enumerate(stmts):
        p = os.path.join(OUT, f"{n:02d}.sql")
        with open(p, "w", encoding="utf-8") as fh:
            fh.write(s)
        paths.append(p)
    print(f"{len(rows)} rows -> {len(stmts)} statements in {OUT}")
    if not apply:
        print("Dry run. Re-run with --apply to load (WIP only).")
        return
    for p in paths:  # one at a time, stop on the first error
        print(f"-- {os.path.basename(p)}")
        r = subprocess.run([sys.executable, "-I", os.path.join(HERE, "dbsql.py"), "-f", p], timeout=300)
        if r.returncode != 0:
            raise SystemExit(f"Stopped at {os.path.basename(p)} (exit {r.returncode})")
    print("Expected: exact 536 (415 with text), family 91 (91), none 119 (0)")


if __name__ == "__main__":
    main()
