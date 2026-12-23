"""Run a SQL test notebook's cells through dbsql.py and print each result.

Two modes for TEMP VIEWs (the statements API doesn't keep session state between calls):
  default   each TEMP VIEW becomes a real view in dnd_shops_wip (prefix t_). That's a WIP write.
  --inline  no views are written: every TEMP VIEW is inlined as a CTE in front of each query cell.
            Read-only as long as the queries are. Handles views that build on earlier views (T12).
Usage: python -I run_test_nb.py [--inline] "<notebook.sql>" [--cells 6,7,8]
  --cells   only run these query cells (numbered after view cells are removed, inline mode only)
"""
import os
import re
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
WIP = "workspace.dnd_shops_wip"
VIEW_RE = re.compile(r"CREATE OR REPLACE TEMP VIEW (\w+)\s+AS\s", re.I)


def clean(cell):
    lines = [l for l in cell.splitlines() if not l.startswith("-- MAGIC") and not l.startswith("-- Databricks notebook source")]
    return "\n".join(lines).strip()


def run(sql):
    p = subprocess.run([sys.executable, "-I", "-X", "utf8", os.path.join(HERE, "dbsql.py"), sql],
                       capture_output=True, text=True, encoding="utf-8", timeout=400)
    print((p.stdout or "").strip()[:4000] or "(no rows)")
    if p.returncode != 0:
        print("ERROR:", (p.stderr or p.stdout).strip()[:1500])


def split_views(sql):
    """'CREATE OR REPLACE TEMP VIEW a AS ...; CREATE ... b AS ...' -> [(a, body), (b, body)]"""
    marks = list(VIEW_RE.finditer(sql))
    out = []
    for i, m in enumerate(marks):
        end = marks[i + 1].start() if i + 1 < len(marks) else len(sql)
        body = sql[m.end():end].strip().rstrip(";").strip()
        body = "\n".join(l for l in body.splitlines() if not l.strip().startswith("--")).strip()
        out.append((m.group(1), body))
    return out


def main_inline(path, only):
    src = open(path, encoding="utf-8").read()
    views, queries = [], []
    for cell in src.split("-- COMMAND ----------"):
        sql = clean(cell)
        if not sql:
            continue
        if VIEW_RE.search(sql):
            views.extend(split_views(sql))
        else:
            queries.append(sql)
    prefix = ("WITH " + ",\n".join(f"{n} AS (\n{b}\n)" for n, b in views)) if views else ""
    for n, q in enumerate(queries, 1):
        if only and n not in only:
            continue
        body = "\n".join(l for l in q.splitlines() if not l.strip().startswith("--")).strip().rstrip(";")
        if prefix and re.match(r"WITH\s", body, re.I):
            sql = prefix + ",\n" + body[5:]
        elif prefix:
            sql = prefix + "\n" + body
        else:
            sql = body
        print(f"\n===== query {n} =====")
        run(sql)


def main(path):
    src = open(path, encoding="utf-8").read()
    cells = [c.strip() for c in src.split("-- COMMAND ----------")]
    views = re.findall(r"CREATE OR REPLACE TEMP VIEW (\w+)", src)
    n = 0
    for cell in cells:
        sql = clean(cell)
        if not sql:
            continue
        for v in views:
            # Skip column aliases ("AS event_days") and qualified names ("_d.event_days"): only rename the view itself
            sql = re.sub(rf"(?<![\w.])(?<!AS )(?<!as ){v}\b", f"{WIP}.t_{v}", sql)
        sql = sql.replace("CREATE OR REPLACE TEMP VIEW", "CREATE OR REPLACE VIEW")
        n += 1
        print(f"\n===== cell {n} =====")
        run(sql)


if __name__ == "__main__":
    args = sys.argv[1:]
    inline = "--inline" in args
    only = set()
    if "--cells" in args:
        only = {int(x) for x in args[args.index("--cells") + 1].split(",")}
        del args[args.index("--cells"):args.index("--cells") + 2]
    args = [a for a in args if a != "--inline"]
    if inline:
        main_inline(args[0], only)
    else:
        main(args[0])
