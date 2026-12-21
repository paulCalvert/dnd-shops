"""Replace the PENDING status cells in a test notebook, in order. Usage: fill_status.py <nb.sql> <statuses.txt>
statuses.txt: one line per test case, "STATUS|one sentence"."""
import sys

nb, st = sys.argv[1], sys.argv[2]
src = open(nb, encoding="utf-8").read()
pending = "-- MAGIC ## Test Status: PENDING\n-- MAGIC ### awaiting results"
for line in [l.strip() for l in open(st, encoding="utf-8") if l.strip()]:
    status, text = line.split("|", 1)
    if pending not in src:
        raise SystemExit("more statuses than PENDING cells")
    src = src.replace(pending, f"-- MAGIC ## Test Status: {status}\n-- MAGIC ### {text}", 1)
open(nb, "w", encoding="utf-8", newline="\n").write(src)
print("left pending:", src.count(pending))
