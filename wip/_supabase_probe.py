# Databricks notebook source
# MAGIC %md
# MAGIC # _supabase_probe · can Databricks serverless reach Supabase?
# MAGIC Network test only: DNS lookup + TCP connect. No password, no data, no writes.

# COMMAND ----------
import socket

REF = "ypipkordvwrrwjwmivrv"
targets = [
    (f"{REF}.supabase.co", 443),           # REST API (HTTPS)
    (f"db.{REF}.supabase.co", 5432),       # direct Postgres (IPv6 only on Free)
]
for pre in ["aws-0", "aws-1"]:
    for region in ["us-west-1", "us-west-2"]:
        targets.append((f"{pre}-{region}.pooler.supabase.com", 5432))   # session pooler (IPv4)

out = []
for host, port in targets:
    try:
        addrs = sorted({a[4][0] for a in socket.getaddrinfo(host, port, proto=socket.IPPROTO_TCP)})
    except Exception as e:
        out.append(f"{host}:{port} DNS FAIL {type(e).__name__}")
        continue
    try:
        s = socket.create_connection((host, port), timeout=6)
        s.close()
        out.append(f"{host}:{port} OPEN ({addrs[0]})")
    except Exception as e:
        out.append(f"{host}:{port} CONNECT FAIL {type(e).__name__}: {str(e)[:60]} ({addrs[0]})")

print("\n".join(out))
dbutils.notebook.exit(" | ".join(out))
