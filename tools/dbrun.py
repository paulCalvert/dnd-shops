"""Import a local notebook into the WIP folder and (optionally) run it as a one-off serverless job.

Usage:
  python -I dbrun.py import <local.py>           import only (overwrites the WIP copy)
  python -I dbrun.py run <local.py> [k=v ...]     import, run, wait, print exit value / error
Never touches anything outside /Users/<me>/dnd-shops-wip.
"""
import json
import os
import re
import subprocess
import sys
import tempfile
import time

PROFILE = "dnd-shops"
DBX = r"C:\Users\Paul\AppData\Local\Microsoft\WinGet\Links\databricks.exe"
_CFG = __import__("json").load(open(__import__("os").path.join(__import__("os").path.dirname(__import__("os").path.abspath(__file__)), "local_config.json")))  # gitignored: warehouse_id, wip_folder
WIP = _CFG["wip_folder"]


def cli(args, timeout=180):
    p = subprocess.run([DBX] + args + ["--profile", PROFILE], capture_output=True, text=True, timeout=timeout)
    if p.returncode != 0:
        raise SystemExit(f"CLI error ({' '.join(args[:3])}): {p.stderr.strip() or p.stdout.strip()}")
    out = p.stdout.strip()
    try:
        return json.loads(out) if out else {}
    except json.JSONDecodeError:
        return {"raw": out}


def do_import(local):
    name = os.path.splitext(os.path.basename(local))[0]
    lang = "SQL" if local.lower().endswith(".sql") else "PYTHON"
    target = f"{WIP}/{name}"
    cli(["workspace", "import", target, "--file", local, "--language", lang, "--format", "SOURCE", "--overwrite"])
    print(f"imported {target}")
    return target


def do_run(local, params):
    target = do_import(local)
    body = {
        "run_name": f"wip: {os.path.basename(target)}",
        "tasks": [{
            "task_key": "main",
            "notebook_task": {"notebook_path": target, "base_parameters": params, "source": "WORKSPACE"},
        }],
    }
    fd, path = tempfile.mkstemp(suffix=".json")
    with os.fdopen(fd, "w", encoding="utf-8") as fh:
        json.dump(body, fh)
    try:
        res = cli(["api", "post", "/api/2.1/jobs/runs/submit", "--json", "@" + path])
    finally:
        os.remove(path)
    run_id = res["run_id"]
    print(f"run_id {run_id}")
    if NO_WAIT:
        return
    do_wait(run_id, 540)


def do_wait(run_id, max_seconds):
    deadline = time.time() + max_seconds
    while True:
        r = cli(["api", "get", f"/api/2.1/jobs/runs/get?run_id={run_id}"])
        st = r.get("state", {})
        if st.get("life_cycle_state") in ("TERMINATED", "SKIPPED", "INTERNAL_ERROR"):
            break
        if time.time() > deadline:
            print(f"STILL RUNNING: run {run_id} is {st.get('life_cycle_state')}; call 'wait {run_id}' again")
            return
        time.sleep(10)
    print(f"result: {st.get('result_state')} {st.get('state_message', '')}".strip())
    task_run = r["tasks"][0]["run_id"]
    out = cli(["api", "get", f"/api/2.1/jobs/runs/get-output?run_id={task_run}"])
    if out.get("notebook_output", {}).get("result") is not None:
        print("exit:", out["notebook_output"]["result"])
    if out.get("error"):
        print("error:", out["error"])
        trace = re.sub(r"\x1b\[[0-9;]*m", "", out.get("error_trace") or "")
        print(trace[-2500:])
    if r.get("run_page_url"):
        print("url:", r["run_page_url"])
    if st.get("result_state") != "SUCCESS":
        sys.exit(1)


NO_WAIT = False

if __name__ == "__main__":
    mode, local = sys.argv[1], sys.argv[2]
    params = dict(a.split("=", 1) for a in sys.argv[3:])
    if mode == "import":
        do_import(local)
    elif mode == "run":
        do_run(local, params)
    elif mode == "submit":
        NO_WAIT = True
        do_run(local, params)
    elif mode == "wait":
        do_wait(int(local), 540)
    else:
        raise SystemExit("mode must be import, run, submit or wait")
