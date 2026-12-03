# Keeping DnD Shops tracked in Git

Until 2026-12-03 the repo held only the 12 original notebooks (last push April). Everything since (the WIP market model, 11 test notebooks, tools, Supabase, runbooks) lived in a local folder and the Databricks WIP folder. This is the flow that keeps it from drifting again.

## Where things live
| What | Source of truth | Runs from |
|---|---|---|
| Original notebooks 01-10 | this repo, root | Databricks Git folder (`dnd-shops`) |
| WIP model + tests | this repo, `wip/` | Databricks WIP folder (imported by `tools/dbrun.py`) |
| Tools | this repo, `tools/` | local, Databricks CLI profile `dnd-shops` |
| Supabase SQL + workflow | this repo, `supabase/`, `.github/` | Supabase SQL editor, GitHub Actions |
| Runbooks, reviews | this repo, `docs/` | - |
| Local config, run outputs, source data | **not in Git** (`.gitignore`) | `tools/local_config.json`, `_runs/`, `_sources/`, `_backup/` |

## The flow
1. **Branch per change.** `git checkout -b <ticket>-<short-name>` (e.g. `dnd-9-descriptions`). Never commit straight to `main`
2. **Build and test in WIP.** Notebooks write `workspace.dnd_shops_wip` by default. Every change gets a test notebook (`wip/Txx_... - Test Notebook`), original vs proposed, with the results written into its Test Status cells
3. **Commit in logical chunks** as work lands: the change, its test, and its runbook together. Messages say what broke and why the fix works, not just what changed
4. **PR when it's ready for default.** Description = summary, what changed, test results, the run steps for default, and the rollback. Paul reviews and merges
5. **Promote to default after the merge,** not before: pull in the Databricks Git folder, back up the tables the runbook names (`CREATE TABLE dnd_shops_wip.bak_<date>_<table> AS SELECT * ...`), run, re-run the tests against default. If a test fails, restore from the backup
6. **Close the loop:** comment on the Jira ticket with the PR link and test results

## Rules
- Workspace ids, folder paths with an email, passwords, keys: never in a file Git tracks. Tools read `tools/local_config.json`; Supabase passwords stay in the password manager
- Source data with book text (PDF extracts, `items_current.tsv`) stays out of this public repo. SRD text is CC-BY-4.0 and ships with attribution only
- Test notebooks are part of the change, not an extra: a fix without a failing-then-passing test isn't done
