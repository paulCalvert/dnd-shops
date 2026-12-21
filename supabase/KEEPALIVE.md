# Supabase keep-alive (staged, not active)

Supabase paused `dnd-shops` on 12/1–12/2: free projects pause after 7 days with no activity.

## Restore it (Paul, ~2 min)
1. supabase.com → sign in → **Dashboard**
2. Click project **dnd-shops** (shows "Paused")
3. **Restore project** → confirm. Takes a few minutes
4. Check: the project home shows "Healthy". Tell DND; it runs `tower_sync.py status` to confirm the data is still there (day 35 snapshot, stale but intact)

No CLI login or management token exists on THE-TOWER, so DND couldn't restore it. Only the database password is stored, and a paused project has no database to log in to (its hostname doesn't even resolve: checked 12/3 09:08).

## Recommendation: (b) daily ping now, (a) nightly sync later

| | (a) Nightly Databricks → Supabase sync | (b) Daily ping (GitHub Actions) |
|---|---|---|
| Keeps it awake | Yes, when it runs | Yes |
| Ready to build | No. Needs 19 push / 20 pull notebooks, a Databricks secret (workspace write), and the pull/check-in half isn't built. Also blocked by the open sync design questions | Yes. 3 files, staged here |
| Failure mode | Free Edition job quota (11/24: "Triggering new runs ... disabled temporarily", reset time undocumented). A bad day skips the ping too | Independent of Databricks and of THE-TOWER being on |
| Cost | Free, but eats Free Edition compute every night | Free (public repo: unlimited Actions minutes; ~10 s/day) |
| Top-up + re-push | Would cover it eventually | Doesn't; do those once by hand when DND-9 lands |

Why (b): it solves the actual problem today, and it keeps working when Databricks is out of quota. (a) is the right end state, but it's the sync build itself, not a keep-alive. When (a) exists, keep (b) anyway as a safety net; it costs nothing.

Rejected: agentbox cron (another machine to keep healthy), THE-TOWER scheduled task (only runs when the PC is on; sleep issues).

## Files
- `03_keepalive.sql`: one read-only function `dnd.keepalive()` the anon key may call. No table access for anon
- `supabase-keepalive.yml`: GitHub Actions workflow, daily 12:17 UTC + a manual "Run workflow" button

## Switch on (needs Paul's OK, after restore)
1. Supabase SQL Editor → run `03_keepalive.sql`
2. GitHub `paulCalvert/dnd-shops` → Settings → Secrets and variables → Actions → **New repository secret** `SUPABASE_ANON_KEY` = Supabase → Project Settings → API Keys → anon/publishable key (public by design; RLS protects the data)
3. Commit `supabase-keepalive.yml` to `.github/workflows/` and push (DND can do this on your OK)
4. Actions tab → supabase-keepalive → **Run workflow** → green = done

## Limits to know
- **Supabase free:** pauses after 7 days idle. Paused 90+ days = can't restore from the dashboard (download a backup only). 2 free projects max
- **GitHub:** scheduled workflows in a public repo are auto-disabled after **60 days with no repo activity** (GitHub emails a warning first). Any push re-arms it; so does clicking "Enable workflow". The repo's last push was 2026-04-30, so the workflow commit itself resets the clock
- A failed run emails you: that's the "it paused anyway" alarm
- Does a REST call count as activity? Supabase doesn't document the exact rule; daily API/database calls are the widely used fix. `keepalive()` runs a real query, which is the safest version
