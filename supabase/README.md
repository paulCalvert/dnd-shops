# DnD Shops · Supabase live market

Databricks keeps the kingdom. Supabase holds today's market: party shelves, bags, gold, tills, fixed prices, trades.
Players log in on a GitHub Pages site, read their party's rows (row-level security), and trade through `dnd.buy_item` / `dnd.sell_item`.

| File | What it does |
|---|---|
| `01_schema.sql` | `dnd` schema: market_day, parties, shops, items, adventurers, party_shops, holdings, trades, profiles |
| `02_security_and_trades.sql` | Read-own-party policies, no direct writes, buy/sell functions (one transaction, row locks, SKIP LOCKED) |

## Setup (Paul)
1. supabase.com → sign in (GitHub works) → **New project** `dnd-shops`, Free plan, region West US. Save the database password in your password manager. Don't paste it in chat
2. **SQL Editor** → paste `01_schema.sql` → Run. Then `02_security_and_trades.sql` → Run
3. **Project Settings → Data API → Exposed schemas**: add `dnd`, save
4. Tell DND it's done

## Next (DND)
- `19_push_market` / `20_pull_market` in Databricks: checkout pushes the day, check-in pulls it back. Needs the database connection stored in a Databricks secret (workspace write, Paul's OK)
- Trade test in Supabase: two players racing for one unit, closed-market refusal, cross-party refusal
- GitHub Pages site: login + team page + town on the Supabase JS client (public anon key is fine in the page; RLS does the protecting)

## Free-plan notes
500 MB database, pauses after 7 days with no activity (the nightly sync keeps it awake).
