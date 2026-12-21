# DnD Shops pilot: one shared kingdom (design options)

2026-11-23 · DND tab · Design only: nothing built, no schema changes, no commits

**Goal.** A small invited group plays in ONE shared kingdom economy. They log in, see what the kingdom has in stock, buy and sell at prices driven by supply and demand, and watch the market move. Needs: logins and security, error prevention, visualizations, hosting.

This doc lists options and trade-offs. It does not pick. Paul has already thought a lot of this out, so the questions at the end matter more than the leanings.

---

## 1. What exists today

| Piece | Where | State |
|---|---|---|
| Source data | `workspace.default.*` (items, inventory, character_money, etc.). There is no `workspace.dnd_shops` schema | Read-only. DND-9 data bugs (72 prices ~100× off, 262 broken descriptions) |
| Economy engine | `econ_lib` in the Databricks folder `dnd-shops-wip` | Pricing, restock, buy/sell, ledger, NPC days, events. T01 + T02 5/5 PASS |
| Game state | `workspace.dnd_shops_wip`: `holdings`, `adventurers`, `shops`, `market_prices`, `price_history`, `ledger`, `trade_requests`, `sim_clock` | Delta tables, sim day 33 |
| Website path | `trade_requests` queue → `process_trade_queue()` applies requests one at a time, oldest first | Built, tested in 13_trade_demo |
| Daily job | `dnd-shops-wip: daily market day` (queue → 1 sim day) | PAUSED |
| Web page | Private Artifact, static day-33 snapshot. Trades live in the browser and export as JSON | Single player only. No live connection to Databricks |

**What's missing for a shared pilot:** a live connection from the page to the data, real logins, and a server that enforces the rules.

### Things the pilot can reuse as-is
- **The pricing formula:** `base × clamp((qty/baseline)^-elasticity, floor, ceiling) × event`. It's pure math, so it ports to any language. The web page already has a JS copy.
- **The single-writer queue.** It already prevents two players buying the same unit.
- **The ledger plus the T02 invariant checks.** Every unit and gold piece reconciles, which serves as the audit trail.
- **The slippage guards** (`max_total` for buys, `min_total` for sells). A trade is rejected if the price moved past what the player agreed to.

### Things that must change before real players
1. **Passcodes are plaintext** ('1234' for everyone). They're stored that way in `adventurers` and again in every `trade_requests` row.
2. ~~Round-trip exploit on thin items~~ **Correction (2026-11-23): not a real bug.**
   - The first draft of this doc said buying a Legendary's last unit and selling it straight back prints gold.
   - That's only true if a sell is priced at the stock level *before* the unit returns. `econ_lib.sell_item` and the web page's `quoteSell` already price it *after* (`kingdom_qty + 1`), so a round trip always loses the shop spread.
   - `T03_round_trip - Test Notebook` checks this: 5/5 PASS over 20,800 round trips. It's now a regression guard: if anyone drops the `+ 1`, 43 Legendary items leak up to +41M gp per trip.
   - The test also checks that no shop buys back above another shop's sell price (1.10 > 0.60).
3. **DND-8 and DND-9.**
   - Prices can't fall below base, and shop gold inflates.
   - Players will feel the 100× price errors immediately: a Holy Avenger at 16.5M gp.
   - Both should land before the pilot, not during it.

---

## 2. Architecture options

### Option A: Databricks only (the browser calls the Databricks SQL API directly)
- The page holds a Databricks token and runs SQL.
- **Rule out.** Anyone who opens dev tools gets a token that can write the schema. No real per-player login.

### Option B: Databricks App
- A small Python app (Flask, FastAPI or Streamlit) hosted inside the workspace. It reads and writes Delta through the SQL warehouse.
- **Pros:**
  - Everything stays in Databricks, which is good for the PySpark and job-search angle.
  - The engine runs as-is.
  - No second database.
- **Cons:**
  - App logins are Databricks workspace identities, so each friend needs a Databricks account. An app-level login could be added on top, but that's extra work.
  - On Free Edition, Apps exist but with limits: compute that stops after idle, a small number of apps. **Verify the current Free Edition quotas before choosing this.**
  - Each trade hits a serverless SQL warehouse. A cold start can take seconds or longer, and a warm query is roughly 1–3 s.
  - Delta is built for analytics, not many small transactional writes.

### Option C: Small web app + Postgres, with Databricks kept as the engine and analytics
- **The live game runs on Postgres**, for example Supabase, Neon, or a small VM with Postgres: holdings, gold, ledger, live prices, logins.
- **Databricks runs the slow loop** (nightly or per session):
  1. pull the day's ledger into Delta
  2. run the market day (restock, simulated customers, events, reprice)
  3. push new prices and shelves back to Postgres
- **Pros:**
  - Real transactions and row locks, so conflicts are handled by the database (section 4).
  - Instant trades.
  - Free-tier hosting.
  - Friends log in with Google, Discord or email.
  - Databricks keeps the interesting simulation work.
- **Cons:**
  - Two stores to keep in sync: the sync job becomes the riskiest piece.
  - Pricing logic lives in two places: SQL/JS in the app and PySpark in the engine. T01 would need to test both against each other.

### Option D: Small web app + queue, with Databricks as the only source of truth
- The web app only takes **requests**. It checks the login, then appends to `trade_requests` (or a small Postgres table that is synced into it).
- A Databricks job drains the queue every N minutes. Players see "Order placed, settles at the next market tick."
- **Pros:**
  - Builds directly on what exists: `trade_requests` + `process_trade_queue` are already the design.
  - One source of truth.
  - Conflicts are impossible by construction, because there is one writer.
- **Cons:**
  - Trades aren't instant.
  - A job every 5 minutes burns Free Edition serverless quota all day. A "market opens at 7 PM on game night" schedule is much cheaper.

### Option E: Turn-based market (a variant of D, and possibly the most D&D-shaped)
- Instead of real-time trading, the kingdom has **market sessions**.
  - During a session, players place orders.
  - At close, all orders clear together in one batch. Within a batch the order is fair: randomized, or by party initiative.
- **Pros:**
  - Removes the "who clicked first" problem.
  - Matches how a table plays: everyone shops, then the DM resolves.
  - Cheapest compute.
- **Cons:**
  - Less "live market" feel.
  - Needs a rule for when two orders want the last unit: random, initiative, or highest bid.

### Side by side

| | A | B: DBX App | C: App + Postgres | D: App + queue | E: Turn-based |
|---|---|---|---|---|---|
| Trade latency | — | 1–10 s | <0.5 s | minutes | end of session |
| Conflict handling | — | single writer or Delta retries | row locks | single writer (built) | batch clear |
| Friend login | none | Databricks accounts | Google/Discord/email | Google/Discord/email | same as D |
| Reuses engine as-is | — | fully | sim only | fully | fully |
| Stores to sync | 1 | 1 | 2 | 1 (or 2 small) | 1 |
| Keeps PySpark central | — | yes | partly | yes | yes |
| Build size | — | medium | largest | medium | medium |
| Rough cost (section 8) | — | $0 if within free limits | $0–25/mo | $0–10/mo | $0–5/mo |

---

## 3. Many users at once

At pilot size (say 5–15 players, a few hundred trades a night), **throughput is not the problem; correctness is.**
- Any of B through E handles the load easily.
- What breaks at this size is two people acting on the same thing at once (section 4), stale screens (prices moved since the page loaded), and retries (double-clicking Buy, or a flaky phone connection resending).

**Freshness options:**
1. **Polling:** the page refetches prices every 15–30 s. It's simple and good enough for a pilot.
2. **Push:** Supabase Realtime or server-sent events. The market board ticks live, which looks great but is more to build.
3. **Session snapshot:** prices are frozen for the market session (fits E).

---

## 4. Write conflicts: simultaneous buys and sells on the same stock

**The case:** two players both click Buy on the last Flame Tongue in the same second.

| Approach | How | Fits |
|---|---|---|
| **Single writer queue** (built) | Every trade goes through one processor in order. The second buyer gets REJECTED: out of stock | B, D, E |
| **Database row lock** | `BEGIN; SELECT ... FOR UPDATE` on the holding rows + adventurer gold; check; update; `COMMIT`. The second transaction waits, then sees 0 left | C |
| **Atomic conditional update** | `UPDATE ... SET qty = qty - 1 WHERE qty >= 1`, and check rows affected. No explicit lock | C |
| **Delta optimistic concurrency** | Concurrent MERGEs into the same Delta table fail with a conflict error, and the loser retries | B without a queue. Workable but noisy; not recommended |
| **Batch clearing** | Collect orders, then resolve them in one pass with a tie-break rule | E |

**Whichever approach is chosen, the same guards apply:**
- **Server-side price.** The client never sends a price it wants. It sends a *limit* (`max_total`/`min_total`, already built), and the server computes the real price at execution.
- **Idempotency key.** Every order carries a client-generated id. A resend with the same id returns the first result instead of trading twice. `trade_requests.client_ref` is the slot for it; it just needs a unique check.
- **Quote expiry (optional).** A quote shown to a player is honored for N seconds, or re-quoted.

---

## 5. Logins and security

**Who logs in.** Is it one login per player who picks from their characters, one login per party, or a login per character? Today's data model has `parties` → `adventurers`. A real player-account layer would sit above both.

**Login options:**

| | Effort | Notes |
|---|---|---|
| Invite code + passphrase (hashed) | low | Fine for a closed pilot. Needs password reset handled by hand (the DM) |
| Email magic link | low (Supabase/Auth0 provide it) | No passwords to store |
| Google or Discord OAuth | low–medium | Discord fits D&D groups well. Friends already have it |
| Databricks identities | — | Only with Option B, and needs Databricks accounts |

**Rules worth having in any option:**
- **Roles:** player, DM/admin. The DM can see all parties, run or undo market days, grant gold, and close the market.
- **Players can only act for their own characters.** Enforced on the server (or by Postgres row-level security), never just hidden in the UI.
- **No secrets in the browser.** Databricks tokens live server-side only.
- **Drop plaintext passcodes.** Remove them from `adventurers` and `trade_requests`; the login token replaces them.
- **Rate limits** per player, for example 1 trade a second and N a session, to stop bots and accidental loops.
- **Private by default:** invite-only signup, plus a whitelist of who can make an account.

---

## 6. Error prevention

| Layer | Options |
|---|---|
| **Database rules** | No negative gold or quantity (CHECK constraints in Postgres; a guard in `buy_item`/`sell_item` already). Unique holding ids. Foreign keys |
| **Engine** | Keep T03 (round trip can't make gold) passing whenever pricing changes. Clamp event multipliers. Block a single order from draining a whole item |
| **Invariant checks** | Run T02's reconciliation (units, gold, ledger) after every market day. If it fails, the job stops and the market stays closed |
| **Kill switch** | A `market_open` flag the DM can flip. Trades are refused while it's off |
| **Undo** | Never edit history. The DM reverses a trade with a compensating ledger row, so the audit trail stays complete |
| **Backups** | Delta time travel (built in; can restore a table to a version). Postgres daily backup / point-in-time restore on paid tiers |
| **Separate environments** | Pilot schema ≠ WIP schema. Test on WIP, promote to `dnd_shops_pilot` (or similar) |
| **Monitoring** | Daily "kingdom health" check: total gold, units, biggest movers, any REJECTED or error spikes. Pinged to the DM |

---

## 7. Visualizations

**Already in the web page:** a kingdom price index with event bands, top movers, per-item sparkline, stock bar, price band.

| For | Ideas |
|---|---|
| **Players** | Item price history. "What's scarce" board. Your party's net worth over time. Shop tills. A daily **Kingdom Gazette** (events, biggest movers, rumors of the next event) |
| **DM** | Databricks AI/BI dashboard on the pilot schema (available on Free Edition): gold supply, inflation by rarity, trade volume per player, exploit watch (fast buy-sell loops), queue rejects |
| **Fun** | Leaderboard (richest party, best trade). Supply heatmap by item type × shop. "Market replay" of a session |

**Where charts get their data:**
- Option C: live from Postgres.
- B, D, E: nightly Delta → JSON snapshot (what `export_snapshot.py` already does), plus live reads of the player's own pack.

---

## 8. Hosting and rough cost

Prices are rough. Free tiers change, so check before committing.

| Piece | Choices | Cost |
|---|---|---|
| Engine + simulation | Databricks Free Edition (as now) | $0, within daily compute quotas |
| Databricks App (B) | Inside Free Edition | $0 if the Free Edition limits fit |
| Web front end | GitHub Pages (public, static), Cloudflare Pages, Vercel, Netlify | $0. Note: on Paul's free GitHub plan, Pages sites are public. That's fine for the shell, as long as all data sits behind login |
| API / server | Cloudflare Workers, Vercel functions, Supabase edge functions, or a small VM (Fly.io, Render, Hetzner) | $0 free tier. ~$5–7/mo for an always-on small VM |
| Database (C) | Supabase free (Postgres + auth + realtime; pauses after a week idle), Neon free, Cloudflare D1 | $0 for the pilot. ~$25/mo for Supabase Pro if it outgrows free |
| Login | Supabase Auth / Auth0 free / Discord OAuth | $0 at pilot size |
| Domain (optional) | e.g. `dndshops.<something>` | ~$12/yr |

**Ballpark:** the pilot can run at **$0/mo** on free tiers, and **$5–30/mo** if it needs always-on hosting or more headroom.

---

## 9. Leanings, offered only for discussion

- **If keeping Databricks/PySpark at the center matters most** (the job-search angle): **D or E**. A thin web app with real logins writes orders to the existing queue, and Databricks clears them. E is cheaper and more table-like.
- **If live trading feel matters most:** **C**, with Databricks as the nightly simulation and analytics engine. That's the most work, mainly the two-way sync.
- **Before any option:** fix DND-9 (source prices) and DND-8 (supply source + gold sink), and move off plaintext passcodes.

---

## 10. Questions for Paul

1. **Real-time or turn-based?** Can players trade any time, or during market sessions that the DM opens and closes (Option E)?
2. **How central should Databricks stay?** Is "the live game runs on Databricks" a goal in itself (PySpark and job-search practice), or is Databricks fine as the engine behind a regular app database?
3. **Who's in the pilot, and how do they log in?** Roughly how many people, and are they your table (Discord?) or wider? One login per player, or per party?
4. **What does the DM control?** Starting gold, granting loot, triggering events, undoing trades, opening and closing the market: which of these do you want?
5. **One kingdom forever, or seasons?** Does the economy reset per campaign arc, or persist?
6. **How do new items and gold enter and leave?** This is DND-8, and your answer shapes the whole economy: loot drops tied to sessions, quest rewards, upkeep, taxes, a guild fee?
7. **Do simulated customers keep trading once real players are in?** If yes, at what volume relative to players, so the market moves but players still matter?
8. **What's the cost ceiling?** Is $0 required, or is ~$5–25/mo fine?
9. **Is there a hosting or stack preference?** GitHub Pages front end plus Supabase, a Databricks App, or something you've already sketched?
10. **What have you already decided?** You said you've thought a lot of this out. Anything here that's settled, I'll drop from the options and build around.
