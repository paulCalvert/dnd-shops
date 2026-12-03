-- DnD Shops · Supabase (Postgres) live market, multiplayer v1
-- Paste into Supabase → SQL Editor and run. Safe to re-run (IF NOT EXISTS).
--
-- Split of jobs:
--   Databricks = the kingdom. Warehouse, pricing, history, the nightly sync (16 checkout / 18 check-in)
--   Supabase   = today's market. Only what parties can touch during the day:
--                party shelves, adventurer bags + gold, party tills, today's fixed prices, today's trades
--
-- Sync (Databricks does both, with the admin connection):
--   checkout → push: market_day, prices, party_shops, units on party shelves, adventurers + their bags
--   check-in → close market_day, pull: units (who holds what), adventurer gold, trades. Then reprice in Databricks
--
-- Why Postgres for this part: one live table for all parties, and a buy is one transaction with row locks.
-- Delta would need the trade queue + compensation in econ_lib / 17_party_trades.

CREATE SCHEMA IF NOT EXISTS dnd;

-- One row per day. The trade functions check is_open; check-in flips it off before pulling.
CREATE TABLE IF NOT EXISTS dnd.market_day (
     sim_day         INT PRIMARY KEY
    ,is_open         BOOLEAN NOT NULL DEFAULT FALSE
    ,opened_at       TIMESTAMPTZ
    ,closed_at       TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS dnd.parties (
     party_id        INT PRIMARY KEY
    ,party_name      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS dnd.shops (
     shop_id         INT PRIMARY KEY
    ,shop_name       TEXT NOT NULL
    ,shopkeeper_name TEXT
    ,shopkeeper_blurb TEXT
    ,district        TEXT
    ,markup          NUMERIC(5,3) NOT NULL
    ,buy_rate        NUMERIC(5,3) NOT NULL
    ,default_gold    NUMERIC(14,2) NOT NULL
);

-- Catalog + today's fixed price, for items that are on a shelf or in a bag today
CREATE TABLE IF NOT EXISTS dnd.items (
     item_id         INT PRIMARY KEY
    ,item_name       TEXT NOT NULL
    ,item_description TEXT
    ,item_type_name  TEXT
    ,rarity_name     TEXT
    ,market_price    NUMERIC(14,2) NOT NULL
);

CREATE TABLE IF NOT EXISTS dnd.adventurers (
     adventurer_id   INT PRIMARY KEY
    ,adventurer_name TEXT NOT NULL
    ,party_id        INT NOT NULL REFERENCES dnd.parties
    ,class_name      TEXT
    ,level           INT
    ,gold            NUMERIC(14,2) NOT NULL
);

-- Per-party till for the day. Opens at the shop's default (full daily reset, v1)
CREATE TABLE IF NOT EXISTS dnd.party_shops (
     sim_day         INT NOT NULL REFERENCES dnd.market_day
    ,party_id        INT NOT NULL REFERENCES dnd.parties
    ,shop_id         INT NOT NULL REFERENCES dnd.shops
    ,opening_gold    NUMERIC(14,2) NOT NULL
    ,gold            NUMERIC(14,2) NOT NULL CHECK (gold >= 0)
    ,PRIMARY KEY (sim_day, party_id, shop_id)
);

-- Same owner model as Databricks holdings: party = the group, owner_kind/owner_id = who holds it.
-- Only SHOP (party shelf) and ADVENTURER units live here
CREATE TABLE IF NOT EXISTS dnd.holdings (
     holding_id      BIGINT PRIMARY KEY
    ,item_id         INT NOT NULL REFERENCES dnd.items
    ,party_id        INT NOT NULL REFERENCES dnd.parties
    ,owner_kind      TEXT NOT NULL CHECK (owner_kind IN ('SHOP', 'ADVENTURER'))
    ,owner_id        INT NOT NULL
    ,acquired_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS holdings_shelf ON dnd.holdings (party_id, owner_kind, owner_id, item_id);

-- Today's trades. Databricks pulls these into its ledger at check-in
CREATE TABLE IF NOT EXISTS dnd.trades (
     trade_id        BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY
    ,traded_at       TIMESTAMPTZ NOT NULL DEFAULT now()
    ,sim_day         INT NOT NULL
    ,txn_type        TEXT NOT NULL CHECK (txn_type IN ('BUY', 'SELL'))
    ,party_id        INT NOT NULL
    ,adventurer_id   INT NOT NULL
    ,shop_id         INT NOT NULL
    ,item_id         INT NOT NULL
    ,holding_id      BIGINT NOT NULL
    ,unit_price      NUMERIC(14,2) NOT NULL
    ,gold_delta      NUMERIC(14,2) NOT NULL
    ,market_price    NUMERIC(14,2) NOT NULL
    ,user_id         UUID
);

-- Who's logged in: one Supabase Auth user → one adventurer (and so one party).
-- Paul fills this by hand for now (invite a player, then add their row)
CREATE TABLE IF NOT EXISTS dnd.profiles (
     user_id         UUID PRIMARY KEY REFERENCES auth.users ON DELETE CASCADE
    ,adventurer_id   INT NOT NULL UNIQUE REFERENCES dnd.adventurers
    ,is_gm           BOOLEAN NOT NULL DEFAULT FALSE
);
