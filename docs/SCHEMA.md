# DnD Shops: WIP data model

`workspace.dnd_shops_wip`, read from `information_schema` on 2026-12-23 (sim day 1, solo model). Key columns only. Lookups (`currency`, `item_rarity`, `item_type`, `item_subtype`) and backups (`bak_*`, `items_pre_*`) left out.

## Tables

```mermaid
erDiagram
    items ||--o| kingdom_items : "priced subset (03 → 11)"
    items ||--o{ item_aliases : "duplicate / fragment rows → canonical"
    items ||--o| item_descriptions_srd : "SRD text (CC-BY)"
    market_config ||--o{ kingdom_items : "band per rarity"
    kingdom_items ||--|| market_prices : "today's price"
    kingdom_items ||--o{ price_history : "one row per item per day"
    kingdom_items ||--o{ holdings : "one row per physical unit"
    shops ||--o{ holdings : "owner_kind = SHOP"
    adventurers ||--o{ holdings : "owner_kind = ADVENTURER"
    parties ||--o{ adventurers : ""
    kingdom_events ||--o{ market_prices : "event_mult by item type"
    holdings ||--o{ ledger : "every move of a unit"
    shops ||--o{ ledger : ""
    adventurers ||--o{ ledger : ""
    trade_requests }o--|| shops : "web queue, one writer"

    items { int item_id PK  string item_name  decimal item_min_price  int item_rarity_id }
    item_aliases { int item_id PK  int canonical_item_id FK  string reason }
    kingdom_items { int item_id PK  decimal base_price  int rarity_id  int baseline_qty }
    market_config { int rarity_id PK  decimal elasticity  decimal floor_mult  decimal ceiling_mult }
    market_prices { int item_id PK  int kingdom_qty  decimal supply_mult  decimal event_mult  decimal market_price }
    price_history { int item_id  int sim_day  decimal market_price }
    holdings { bigint holding_id PK  int item_id FK  string owner_kind  int owner_id }
    shops { int shop_id PK  decimal markup  decimal buy_rate  decimal gold  array specialty_type_ids }
    adventurers { int adventurer_id PK  int party_id FK  decimal gold }
    parties { int party_id PK  string party_name }
    ledger { bigint txn_id PK  int sim_day  string txn_type  int holding_id  decimal unit_price  decimal gold_delta }
    kingdom_events { int event_id PK  int item_type_id  decimal demand_mult  int start_day  int end_day }
    trade_requests { bigint request_id PK  string action  int qty  string status }
```

Plus `sim_clock` (one row: `sim_day`). The party model adds `party_shops` (per-party tills), `sync_runs` (phase + status per day) and `party_id` on `holdings` / `ledger`. Those come from `16_party_checkout` and aren't there right now: WIP was reset to the solo model on 12/23.

## Why one row per unit
`holdings` has one row per physical item (`holding_id` carried over from `default.inventory`). A sale moves a row's owner, it doesn't decrement a count. So:
- units can't be double-sold: two buyers can't hold the same `holding_id`
- the ledger can point at the exact unit, and T02 reconciles units, gold and bags back to it
- kingdom stock is just `COUNT(*)` where owner is the warehouse or a shop

## Daily cycle

```mermaid
flowchart LR
    A[16 checkout<br/>party shelves + fresh tills<br/>market_open = true] --> B[Players trade<br/>Supabase dnd.buy_item / sell_item]
    B --> C[tower_sync pull<br/>trades → ledger]
    C --> D[18 check-in<br/>close, units home,<br/>reprice, clock + 1]
    D --> E[T02 / T05 tests]
    E --> A
```

This is the official model (`OFFICIAL_MODEL.md`). Simulation only (one kingdom, no parties): `14_simulate_days` runs events → restock → NPC traffic → reprice → history for N days. Both loops are defined as jobs in `bundle/`.
