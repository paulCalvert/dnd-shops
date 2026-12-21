# DnD Shops

A Databricks / PySpark simulation of a D&D kingdom's item economy: a warehouse, shops, supply-and-demand pricing, adventurers buying and selling. It started as a SQL Server project; this is the rebuild, done as deliberate PySpark and Delta Lake practice.

| Folder | What's in it |
|---|---|
| root | The original pipeline, notebooks 01-10 (load items, populate inventory, restock shops, price, buy, return, run a day) |
| `wip/` | The newer market model (kingdom items, holdings, ledger, daily market, multi-party sync) and the test notebooks T01-T11 |
| `tools/` | Local runners for SQL, notebooks and tests via the Databricks CLI; Supabase sync; SRD description matching |
| `supabase/` | Live-market schema, row-level security, buy/sell functions, keep-alive |
| `docs/` | Runbooks, reviews, design notes, and [how this repo is kept up to date](docs/WORKFLOW.md) |

Item descriptions include material from the System Reference Document 5.2 and 5.1 by Wizards of the Coast LLC, licensed under [CC-BY-4.0](https://creativecommons.org/licenses/by/4.0/legalcode), sourced via [5e-bits/5e-database](https://github.com/5e-bits/5e-database).
