# DnD Shops: the official model

Confirmed by Paul on 2026-12-30. If another doc or notebook disagrees with this page, this page wins.

1. **The kingdom has stock.** Every unit sits in one warehouse until it's assigned.
2. **Each morning, random stock goes to the shops.** Every party gets its own copy of the same shops, with its own shelves and its own gold. The draw favors what a shop specializes in and what the kingdom has plenty of. All parties draw from the one warehouse, so a unit is only ever on one party's shelf.
3. **During the day, shop stock changes.** Players buy from their party's shops and sell to them. Prices stay fixed all day.
4. **At the end of the day, shops return all their stock to the kingdom, then item values are recalculated.** Items players bought stay with the players. Shop gold resets the next morning.

## Notebooks
| Step | Notebook |
|---|---|
| 2 | `16_party_checkout` |
| 3 | `17_party_trades` (live version: Supabase `dnd.buy_item` / `dnd.sell_item`) |
| 4 | `18_party_checkin` |

## Simulation only
`12_open_market`, `13_trade_demo`, `14_simulate_days` and `econ_lib.buy_item` / `sell_item` use one shared kingdom with no parties, and re-price after every unit. Use them to test pricing, not to run a real day.
