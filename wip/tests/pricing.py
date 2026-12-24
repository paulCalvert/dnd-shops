"""Pure-Python copy of the DnD Shops pricing engine (no Spark), for fast unit tests.

Source of truth stays in the notebooks: econ_lib.reprice() (SQL) and econ_lib.unit_price_path() (Python).
test_pricing.py checks this module against both: the real unit_price_path() pulled out of econ_lib.py,
and the market prices the engine actually wrote (shop-browser/data.js export).

market = base × clamp((kingdom_qty / baseline_qty) ^ -elasticity, floor, ceiling) × event_mult, min 0.01
Shops sell at market × (1 + markup) and buy at market × buy_rate. Multi-unit trades re-price after every unit.
"""


def supply_mult(kingdom_qty, baseline_qty, elasticity, floor_mult, ceiling_mult):
    if kingdom_qty <= 0:
        return ceiling_mult
    return min(ceiling_mult, max(floor_mult, (kingdom_qty / baseline_qty) ** (-elasticity)))


def market_price(base_price, kingdom_qty, baseline_qty, elasticity, floor_mult, ceiling_mult, event_mult=1.0):
    m = supply_mult(kingdom_qty, baseline_qty, elasticity, floor_mult, ceiling_mult)
    return max(0.01, round(base_price * m * event_mult, 2))


def buy_total(base_price, kingdom_qty, baseline_qty, elasticity, floor_mult, ceiling_mult, event_mult, markup, qty):
    """What an adventurer pays for qty units (stock falls one unit at a time). Mirrors econ_lib.buy_item."""
    mult = 1 + markup
    units = [market_price(base_price, kingdom_qty - i, baseline_qty, elasticity, floor_mult, ceiling_mult, event_mult) for i in range(qty)]
    return round(sum(round(p * mult, 2) for p in units), 2)


def sell_total(base_price, kingdom_qty, baseline_qty, elasticity, floor_mult, ceiling_mult, event_mult, buy_rate, qty):
    """What a shop pays for qty units. Mirrors econ_lib.sell_item: the first unit is priced at kingdom_qty + 1."""
    units = [market_price(base_price, kingdom_qty + 1 + i, baseline_qty, elasticity, floor_mult, ceiling_mult, event_mult) for i in range(qty)]
    return round(sum(round(p * buy_rate, 2) for p in units), 2)
