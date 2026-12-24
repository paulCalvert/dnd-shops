"""Unit tests for the pricing engine. Stdlib unittest (runs under pytest too), no Spark, no network.

Run:  python -I -X utf8 -m unittest discover -s wip/tests -v
"""
import ast
import json
import os
import sys
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import pricing as P  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(HERE))  # Claude_Output/dnd-shops locally, the repo root in CI
# Local WIP keeps notebooks in wip/notebooks/; the repo keeps them flat in wip/
ECON_LIB = next((p for p in (os.path.join(ROOT, "wip", "notebooks", "econ_lib.py"), os.path.join(ROOT, "wip", "econ_lib.py")) if os.path.exists(p)),
                os.path.join(ROOT, "wip", "econ_lib.py"))
DATA_JS = os.path.join(ROOT, "shop-browser", "data.js")  # local only; the warehouse-parity test skips without it

# market_config as seeded by 11_wip_setup
BANDS = {1: (1.0, 0.5, 3.0), 2: (1.0, 0.5, 3.0), 3: (1.0, 0.6, 4.0), 4: (1.0, 0.7, 5.0), 5: (1.0, 0.8, 6.0)}


def load_unit_price_path():
    """Pull the real unit_price_path() out of econ_lib.py without running the notebook (it needs Spark)."""
    with open(ECON_LIB, encoding="utf-8") as fh:
        src = fh.read()
    fn = next(n for n in ast.parse(src).body if isinstance(n, ast.FunctionDef) and n.name == "unit_price_path")
    ns = {}
    exec(compile(ast.Module(body=[fn], type_ignores=[]), ECON_LIB, "exec"), ns)
    return ns["unit_price_path"]


class SupplyCurve(unittest.TestCase):
    def test_at_baseline_is_base_price(self):
        self.assertEqual(P.market_price(100, 25, 25, 1.0, 0.7, 5.0), 100.0)

    def test_scarce_costs_more_glut_costs_less(self):
        self.assertGreater(P.market_price(100, 10, 25, 1.0, 0.7, 5.0), 100)
        self.assertLess(P.market_price(100, 30, 25, 1.0, 0.7, 5.0), 100)

    def test_ceiling_caps_scarcity(self):
        self.assertEqual(P.market_price(100, 1, 100, 1.0, 0.6, 4.0), 400.0)

    def test_floor_holds_glut(self):
        self.assertEqual(P.market_price(100, 10_000, 100, 1.0, 0.6, 4.0), 60.0)

    def test_zero_stock_uses_ceiling(self):
        for rid, (e, f, c) in BANDS.items():
            self.assertEqual(P.market_price(10, 0, 5, e, f, c), round(10 * c, 2), rid)

    def test_minimum_price_is_one_copper(self):
        self.assertEqual(P.market_price(0.0, 50, 25, 1.0, 0.5, 3.0), 0.01)
        self.assertEqual(P.market_price(0.001, 10_000, 25, 1.0, 0.5, 3.0), 0.01)

    def test_event_multiplies_after_clamp(self):
        self.assertEqual(P.market_price(100, 1, 100, 1.0, 0.6, 4.0, event_mult=1.5), 600.0)

    def test_price_never_rises_with_more_stock(self):
        for rid, (e, f, c) in BANDS.items():
            prices = [P.market_price(50, k, 25, e, f, c) for k in range(0, 200)]
            self.assertTrue(all(a >= b for a, b in zip(prices, prices[1:])), rid)


class Trades(unittest.TestCase):
    def test_each_unit_bought_costs_at_least_the_last(self):
        e, f, c = BANDS[3]
        units = [P.buy_total(200, 12 - i, 100, e, f, c, 1.0, 0.2, 1) for i in range(5)]
        self.assertEqual(units, sorted(units))

    def test_buy_total_is_sum_of_single_buys(self):
        e, f, c = BANDS[2]
        whole = P.buy_total(80, 40, 150, e, f, c, 1.0, 0.15, 4)
        parts = sum(P.buy_total(80, 40 - i, 150, e, f, c, 1.0, 0.15, 1) for i in range(4))
        self.assertAlmostEqual(whole, round(parts, 2), places=2)

    def test_round_trip_never_profits(self):
        """Buy n then sell the same n straight back (the T03 exploit check) never makes money."""
        for rid, (e, f, c) in BANDS.items():
            for k in (0, 1, 3, 25, 400):
                for n in (1, 3):
                    if k < n:
                        continue
                    paid = P.buy_total(500, k, 25 if rid < 5 else 1, e, f, c, 1.0, 0.1, n)
                    got = P.sell_total(500, k - n, 25 if rid < 5 else 1, e, f, c, 1.0, 0.6, n)
                    self.assertLessEqual(got, paid, (rid, k, n))


class MatchesNotebook(unittest.TestCase):
    """pricing.py must agree with econ_lib.unit_price_path, the function buy_item/sell_item really call."""

    def test_unit_price_path_parity(self):
        upp = load_unit_price_path()
        for rid, (e, f, c) in BANDS.items():
            for base in (0.0, 0.5, 15, 2500):
                for k in (0, 1, 7, 25, 225, 1000):
                    for direction in (-1, 1):
                        got = upp(None, k, 25, base, e, f, c, 1.0, 4, direction)
                        want = [P.market_price(base, k + direction * i, 25, e, f, c) for i in range(4)]
                        self.assertEqual(got, want, (rid, base, k, direction))


@unittest.skipUnless(os.path.exists(DATA_JS), "no shop-browser/data.js export")
class MatchesWarehouse(unittest.TestCase):
    """Every market price the engine wrote (exported to data.js) is reproduced exactly."""

    def test_exported_market_prices(self):
        with open(DATA_JS, encoding="utf-8") as fh:
            txt = fh.read()
        d = json.loads(txt[txt.index("{"): txt.rindex("}") + 1])
        cfg = {c["rarity_id"]: c for c in d["config"]}
        bad = []
        for it in d["items"]:
            c = cfg[it["rarity_id"]]
            p = P.market_price(it["base"], it["kingdom_qty"], it["baseline"] or 1, c["elasticity"], c["floor_mult"], c["ceiling_mult"], it.get("ev", 1.0))
            if abs(p - it["market"]) > 0.005:
                bad.append((it["id"], it["name"], p, it["market"]))
        self.assertEqual(bad, [], f"{len(bad)} of {len(d['items'])} differ")


if __name__ == "__main__":
    unittest.main()
