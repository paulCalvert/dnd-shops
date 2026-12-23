-- DnD Shops · Supabase security + trade functions. Run after 01_schema.sql. Safe to re-run.
--
-- Rules:
--   - Players can READ only their own party's rows (row-level security)
--   - Players can WRITE nothing directly. Every buy/sell goes through dnd.buy_item / dnd.sell_item,
--     which run as the owner (SECURITY DEFINER), so price and gold are computed in the database, never in the browser
--   - One transaction per trade with row locks: two players can't buy the same unit,
--     and a till or a purse can't go negative
--
-- Replaces: 17_party_trades.py's holdings → gold → ledger writes with compensation. Same rules, one transaction.

GRANT USAGE ON SCHEMA dnd TO authenticated;
GRANT SELECT ON ALL TABLES IN SCHEMA dnd TO authenticated;
REVOKE INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA dnd FROM anon, authenticated;

-- Who am I
CREATE OR REPLACE FUNCTION dnd.my_adventurer() RETURNS INT
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = '' AS $$
    SELECT adventurer_id FROM dnd.profiles WHERE user_id = auth.uid()
$$;

CREATE OR REPLACE FUNCTION dnd.my_party() RETURNS INT
LANGUAGE sql STABLE SECURITY DEFINER SET search_path = '' AS $$
    SELECT a.party_id
    FROM dnd.profiles p
    JOIN dnd.adventurers a ON a.adventurer_id = p.adventurer_id
    WHERE p.user_id = auth.uid()
$$;

-- Row-level security
ALTER TABLE dnd.market_day  ENABLE ROW LEVEL SECURITY;
ALTER TABLE dnd.parties     ENABLE ROW LEVEL SECURITY;
ALTER TABLE dnd.shops       ENABLE ROW LEVEL SECURITY;
ALTER TABLE dnd.items       ENABLE ROW LEVEL SECURITY;
ALTER TABLE dnd.adventurers ENABLE ROW LEVEL SECURITY;
ALTER TABLE dnd.party_shops ENABLE ROW LEVEL SECURITY;
ALTER TABLE dnd.holdings    ENABLE ROW LEVEL SECURITY;
ALTER TABLE dnd.trades      ENABLE ROW LEVEL SECURITY;
ALTER TABLE dnd.profiles    ENABLE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS read_all ON dnd.market_day;
DROP POLICY IF EXISTS read_all ON dnd.parties;
DROP POLICY IF EXISTS read_all ON dnd.shops;
DROP POLICY IF EXISTS read_all ON dnd.items;
CREATE POLICY read_all ON dnd.market_day FOR SELECT TO authenticated USING (TRUE);
CREATE POLICY read_all ON dnd.parties    FOR SELECT TO authenticated USING (TRUE);
CREATE POLICY read_all ON dnd.shops      FOR SELECT TO authenticated USING (TRUE);
CREATE POLICY read_all ON dnd.items      FOR SELECT TO authenticated USING (TRUE);

DROP POLICY IF EXISTS my_party ON dnd.adventurers;
DROP POLICY IF EXISTS my_party ON dnd.party_shops;
DROP POLICY IF EXISTS my_party ON dnd.holdings;
DROP POLICY IF EXISTS my_party ON dnd.trades;
DROP POLICY IF EXISTS me ON dnd.profiles;
CREATE POLICY my_party ON dnd.adventurers FOR SELECT TO authenticated USING (party_id = dnd.my_party());
CREATE POLICY my_party ON dnd.party_shops FOR SELECT TO authenticated USING (party_id = dnd.my_party());
CREATE POLICY my_party ON dnd.holdings    FOR SELECT TO authenticated USING (party_id = dnd.my_party());
CREATE POLICY my_party ON dnd.trades      FOR SELECT TO authenticated USING (party_id = dnd.my_party());
CREATE POLICY me       ON dnd.profiles    FOR SELECT TO authenticated USING (user_id = auth.uid());

-- One function for both directions. p_limit = max total for a buy, min total for a sell (NULL = no limit)
CREATE OR REPLACE FUNCTION dnd._trade(p_type TEXT, p_shop_id INT, p_item_id INT, p_qty INT, p_limit NUMERIC)
RETURNS JSON
LANGUAGE plpgsql SECURITY DEFINER SET search_path = '' AS $$
DECLARE
     v_day       INT;
     v_adv       dnd.adventurers%ROWTYPE;
     v_ps        dnd.party_shops%ROWTYPE;
     v_shop      dnd.shops%ROWTYPE;
     v_item      dnd.items%ROWTYPE;
     v_ids       BIGINT[];
     v_unit      NUMERIC(14,2);
     v_total     NUMERIC(14,2);
BEGIN
    IF p_qty IS NULL OR p_qty < 1 THEN
        RAISE EXCEPTION 'Quantity must be at least 1.';
    END IF;

    -- Market open? FOR SHARE: check-in's close (UPDATE) waits for in-flight trades to finish
    SELECT sim_day INTO v_day FROM dnd.market_day WHERE is_open ORDER BY sim_day DESC LIMIT 1 FOR SHARE;
    IF v_day IS NULL THEN
        RAISE EXCEPTION 'Markets are closed.';
    END IF;

    SELECT * INTO v_adv FROM dnd.adventurers WHERE adventurer_id = dnd.my_adventurer() FOR UPDATE;
    IF v_adv.adventurer_id IS NULL THEN
        RAISE EXCEPTION 'Your login is not linked to an adventurer.';
    END IF;

    SELECT * INTO v_ps FROM dnd.party_shops
    WHERE sim_day = v_day AND party_id = v_adv.party_id AND shop_id = p_shop_id
    FOR UPDATE;
    IF v_ps.shop_id IS NULL THEN
        RAISE EXCEPTION 'Shop % is not open for your party today.', p_shop_id;
    END IF;

    SELECT * INTO v_shop FROM dnd.shops WHERE shop_id = p_shop_id;
    SELECT * INTO v_item FROM dnd.items WHERE item_id = p_item_id;
    IF v_item.item_id IS NULL THEN
        RAISE EXCEPTION 'Item % is not on the market today.', p_item_id;
    END IF;

    -- Grab the units. SKIP LOCKED: two buyers at once each get different units instead of waiting on each other
    IF p_type = 'BUY' THEN
        SELECT ARRAY_AGG(holding_id) INTO v_ids FROM (
            SELECT holding_id FROM dnd.holdings
            WHERE party_id = v_adv.party_id AND owner_kind = 'SHOP' AND owner_id = p_shop_id AND item_id = p_item_id
            ORDER BY holding_id
            LIMIT p_qty
            FOR UPDATE SKIP LOCKED
        ) _u;
        v_unit := ROUND(v_item.market_price * (1 + v_shop.markup), 2);
    ELSE
        SELECT ARRAY_AGG(holding_id) INTO v_ids FROM (
            SELECT holding_id FROM dnd.holdings
            WHERE owner_kind = 'ADVENTURER' AND owner_id = v_adv.adventurer_id AND item_id = p_item_id
            ORDER BY holding_id
            LIMIT p_qty
            FOR UPDATE SKIP LOCKED
        ) _u;
        v_unit := ROUND(v_item.market_price * v_shop.buy_rate, 2);
    END IF;

    IF COALESCE(CARDINALITY(v_ids), 0) < p_qty THEN
        RAISE EXCEPTION 'Only % % available.', COALESCE(CARDINALITY(v_ids), 0), v_item.item_name;
    END IF;
    v_total := v_unit * p_qty;

    IF p_type = 'BUY' THEN
        IF p_limit IS NOT NULL AND v_total > p_limit THEN
            RAISE EXCEPTION 'Total is % gp, above your limit of % gp.', v_total, p_limit;
        END IF;
        IF v_adv.gold < v_total THEN
            RAISE EXCEPTION '% has % gp but needs % gp.', v_adv.adventurer_name, v_adv.gold, v_total;
        END IF;
        UPDATE dnd.holdings SET owner_kind = 'ADVENTURER', owner_id = v_adv.adventurer_id, acquired_at = now() WHERE holding_id = ANY (v_ids);
        UPDATE dnd.adventurers SET gold = gold - v_total WHERE adventurer_id = v_adv.adventurer_id;
        UPDATE dnd.party_shops SET gold = gold + v_total WHERE sim_day = v_day AND party_id = v_adv.party_id AND shop_id = p_shop_id;
    ELSE
        IF p_limit IS NOT NULL AND v_total < p_limit THEN
            RAISE EXCEPTION 'Offer is % gp, below your minimum of % gp.', v_total, p_limit;
        END IF;
        IF v_ps.gold < v_total THEN
            RAISE EXCEPTION '% can''t afford it: the till has % gp.', v_shop.shopkeeper_name, v_ps.gold;
        END IF;
        UPDATE dnd.holdings SET owner_kind = 'SHOP', owner_id = p_shop_id, acquired_at = now() WHERE holding_id = ANY (v_ids);
        UPDATE dnd.adventurers SET gold = gold + v_total WHERE adventurer_id = v_adv.adventurer_id;
        UPDATE dnd.party_shops SET gold = gold - v_total WHERE sim_day = v_day AND party_id = v_adv.party_id AND shop_id = p_shop_id;
    END IF;

    INSERT INTO dnd.trades (sim_day, txn_type, party_id, adventurer_id, shop_id, item_id, holding_id, unit_price, gold_delta, market_price, user_id)
    SELECT v_day, p_type, v_adv.party_id, v_adv.adventurer_id, p_shop_id, p_item_id, _h, v_unit,
           CASE WHEN p_type = 'BUY' THEN -v_unit ELSE v_unit END, v_item.market_price, auth.uid()
    FROM UNNEST(v_ids) _h;

    RETURN json_build_object(
         'success', TRUE
        ,'total', v_total
        ,'unit_price', v_unit
        ,'message', FORMAT('%s %s %s × %s at %s for %s gp.', v_adv.adventurer_name,
                           CASE WHEN p_type = 'BUY' THEN 'bought' ELSE 'sold' END, p_qty, v_item.item_name, v_shop.shop_name, v_total)
    );
END;
$$;

CREATE OR REPLACE FUNCTION dnd.buy_item(p_shop_id INT, p_item_id INT, p_qty INT DEFAULT 1, p_max_total NUMERIC DEFAULT NULL)
RETURNS JSON LANGUAGE sql SECURITY DEFINER SET search_path = '' AS $$
    SELECT dnd._trade('BUY', p_shop_id, p_item_id, p_qty, p_max_total)
$$;

CREATE OR REPLACE FUNCTION dnd.sell_item(p_shop_id INT, p_item_id INT, p_qty INT DEFAULT 1, p_min_total NUMERIC DEFAULT NULL)
RETURNS JSON LANGUAGE sql SECURITY DEFINER SET search_path = '' AS $$
    SELECT dnd._trade('SELL', p_shop_id, p_item_id, p_qty, p_min_total)
$$;

-- Players may call buy/sell only. _trade and the helpers aren't callable from the browser
REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA dnd FROM PUBLIC, anon, authenticated;
GRANT EXECUTE ON FUNCTION dnd.buy_item(INT, INT, INT, NUMERIC)  TO authenticated;
GRANT EXECUTE ON FUNCTION dnd.sell_item(INT, INT, INT, NUMERIC) TO authenticated;
GRANT EXECUTE ON FUNCTION dnd.my_party()      TO authenticated;
GRANT EXECUTE ON FUNCTION dnd.my_adventurer() TO authenticated;
-- The REVOKE above also takes dnd.keepalive() away from anon, which breaks the daily keep-alive
-- (GitHub Action) if this file is re-run after 03_keepalive.sql. Give it back when it exists.
DO $$
BEGIN
  IF to_regprocedure('dnd.keepalive()') IS NOT NULL THEN
    GRANT EXECUTE ON FUNCTION dnd.keepalive() TO anon, authenticated;
  END IF;
END $$;
