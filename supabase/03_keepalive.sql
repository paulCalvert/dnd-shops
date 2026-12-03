-- DnD Shops · Supabase keep-alive endpoint
-- Run once in Supabase SQL Editor (after the project is restored).
-- Gives the public anon key exactly one thing: a read-only function that touches the database.
-- No table grants to anon. RLS on dnd.* is unchanged.

CREATE OR REPLACE FUNCTION dnd.keepalive()
RETURNS TABLE (pinged_at TIMESTAMPTZ, open_days BIGINT)
LANGUAGE sql
STABLE
SECURITY DEFINER
SET search_path = dnd, pg_temp
AS $$
  SELECT now(), (SELECT count(*) FROM dnd.market_day);
$$;

REVOKE ALL ON FUNCTION dnd.keepalive() FROM PUBLIC;
GRANT USAGE ON SCHEMA dnd TO anon;            -- needed to resolve dnd.keepalive; anon still has no table grants
GRANT EXECUTE ON FUNCTION dnd.keepalive() TO anon, authenticated;

-- Check (should return one row):
-- SELECT * FROM dnd.keepalive();
