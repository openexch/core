-- SPDX-License-Identifier: Apache-2.0
-- A money history that does not begin at the first movement. Applied by the projector after V008, as its own login, in
-- one transaction.
--
-- When the projection's database is lost and no member's journal holds journal_seq 1 any more, the movements below the
-- first record that is left exist nowhere. The projector then stops with GAP, as it must: a hole is never passed over by
-- itself. An operator says so once with com.openexchange.core.projector.MoneyHistoryStart, which reads what every
-- configured member's journal really holds and writes, in one transaction on an empty history:
--   money_history_start            the first movement this history has, its time, and the operator's reason;
--   money_journal_pruned           through_seq and totals_unknown_through at first_seq - 1, so the projector goes on
--                                  right above it and a reader that sums the history says that it cannot judge;
--   money_market_asset             the markets added below first_seq, whose records are gone (at_history_start).
-- Nothing else writes these rows. Every later hole stops the projector as before.
--
-- The opening totals: with the start alone no sum over this history can be compared with the core. An operator may
-- accept, once, the core's own totals per asset as of one stored movement (totals_seq). money_history_start_totals then
-- holds, per asset, what the core held right before first_seq: the accepted total less what the stored movements from
-- first_seq to totals_seq added. From then on, per asset:
--   amount + deposits less withdrawals over the stored rows and money_journal_pruned_totals = the core's total.
-- A difference that arose after totals_seq is found to the last unit. One from before it cannot be found by anybody:
-- a reader that judges with these totals must say that nothing before totals_time_us is proven.
BEGIN;

SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '30s';

CREATE TABLE money_history_start (
    singleton      BOOLEAN     NOT NULL PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    genesis_id     BIGINT      NOT NULL CHECK (genesis_id > 0),
    first_seq      BIGINT      NOT NULL CHECK (first_seq > 1),       -- the first movement this history has
    first_time_us  BIGINT      NOT NULL CHECK (first_time_us > 0),   -- its cluster time, or the next one that has a time
    reason         TEXT        NOT NULL CHECK (btrim(reason) <> ''),
    set_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    totals_seq     BIGINT      CHECK (totals_seq >= first_seq),      -- the accepted totals are the core's as of this one
    totals_time_us BIGINT      CHECK (totals_time_us >= first_time_us),
    totals_reason  TEXT        CHECK (btrim(totals_reason) <> ''),
    totals_set_at  TIMESTAMPTZ,
    CONSTRAINT money_history_start_totals_whole
        CHECK (num_nulls(totals_seq, totals_time_us, totals_reason, totals_set_at) IN (0, 4))
);

CREATE TABLE money_history_start_totals (
    asset_id INT            NOT NULL PRIMARY KEY CHECK (asset_id BETWEEN 0 AND 63),
    amount   NUMERIC(60, 0) NOT NULL CHECK (amount >= 0)             -- what the core held right before first_seq
);

ALTER TABLE money_market_asset
    ADD COLUMN at_history_start BOOLEAN NOT NULL DEFAULT FALSE;

GRANT SELECT ON money_history_start, money_history_start_totals TO oe_money_check_reader;

-- An emptied history is rebuilt from the first movement, or begins with a start of its own.
CREATE OR REPLACE FUNCTION money_journal_note_truncated() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    INSERT INTO money_journal_pruned (singleton) VALUES (TRUE)
        ON CONFLICT (singleton) DO UPDATE SET through_seq = 0, max_before_us = 0, settles = 0,
            totals_unknown_through = 0, updated_at = NULL;
    DELETE FROM money_journal_pruned_totals;
    DELETE FROM money_history_start_totals;
    DELETE FROM money_history_start;
    RETURN NULL;
END
$$;

DO $$
BEGIN
    EXECUTE format('ALTER FUNCTION money_journal_note_truncated() SET search_path = pg_catalog, %I, pg_temp',
        current_schema());
END
$$;

COMMIT;
