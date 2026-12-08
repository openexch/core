-- SPDX-License-Identifier: Apache-2.0
-- The genesis of the money history: one row naming the core genesis whose money journal the stored rows were projected
-- from. Applied by the projector after V005, in one transaction, as its own login (the owner of money_journal).
--
-- The core money journal's records carry no genesis id, so the rows alone cannot say which journal they came from. The
-- projector is started for one genesis (PROJECTOR_CORE_GENESIS_ID) and publishes its cursor under it; without this row
-- a projector of one genesis bound to the history of another would publish that history's high-water under its own
-- genesis. The projector writes the row in the transaction of its first commit into an empty history, and reads it at
-- every bind and inside every commit: a history that holds rows and names another genesis, or names none, is refused
-- (the projector parks with reason GENESIS_MISMATCH and exits 1), never projected into.
--
-- TRUNCATE of money_journal (a rebuild of the history) clears the row in the same transaction, through the trigger V003
-- created, together with the retention mark and totals: the next first commit names the genesis of the new history.
-- A DELETE of every row by hand leaves the row in place; a projector of another genesis is then refused until the
-- history is emptied with TRUNCATE.
--
-- A database that holds history when this file is applied has no row: the projector refuses it (a history of unknown
-- genesis). Project the journal into an empty history instead.

-- Bounds of this migration's own transaction.
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '30s';

CREATE TABLE money_journal_genesis (
    singleton  BOOLEAN NOT NULL PRIMARY KEY DEFAULT TRUE CHECK (singleton),
    genesis_id BIGINT  NOT NULL CHECK (genesis_id >= 1)  -- the core genesis id of the journal the history holds
);

-- The rebuild trigger's function, as V005 left it, now also clearing the genesis of the emptied history.
CREATE OR REPLACE FUNCTION money_journal_note_truncated() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    INSERT INTO money_journal_pruned (singleton) VALUES (TRUE)
        ON CONFLICT (singleton) DO UPDATE SET through_seq = 0, max_before_us = 0, settles = 0,
            totals_unknown_through = 0, updated_at = NULL;
    DELETE FROM money_journal_pruned_totals;
    DELETE FROM money_journal_genesis;
    RETURN NULL;
END
$$;

DO $$
BEGIN
    EXECUTE format('ALTER FUNCTION money_journal_note_truncated() SET search_path = pg_catalog, %I, pg_temp',
        current_schema());
END
$$;
REVOKE ALL ON FUNCTION money_journal_note_truncated() FROM PUBLIC;
