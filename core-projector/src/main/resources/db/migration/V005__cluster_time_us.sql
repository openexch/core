-- SPDX-License-Identifier: Apache-2.0
-- Cluster time in microseconds: every time the money history holds is epoch microseconds of the core cluster time, the
-- unit the core money journal (money-journal-schema.xml, schema id=3, version 2) now carries as clusterTimeUs. Applied
-- by hand after V004, like V001 to V004, as the projector's own login (the owner of money_journal and of the retention
-- functions); the file is its own transaction. The projector of this build writes cluster_time_us: on a schema without
-- it it parks with reason SCHEMA.
--
-- What it renames, so that a reader of the old unit fails by name instead of reading microseconds as milliseconds:
--   - money_journal.cluster_time_ms becomes cluster_time_us;
--   - the balance movements view gateway_balance_movements_v1 (at_ms) becomes gateway_balance_movements_v2 (at_us),
--     with the same rows, columns and reader grant; v1 is dropped;
--   - the retention mark money_journal_pruned.max_before_ms becomes max_before_us;
--   - money_history_prune_v1(before_ms, max_rows) becomes money_history_prune_v2(before_us, max_rows), returning
--     first_kept_us, and money_history_adopt_v1(max_before_ms) becomes money_history_adopt_v2(max_before_us); the v1
--     functions are dropped. Their rules are V003's, unchanged, with every cutoff in microseconds: a cutoff in the
--     future of the database clock (now in microseconds) is still refused. The pruner role keeps EXECUTE on the delete
--     only.
--
-- The refusal: a database that holds a movement with a cluster time holds milliseconds (a journal of the previous
-- unit, which the clean genesis does not carry over). Renaming it would turn every such time into a microsecond time
-- 1000 times too early, so this migration refuses it and changes nothing; project the new journal into an empty
-- history instead. A database whose retention mark is not empty (money_journal_pruned.through_seq or max_before_ms
-- not zero) is refused the same way: its cutoff is in milliseconds and the movements it deleted were timed ones, even
-- when what is left is opening balances only. A database holding only opening balances (they carry no time) and an
-- empty mark is migrated.
-- One transaction: on a refusal nothing is changed, whether the file runs alone (psql -f) or inside psql -1.
-- Not idempotent, like V004: a second run fails on the renamed column and changes nothing. It is meant to run once,
-- in order, as every migration here is (applied by hand today, under a version table later).
BEGIN;

-- Bounds of this migration's own transaction (as V003).
SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '30s';

DO $$
DECLARE
    timed BIGINT;
    mark_seq BIGINT;
    mark_ms BIGINT;
BEGIN
    SELECT count(*) INTO timed FROM money_journal WHERE cluster_time_ms IS NOT NULL;
    IF timed > 0 THEN
        RAISE EXCEPTION 'cluster time migration refused: % movements carry a cluster time in milliseconds (a journal of the previous unit); project the new journal into an empty history',
            timed;
    END IF;
    SELECT p.through_seq, p.max_before_ms INTO mark_seq, mark_ms FROM money_journal_pruned p WHERE p.singleton;
    IF mark_seq <> 0 OR mark_ms <> 0 THEN
        RAISE EXCEPTION 'cluster time migration refused: the retention mark is not empty (through_seq %, max_before_ms %): timed movements of the previous unit were deleted under a cutoff in milliseconds; project the new journal into an empty history',
            mark_seq, mark_ms;
    END IF;
END
$$;

ALTER TABLE money_journal RENAME COLUMN cluster_time_ms TO cluster_time_us;
ALTER TABLE money_journal_pruned RENAME COLUMN max_before_ms TO max_before_us;

-- The movements view, read by the gateway (display only, V002): the time column is at_us.
DROP VIEW gateway_balance_movements_v1;
DROP VIEW money_journal_leg_asset;

CREATE VIEW money_journal_leg_asset AS
    SELECT l.journal_seq, l.leg_no, l.user_id,
           COALESCE(l.asset_id,
                    CASE l.asset_role WHEN 0 THEN m.base_asset_id WHEN 1 THEN m.quote_asset_id END) AS asset_id,
           l.balance_after, l.delta,
           j.log_position, j.movement_type, j.cluster_time_us, j.trade_id, j.market_id
      FROM money_journal_leg l
      JOIN money_journal j ON j.journal_seq = l.journal_seq
      LEFT JOIN money_market_asset m ON m.market_id = j.market_id AND l.asset_id IS NULL;

CREATE VIEW gateway_balance_movements_v2 AS
    SELECT a.user_id, a.journal_seq, a.leg_no, a.log_position,
           CASE a.movement_type WHEN 1 THEN 'opening' WHEN 2 THEN 'deposit' WHEN 3 THEN 'withdrawal'
                                WHEN 4 THEN 'settle' END AS kind,
           a.asset_id,
           CASE WHEN a.delta IS NOT NULL THEN a.delta
                WHEN a.asset_id IS NULL THEN NULL
                WHEN a.movement_type = 1 THEN a.balance_after - COALESCE((
                    SELECT p.balance_after
                      FROM money_journal_leg_asset p
                     WHERE p.user_id = a.user_id
                       AND p.asset_id = a.asset_id
                       AND (p.journal_seq, p.leg_no) < (a.journal_seq, a.leg_no)
                     ORDER BY p.journal_seq DESC, p.leg_no DESC
                     LIMIT 1), 0)
                ELSE a.balance_after - (
                    SELECT p.balance_after
                      FROM money_journal_leg_asset p
                     WHERE p.user_id = a.user_id
                       AND p.asset_id = a.asset_id
                       AND (p.journal_seq, p.leg_no) < (a.journal_seq, a.leg_no)
                     ORDER BY p.journal_seq DESC, p.leg_no DESC
                     LIMIT 1)
           END AS delta,
           a.balance_after, a.cluster_time_us AS at_us, a.trade_id, a.market_id
      FROM money_journal_leg_asset a;

-- The reader role (V002) reads the new view and nothing else.
GRANT SELECT ON gateway_balance_movements_v2 TO oe_money_reader;

-- Retention (V003) in microseconds. The truncate trigger keeps its function; its body resets the renamed mark.
CREATE OR REPLACE FUNCTION money_journal_note_truncated() RETURNS trigger
    LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    INSERT INTO money_journal_pruned (singleton) VALUES (TRUE)
        ON CONFLICT (singleton) DO UPDATE SET through_seq = 0, max_before_us = 0, settles = 0,
            totals_unknown_through = 0, updated_at = NULL;
    DELETE FROM money_journal_pruned_totals;
    RETURN NULL;
END
$$;

DROP FUNCTION money_history_prune_v1(BIGINT, INTEGER);
DROP FUNCTION money_history_adopt_v1(BIGINT);

-- The delete (V003), cutoffs in microseconds.
CREATE FUNCTION money_history_prune_v2(before_us BIGINT, max_rows INTEGER,
    OUT journal_deleted BIGINT, OUT legs_deleted BIGINT,
    OUT first_kept_seq BIGINT, OUT first_kept_us BIGINT, OUT newest_seq BIGINT)
    LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    now_us    BIGINT := (extract(epoch FROM clock_timestamp()) * 1000000::numeric)::bigint;
    through   BIGINT;
    lo        BIGINT;
    hi        BIGINT;
    held      BIGINT;
    stop_seq  BIGINT;
    hi_time   BIGINT;
    next_time BIGINT;
    odd       BIGINT;
    want_legs BIGINT;
    bad_seq   BIGINT;
    n_settles BIGINT;
BEGIN
    journal_deleted := 0;
    legs_deleted := 0;
    IF before_us > now_us THEN
        RAISE EXCEPTION 'money history retention refused: before_us % is in the future of the database clock (%)',
            before_us, now_us;
    END IF;
    -- the tables before the mark row, the order TRUNCATE and its trigger take them in
    LOCK TABLE money_journal_leg, money_journal IN ROW EXCLUSIVE MODE;
    SELECT p.through_seq INTO through FROM money_journal_pruned p WHERE p.singleton FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'money history retention refused: money_journal_pruned has no row, so what was deleted is unknown';
    END IF;
    <<work>>
    BEGIN
        IF max_rows <= 0 THEN
            EXIT work;
        END IF;
        SELECT j.journal_seq INTO bad_seq FROM money_journal j WHERE j.journal_seq <= through ORDER BY j.journal_seq LIMIT 1;
        IF FOUND THEN
            RAISE EXCEPTION 'money history retention refused: journal_seq % is stored at or below the mark % (the history was rebuilt under a mark of an earlier one); nothing deleted',
                bad_seq, through;
        END IF;
        SELECT min(j.journal_seq) INTO lo FROM money_journal j WHERE j.journal_seq > through;
        SELECT max(j.journal_seq) INTO newest_seq FROM money_journal j;
        IF newest_seq IS NULL OR lo >= newest_seq THEN
            EXIT work; -- empty, or only the newest movement
        END IF;
        IF lo <> through + 1 THEN
            RAISE EXCEPTION 'money history retention refused: the first stored journal_seq is %, expected % (right above the deleted ones); rows are missing, or they were deleted by another delete (see money_history_adopt_v2)',
                lo, through + 1;
        END IF;
        -- the oldest max_rows movements below the newest one
        SELECT max(c.journal_seq), count(*) INTO hi, held
          FROM (SELECT j.journal_seq FROM money_journal j WHERE j.journal_seq > through AND j.journal_seq < newest_seq
                 ORDER BY j.journal_seq LIMIT max_rows) c;
        IF held <> hi - lo + 1 THEN
            RAISE EXCEPTION 'money history retention refused: % movements stored in journal_seq % to %, expected % (a hole)',
                held, lo, hi, hi - lo + 1;
        END IF;
        -- end before the first movement that is not older than the cutoff
        SELECT min(j.journal_seq) INTO stop_seq FROM money_journal j
         WHERE j.journal_seq BETWEEN lo AND hi AND j.cluster_time_us >= before_us;
        IF stop_seq IS NOT NULL THEN
            hi := stop_seq - 1;
        END IF;
        IF hi < lo THEN
            EXIT work;
        END IF;
        -- a movement without a time is as old as the next one that has a time
        SELECT j.cluster_time_us INTO hi_time FROM money_journal j WHERE j.journal_seq = hi;
        IF hi_time IS NULL THEN
            SELECT j.cluster_time_us INTO next_time FROM money_journal j
             WHERE j.journal_seq > hi AND j.cluster_time_us IS NOT NULL ORDER BY j.journal_seq LIMIT 1;
            IF next_time IS NULL OR next_time >= before_us THEN
                SELECT max(j.journal_seq) INTO hi FROM money_journal j
                 WHERE j.journal_seq BETWEEN lo AND hi AND j.cluster_time_us IS NOT NULL;
                IF hi IS NULL THEN
                    EXIT work;
                END IF;
            END IF;
        END IF;
        SELECT count(*) FILTER (WHERE j.movement_type NOT IN (1, 2, 3, 4)),
               count(*) FILTER (WHERE j.movement_type = 4),
               coalesce(sum(CASE j.movement_type WHEN 4 THEN 4 ELSE 1 END), 0)
          INTO odd, n_settles, want_legs
          FROM money_journal j WHERE j.journal_seq BETWEEN lo AND hi;
        IF odd > 0 THEN
            RAISE EXCEPTION 'money history retention refused: % movements of an unknown type in journal_seq % to %',
                odd, lo, hi;
        END IF;
        -- every movement of the run has exactly its own legs
        SELECT min(j.journal_seq) INTO bad_seq
          FROM money_journal j
          LEFT JOIN (SELECT l.journal_seq, count(*) AS legs FROM money_journal_leg l
                      WHERE l.journal_seq BETWEEN lo AND hi GROUP BY l.journal_seq) g ON g.journal_seq = j.journal_seq
         WHERE j.journal_seq BETWEEN lo AND hi
           AND coalesce(g.legs, 0) <> CASE j.movement_type WHEN 4 THEN 4 ELSE 1 END;
        IF bad_seq IS NOT NULL THEN
            RAISE EXCEPTION 'money history retention refused: the movement journal_seq % does not have exactly its legs (rows are missing); nothing deleted',
                bad_seq;
        END IF;
        SELECT min(j.journal_seq) INTO bad_seq FROM money_journal j
         WHERE j.journal_seq BETWEEN lo AND hi AND j.movement_type IN (1, 2, 3) AND (j.asset_id IS NULL OR j.amount IS NULL);
        IF bad_seq IS NOT NULL THEN
            RAISE EXCEPTION 'money history retention refused: the movement journal_seq % has no asset or no amount; nothing deleted',
                bad_seq;
        END IF;
        -- the sums of what goes, in the transaction that deletes it
        INSERT INTO money_journal_pruned_totals AS t (movement_type, asset_id, amount, movements)
            SELECT j.movement_type, j.asset_id, sum(j.amount::numeric), count(*)
              FROM money_journal j
             WHERE j.journal_seq BETWEEN lo AND hi AND j.movement_type IN (1, 2, 3)
             GROUP BY j.movement_type, j.asset_id
            ON CONFLICT (movement_type, asset_id) DO UPDATE
               SET amount = t.amount + EXCLUDED.amount, movements = t.movements + EXCLUDED.movements;
        DELETE FROM money_journal_leg l WHERE l.journal_seq BETWEEN lo AND hi;
        GET DIAGNOSTICS legs_deleted = ROW_COUNT;
        DELETE FROM money_journal j WHERE j.journal_seq BETWEEN lo AND hi;
        GET DIAGNOSTICS journal_deleted = ROW_COUNT;
        IF journal_deleted <> hi - lo + 1 OR legs_deleted <> want_legs THEN
            RAISE EXCEPTION 'money history retention refused: journal_seq % to % held % movements and % legs, expected % and % (rows are missing); nothing deleted',
                lo, hi, journal_deleted, legs_deleted, hi - lo + 1, want_legs;
        END IF;
        UPDATE money_journal_pruned p
           SET through_seq = hi, max_before_us = GREATEST(p.max_before_us, before_us), settles = p.settles + n_settles,
               updated_at = clock_timestamp()
         WHERE p.singleton;
        through := hi;
    END work;
    -- what the history starts with now
    SELECT max(j.journal_seq) INTO newest_seq FROM money_journal j;
    SELECT j.journal_seq, j.cluster_time_us INTO first_kept_seq, first_kept_us FROM money_journal j
     WHERE j.journal_seq > through ORDER BY j.journal_seq LIMIT 1;
    IF first_kept_seq IS NOT NULL AND first_kept_us IS NULL THEN
        SELECT j.cluster_time_us INTO first_kept_us FROM money_journal j
         WHERE j.journal_seq > first_kept_seq AND j.cluster_time_us IS NOT NULL ORDER BY j.journal_seq LIMIT 1;
    END IF;
END
$$;

-- The adoption (V003), the cutoff in microseconds. Owner only.
CREATE FUNCTION money_history_adopt_v2(max_before_us BIGINT, OUT adopted_through BIGINT, OUT movements_kept BIGINT)
    LANGUAGE plpgsql VOLATILE STRICT SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $$
DECLARE
    now_us  BIGINT := (extract(epoch FROM clock_timestamp()) * 1000000::numeric)::bigint;
    through BIGINT;
    lo      BIGINT;
    newest  BIGINT;
    bad_seq BIGINT;
BEGIN
    IF max_before_us <= 0 OR max_before_us > now_us THEN
        RAISE EXCEPTION 'money history adoption refused: max_before_us % must be a past time of the database clock (%)',
            max_before_us, now_us;
    END IF;
    LOCK TABLE money_journal_leg, money_journal IN ROW EXCLUSIVE MODE;
    SELECT p.through_seq INTO through FROM money_journal_pruned p WHERE p.singleton FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'money history adoption refused: money_journal_pruned has no row';
    END IF;
    IF through <> 0 THEN
        RAISE EXCEPTION 'money history adoption refused: the mark is already at journal_seq %', through;
    END IF;
    SELECT min(j.journal_seq), max(j.journal_seq), count(*) INTO lo, newest, movements_kept FROM money_journal j;
    IF lo IS NULL OR lo <= 1 THEN
        RAISE EXCEPTION 'money history adoption refused: the history is empty or starts at journal_seq 1 (nothing to adopt)';
    END IF;
    IF movements_kept <> newest - lo + 1 THEN
        RAISE EXCEPTION 'money history adoption refused: % movements stored in journal_seq % to %, expected % (a hole)',
            movements_kept, lo, newest, newest - lo + 1;
    END IF;
    SELECT min(j.journal_seq) INTO bad_seq
      FROM money_journal j
      LEFT JOIN (SELECT l.journal_seq, count(*) AS legs FROM money_journal_leg l GROUP BY l.journal_seq) g
             ON g.journal_seq = j.journal_seq
     WHERE j.movement_type NOT IN (1, 2, 3, 4)
        OR coalesce(g.legs, 0) <> CASE j.movement_type WHEN 4 THEN 4 ELSE 1 END;
    IF bad_seq IS NOT NULL THEN
        RAISE EXCEPTION 'money history adoption refused: the movement journal_seq % has an unknown type or not exactly its legs',
            bad_seq;
    END IF;
    adopted_through := lo - 1;
    UPDATE money_journal_pruned p
       SET through_seq = adopted_through, max_before_us = money_history_adopt_v2.max_before_us,
           totals_unknown_through = adopted_through, updated_at = clock_timestamp()
     WHERE p.singleton;
END
$$;

-- The definer functions resolve names in pg_catalog, then the schema this file is applied in, pg_temp last (V003).
DO $$
BEGIN
    EXECUTE format('ALTER FUNCTION money_journal_note_truncated() SET search_path = pg_catalog, %I, pg_temp',
        current_schema());
    EXECUTE format('ALTER FUNCTION money_history_prune_v2(BIGINT, INTEGER) SET search_path = pg_catalog, %I, pg_temp',
        current_schema());
    EXECUTE format('ALTER FUNCTION money_history_adopt_v2(BIGINT) SET search_path = pg_catalog, %I, pg_temp',
        current_schema());
END
$$;
REVOKE ALL ON FUNCTION money_journal_note_truncated() FROM PUBLIC;
REVOKE ALL ON FUNCTION money_history_adopt_v2(BIGINT) FROM PUBLIC;
REVOKE ALL ON FUNCTION money_history_prune_v2(BIGINT, INTEGER) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION money_history_prune_v2(BIGINT, INTEGER) TO oe_history_pruner;

COMMIT;
