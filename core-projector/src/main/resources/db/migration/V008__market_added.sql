-- SPDX-License-Identifier: Apache-2.0
-- Markets a running core added to its recorded catalog. Applied by the projector after V007, as its own login, in one
-- transaction; the projector of this build writes these columns.
--
-- The money journal (money-journal-schema.xml, schema id=3) carries from version 3 on a record that moves no money:
-- JournalMarketAdded, template 5, one market with its base and quote asset and the number of assets after it. It has a
-- journalSeq, a cluster time and a log position like every movement, so it is a money_journal row like every movement
-- (movement_type 5, without a leg): the history keeps no hole, the high-water passes over it, and a question "which is
-- the highest journal_seq before a time" counts it.
--
-- In the transaction that stores that row the projector inserts the market into money_market_asset and raises
-- money_catalog.asset_count, so a settle of the market finds its assets and a reader never sees one without the other.
--
-- money_market_asset.journal_seq says where a market came from: NULL, the settings of the projector's first start;
-- otherwise the journal_seq of the record that added it. A start accepts a stored market that its settings do not name
-- only when journal_seq is set. The value stays when retention deletes the money_journal row, and when the history is
-- emptied and rebuilt: the rebuild finds the market and accepts it only from the same journal_seq with the same assets.
BEGIN;

SET LOCAL lock_timeout = '5s';
SET LOCAL statement_timeout = '30s';

ALTER TABLE money_journal
    ADD COLUMN base_asset_id  INT,
    ADD COLUMN quote_asset_id INT,
    ADD COLUMN asset_count    INT,
    ADD CONSTRAINT money_journal_market_added_by_type CHECK (
        CASE WHEN movement_type = 5
             THEN cluster_time_us IS NOT NULL AND market_id IS NOT NULL AND base_asset_id IS NOT NULL
                  AND quote_asset_id IS NOT NULL AND asset_count IS NOT NULL
                  AND user_id IS NULL AND asset_id IS NULL AND amount IS NULL AND balance_after IS NULL
             ELSE base_asset_id IS NULL AND quote_asset_id IS NULL AND asset_count IS NULL
        END) NOT VALID; -- checks every new row; the stored ones hold NULL in the three new columns, so no scan of a long history

ALTER TABLE money_market_asset
    ADD COLUMN journal_seq BIGINT UNIQUE CHECK (journal_seq > 0);

-- The money check reads the markets and the asset count from here, not from settings of its own.
GRANT SELECT ON money_market_asset TO oe_money_check_reader;

-- Retention and adoption as in V005, with the one change that a market row (movement_type 5) is a known type whose
-- number of legs is zero. It adds to no total: the deleted ones are the markets whose journal_seq is at or below the
-- mark. CREATE OR REPLACE keeps the owner and the grants, not the search path, which is set again below.
CREATE OR REPLACE FUNCTION money_history_prune_v2(before_us BIGINT, max_rows INTEGER,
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
        SELECT count(*) FILTER (WHERE j.movement_type NOT IN (1, 2, 3, 4, 5)),
               count(*) FILTER (WHERE j.movement_type = 4),
               coalesce(sum(CASE j.movement_type WHEN 4 THEN 4 WHEN 5 THEN 0 ELSE 1 END), 0)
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
           AND coalesce(g.legs, 0) <> CASE j.movement_type WHEN 4 THEN 4 WHEN 5 THEN 0 ELSE 1 END;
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

CREATE OR REPLACE FUNCTION money_history_adopt_v2(max_before_us BIGINT, OUT adopted_through BIGINT, OUT movements_kept BIGINT)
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
     WHERE j.movement_type NOT IN (1, 2, 3, 4, 5)
        OR coalesce(g.legs, 0) <> CASE j.movement_type WHEN 4 THEN 4 WHEN 5 THEN 0 ELSE 1 END;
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

DO $$
BEGIN
    EXECUTE format('ALTER FUNCTION money_history_prune_v2(BIGINT, INTEGER) SET search_path = pg_catalog, %I, pg_temp',
        current_schema());
    EXECUTE format('ALTER FUNCTION money_history_adopt_v2(BIGINT) SET search_path = pg_catalog, %I, pg_temp',
        current_schema());
END
$$;

COMMIT;
