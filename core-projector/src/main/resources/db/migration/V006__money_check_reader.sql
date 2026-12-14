-- SPDX-License-Identifier: Apache-2.0
-- The money check's read role: SELECT on the three relations the money check reads to judge conservation (the
-- journal's per-asset deposit and withdrawal totals and its head, and the totals retention moved out of it), and
-- nothing else. Applied after V005 by the applier, as the projector's own login (the owner of the three tables).
--
--   money_journal                 the projected movements: per-asset sums by movement type, the head journal_seq
--   money_journal_pruned          the retention mark: through which journal_seq rows were moved to the totals
--   money_journal_pruned_totals   the per-asset totals of the rows retention removed
--
-- The money check's login role is made a member (GRANT oe_money_check_reader TO <role>). It reads only: no INSERT,
-- UPDATE, DELETE or TRUNCATE, no view, no function, no other table. Roles belong to the server, not the database: a
-- concurrent create by another database's migration is not an error. Creating it needs CREATEROLE; without it, create
-- the role first (CREATE ROLE oe_money_check_reader NOLOGIN).
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'oe_money_check_reader') THEN
        BEGIN
            CREATE ROLE oe_money_check_reader NOLOGIN;
        EXCEPTION WHEN duplicate_object OR unique_violation THEN
            NULL;
        END;
    END IF;
END
$$;
GRANT SELECT ON money_journal, money_journal_pruned, money_journal_pruned_totals TO oe_money_check_reader;
