// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import org.junit.After;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * Migration V004 (the requestId columns) on a real PostgreSQL: the deploy order V001 to V005, its check, its refusal of a
 * history projected before the requestId (atomic: nothing created), the index a lookup by user and requestId uses, a
 * 0/0 requestId stored as 0/0, and the projector parking on a schema without the columns.
 */
public class MoneyJournalRequestIdSchemaTest {

    private static final String V001 = "V001__money_journal.sql";
    private static final String V002 = "V002__balance_movements_view.sql";
    private static final String V003 = "V003__money_history_retention.sql";
    private static final String V004 = "V004__money_journal_request_id.sql";
    private static final String V005 = "V005__cluster_time_us.sql";
    /** A lookup of one request: the user and both halves (JournalRecords.record(5): user 1005, 0x5EED, 5). */
    private static final String LOOKUP = "SELECT journal_seq FROM money_journal WHERE user_id = 1005 "
            + "AND request_id_high = 24301 AND request_id_low = 5";

    private final ProjectorProcesses procs = new ProjectorProcesses();

    @After
    public void cleanUp() throws Exception {
        procs.close();
    }

    /** Every packaged migration in deploy order; the projector writes, the view reads, retention deletes. */
    @Test
    public void theMigrationsInDeployOrderServeTheProjectorTheViewAndRetention() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres(ProjectorProcesses.PROJECTOR_MIGRATIONS);
        try (InProcessJournalSource source = new InProcessJournalSource(procs);
             InProcessProjector p = new InProcessProjector(procs, "core", List.of(source.endpoint())).start()) {
            source.newRecording().publish(JournalRecords.range(1, 9));
            InProcessProjector.await(() -> p.hasRows(9), 60_000, () -> "projected: " + p.state.render());
            assertEquals("deposit 5 found by user and requestId", "5", procs.query(LOOKUP));
            assertEquals("the movements view reads every leg", "15", procs.query(
                    "SELECT COUNT(*) FROM gateway_balance_movements_v2"));
            assertEquals("retention deletes the two oldest", "2", procs.query(
                    "SELECT journal_deleted FROM money_history_prune_v2(1700000000003, 2)"));
            assertEquals("7", procs.query("SELECT COUNT(*) FROM money_journal"));
        }
    }

    /** Every deposit and withdrawal row carries both halves, no other row carries either. */
    @Test
    public void theCheckHoldsTheRequestIdToDepositsAndWithdrawals() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        final String cols = "INSERT INTO money_journal (journal_seq, log_position, movement_type, cluster_time_us, "
                + "user_id, asset_id, amount, balance_after, request_id_high, request_id_low) VALUES ";
        assertEquals("a deposit with both halves", 0, procs.sql(cols + "(1, 64, 2, 1, 7, 0, 5, 5, 9, 1)").exit());
        assertEquals("a withdrawal with 0/0", 0, procs.sql(cols + "(2, 128, 3, 2, 7, 0, 1, 4, 0, 0)").exit());
        assertEquals("an opening without", 0, procs.sql(cols + "(3, 192, 1, NULL, 8, 0, 5, 5, NULL, NULL)").exit());
        for (final String refused : List.of(
                "(10, 64, 2, 1, 7, 0, 5, 5, NULL, NULL)",   // a deposit without
                "(11, 64, 3, 1, 7, 0, 5, 5, 9, NULL)",      // a withdrawal with one half
                "(12, 64, 1, NULL, 7, 0, 5, 5, 9, 1)")) {   // an opening with one
            final ProjectorProcesses.PsqlResult r = procs.sql(cols + refused);
            assertNotEquals("refused: " + refused, 0, r.exit());
            assertTrue(r.out(), r.out().contains("money_journal_request_id_by_type"));
        }
        assertEquals("3", procs.query("SELECT COUNT(*) FROM money_journal"));
    }

    /**
     * On a history projected before the requestId, V004 is refused, and a plain {@code psql -f} (which goes on after an
     * error) leaves nothing behind: no column, no check, no index.
     */
    @Test
    public void v004OnAHistoryWithoutTheRequestIdChangesNothing() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres(List.of(V001));
        procs.query("INSERT INTO money_journal (journal_seq, log_position, movement_type, cluster_time_ms, user_id, "
                + "asset_id, amount, balance_after) VALUES (1, 64, 2, 1, 7, 0, 5, 5)");
        final ProjectorProcesses.PsqlResult r = procs.migratePlain(V004);
        assertTrue("refused by the check: " + r.out(), r.out().contains("money_journal_request_id_by_type"));
        assertEquals("no requestId column", "0", procs.query("SELECT COUNT(*) FROM information_schema.columns "
                + "WHERE table_name = 'money_journal' AND column_name LIKE 'request_id%'"));
        assertEquals("no check", "0", procs.query(
                "SELECT COUNT(*) FROM pg_constraint WHERE conname = 'money_journal_request_id_by_type'"));
        assertEquals("no index", "0", procs.query(
                "SELECT COUNT(*) FROM pg_indexes WHERE indexname = 'idx_money_journal_request_id'"));
        assertEquals("the history is untouched", "1", procs.query("SELECT COUNT(*) FROM money_journal"));
    }

    /**
     * The lookup by user and requestId is an index scan of V004's index. Control: the same index with the predicate on
     * the movement type (which the lookup does not imply) is not used.
     */
    @Test
    public void aLookupByUserAndRequestIdUsesTheIndex() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource source = new InProcessJournalSource(procs);
             InProcessProjector p = new InProcessProjector(procs, "core", List.of(source.endpoint())).start()) {
            source.newRecording().publish(JournalRecords.range(1, 8));
            InProcessProjector.await(() -> p.hasRows(8), 60_000, () -> "projected: " + p.state.render());
        }
        procs.query("ANALYZE money_journal");
        final String plan = procs.query("SET enable_seqscan = off; EXPLAIN " + LOOKUP);
        assertTrue(plan, plan.contains("idx_money_journal_request_id"));
        assertEquals("5", procs.query(LOOKUP));

        procs.query("DROP INDEX idx_money_journal_request_id; CREATE INDEX idx_by_type ON money_journal "
                + "(user_id, request_id_high, request_id_low) WHERE movement_type IN (2, 3)");
        final String control = procs.query("SET enable_seqscan = off; EXPLAIN " + LOOKUP);
        assertTrue("an index on the movement type does not serve the lookup: " + control,
                !control.contains("idx_by_type"));
    }

    /** A deposit of a command without a requestId is stored as 0/0, never NULL. */
    @Test
    public void aZeroRequestIdIsStoredAsZero() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource source = new InProcessJournalSource(procs);
             InProcessProjector p = new InProcessProjector(procs, "core", List.of(source.endpoint())).start()) {
            source.newRecording().publish(JournalRecords.deposit(1, 7, 0, 100L, 100L, 1_700_000_000_001L, 4_096, 0L,
                    0L));
            InProcessProjector.await(() -> p.hasRows(1), 60_000, () -> "projected: " + p.state.render());
        }
        assertEquals("0|0", procs.query("SELECT request_id_high || '|' || request_id_low FROM money_journal"));
    }

    /** A schema without V004: the projector parks with reason SCHEMA and projects nothing. */
    @Test
    public void aSchemaWithoutTheRequestIdColumnsParksTheProjector() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres(List.of(V001, V002, V003, V005));
        try (InProcessJournalSource source = new InProcessJournalSource(procs);
             InProcessProjector p = new InProcessProjector(procs, "core", List.of(source.endpoint())).start()) {
            source.newRecording().publish(JournalRecords.range(1, 3));
            InProcessProjector.await(() -> p.state.halted, 30_000, () -> "not parked: " + p.state.render());
            assertEquals("SCHEMA", p.state.haltReason);
            assertEquals("nothing projected", 0, p.rows());
            assertEquals("no epoch error loop", 0, p.state.errors);
            assertEquals(List.of("money_journal.request_id_high", "money_journal.request_id_low",
                    "money_journal.base_asset_id", "money_journal.quote_asset_id", "money_journal.asset_count"),
                    p.store.missingColumns());
        }
    }
}
