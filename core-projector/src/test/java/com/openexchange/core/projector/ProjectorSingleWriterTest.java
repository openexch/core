// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * One projector writes one database, on a real archive and a real Postgres: a second projector, a writer whose
 * connection breaks, a takeover, a kill in the middle of a batch, and rows already stored above the high-water.
 */
public class ProjectorSingleWriterTest {

    private static final String WRITER_PID = "SELECT pid FROM pg_locks WHERE locktype = 'advisory' AND granted "
            + "AND ((classid::bigint << 32) | objid::bigint) = " + WriterSession.LOCK_KEY;
    /** Record 5 of {@link JournalRecords#record}, a deposit, stored by a session that takes no writer lock. */
    private static final String RECORD_5 = "INSERT INTO money_journal (journal_seq, log_position, movement_type, "
            + "cluster_time_us, user_id, asset_id, amount, balance_after, request_id_high, request_id_low) VALUES "
            + "(5, 20480, 2, 1700000000005, 1005, 1, %1$d, 1000000000, 24301, 5); INSERT INTO money_journal_leg "
            + "(journal_seq, leg_no, user_id, asset_id, balance_after, delta) VALUES (5, 0, 1005, 1, 1000000000, %1$d)";

    private static final long NO_CURSOR = -1;

    private final ProjectorProcesses procs = new ProjectorProcesses();

    @Before
    public void setUp() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
    }

    @After
    public void cleanUp() throws Exception {
        procs.close();
    }

    @Test
    public void aDifferentRowStoredForTheNextRecordParksAndTheCursorStays() throws Exception {
        try (InProcessJournalSource source = new InProcessJournalSource(procs); InProcessProjector p = projector(source)) {
            source.newRecording().publish(JournalRecords.range(1, 4));
            p.start();
            InProcessProjector.await(() -> p.hasRows(4), 60_000, () -> "first records: " + p.state.render());
            procs.query(String.format(RECORD_5, 499_999_999L));
            final String before = p.store.canonicalDump();
            source.publish(JournalRecords.range(5, 7));
            InProcessProjector.await(() -> p.state.halted || p.hasRows(7), 60_000, () -> "no answer: " + p.state.render());
            Thread.sleep(300);
            assertTrue("a different stored row was passed over: " + p.state.render(), p.state.halted);
            assertEquals("PAYLOAD_CONFLICT", p.state.haltReason);
            assertEquals(1, p.state.payloadConflicts);
            assertEquals("the cursor stays below the conflict", 4, p.state.lastJournalSeq);
            assertEquals("nothing overwritten, nothing added", before, p.store.canonicalDump());
        }
        // a restart without a repair parks on the same record, now by the comparison of what it reads again
        try (InProcessJournalSource source = new InProcessJournalSource(procs); InProcessProjector p = projector(source)) {
            source.newRecording().publish(JournalRecords.range(1, 7));
            p.start();
            InProcessProjector.await(() -> p.state.halted || p.hasRows(7), 60_000, () -> "restart: " + p.state.render());
            assertEquals("PAYLOAD_CONFLICT", p.state.haltReason);
            assertEquals(5, p.rows());
        }
    }

    @Test
    public void anEqualRowStoredForTheNextRecordPassesAndSoDoesEveryRestart() throws Exception {
        final String first;
        try (InProcessJournalSource source = new InProcessJournalSource(procs); InProcessProjector p = projector(source)) {
            source.newRecording().publish(JournalRecords.range(1, 4));
            p.start();
            InProcessProjector.await(() -> p.hasRows(4), 60_000, () -> "first records: " + p.state.render());
            procs.query(String.format(RECORD_5, 500_000_000L));
            source.publish(JournalRecords.range(5, 7));
            InProcessProjector.await(() -> p.state.halted || p.hasRows(7), 60_000, () -> "no answer: " + p.state.render());
            assertFalse("an equal row parked: " + p.state.render(), p.state.halted);
            first = p.store.canonicalDump();
        }
        for (int i = 0; i < 2; i++) {
            try (InProcessJournalSource source = new InProcessJournalSource(procs);
                 InProcessProjector p = projector(source)) {
                source.newRecording().publish(JournalRecords.range(1, 7));
                p.start();
                InProcessProjector.await(() -> p.state.halted || p.state.duplicateRecords == 7, 60_000,
                        () -> "restart: " + p.state.render());
                Thread.sleep(300);
                assertFalse("a normal re-read parked: " + p.state.render(), p.state.halted);
                assertEquals(first, p.store.canonicalDump());
            }
        }
    }

    @Test
    public void aSecondProjectorStopsAndTheFirstGoesOn() throws Exception {
        try (InProcessJournalSource source = new InProcessJournalSource(procs); InProcessProjector first = projector(source);
             InProcessProjector second = projector(source)) {
            source.newRecording().publish(JournalRecords.range(1, 4));
            first.start();
            InProcessProjector.await(() -> first.hasRows(4), 60_000, () -> "first: " + first.state.render());
            final AtomicReference<String> stopped = new AtomicReference<>();
            second.agent.onAnotherWriter(stopped::set);
            second.start();
            InProcessProjector.await(() -> stopped.get() != null || second.state.epochs > 0, 60_000,
                    () -> "second: " + second.state.render());
            assertTrue("the second one says why: " + stopped.get(), stopped.get() != null && stopped.get().startsWith(
                    "another money projector writes this database: PostgreSQL session pid " + procs.query(WRITER_PID)));
            assertEquals("the second one began no epoch", 0, second.state.epochs);
            source.publish(JournalRecords.range(5, 7));
            InProcessProjector.await(() -> first.hasRows(7), 60_000, () -> "first goes on: " + first.state.render());
        }
    }

    /** The old writer keeps its records and its cursor in memory; none of it reaches the database after a takeover. */
    @Test
    public void aWriterWhoseConnectionBrokeWritesNothingAfterAnotherOneTookOver() throws Exception {
        try (InProcessJournalSource source = new InProcessJournalSource(procs); InProcessProjector a = projector(source);
             InProcessProjector b = projector(source)) {
            a.store.awaitWriter(() -> false);
            a.store.resume();
            a.store.project(List.of(deposit(1), deposit(2)));
            procs.query("SELECT pg_terminate_backend(" + procs.query(WRITER_PID) + ", 5000)");
            b.store.awaitWriter(() -> false);
            assertEquals("the new writer resumes where the old one committed", 2, b.store.resume());
            assertThrows(SQLException.class, () -> a.store.project(List.of(deposit(3))));
            assertFalse(a.store.holdsWriter());
            // the broken connection was given up: the old writer cannot come back by itself either
            assertThrows(SQLException.class, () -> a.store.project(List.of(deposit(3))));
            assertThrows(PostgresMoneyJournalStore.AnotherWriter.class, () -> a.store.awaitWriter(() -> false));
            assertEquals("2", procs.rows());
            b.store.project(List.of(deposit(3)));
            assertEquals("3", procs.rows());
        }
    }

    @Test
    public void aConnectionLostInsideABatchLeavesNothingOfItAndTheBatchIsWrittenAgain() throws Exception {
        try (InProcessJournalSource source = new InProcessJournalSource(procs); InProcessProjector p = projector(source)) {
            source.newRecording().publish(JournalRecords.range(1, 4));
            p.start();
            InProcessProjector.await(() -> p.hasRows(4), 60_000, () -> "first records: " + p.state.render());
            try (Connection hold = holdLegs()) {
                source.publish(JournalRecords.range(5, 9));
                awaitOpenBatch();
                procs.query("SELECT pg_terminate_backend(" + procs.query(WRITER_PID) + ", 5000)");
                assertEquals("nothing of the open batch stays", "4", procs.rows());
                hold.rollback();
            }
            InProcessProjector.await(() -> p.state.halted || p.hasRows(9), 60_000, () -> "resume: " + p.state.render());
            assertFalse(p.state.render(), p.state.halted);
            assertTrue("the break was seen: " + p.state.render(), p.state.pgFlushFailures > 0);
            dense(9);
        }
    }

    @Test
    public void aStandbyTakesOverAWriterThatLostItsConnectionAndTheOldOneStops() throws Exception {
        try (InProcessJournalSource source = new InProcessJournalSource(procs); InProcessProjector old = projector(source);
             InProcessProjector standby = projector(source)) {
            standby.store.writerWaitMs = 60_000;
            final AtomicReference<String> stopped = new AtomicReference<>();
            old.agent.onAnotherWriter(stopped::set);
            source.newRecording().publish(JournalRecords.range(1, 4));
            old.start();
            InProcessProjector.await(() -> old.hasRows(4), 60_000, () -> "first records: " + old.state.render());
            standby.start();
            try (Connection hold = holdLegs()) {
                source.publish(JournalRecords.range(5, 9));
                awaitOpenBatch();
                procs.query("SELECT pg_terminate_backend(" + procs.query(WRITER_PID) + ", 5000)");
                // the old one tries again after a second, the standby every half second
                InProcessProjector.await(() -> standby.state.epochs > 0, 30_000, () -> "no takeover: "
                        + standby.state.render() + " / " + old.state.render());
                hold.rollback();
            }
            InProcessProjector.await(() -> stopped.get() != null, 30_000, () -> "old: " + old.state.render());
            source.publish(JournalRecords.range(10, 12));
            InProcessProjector.await(() -> standby.state.halted || standby.hasRows(12), 60_000,
                    () -> "standby: " + standby.state.render());
            assertFalse(standby.state.render(), standby.state.halted);
            assertEquals("the old one wrote its four, no more", 4, old.state.lastJournalSeq);
            dense(12);
        }
    }

    /** A TRUNCATE or a restore under a running projector: it writes the history again, never on top of a hole. */
    @Test
    public void rowsThatDisappearAreWrittenAgainNotSkipped() throws Exception {
        try (InProcessJournalSource source = new InProcessJournalSource(procs); InProcessProjector p = projector(source)) {
            source.newRecording().publish(JournalRecords.range(1, 4));
            p.start();
            InProcessProjector.await(() -> p.hasRows(4), 60_000, () -> "first records: " + p.state.render());
            procs.query("TRUNCATE money_journal, money_journal_leg");
            source.publish(JournalRecords.range(5, 7));
            InProcessProjector.await(() -> p.state.halted || p.state.lastJournalSeq == 7, 60_000,
                    () -> "no answer: " + p.state.render());
            dense(7);
        }
    }

    /** What a reader of the metrics may purge the journal up to: nothing until the stored rows were compared. */
    @Test
    public void theCursorAfterARestartIsPublishedOnlyOnceTheStoredRowsWereCompared() throws Exception {
        write(4);
        try (InProcessJournalSource source = new InProcessJournalSource(procs); InProcessProjector p = projector(source)) {
            p.start(); // the source holds no record yet: the stored rows are read, not compared
            InProcessProjector.await(() -> p.state.epochs >= 2, 60_000, () -> "no epoch: " + p.state.render());
            assertEquals("published before anything was compared", NO_CURSOR, cursor(p));
            source.newRecording().publish(JournalRecords.range(1, 3));
            InProcessProjector.await(() -> p.state.duplicateRecords >= 3, 60_000, () -> "re-read: " + p.state.render());
            Thread.sleep(300);
            assertEquals("published before the last stored row was compared", NO_CURSOR, cursor(p));
            source.publish(JournalRecords.range(4, 4));
            InProcessProjector.await(() -> cursor(p) == 4, 30_000, () -> "never published: " + p.state.render());
            source.publish(JournalRecords.range(5, 6));
            InProcessProjector.await(() -> cursor(p) == 6, 30_000, () -> "does not advance: " + p.state.render());
        }
    }

    @Test
    public void aStoredRowTheJournalLacksOrContradictsIsNeverInThePublishedCursor() throws Exception {
        write(4);
        try (InProcessJournalSource source = new InProcessJournalSource(procs); InProcessProjector p = projector(source)) {
            source.newRecording().publish(JournalRecords.range(1, 2)).publish(JournalRecords.range(4, 6));
            p.start();
            InProcessProjector.await(() -> p.hasRows(6), 60_000, () -> "no progress: " + p.state.render());
            Thread.sleep(300);
            assertFalse(p.state.render(), p.state.halted);
            assertEquals("record 3 was compared with nothing", NO_CURSOR, cursor(p));
        }
        procs.query("UPDATE money_journal SET balance_after = balance_after + 1 WHERE journal_seq = 5");
        try (InProcessJournalSource source = new InProcessJournalSource(procs); InProcessProjector p = projector(source)) {
            source.newRecording().publish(JournalRecords.range(1, 6));
            p.start();
            InProcessProjector.await(() -> p.state.halted, 60_000, () -> "not parked: " + p.state.render());
            assertEquals("PAYLOAD_CONFLICT", p.state.haltReason);
            assertEquals("a row that differs was published", NO_CURSOR, cursor(p));
        }
    }

    /** Rows that disappeared leave the cursor too: it never names what the database no longer holds. */
    @Test
    public void theCursorGoesBackWithRowsThatDisappeared() throws Exception {
        try (InProcessJournalSource source = new InProcessJournalSource(procs); InProcessProjector p = projector(source)) {
            source.newRecording().publish(JournalRecords.range(1, 4));
            p.start();
            InProcessProjector.await(() -> cursor(p) == 4, 60_000, () -> "first records: " + p.state.render());
            procs.query("TRUNCATE money_journal, money_journal_leg");
            try (Connection hold = holdLegs()) {
                source.publish(JournalRecords.range(5, 7));
                awaitOpenBatch(); // the history is being written again and none of it is committed
                assertEquals("names rows that are gone", 0, cursor(p));
                hold.rollback();
            }
            InProcessProjector.await(() -> cursor(p) == 7, 60_000, () -> "resume: " + p.state.render());
            dense(7);
        }
    }

    /** Rows that disappear while stored rows are compared are written again too, as they are before a write. */
    @Test
    public void rowsThatDisappearDuringTheComparisonAreWrittenAgain() throws Exception {
        write(4);
        try (InProcessJournalSource source = new InProcessJournalSource(procs); InProcessProjector p = projector(source)) {
            source.newRecording().publish(JournalRecords.range(1, 2));
            p.start();
            InProcessProjector.await(() -> p.state.duplicateRecords == 2, 60_000, () -> "re-read: " + p.state.render());
            procs.query("TRUNCATE money_journal, money_journal_leg");
            source.publish(JournalRecords.range(3, 6));
            InProcessProjector.await(() -> p.state.halted || p.hasRows(6), 60_000, () -> "no answer: " + p.state.render());
            assertFalse(p.state.render(), p.state.halted);
            dense(6);
        }
    }

    /** A hole below what the journal still holds: no source can show it, so the table is asked. */
    @Test
    public void aMissingRowTheJournalNoLongerHoldsParksBeforeTheCursorCoversIt() throws Exception {
        write(6);
        procs.query("DELETE FROM money_journal_leg WHERE journal_seq = 2; DELETE FROM money_journal WHERE journal_seq = 2");
        try (InProcessJournalSource source = new InProcessJournalSource(procs); InProcessProjector p = projector(source)) {
            source.newRecording().publish(JournalRecords.range(4, 7));
            p.start();
            InProcessProjector.await(() -> p.state.halted || cursor(p) != NO_CURSOR, 60_000,
                    () -> "no answer: " + p.state.render());
            assertEquals("a cursor over a missing row", NO_CURSOR, cursor(p));
            assertEquals("MISSING_ROWS", p.state.haltReason);
            assertEquals("1,3,4,5,6", procs.query("SELECT string_agg(journal_seq::text, ',' ORDER BY journal_seq) "
                    + "FROM money_journal"));
        }
    }

    /** Retention keeps the newest movement whatever the cutoff, so the high-water never falls. */
    @Test
    public void retentionOfAWholeQuietHistoryLeavesTheHighWaterAndTheCursor() throws Exception {
        try (InProcessJournalSource source = new InProcessJournalSource(procs); InProcessProjector p = projector(source)) {
            source.newRecording().publish(JournalRecords.range(1, 6));
            p.start();
            InProcessProjector.await(() -> cursor(p) == 6, 60_000, () -> "first records: " + p.state.render());
            assertEquals("5|6", procs.query("SELECT journal_deleted, newest_seq FROM money_history_prune_v2("
                    + "(extract(epoch FROM now()) * 1000000)::bigint - 1000000, 1000)"));
            source.publish(JournalRecords.range(7, 8));
            InProcessProjector.await(() -> p.state.halted || cursor(p) == 8, 60_000, () -> "goes on: " + p.state.render());
            assertFalse(p.state.render(), p.state.halted);
            assertEquals("no epoch was lost to it", 1, p.state.epochs);
        }
        try (InProcessJournalSource source = new InProcessJournalSource(procs); InProcessProjector p = projector(source)) {
            source.newRecording().publish(JournalRecords.range(1, 8));
            p.start();
            InProcessProjector.await(() -> p.state.halted || cursor(p) == 8, 60_000, () -> "restart: " + p.state.render());
            assertFalse(p.state.render(), p.state.halted);
            assertEquals(5, p.state.prunedRecords);
        }
    }

    /**
     * The process: a second projector exits 1 naming the first; the first is killed with a batch open, whose session
     * PostgreSQL still runs; a restart waits for that session to end, then continues without a hole.
     */
    @Test
    public void aSecondProcessExitsAndAKillInsideABatchIsResumed() throws Exception {
        final ProjectorProcesses.Source source = procs.startSource(5);
        final ProjectorProcesses.Projector first = procs.projector(procs.dir("projector-writer-1-"), source, Map.of());
        procs.awaitRows(first, 5, 60_000);
        final ProjectorProcesses.Projector second = procs.projector(procs.dir("projector-writer-2-"), source, Map.of());
        assertEquals(second.out(), 1, ProjectorProcesses.awaitExit(second.process(), 60_000));
        assertTrue(second.out(), second.out().contains("money-projector FATAL (exit 1): [PROJECTOR] another money "
                + "projector writes this database: PostgreSQL session pid " + procs.query(WRITER_PID)
                + " (money-projector writer, process " + first.process().pid() + ", from 127.0.0.1, since "));
        final ProjectorProcesses.Projector restarted;
        try (Connection hold = holdLegs()) {
            source.publish(3);
            awaitOpenBatch();
            first.process().destroyForcibly();
            assertTrue(first.process().waitFor(10, java.util.concurrent.TimeUnit.SECONDS));
            restarted = procs.projector(procs.dir("projector-writer-3-"), source, Map.of());
            ProjectorProcesses.awaitLine(restarted.process(), restarted.log(), "another money projector writes this "
                    + "database: PostgreSQL session pid ", 30_000);
            assertEquals("5", procs.rows());
            hold.rollback();
        }
        procs.awaitRows(restarted, 8, 60_000);
        dense(8);
        assertEquals(143, ProjectorProcesses.sigterm(restarted));
        assertEquals("the lock ends with the writer", "", procs.query(WRITER_PID));
    }

    private InProcessProjector projector(final InProcessJournalSource source) {
        final InProcessProjector p = new InProcessProjector(procs, "core", List.of(source.endpoint()));
        p.store.writerWaitMs = 1_500;
        return p;
    }

    /** Records 1..n projected by a projector that then stops. */
    private void write(final int n) throws Exception {
        try (InProcessJournalSource source = new InProcessJournalSource(procs); InProcessProjector p = projector(source)) {
            source.newRecording().publish(JournalRecords.range(1, n));
            p.start();
            InProcessProjector.await(() -> p.hasRows(n), 60_000, () -> "first records: " + p.state.render());
        }
    }

    /** The cursor as a metrics reader computes it: the greater of the two series, none unless both are there. */
    private static long cursor(final InProcessProjector p) {
        final String body = new ProjectorMetricsServer(p.state).render();
        final java.util.regex.Matcher m = java.util.regex.Pattern.compile(
                "(?m)^projector_(?:epoch_high_water|last_journal_seq)(?:\\{\\})? (-?\\d+)$").matcher(body);
        long max = NO_CURSOR;
        int series = 0;
        while (m.find()) {
            series++;
            max = Math.max(max, Long.parseLong(m.group(1)));
        }
        return series == 2 ? max : NO_CURSOR;
    }

    private static MoneyJournalRecord deposit(final long seq) {
        return MoneyJournalRecord.deposit(seq, 1_001, 1, 100, 100 * seq, 1_700_000_000_000L + seq, 4_096 * seq, 1, seq);
    }

    /** Holds the leg table so that a batch stops between its headers and its legs. Rolled back by the caller. */
    private Connection holdLegs() throws SQLException {
        final Connection c = DriverManager.getConnection(procs.jdbcUrl("core"), "core", "");
        c.setAutoCommit(false);
        try (Statement s = c.createStatement()) {
            s.execute("LOCK TABLE money_journal_leg IN SHARE MODE");
        }
        return c;
    }

    private void awaitOpenBatch() throws Exception {
        final long deadline = System.nanoTime() + 30_000_000_000L;
        while (!"1".equals(procs.query("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' "
                + "AND query LIKE '%INSERT INTO money_journal_leg%' AND pid <> pg_backend_pid()"))) {
            assertTrue("no batch reached its legs", System.nanoTime() < deadline);
            Thread.sleep(50);
        }
    }

    private void dense(final int n) throws Exception {
        assertEquals("dense 1.." + n + ", nothing lost, nothing twice", n + "|1|" + n,
                procs.query("select count(*) || '|' || min(journal_seq) || '|' || max(journal_seq) from money_journal"));
        assertEquals("every movement has its legs", "0", procs.query("select count(*) from money_journal j where "
                + "(select count(*) from money_journal_leg l where l.journal_seq = j.journal_seq) "
                + "<> case j.movement_type when 4 then 4 else 1 end"));
    }
}
