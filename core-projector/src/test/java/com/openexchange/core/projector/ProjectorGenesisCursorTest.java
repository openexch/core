// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import org.junit.After;
import org.junit.Test;

import java.sql.Connection;
import java.sql.Statement;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.junit.Assume.assumeTrue;

/**
 * The cursor a retention pusher delivers for {@code money-projector}: the genesis id, the epoch high-water and the last
 * committed journalSeq, published as one snapshot, unbound (-1) until the projector has bound to a journal; and a money
 * history that goes below what the projector committed is refused, never carried over. Real archives, a real Postgres.
 */
public class ProjectorGenesisCursorTest {

    private static final long GENESIS = 7L;
    private static final long NEXT_GENESIS = 8L;

    private final ProjectorProcesses procs = new ProjectorProcesses();

    @After
    public void cleanUp() throws Exception {
        procs.close();
    }

    // ---- the gauges, from the snapshot ----

    @Test
    public void theGaugesAreUnboundBeforeTheFirstBind() {
        final ProjectorState state = new ProjectorState();
        final String metrics = new ProjectorMetricsServer(state).render();
        assertEquals(-1L, gauge(metrics, "projector_journal_genesis_id"));
        assertEquals(-1L, gauge(metrics, "projector_epoch_high_water"));
        assertEquals(-1L, gauge(metrics, "projector_last_journal_seq"));
    }

    @Test
    public void theThreeGaugesAreRenderedFromOneSnapshot() {
        final ProjectorState state = new ProjectorState();
        state.cursor = new ProjectorState.Cursor(GENESIS, 40, 42);
        final String metrics = new ProjectorMetricsServer(state).render();
        assertEquals(GENESIS, gauge(metrics, "projector_journal_genesis_id"));
        assertEquals(40L, gauge(metrics, "projector_epoch_high_water"));
        assertEquals(42L, gauge(metrics, "projector_last_journal_seq"));
        assertTrue(state.render(), state.render().contains("genesis=7 epochHwm=40 lastJournalSeq=42"));
    }

    @Test
    public void theGenesisSettingIsRequiredAndAGenesisId() {
        assertEquals(42L, ProjectorConfig.genesisId("42"));
        assertEquals(Long.MAX_VALUE, ProjectorConfig.genesisId(Long.toString(Long.MAX_VALUE)));
        final java.util.List<String> bad = new java.util.ArrayList<>(List.of("", " ", "0", "-1", "-7", "abc", "1.5"));
        bad.add(null);
        for (final String raw : bad) {
            try {
                ProjectorConfig.genesisId(raw);
                fail(ProjectorConfig.GENESIS_ID_ENV + "=" + raw + " was accepted");
            } catch (final IllegalArgumentException expected) {
                assertTrue(expected.getMessage(), expected.getMessage().contains(ProjectorConfig.GENESIS_ID_ENV));
            }
        }
    }

    // ---- bind, and a genesis change ----

    @Test
    public void aProjectorThatCannotReachItsJournalStaysUnbound() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        final String nobody = "localhost:" + ProjectorProcesses.freePort();
        try (InProcessProjector p = projector(List.of(nobody), GENESIS).start()) {
            InProcessProjector.await(() -> p.state.errors >= 1, 60_000,
                    () -> "the epoch against an unreachable archive never failed: " + p.state.render());
            assertTrue("the epoch read the Postgres high-water before it tried the archive", p.state.epochs >= 1);
            assertEquals("not bound: no journal attached", ProjectorState.Cursor.UNBOUND, p.state.cursor);
            assertEquals(-1L, gauge(new ProjectorMetricsServer(p.state).render(), "projector_journal_genesis_id"));
        }
    }

    @Test
    public void theCursorCarriesTheGenesisFromTheBindAndANewGenesisStartsFromItsOwnHistory() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource first = new InProcessJournalSource(procs)) {
            first.newRecording().publish(JournalRecords.range(1, 5));
            try (InProcessProjector p = projector(List.of(first.endpoint()), GENESIS)) {
                assertEquals("before the start", ProjectorState.Cursor.UNBOUND, p.state.cursor);
                p.start();
                InProcessProjector.await(() -> p.state.halted || p.hasRows(5), 60_000,
                        () -> "genesis 7 was not projected: " + p.state.render());
                assertFalse(p.state.render(), p.state.halted);
                assertEquals(new ProjectorState.Cursor(GENESIS, 0, 5), p.state.cursor);
                final String metrics = new ProjectorMetricsServer(p.state).render();
                assertEquals(GENESIS, gauge(metrics, "projector_journal_genesis_id"));
                assertEquals(0L, gauge(metrics, "projector_epoch_high_water"));
                assertEquals(5L, gauge(metrics, "projector_last_journal_seq"));
            }
            // a restart on the same history binds at its high-water
            try (InProcessProjector p = projector(List.of(first.endpoint()), GENESIS).start()) {
                InProcessProjector.await(() -> p.state.halted || p.state.duplicateRecords >= 5, 60_000,
                        () -> "the restart did not replay: " + p.state.render());
                assertFalse(p.state.render(), p.state.halted);
                assertEquals(new ProjectorState.Cursor(GENESIS, 5, 5), p.state.cursor);
            }
        }
        // genesis 8: a new core journal, and the money history emptied for it
        exec("TRUNCATE money_journal_leg, money_journal");
        try (InProcessJournalSource second = new InProcessJournalSource(procs)) {
            second.newRecording().publish(JournalRecords.range(1, 2));
            try (InProcessProjector p = projector(List.of(second.endpoint()), NEXT_GENESIS).start()) {
                InProcessProjector.await(() -> p.state.halted || p.hasRows(2), 60_000,
                        () -> "genesis 8 was not projected: " + p.state.render());
                assertFalse(p.state.render(), p.state.halted);
                assertEquals("nothing of genesis 7 is carried over", new ProjectorState.Cursor(NEXT_GENESIS, 0, 2),
                        p.state.cursor);
                assertEquals(NEXT_GENESIS,
                        gauge(new ProjectorMetricsServer(p.state).render(), "projector_journal_genesis_id"));
            }
        }
    }

    // ---- a history reset under the running projector is refused ----

    @Test
    public void aHistoryEmptiedUnderALiveFollowIsRefusedAtTheNextCommit() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource source = new InProcessJournalSource(procs)) {
            source.newRecording().publish(JournalRecords.range(1, 3));
            try (InProcessProjector p = projector(List.of(source.endpoint()), GENESIS).start()) {
                InProcessProjector.await(() -> p.state.halted || p.hasRows(3), 60_000,
                        () -> "not projected: " + p.state.render());
                assertEquals(new ProjectorState.Cursor(GENESIS, 0, 3), p.state.cursor);
                exec("TRUNCATE money_journal_leg, money_journal");
                source.publish(JournalRecords.record(4));
                awaitRefused(p);
                assertEquals("nothing of the batch above the emptied history is committed", 0, p.rows());
                assertTrue(p.refusals.get(0), p.refusals.get(0).contains("committing journalSeq 4..4"));
            }
        }
    }

    @Test
    public void aLowerHighWaterAtAnEpochStartIsRefused() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource source = new InProcessJournalSource(procs)) {
            source.newRecording().publish(JournalRecords.range(1, 4));
            try (InProcessProjector p = projector(List.of(source.endpoint()), GENESIS).start()) {
                InProcessProjector.await(() -> p.state.halted || p.hasRows(4), 60_000,
                        () -> "not projected: " + p.state.render());
                assertEquals(new ProjectorState.Cursor(GENESIS, 0, 4), p.state.cursor);
                // the newest rows go (a restore from an older copy), then the followed recording stops: the next
                // epoch reads high-water 2 under a cursor of 4
                exec("DELETE FROM money_journal_leg WHERE journal_seq > 2; DELETE FROM money_journal WHERE journal_seq > 2");
                final long epochs = p.state.epochs;
                source.newRecording();
                awaitRefused(p);
                assertEquals("the refusal came at an epoch start", epochs, p.state.epochs);
                assertTrue(p.refusals.get(0), p.refusals.get(0).contains("high-water is 2, below journalSeq 4"));
                assertEquals("nothing projected over the older history", 2, p.rows());
            }
        }
    }

    // ---- the genesis of the history ----

    @Test
    public void theFirstCommitIntoAnEmptyHistoryRecordsItsGenesis() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource source = new InProcessJournalSource(procs)) {
            source.newRecording();
            try (InProcessProjector p = projector(List.of(source.endpoint()), GENESIS).start()) {
                InProcessProjector.await(() -> p.state.cursor.bound(), 60_000, () -> "not bound: " + p.state.render());
                assertEquals("bound to the empty history, nothing committed: no genesis yet", "", storedGenesis());
                source.publish(JournalRecords.range(1, 2));
                InProcessProjector.await(() -> p.state.halted || p.hasRows(2), 60_000,
                        () -> "not projected: " + p.state.render());
                assertEquals("7", storedGenesis());
            }
        }
        exec("TRUNCATE money_journal_leg, money_journal");
        assertEquals("a rebuild empties the genesis with the rows", "", storedGenesis());
    }

    @Test
    public void aHistoryOfAnotherGenesisIsRefusedAtTheBind() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource source = new InProcessJournalSource(procs)) {
            source.newRecording().publish(JournalRecords.range(1, 3));
            try (InProcessProjector p = projector(List.of(source.endpoint()), GENESIS).start()) {
                InProcessProjector.await(() -> p.state.halted || p.hasRows(3), 60_000,
                        () -> "genesis 7 was not projected: " + p.state.render());
            }
            try (InProcessProjector p = projector(List.of(source.endpoint()), NEXT_GENESIS).start()) {
                awaitRefused(p, "GENESIS_MISMATCH");
                assertTrue(p.refusals.get(0), p.refusals.get(0).contains(
                        "the money history is of genesis 7 (high-water 3), this projector follows genesis 8"));
                assertEquals("it never bound", 0, p.state.epochs);
                assertEquals(3, p.rows());
                assertEquals("7", storedGenesis());
            }
        }
    }

    @Test
    public void aHistoryWithRowsAndNoGenesisIsRefusedAtTheBind() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        seed(1, 3); // rows written without a genesis (by hand, or a history from before V006)
        try (InProcessJournalSource source = new InProcessJournalSource(procs)) {
            source.newRecording().publish(JournalRecords.range(1, 3));
            try (InProcessProjector p = projector(List.of(source.endpoint()), GENESIS).start()) {
                awaitRefused(p, "GENESIS_MISMATCH");
                assertTrue(p.refusals.get(0), p.refusals.get(0).contains("names no genesis"));
                assertEquals("", storedGenesis());
            }
        }
    }

    @Test
    public void aHistoryOfAnotherGenesisRestoredUnderARunningProjectorIsRefusedAtTheNextCommit() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource source = new InProcessJournalSource(procs)) {
            source.newRecording().publish(JournalRecords.range(1, 2));
            try (InProcessProjector p = projector(List.of(source.endpoint()), NEXT_GENESIS).start()) {
                InProcessProjector.await(() -> p.state.halted || p.hasRows(2), 60_000,
                        () -> "genesis 8 was not projected: " + p.state.render());
                assertEquals(new ProjectorState.Cursor(NEXT_GENESIS, 0, 2), p.state.cursor);
                // a dump of genesis 7's history (five movements and its genesis row) restored under the projector
                exec("TRUNCATE money_journal_leg, money_journal");
                seed(1, 5);
                exec("INSERT INTO money_journal_genesis (singleton, genesis_id) VALUES (TRUE, 7)");
                source.publish(JournalRecords.record(3));
                awaitRefused(p, "GENESIS_MISMATCH");
                assertTrue(p.refusals.get(0), p.refusals.get(0).contains("committing journalSeq 3..3: the money "
                        + "history is of genesis 7 (high-water 5), this projector follows genesis 8"));
                assertEquals("genesis 7's history is untouched", 5, p.rows());
                assertEquals("7", storedGenesis());
            }
        }
    }

    @Test
    public void aGenesisTheLoginMayNotReadParks() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        exec("CREATE ROLE other_login LOGIN; GRANT SELECT, INSERT ON money_journal, money_journal_leg TO other_login");
        try (InProcessJournalSource source = new InProcessJournalSource(procs)) {
            source.newRecording().publish(JournalRecords.range(1, 2));
            try (InProcessProjector p = new InProcessProjector(procs, "core", List.of(source.endpoint()), true, true,
                    ProjectorConfig.DEFAULT_GAP_UNFILLED_PARK_MS, "other_login", GENESIS).start()) {
                InProcessProjector.await(() -> p.state.halted || p.state.errors > 2, 60_000,
                        () -> "neither parked nor retried: " + p.state.render());
                assertTrue("an unreadable genesis is retried forever: " + p.state.render(), p.state.halted);
                assertEquals("GENESIS_UNREADABLE", p.state.haltReason);
                assertEquals(ProjectorState.Cursor.UNBOUND, p.state.cursor);
                assertEquals(0, p.rows());
            }
        }
    }

    /**
     * Two writers of different genesis on one empty history: both read it empty, both try to name it; exactly one
     * commits, the other is refused (the re-read after its own insert sees the first one's row). The test holds a
     * SHARE lock on money_journal_genesis so that both pass the read before either inserts.
     */
    @Test
    public void twoWritersOfDifferentGenesisOnAnEmptyHistoryCommitOnlyOne() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        final java.util.concurrent.ExecutorService pool = java.util.concurrent.Executors.newFixedThreadPool(2);
        try (com.zaxxer.hikari.HikariDataSource ds7 = dataSource(); com.zaxxer.hikari.HikariDataSource ds8 = dataSource();
             Connection gate = java.sql.DriverManager.getConnection(procs.jdbcUrl("core"), "core", "")) {
            gate.setAutoCommit(false);
            try (Statement st = gate.createStatement()) {
                st.execute("LOCK TABLE money_journal_genesis IN SHARE MODE");
            }
            final java.util.concurrent.Future<String> w7 = pool.submit(() -> write(ds7, GENESIS));
            final java.util.concurrent.Future<String> w8 = pool.submit(() -> write(ds8, NEXT_GENESIS));
            // both have read the history empty and wait on the lock to insert their genesis
            InProcessProjector.await(() -> waitingOnLock() >= 2, 30_000,
                    () -> "the two writers did not both reach the genesis insert");
            gate.commit();
            final List<String> outcomes = List.of(w7.get(30, java.util.concurrent.TimeUnit.SECONDS),
                    w8.get(30, java.util.concurrent.TimeUnit.SECONDS));
            final long committed = outcomes.stream().filter("committed"::equals).count();
            assertEquals("exactly one writer commits: " + outcomes, 1, committed);
            assertTrue("the other is refused: " + outcomes, outcomes.stream().anyMatch(o -> o.startsWith("GENESIS_MISMATCH")));
            final String winner = outcomes.get(0).equals("committed") ? "7" : "8";
            assertEquals(winner, storedGenesis());
            assertEquals("only the winner's rows", "1,2",
                    procs.query("SELECT string_agg(journal_seq::text, ',' ORDER BY journal_seq) FROM money_journal"));
            assertEquals("the winner's amounts", winner.equals("7") ? "7,7" : "8,8",
                    procs.query("SELECT string_agg(amount::text, ',' ORDER BY journal_seq) FROM money_journal"));
        } finally {
            pool.shutdownNow();
        }
    }

    // ---- a park withdraws the cursor ----

    @Test
    public void aParkAtALaterEpochWithdrawsTheCursor() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource source = new InProcessJournalSource(procs)) {
            source.newRecording().publish(JournalRecords.range(1, 3));
            try (InProcessProjector p = projector(List.of(source.endpoint()), GENESIS).start()) {
                InProcessProjector.await(() -> p.state.halted || p.hasRows(3), 60_000,
                        () -> "not projected: " + p.state.render());
                assertEquals(new ProjectorState.Cursor(GENESIS, 0, 3), p.state.cursor);
                // a member restart: the next epoch replays 1..3 and then reads a record of a version it refuses
                source.newRecording().publish(JournalRecords.asVersion1(JournalRecords.record(4)));
                InProcessProjector.await(() -> p.state.halted, 90_000, () -> "never parked: " + p.state.render());
                assertEquals("VERSION", p.state.haltReason);
                assertTrue("parked at a later epoch: " + p.state.render(), p.state.epochs >= 2);
                assertEquals("a parked projector publishes no cursor", ProjectorState.Cursor.UNBOUND, p.state.cursor);
                final String metrics = new ProjectorMetricsServer(p.state).render();
                assertEquals(1L, gauge(metrics, "projector_halted"));
                assertEquals(-1L, gauge(metrics, "projector_journal_genesis_id"));
                assertEquals(-1L, gauge(metrics, "projector_epoch_high_water"));
                assertEquals(-1L, gauge(metrics, "projector_last_journal_seq"));
                assertTrue("a plain park ends nothing", p.refusals.isEmpty());
            }
        }
    }

    // ---- a failed commit does not move the cursor ----

    @Test
    public void aCommitThatFailsLeavesTheCursorWhereTheLastCommitPutIt() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource source = new InProcessJournalSource(procs)) {
            source.newRecording().publish(JournalRecords.range(1, 3));
            try (InProcessProjector p = projector(List.of(source.endpoint()), GENESIS).start()) {
                InProcessProjector.await(() -> p.state.halted || p.hasRows(3), 60_000,
                        () -> "not projected: " + p.state.render());
                exec("CREATE FUNCTION refuse_seq_4() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
                        + "RAISE EXCEPTION 'test: journalSeq 4 refused'; END $$; "
                        + "CREATE TRIGGER refuse_seq_4 BEFORE INSERT ON money_journal FOR EACH ROW "
                        + "WHEN (NEW.journal_seq = 4) EXECUTE FUNCTION refuse_seq_4()");
                source.publish(JournalRecords.record(4));
                InProcessProjector.await(() -> p.state.pgFlushFailures >= 2, 60_000,
                        () -> "the commit of journalSeq 4 never failed: " + p.state.render());
                assertFalse(p.state.render(), p.state.halted);
                assertEquals("the cursor did not move past the last commit", 3, p.state.cursor.lastJournalSeq());
                assertEquals(3, p.state.cursor.committed());
                assertEquals(3L, gauge(new ProjectorMetricsServer(p.state).render(), "projector_last_journal_seq"));
                assertEquals(3, p.rows());
                exec("DROP TRIGGER refuse_seq_4 ON money_journal");
                InProcessProjector.await(() -> p.state.halted || p.hasRows(4), 60_000,
                        () -> "journalSeq 4 was not projected after the fault cleared: " + p.state.render());
                InProcessProjector.await(() -> p.state.cursor.lastJournalSeq() == 4, 10_000,
                        () -> "the cursor did not reach 4: " + p.state.render());
            }
        }
    }

    // ---- helpers ----

    /** Rows of journalSeq {@code from..to} written straight into the history, with no genesis. */
    private void seed(final long from, final long to) throws Exception {
        final com.zaxxer.hikari.HikariConfig cfg = new com.zaxxer.hikari.HikariConfig();
        cfg.setJdbcUrl(procs.jdbcUrl("core"));
        cfg.setUsername("core");
        cfg.setMaximumPoolSize(1);
        try (com.zaxxer.hikari.HikariDataSource ds = new com.zaxxer.hikari.HikariDataSource(cfg)) {
            final java.util.List<MoneyJournalRecord> rows = new java.util.ArrayList<>();
            for (long s = from; s <= to; s++) {
                rows.add(MoneyJournalRecord.deposit(s, 1001L, 2, 5L, 5L * s, 1_000L + s, 64L * s, 0x5EEDL, s));
            }
            new PostgresMoneyJournalStore(ds).project(rows);
        }
    }

    private com.zaxxer.hikari.HikariDataSource dataSource() {
        final com.zaxxer.hikari.HikariConfig cfg = new com.zaxxer.hikari.HikariConfig();
        cfg.setJdbcUrl(procs.jdbcUrl("core"));
        cfg.setUsername("core");
        cfg.setMaximumPoolSize(2);
        return new com.zaxxer.hikari.HikariDataSource(cfg);
    }

    /** One commit of journalSeq 1..2 (amount = the genesis id) under {@code genesisId}: "committed" or the refusal. */
    private static String write(final com.zaxxer.hikari.HikariDataSource ds, final long genesisId) throws Exception {
        try {
            new PostgresMoneyJournalStore(ds).project(List.of(
                    MoneyJournalRecord.deposit(1, 1001L, 2, genesisId, genesisId, 1_001L, 64L, 0x5EEDL, 1),
                    MoneyJournalRecord.deposit(2, 1001L, 2, genesisId, 2 * genesisId, 1_002L, 128L, 0x5EEDL, 2)),
                    0, genesisId);
            return "committed";
        } catch (final PostgresMoneyJournalStore.GenesisMismatch e) {
            return "GENESIS_MISMATCH " + e.getMessage();
        }
    }

    /** Backends of the test database waiting on a lock. */
    private long waitingOnLock() {
        try {
            return Long.parseLong(procs.query("SELECT count(*) FROM pg_stat_activity WHERE datname = 'core' "
                    + "AND wait_event_type = 'Lock'"));
        } catch (final Exception e) {
            return 0;
        }
    }

    private String storedGenesis() throws Exception {
        return procs.query("SELECT COALESCE(string_agg(genesis_id::text, ','), '') FROM money_journal_genesis");
    }

    private void awaitRefused(final InProcessProjector p) throws Exception {
        awaitRefused(p, "HISTORY_RESET");
    }

    private void awaitRefused(final InProcessProjector p, final String reason) throws Exception {
        InProcessProjector.await(() -> p.state.halted, 90_000,
                () -> "a history the projector may not use was not refused: " + p.state.render());
        Thread.sleep(300);
        assertEquals(reason, p.state.haltReason);
        assertEquals("the cursor is withdrawn", ProjectorState.Cursor.UNBOUND, p.state.cursor);
        final String metrics = new ProjectorMetricsServer(p.state).render();
        assertEquals(-1L, gauge(metrics, "projector_journal_genesis_id"));
        assertEquals(-1L, gauge(metrics, "projector_epoch_high_water"));
        assertEquals(-1L, gauge(metrics, "projector_last_journal_seq"));
        assertEquals("the refusal handler (production: exit 1) ran once", 1, p.refusals.size());
    }

    private InProcessProjector projector(final List<String> endpoints, final long genesisId) {
        return new InProcessProjector(procs, "core", endpoints, true, true,
                ProjectorConfig.DEFAULT_GAP_UNFILLED_PARK_MS, "core", genesisId);
    }

    private void exec(final String sql) throws Exception {
        try (Connection c = java.sql.DriverManager.getConnection(procs.jdbcUrl("core"), "core", "");
             Statement st = c.createStatement()) {
            st.execute(sql);
        }
    }

    /** The value of the unlabelled series {@code name}. */
    static long gauge(final String metrics, final String name) {
        for (final String line : metrics.split("\n")) {
            if (line.startsWith(name + " ")) {
                return Long.parseLong(line.substring(name.length() + 1).trim());
            }
        }
        throw new AssertionError("no series " + name + " in\n" + metrics);
    }
}
