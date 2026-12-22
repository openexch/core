// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.Statement;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/** The writer lock and the store's reads on one throwaway Postgres, without a journal: quick enough for every PR. */
public class ProjectorWriterLockTest {

    private static final ProjectorProcesses PROCS = new ProjectorProcesses();

    @BeforeClass
    public static void setUp() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", PROCS.pgBin() != null);
        PROCS.startPostgres();
    }

    @AfterClass
    public static void cleanUp() throws Exception {
        PROCS.close();
    }

    @Before
    public void empty() throws Exception {
        PROCS.query("TRUNCATE money_journal, money_journal_leg");
    }

    @Test
    public void onlyTheHolderOfTheLockWritesAndTheNextOneTakesOver() throws Exception {
        try (HikariDataSource pool = pool(); PostgresMoneyJournalStore first = store(pool);
             PostgresMoneyJournalStore second = store(pool)) {
            first.awaitWriter(() -> false);
            first.project(List.of(deposit(1)));
            assertThrows(PostgresMoneyJournalStore.AnotherWriter.class, () -> second.awaitWriter(() -> false));
            assertThrows(java.sql.SQLException.class, () -> second.project(List.of(deposit(2))));
            assertEquals("1", PROCS.rows());
            first.close();
            second.awaitWriter(() -> false);
            assertEquals(1, second.resume());
            second.project(List.of(deposit(2)));
            assertThrows(java.sql.SQLException.class, () -> first.project(List.of(deposit(3))));
            assertEquals("2", PROCS.rows());
        }
    }

    /**
     * A row another session commits while the stored rows are read is seen whole or not at all. The lock holds the read
     * at the header table until the row and its leg are there.
     */
    @Test
    public void aRowCommittedDuringALoadIsReadWithItsLegs() throws Exception {
        try (HikariDataSource pool = pool(); PostgresMoneyJournalStore reader = store(pool);
             Connection other = DriverManager.getConnection(PROCS.jdbcUrl("core"), "core", "")) {
            other.setAutoCommit(false);
            final CompletableFuture<Map<Long, MoneyJournalRecord>> loaded;
            try (Statement s = other.createStatement()) {
                s.execute("LOCK TABLE money_journal IN ACCESS EXCLUSIVE MODE");
                loaded = CompletableFuture.supplyAsync(() -> {
                    try {
                        return reader.load(List.of(1L));
                    } catch (final java.sql.SQLException e) {
                        throw new IllegalStateException(e);
                    }
                });
                final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20);
                while (!"1".equals(PROCS.query("SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock'"))) {
                    assertTrue("the load never reached the header table", System.nanoTime() < deadline);
                    Thread.sleep(20);
                }
                s.execute("INSERT INTO money_journal (journal_seq, log_position, movement_type, cluster_time_us, user_id, "
                        + "asset_id, amount, balance_after, request_id_high, request_id_low) VALUES (1, 4096, 2, "
                        + "1700000000001, 1001, 1, 100, 100, 1, 1); INSERT INTO money_journal_leg (journal_seq, leg_no, "
                        + "user_id, asset_id, balance_after, delta) VALUES (1, 0, 1001, 1, 100, 100)");
            }
            other.commit();
            assertEquals(Map.of(1L, deposit(1)), loaded.get(20, TimeUnit.SECONDS));
        }
    }

    /** The agent's reads end on a silent network or a stuck statement; a schema migration is not cut. */
    @Test
    public void theAgentsConnectionsHaveLimitsAndTheSchemasHasNone() throws Exception {
        final ProjectorConfig config = new ProjectorConfig(List.of("localhost:1"), 10, PROCS.jdbcUrl("core"), "core", "", 0,
                "localhost");
        try (HikariDataSource pool = new HikariDataSource(ProjectorMain.poolConfig(config));
             Connection c = pool.getConnection()) {
            assertEquals(60_000, c.getNetworkTimeout());
            assertEquals("30s", statementTimeout(c));
        }
        try (Connection c = ProjectorMain.schemaConnection(config)) {
            assertEquals(0, c.getNetworkTimeout());
            assertEquals("0", statementTimeout(c));
        }
    }

    /** Rows deleted by retention are not missing; one deleted by anybody else is, also past the first counted chunk. */
    @Test
    public void theFirstMissingRowIsFoundAboveWhatRetentionDeleted() throws Exception {
        try (HikariDataSource pool = pool(); PostgresMoneyJournalStore store = store(pool)) {
            store.countChunk = 4;
            final long n = 21;
            PROCS.query("INSERT INTO money_journal (journal_seq, log_position, movement_type, user_id, asset_id, amount) "
                    + "SELECT g, g, 1, 1, 1, 1 FROM generate_series(4, " + n + ") g");
            assertEquals(1, store.firstMissing(n));
            PROCS.query("UPDATE money_journal_pruned SET through_seq = 3");
            assertEquals(0, store.firstMissing(n));
            PROCS.query("DELETE FROM money_journal WHERE journal_seq = " + (n - 5));
            assertEquals(n - 5, store.firstMissing(n));
        }
    }

    private static String statementTimeout(final Connection c) throws Exception {
        try (Statement s = c.createStatement(); java.sql.ResultSet rs = s.executeQuery("SHOW statement_timeout")) {
            rs.next();
            return rs.getString(1);
        }
    }

    private static PostgresMoneyJournalStore store(final HikariDataSource pool) {
        final PostgresMoneyJournalStore store = new PostgresMoneyJournalStore(pool);
        store.writerWaitMs = 1;
        return store;
    }

    private static HikariDataSource pool() {
        final HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(PROCS.jdbcUrl("core"));
        cfg.setUsername("core");
        cfg.setMaximumPoolSize(2);
        return new HikariDataSource(cfg);
    }

    private static MoneyJournalRecord deposit(final long seq) {
        return MoneyJournalRecord.deposit(seq, 1_001, 1, 100, 100 * seq, 1_700_000_000_000L + seq, 4_096 * seq, 1, seq);
    }
}
