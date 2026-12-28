// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/** What the money database answers to a start check, on a real PostgreSQL. */
public class StartCheckAnswerPgTest {

    private static final long A = 11L;
    private static final long HOUR_US = 3_600_000_000L;
    private static final long NONE = PostgresMoneyJournalStore.CANNOT_TELL;

    private final ProjectorProcesses procs = new ProjectorProcesses();
    private HikariDataSource core;
    private PostgresMoneyJournalStore store;

    @Before
    public void start() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        final HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(procs.jdbcUrl("core"));
        cfg.setUsername("core");
        cfg.setMaximumPoolSize(3);
        cfg.setConnectionTimeout(1_000);
        core = new HikariDataSource(cfg);
        store = new PostgresMoneyJournalStore(core);
    }

    @After
    public void cleanUp() throws Exception {
        if (core != null) {
            store.close();
            core.close();
        }
        procs.close();
    }

    private static MoneyJournalRecord deposit(final long seq, final long timeUs) {
        return MoneyJournalRecord.deposit(seq, A, 0, 5L, 5L * seq, timeUs, 64L * seq, 0x5EEDL, seq);
    }

    private long[] before(final long... times) throws SQLException {
        return store.highestBefore(times);
    }

    @Test
    public void theHighestMovementFromBeforeEachTime() throws Exception {
        assertArrayEquals("an empty history", new long[] {0, 0}, before(1, Long.MAX_VALUE));
        store.project(List.of(deposit(1, 100), deposit(2, 200), deposit(3, 200), deposit(4, 300)));
        assertArrayEquals("strictly before, in the order asked", new long[] {0, 1, 3, 3, 4, 4},
                before(100, 200, 201, 300, 301, Long.MAX_VALUE));
        final long[] eight = {1, 100, 101, 200, 201, 300, 301, 302};
        assertArrayEquals(new long[] {0, 0, 1, 1, 3, 3, 4, 4}, before(eight));
    }

    /** Openings carry no time; they are the core's own, written with the entry that turned the journal on. */
    @Test
    public void openingBalancesNeverAnswer() throws Exception {
        store.project(List.of(deposit(1, 100), MoneyJournalRecord.opening(2, A, 0, 5L, 128L),
                MoneyJournalRecord.opening(3, A, 0, 5L, 128L)));
        assertArrayEquals(new long[] {0, 1}, before(100, 101));
    }

    /**
     * A core that came back without its last entry, an added market: the check opened after it carries the journalSeq the
     * core still has, and the database answers a higher one, that of the market's record. The record counts by its time.
     */
    @Test
    public void aCoreThatLostAnAddedMarketIsFound() throws Exception {
        try (java.sql.Connection db = core.getConnection()) {
            ProjectorCatalog.parse("71", null).bind(db);
        }
        final long nowUs = System.currentTimeMillis() * 1_000L;
        final long added = nowUs - 2 * HOUR_US;
        final long check = nowUs;
        store.project(List.of(deposit(1, added - 2), deposit(2, added - 1)));
        final long coreSeq = 2;
        assertArrayEquals("nothing lost", new long[] {coreSeq}, before(check));
        store.project(List.of(MoneyJournalRecord.marketAdded(3, 6, 6, 0, 7, added, 192L)));
        final long[] answer = before(check, added + 1, added);
        assertTrue("the lost market is newer than the core's journal", answer[0] > coreSeq);
        assertArrayEquals("counted by its time, strictly before", new long[] {3, 3, coreSeq}, answer);
        // still found when retention deleted the record and only a later movement is left
        store.project(List.of(deposit(4, nowUs)));
        procs.query("SELECT * FROM money_history_prune_v2(" + (added + 1) + ", 100)");
        assertEquals("4", procs.query("SELECT MIN(journal_seq) FROM money_journal"));
        assertArrayEquals(new long[] {3}, before(check));
    }

    @Test
    public void deletedMovementsStillCountWhileTheirCutoffIsBeforeTheCheck() throws Exception {
        final long nowUs = System.currentTimeMillis() * 1_000L;
        final long old = nowUs - 3 * HOUR_US;
        final long cutoff = nowUs - 2 * HOUR_US;
        store.project(List.of(deposit(1, old), deposit(2, old + 1), deposit(3, nowUs - HOUR_US), deposit(4, nowUs)));
        procs.query("SELECT * FROM money_history_prune_v2(" + cutoff + ", 100)");
        assertEquals("the first two are gone", "3", procs.query("SELECT MIN(journal_seq) FROM money_journal"));
        assertArrayEquals("a check right after the cutoff: the deleted ones are the answer; before the cutoff nobody"
                + " can tell", new long[] {2, NONE, NONE, 3, 4}, before(cutoff, cutoff - 1, old, nowUs, nowUs + 1));
        procs.query("DELETE FROM money_journal_leg WHERE journal_seq = 3");
        procs.query("DELETE FROM money_journal WHERE journal_seq = 3");
        assertArrayEquals("rows missing above the mark: not one history", new long[] {NONE}, before(nowUs + 1));
    }

    @Test
    public void aDatabaseThatCannotBeReadThrows() throws Exception {
        store.project(List.of(deposit(1, 100)));
        procs.query("ALTER TABLE money_journal RENAME TO away");
        assertThrows(SQLException.class, () -> before(101));
        procs.query("ALTER TABLE away RENAME TO money_journal");
        assertArrayEquals(new long[] {1}, before(101));
        for (final Process p : new ArrayList<>(procs.processes)) {
            p.destroyForcibly().waitFor();
        }
        assertThrows(SQLException.class, () -> before(101));
    }
}
