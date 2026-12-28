// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.After;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * Migration V005 (cluster time in microseconds) on a real PostgreSQL:
 * <ul>
 *   <li>a history that holds a millisecond time is refused and nothing changes (a plain {@code psql -f} included);</li>
 *   <li>a history pruned down to opening balances is refused too: its retention mark holds a millisecond cutoff;</li>
 *   <li>on V001 to V005 the projector writes {@code cluster_time_us}, the movements view shows it as {@code at_us},
 *       and {@code money_history_prune_v2} cuts by a microsecond cutoff. Control: a millisecond cutoff read as
 *       microseconds lies in 1970 and deletes nothing;</li>
 *   <li>a schema without V005 parks the projector with reason SCHEMA, naming the missing column.</li>
 * </ul>
 */
public class MoneyRetentionUsPgTest {

    private static final String V001 = "V001__money_journal.sql";
    private static final String V002 = "V002__balance_movements_view.sql";
    private static final String V003 = "V003__money_history_retention.sql";
    private static final String V004 = "V004__money_journal_request_id.sql";
    private static final String V005 = "V005__cluster_time_us.sql";
    private static final long A = 11L;
    private static final long HOUR_US = 3_600_000_000L;

    private final ProjectorProcesses procs = new ProjectorProcesses();
    private HikariDataSource core;

    @After
    public void cleanUp() throws Exception {
        if (core != null) {
            core.close();
        }
        procs.close();
    }

    private PostgresMoneyJournalStore store() {
        final HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(procs.jdbcUrl("core"));
        cfg.setUsername("core");
        cfg.setMaximumPoolSize(2);
        core = new HikariDataSource(cfg);
        return new PostgresMoneyJournalStore(core);
    }

    @Test
    public void aHistoryWithAMillisecondTimeIsRefusedAndNothingChanges() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres(List.of(V001, V002, V003, V004));
        procs.query("INSERT INTO money_journal (journal_seq, log_position, movement_type, cluster_time_ms, user_id, "
                + "asset_id, amount, balance_after, request_id_high, request_id_low) "
                + "VALUES (1, 64, 2, 1700000000000, 7, 0, 5, 5, 9, 1)");
        final ProjectorProcesses.PsqlResult r = procs.migratePlain(V005);
        assertTrue("refused by name: " + r.out(), r.out().contains("cluster time migration refused: 1 movements carry a"
                + " cluster time in milliseconds"));
        assertEquals("the column keeps its name", "cluster_time_ms", procs.query("SELECT column_name FROM "
                + "information_schema.columns WHERE table_name = 'money_journal' AND column_name LIKE 'cluster_time%'"));
        assertEquals("the mark keeps its name", "max_before_ms", procs.query("SELECT column_name FROM "
                + "information_schema.columns WHERE table_name = 'money_journal_pruned' AND column_name LIKE 'max_before%'"));
        assertEquals("the v1 view and functions stay, nothing v2 exists", "1|1|0|0", procs.query(
                "SELECT (SELECT count(*) FROM pg_views WHERE viewname = 'gateway_balance_movements_v1') || '|' || "
                        + "(SELECT count(*) FROM pg_proc WHERE proname = 'money_history_prune_v1') || '|' || "
                        + "(SELECT count(*) FROM pg_views WHERE viewname = 'gateway_balance_movements_v2') || '|' || "
                        + "(SELECT count(*) FROM pg_proc WHERE proname = 'money_history_prune_v2')"));
        assertEquals("the history is untouched", "1700000000000", procs.query("SELECT cluster_time_ms FROM money_journal"));
    }

    @Test
    public void aHistoryPrunedDownToOpeningsIsRefusedAndNothingChanges() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres(List.of(V001, V002, V003, V004));
        procs.query("INSERT INTO money_journal (journal_seq, log_position, movement_type, user_id, asset_id, amount, "
                + "balance_after) VALUES (1, 64, 1, 7, 0, 5, 5)");
        // what V003's delete leaves after removing the timed movements 2..5 under a millisecond cutoff
        procs.query("UPDATE money_journal_pruned SET through_seq = 5, max_before_ms = 1700000000000, "
                + "updated_at = now() WHERE singleton");
        final ProjectorProcesses.PsqlResult r = procs.migratePlain(V005);
        assertTrue("refused by name: " + r.out(), r.out().contains("cluster time migration refused: the retention mark"
                + " is not empty (through_seq 5, max_before_ms 1700000000000)"));
        assertEquals("the mark keeps its name and its cutoff", "max_before_ms|1700000000000", procs.query(
                "SELECT (SELECT column_name FROM information_schema.columns WHERE table_name = 'money_journal_pruned' "
                        + "AND column_name LIKE 'max_before%') || '|' || (SELECT max_before_ms FROM money_journal_pruned)"));
        assertEquals("the column keeps its name", "cluster_time_ms", procs.query("SELECT column_name FROM "
                + "information_schema.columns WHERE table_name = 'money_journal' AND column_name LIKE 'cluster_time%'"));
        assertEquals("nothing v2 exists", "0|0", procs.query(
                "SELECT (SELECT count(*) FROM pg_views WHERE viewname = 'gateway_balance_movements_v2') || '|' || "
                        + "(SELECT count(*) FROM pg_proc WHERE proname = 'money_history_prune_v2')"));
    }

    @Test
    public void anOpeningOnlyHistoryIsMigrated() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres(List.of(V001, V002, V003, V004));
        procs.query("INSERT INTO money_journal (journal_seq, log_position, movement_type, user_id, asset_id, amount, "
                + "balance_after) VALUES (1, 64, 1, 7, 0, 5, 5)");
        procs.migrate(V005);
        assertEquals("1|", procs.query("SELECT journal_seq || '|' || coalesce(cluster_time_us::text, '') FROM money_journal"));
    }

    @Test
    public void theProjectionIsInMicrosecondsAndRetentionCutsByAMicrosecondCutoff() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        final PostgresMoneyJournalStore store = store();
        final long nowUs = System.currentTimeMillis() * 1_000L;
        final long old = nowUs - 3 * HOUR_US;
        store.project(List.of(
                MoneyJournalRecord.deposit(1, A, 0, 5L, 5L, old, 64L, 0x5EEDL, 1),
                MoneyJournalRecord.deposit(2, A, 0, 5L, 10L, old + 1, 128L, 0x5EEDL, 2),
                MoneyJournalRecord.deposit(3, A, 0, 5L, 15L, old + 2, 192L, 0x5EEDL, 3),
                MoneyJournalRecord.deposit(4, A, 0, 5L, 20L, nowUs - 1, 256L, 0x5EEDL, 4)));
        assertEquals("the view shows the time as at_us", String.valueOf(old), procs.query(
                "SELECT at_us FROM gateway_balance_movements_v2 WHERE journal_seq = 1"));
        // control: a millisecond cutoff an hour ago, read as microseconds, is in January 1970
        final long msCutoff = System.currentTimeMillis() - 3_600_000L;
        assertEquals("a millisecond cutoff deletes 0 of 3", "0", procs.query(
                "SELECT journal_deleted FROM money_history_prune_v2(" + msCutoff + ", 100)"));
        assertEquals("deleted 3 of 3 below a microsecond cutoff an hour ago", "3|4|" + (nowUs - 1), procs.query(
                "SELECT journal_deleted || '|' || first_kept_seq || '|' || first_kept_us FROM money_history_prune_v2("
                        + (nowUs - HOUR_US) + ", 100)"));
        assertEquals("the mark in microseconds", "3|" + (nowUs - HOUR_US), procs.query(
                "SELECT through_seq || '|' || max_before_us FROM money_journal_pruned"));
        assertEquals("the projector's view of the mark", new PostgresMoneyJournalStore.PrunedMark(3, nowUs - HOUR_US),
                store.prunedMark());
        assertTrue("a microsecond cutoff in the future is refused", procs.sql(
                "SELECT * FROM money_history_prune_v2(" + (nowUs + HOUR_US) + ", 100)").out().contains("in the future"));
    }

    @Test
    public void aSchemaWithoutV005ParksTheProjector() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres(List.of(V001, V002, V003, V004));
        try (InProcessJournalSource source = new InProcessJournalSource(procs);
             InProcessProjector p = new InProcessProjector(procs, "core", List.of(source.endpoint())).start()) {
            source.newRecording().publish(JournalRecords.range(1, 3));
            InProcessProjector.await(() -> p.state.halted, 30_000, () -> "not parked: " + p.state.render());
            assertEquals("SCHEMA", p.state.haltReason);
            assertEquals("nothing projected", 0, p.rows());
            assertEquals(List.of("money_journal.cluster_time_us", "money_journal.base_asset_id",
                    "money_journal.quote_asset_id", "money_journal.asset_count"), p.store.missingColumns());
        }
    }
}
