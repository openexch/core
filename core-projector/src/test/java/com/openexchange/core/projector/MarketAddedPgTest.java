// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * A market the running core added, from its money journal record to the stored markets, on a real PostgreSQL. The first
 * start's settings are the five compiled markets over assets 0 to 5.
 */
public class MarketAddedPgTest {

    private static final long HOUR_US = 3_600_000_000L;
    private static final String FIVE = "1:0,2:0,3:0,4:0,5:0";
    private static final String MARKETS = "SELECT string_agg(market_id || ':' || base_asset_id || ':' || quote_asset_id "
            + "|| ':' || coalesce(journal_seq::text, '-'), ',' ORDER BY market_id) FROM money_market_asset "
            + "WHERE market_id > 5";
    private static final String ASSETS = "SELECT asset_count FROM money_catalog";

    private final ProjectorProcesses procs = new ProjectorProcesses();
    private final long t0 = System.currentTimeMillis() * 1_000L - 3 * HOUR_US;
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

    private void bind(final String markets) throws SQLException {
        try (Connection db = core.getConnection()) {
            ProjectorCatalog.parse("71", markets).bind(db);
        }
    }

    private void startRefused(final String markets, final String why) {
        final ProjectorSchema.Refused r = assertThrows(markets, ProjectorSchema.Refused.class, () -> bind(markets));
        assertTrue(r.getMessage(), r.getMessage().contains(why));
    }

    private MoneyJournalRecord deposit(final long seq) {
        return MoneyJournalRecord.deposit(seq, 11L, 0, 5L, 5L * seq, t0 + seq, 64L * seq, 0x5EEDL, seq);
    }

    private MoneyJournalRecord market(final long seq, final int id, final int base, final int quote, final int assets) {
        return MoneyJournalRecord.marketAdded(seq, id, base, quote, assets, t0 + seq, 64L * seq);
    }

    private MoneyJournalRecord settle(final long seq, final int market) {
        return MoneyJournalRecord.settle(seq, 100L + seq, market, 3L, 4L, 11L, 12L, true, 1L, 2L, 3L, 4L, t0 + seq,
                64L * seq);
    }

    private void refused(final String why, final MoneyJournalRecord... batch) throws Exception {
        final String before = store.canonicalDump() + procs.query(MARKETS) + procs.query(ASSETS);
        final PostgresMoneyJournalStore.MarketRefused e = assertThrows(why,
                PostgresMoneyJournalStore.MarketRefused.class, () -> store.project(List.of(batch)));
        assertTrue(e.getMessage(), e.getMessage().contains(why));
        assertEquals(why + ": nothing of the batch stays", before,
                store.canonicalDump() + procs.query(MARKETS) + procs.query(ASSETS));
    }

    @Test
    public void theMarketIsStoredWithItsRecordAndItsSettlesFindTheAssets() throws Exception {
        bind(null);
        final MoneyJournalRecord added = market(2, 6, 7, 6, 8); // two new assets
        store.project(List.of(deposit(1), added, settle(3, 6)));
        assertEquals("6:7:6:2", procs.query(MARKETS));
        assertEquals("8", procs.query(ASSETS));
        assertEquals("the stored row is the record", Map.of(2L, added), store.load(List.of(2L)));
        assertEquals("no leg", "0", procs.query("SELECT count(*) FROM money_journal_leg WHERE journal_seq = 2"));
        assertEquals("7,6,7,6", procs.query("SELECT string_agg(asset_id::text, ',' ORDER BY leg_no) FROM "
                + "money_journal_leg_asset WHERE journal_seq = 3"));
        assertEquals("the market is no movement of a user", "0",
                procs.query("SELECT count(*) FROM gateway_balance_movements_v2 WHERE journal_seq = 2"));
        store.project(List.of(market(4, 7, 1, 2, 8))); // no new asset
        assertEquals("6:7:6:2,7:1:2:4", procs.query(MARKETS));
        assertEquals("8", procs.query(ASSETS));
        assertEquals(4, store.highWater());
    }

    @Test
    public void whatDoesNotFitTheStoredMarketsIsRefusedAndNothingOfItsBatchStays() throws Exception {
        refused("money_catalog is empty", market(1, 6, 6, 0, 7));
        bind(null);
        store.project(List.of(deposit(1)));
        refused("a settle of market 6, which the database does not know", deposit(2), settle(3, 6));
        refused("a settle of market 6", settle(2, 6), market(3, 6, 6, 0, 7)); // the market comes after it
        refused("a settle of market 7", market(2, 6, 6, 0, 7), settle(3, 7)); // the market of the batch goes with it
        refused("is not the next one after the 5 stored", market(2, 7, 6, 0, 7));
        refused("market 5 is stored as", market(2, 5, 1, 0, 6));
        refused("market 0 is not the next one", market(2, 0, 1, 0, 6));
        refused("the asset count would fall from 6 to 5", market(2, 6, 1, 0, 5));
        refused("base asset 7", market(2, 6, 7, 0, 7));
        refused("quote asset 7", market(2, 6, 0, 7, 7));
        refused("base asset 1 and quote asset 1", market(2, 6, 1, 1, 6));
        refused("base asset -1", market(2, 6, -1, 0, 6));
        refused("of 65 assets", market(2, 6, 6, 0, 65));
        store.project(List.of(market(2, 6, 6, 0, 7)));
        refused("market 6 is stored as", market(3, 6, 6, 0, 7)); // the same market from a second journalSeq
    }

    @Test
    public void aStartAcceptsStoredMarketsBeyondItsSettingsOnlyFromTheJournal() throws Exception {
        bind(FIVE);
        startRefused(FIVE + ",6:0", "market asset mismatch for market 6"); // settings ahead of the journal
        store.project(List.of(market(1, 6, 7, 6, 8)));
        bind(FIVE);
        bind(FIVE + ",7:6"); // the settings name it by now
        startRefused(FIVE + ",6:0", "market asset mismatch for market 6");
        startRefused("1:0,2:0,3:0,4:0", "extra market in money history: market 5");
        startRefused("1:0,2:0,3:0,5:0,4:0", "market asset mismatch for market 4");
        procs.query("UPDATE money_catalog SET asset_count = 5");
        startRefused(FIVE, "different catalog");
        procs.query("UPDATE money_catalog SET asset_count = 8");
        bind(FIVE);
        procs.query("UPDATE money_market_asset SET journal_seq = NULL WHERE market_id = 6");
        startRefused(FIVE, "extra market in money history: market 6");
        procs.query("DELETE FROM money_market_asset WHERE market_id = 6");
        startRefused(FIVE, "different catalog"); // a raised count that no journal record explains
    }

    /** The market a first start already named is the journal's too, once its record says the same. */
    @Test
    public void settingsThatAlreadyNameTheMarketAreConfirmedByItsRecord() throws Exception {
        bind(FIVE + ",7:6");
        assertEquals("6:7:6:-", procs.query(MARKETS));
        refused("market 6 is stored as", market(1, 6, 6, 7, 8));
        store.project(List.of(market(1, 6, 7, 6, 8), settle(2, 6)));
        assertEquals("6:7:6:1", procs.query(MARKETS));
        assertEquals("8", procs.query(ASSETS));
        bind(FIVE);
    }

    @Test
    public void retentionDeletesTheRecordAndKeepsTheMarket() throws Exception {
        bind(null);
        final MoneyJournalRecord added = market(2, 6, 6, 0, 7);
        store.project(List.of(deposit(1), added, settle(3, 6), deposit(4)));
        assertEquals("a cutoff at the record's own time keeps it", "1|1|2|" + (t0 + 2) + "|4",
                procs.query("SELECT * FROM money_history_prune_v2(" + (t0 + 2) + ", 100)"));
        assertEquals("the market and the settle go, with the settle's four legs", "2|4|4|" + (t0 + 4) + "|4",
                procs.query("SELECT * FROM money_history_prune_v2(" + (t0 + 9) + ", 100)"));
        assertEquals("the totals hold money only", "2:0:5:1", procs.query("SELECT string_agg(movement_type || ':' || "
                + "asset_id || ':' || amount || ':' || movements, ',') FROM money_journal_pruned_totals"));
        assertEquals("1", procs.query("SELECT settles FROM money_journal_pruned"));
        assertEquals("6:6:0:2", procs.query(MARKETS));
        assertTrue("a record delivered again is known as deleted", store.prunedMark().covers(added));
        bind(FIVE);
        store.project(List.of(settle(5, 6)));
        assertEquals("the pruner's grant survived the new function", "t",
                procs.query("SELECT has_function_privilege('oe_history_pruner', "
                        + "'money_history_prune_v2(bigint, integer)', 'EXECUTE')"));
        assertEquals("and nobody else got it", "f", procs.query("SELECT has_function_privilege('oe_money_reader', "
                + "'money_history_prune_v2(bigint, integer)', 'EXECUTE')"));
    }

    @Test
    public void aMarketRowWithALegIsNeverDeleted() throws Exception {
        bind(null);
        store.project(List.of(market(1, 6, 6, 0, 7), deposit(2)));
        procs.query("INSERT INTO money_journal_leg (journal_seq, leg_no, user_id, balance_after) VALUES (1, 0, 7, 1)");
        final SQLException e;
        try (Connection c = core.getConnection(); var s = c.createStatement()) {
            e = assertThrows(SQLException.class,
                    () -> s.executeQuery("SELECT * FROM money_history_prune_v2(" + (t0 + 9) + ", 100)"));
        }
        assertTrue(e.getMessage(), e.getMessage().contains("does not have exactly its legs"));
    }

    @Test
    public void aHistoryRebuiltFromTheJournalIsTheSame() throws Exception {
        bind(null);
        final List<MoneyJournalRecord> journal = List.of(deposit(1), market(2, 6, 6, 0, 7), settle(3, 6), deposit(4));
        store.project(journal);
        final String dump = store.canonicalDump();
        procs.query("TRUNCATE money_journal, money_journal_leg");
        store.resume();
        bind(FIVE);
        refused("market 6 is stored as", deposit(1), market(2, 6, 0, 6, 7));
        refused("market 6 is stored as", market(1, 6, 6, 0, 7));
        store.project(journal);
        assertEquals(dump, store.canonicalDump());
        assertEquals("6:6:0:2", procs.query(MARKETS));
        assertEquals("7", procs.query(ASSETS));
        // and on another, empty database
        procs.createDatabase("core2");
        final HikariConfig cfg = new HikariConfig();
        cfg.setJdbcUrl(procs.jdbcUrl("core2"));
        cfg.setUsername("core");
        cfg.setMaximumPoolSize(2);
        try (HikariDataSource other = new HikariDataSource(cfg);
             PostgresMoneyJournalStore second = new PostgresMoneyJournalStore(other)) {
            try (Connection db = other.getConnection()) {
                ProjectorCatalog.parse("71", FIVE).bind(db);
            }
            for (final MoneyJournalRecord r : journal) {
                second.project(List.of(r)); // other batches, the same rows
            }
            assertEquals(dump, second.canonicalDump());
        }
    }

    /** One archive with both versions, through the running projector, and the record delivered again after a restart. */
    @Test
    public void anArchiveOfBothVersionsIsProjectedAndASettleOfAnUnknownMarketHalts() throws Exception {
        bind(null);
        final byte[][] journal = JournalRecords.range(1, 7);
        for (int i = 0; i < 3; i++) {
            journal[i] = JournalRecords.asVersion2(journal[i]);
        }
        journal[4] = JournalRecords.marketAdded(5, 6, 6, 0, 7, 1_700_000_000_005L, 5 * 4_096L);
        journal[6] = JournalRecords.ofMarket(journal[6], 6);
        try (InProcessJournalSource source = new InProcessJournalSource(procs)) {
            source.newRecording().publish(journal);
            try (InProcessProjector p = new InProcessProjector(procs, "core", List.of(source.endpoint())).start()) {
                InProcessProjector.await(() -> p.state.halted || p.hasRows(7), 60_000, () -> p.state.render());
                assertEquals(p.state.render(), 7, p.rows());
                assertEquals("6:6:0:5", procs.query(MARKETS));
                assertEquals("7", procs.query(ASSETS));
            }
            try (InProcessProjector p = new InProcessProjector(procs, "core", List.of(source.endpoint())).start()) {
                InProcessProjector.await(() -> p.state.halted || p.state.epochHighWater == 7, 60_000,
                        () -> "the seven records were not compared: " + p.state.render());
                assertTrue(p.state.render(), !p.state.halted && p.state.duplicateRecords >= 7);
                source.publish(JournalRecords.ofMarket(JournalRecords.settle(8, 508, 1, 2, 1_700_000_000_008L, 32_768L), 7));
                InProcessProjector.await(() -> p.state.halted || p.hasRows(8), 60_000, () -> p.state.render());
                assertEquals("MARKET", p.state.haltReason);
                assertEquals("nothing past the last good record", 7, p.rows());
            }
        }
    }
}
