// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.openexchange.core.projector.MoneyHistoryStart.AddedMarket;
import com.openexchange.core.projector.MoneyHistoryStart.Refused;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.math.BigInteger;
import java.sql.Connection;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * A money history whose database is lost while no member holds the first movement any more: only an operator's command
 * lets it begin later, only at what the members' journals prove, and from there on it is as strict as before.
 */
public class MoneyHistoryStartTest {

    private static final long T = 1_700_000_000_000L;
    private static final ProjectorCatalog CATALOG =
            ProjectorCatalog.parse(String.valueOf(InProcessJournalSource.GENESIS), "1:0,2:0,3:0,4:0,5:0");

    private final ProjectorProcesses procs = new ProjectorProcesses();
    private final List<InProcessJournalSource> sources = new ArrayList<>();

    @Before
    public void start() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
    }

    @After
    public void cleanUp() throws Exception {
        for (final InProcessJournalSource s : sources) {
            s.close();
        }
        procs.close();
    }

    // ---- helpers ----------------------------------------------------------------------------------------------------

    private InProcessJournalSource source() throws Exception {
        final InProcessJournalSource s = new InProcessJournalSource(procs);
        sources.add(s);
        return s;
    }

    /** A member whose journal holds {@code from..to} only. */
    private InProcessJournalSource holding(final long from, final long to) throws Exception {
        return source().publish(JournalRecords.range(from, to));
    }

    private static List<String> endpoints(final InProcessJournalSource... members) {
        final List<String> out = new ArrayList<>();
        for (final InProcessJournalSource s : members) {
            out.add(s.endpoint());
        }
        return out;
    }

    private ProjectorConfig config(final List<String> endpoints) {
        return new ProjectorConfig(endpoints, 10, procs.jdbcUrl("core"), "core", "", 0, "localhost", 60_000);
    }

    private List<JournalHeads.Head> heads(final List<String> endpoints) {
        try (MediaDriver driver = MediaDriver.launch(new MediaDriver.Context()
                .aeronDirectoryName(procs.shmName("projector-heads-").toString()).threadingMode(ThreadingMode.SHARED)
                .termBufferSparseFile(true).dirDeleteOnStart(true).dirDeleteOnShutdown(true))) {
            return JournalHeads.read(config(endpoints), InProcessJournalSource.GENESIS, driver.aeronDirectoryName());
        }
    }

    private void begin(final long firstSeq, final InProcessJournalSource... members) throws Exception {
        begin(firstSeq, List.of(), members);
    }

    private void begin(final long firstSeq, final List<AddedMarket> added, final InProcessJournalSource... members)
            throws Exception {
        MoneyHistoryStart.begin(config(endpoints(members)), CATALOG, heads(endpoints(members)), firstSeq,
                "the database disk was lost", added);
    }

    private void refused(final String why, final org.junit.function.ThrowingRunnable what) throws Exception {
        final String before = stored();
        final Refused r = assertThrows(why, Refused.class, what);
        assertTrue(r.getMessage(), r.getMessage().contains(why));
        assertEquals(why + ": nothing changed", before, stored());
    }

    private String stored() throws Exception {
        return procs.query("SELECT (SELECT count(*) FROM money_journal) || '/' || (SELECT count(*) FROM "
                + "money_history_start) || '/' || (SELECT count(*) FROM money_history_start_totals) || '/' || (SELECT "
                + "count(*) FROM money_market_asset) || '/' || (SELECT through_seq || ':' || totals_unknown_through || ':' "
                + "|| max_before_us FROM money_journal_pruned)");
    }

    private void psql(final String sql) throws Exception {
        final ProjectorProcesses.PsqlResult r = procs.sql(sql);
        assertEquals(r.out(), 0, r.exit());
    }

    /** Runs the projector until {@code last} is stored. */
    private void project(final long last, final long rows, final InProcessJournalSource... members) throws Exception {
        try (InProcessProjector p = new InProcessProjector(procs, "core", endpoints(members)).start()) {
            InProcessProjector.await(() -> p.state.halted || p.hasRows(rows), 60_000, () -> p.state.render());
            assertFalse(p.state.render(), p.state.halted);
            assertEquals(last, p.scalar("SELECT max(journal_seq) FROM money_journal"));
            assertEquals(rows, p.scalar("SELECT max(journal_seq) - min(journal_seq) + 1 FROM money_journal"));
        }
    }

    // ---- begin ------------------------------------------------------------------------------------------------------

    @Test
    public void withoutTheCommandTheProjectorStopsAndWithItTheHistoryBeginsThere() throws Exception {
        final InProcessJournalSource a = holding(6, 12);
        final InProcessJournalSource b = holding(5, 12);
        try (InProcessProjector p = new InProcessProjector(procs, "core", endpoints(a, b)).start()) {
            InProcessProjector.await(() -> p.state.halted, 60_000, () -> p.state.render());
            assertEquals("GAP", p.state.haltReason);
            assertEquals(1, p.state.historyFirstSeq);
            assertEquals(0, p.rows());
        }
        assertEquals("5 and 6, each with its first time", List.of(new JournalHeads.Head(b.endpoint(), 5, T + 5),
                new JournalHeads.Head(a.endpoint(), 6, T + 6)), heads(endpoints(b, a)));
        begin(5, a, b);
        assertEquals("0/1/0/5/4:4:" + (T + 6), stored());
        try (InProcessProjector p = new InProcessProjector(procs, "core", endpoints(a, b)).start()) {
            InProcessProjector.await(() -> p.state.halted || p.hasRows(8), 60_000, () -> p.state.render());
            assertFalse(p.state.render(), p.state.halted);
            assertEquals(5, p.state.historyFirstSeq);
            assertEquals(T + 5, p.state.historyFirstTimeUs);
            assertEquals(4_096 * 12, p.state.lastLogPosition);
            assertEquals("fsync is off in the tests' server", 0, p.state.commitsDurably);
            final String metrics = new ProjectorMetricsServer(p.state).render();
            for (final String line : List.of("projector_history_first_seq 5", "projector_history_first_time_us " + (T + 5),
                    "projector_last_log_position " + 4_096 * 12, "projector_pg_commits_durable 0")) {
                assertTrue(line + " in " + metrics, metrics.contains("\n" + line + "\n"));
            }
        }
        a.publish(JournalRecords.range(13, 15));
        project(15, 11, a);
    }

    /** Not an epoch per second for ever: a login that cannot read the start parks with a reason. */
    @Test
    public void aStartTheLoginMayNotReadParks() throws Exception {
        psql("CREATE ROLE other_login LOGIN; GRANT SELECT, INSERT ON money_journal, money_journal_leg TO other_login");
        try (InProcessProjector p = new InProcessProjector(procs, "core", endpoints(holding(1, 4)), true, true, 60_000,
                "other_login").start()) {
            InProcessProjector.await(() -> p.state.halted || p.state.errors > 2, 60_000, () -> p.state.render());
            assertEquals("RETENTION_MARK", p.state.haltReason);
            assertEquals(0, p.state.rowsProjected);
        }
    }

    @Test
    public void onlyWhatTheMembersProveIsAccepted() throws Exception {
        final InProcessJournalSource late = holding(6, 9);
        refused("begins at journalSeq=6", () -> begin(5, late));
        refused("begins at journalSeq=6", () -> begin(7, late));
        final InProcessJournalSource whole = holding(1, 9);
        refused("still holds the first movement", () -> begin(6, late, whole));
        refused("no member's money journal holds a record", () -> begin(6, source().newRecording(6)));
        final InProcessJournalSource noTime = source().publish(JournalRecords.record(8));
        refused("has a time yet", () -> begin(8, noTime));
        final InProcessJournalSource gone = holding(3, 9);
        final String endpoint = gone.endpoint();
        gone.close();
        sources.remove(gone);
        final JournalHeads.Unread silent = assertThrows(JournalHeads.Unread.class,
                () -> heads(List.of(late.endpoint(), endpoint)));
        assertTrue(silent.getMessage(), silent.getMessage().contains(endpoint));
        assertEquals("0/0/0/5/0:0:0", stored());
    }

    @Test
    public void onlyAnEmptyHistoryAndOnlyOnce() throws Exception {
        try (Connection db = DriverManager.getConnection(procs.jdbcUrl("core"), "core", "")) {
            CATALOG.bind(db);
        }
        final InProcessJournalSource whole = holding(1, 4);
        project(4, 4, whole);
        final InProcessJournalSource late = holding(3, 9);
        refused("this history is not empty", () -> begin(3, late));
        psql("DELETE FROM money_journal_leg; DELETE FROM money_journal; "
                + "UPDATE money_journal_pruned SET through_seq = 2, max_before_us = " + (T + 3));
        refused("this history is not empty", () -> begin(3, late)); // rows that retention deleted
        psql("TRUNCATE money_journal CASCADE");
        begin(3, late);
        refused("has a start already", () -> begin(3, late));
        psql("TRUNCATE money_journal CASCADE");
        assertEquals("an emptied history has no start any more", "0/0/0/5/0:0:0", stored());
    }

    @Test
    public void notWhileAProjectorWrites() throws Exception {
        final InProcessJournalSource late = holding(3, 9);
        try (InProcessProjector p = new InProcessProjector(procs, "core", endpoints(late)).start()) {
            InProcessProjector.await(() -> p.state.halted, 60_000, () -> p.state.render());
            assertThrows(PostgresMoneyJournalStore.AnotherWriter.class, () -> begin(3, late));
        }
        assertEquals(0, Integer.parseInt(procs.query("SELECT count(*) FROM money_history_start")));
    }

    @Test
    public void aLaterHoleStopsTheProjectorAsBefore() throws Exception {
        final InProcessJournalSource late = holding(5, 9);
        begin(5, late);
        project(9, 5, late);
        final InProcessJournalSource holed = holding(11, 14);
        try (InProcessProjector p = new InProcessProjector(procs, "core", endpoints(holed)).start()) {
            InProcessProjector.await(() -> p.state.halted, 60_000, () -> p.state.render());
            assertEquals(5, p.rows());
        }
        // and a hole right at the start, before anything is stored
        psql("TRUNCATE money_journal CASCADE");
        begin(5, late);
        try (InProcessProjector p = new InProcessProjector(procs, "core", endpoints(holding(6, 9))).start()) {
            InProcessProjector.await(() -> p.state.halted, 60_000, () -> p.state.render());
            assertEquals(0, p.rows());
        }
    }

    /**
     * Two overlapping recordings, the newer one cut and the older one not yet: what the older one still holds lies
     * below a hole, so the history cannot begin there.
     */
    @Test
    public void theHistoryBeginsAboveAHoleThatRetentionLeft() throws Exception {
        final InProcessJournalSource member = holding(1, 3_000);
        member.newRecording().publish(JournalRecords.range(2_000, 20_000));
        assertEquals("nothing cut: every record from the first one", 1, heads(endpoints(member)).get(0).firstSeq());
        member.purgeNewestSegments(1);
        final long first = heads(endpoints(member)).get(0).firstSeq();
        assertTrue("above the older recording's end: " + first, first > 3_000 && first < 20_000);
        refused("begins at journalSeq=" + first, () -> begin(1, member));
        begin(first, member);
        project(20_000, 20_000 - first + 1, member); // reads the older recording's 1..1999 on its way
    }

    /** The member went on from a later state than its older recording reached, as after a restore from another member. */
    @Test
    public void theHistoryBeginsAboveAHoleBetweenTwoRecordings() throws Exception {
        final InProcessJournalSource member = holding(1, 5);
        member.newRecording(9);
        final JournalHeads.Unread empty = assertThrows(JournalHeads.Unread.class, () -> heads(endpoints(member)));
        assertTrue(empty.getMessage(), empty.getMessage().contains("end at 5, and the recording from 9 on is still empty"));
        member.publish(JournalRecords.range(9, 12));
        assertEquals(List.of(new JournalHeads.Head(member.endpoint(), 9, T + 9)), heads(endpoints(member)));
        refused("begins at journalSeq=9", () -> begin(1, member));
        begin(9, member);
        project(12, 4, member);
    }

    @Test
    public void marketsWhoseRecordsAreLostAreNamed() throws Exception {
        final InProcessJournalSource late = source().publish(
                JournalRecords.ofMarket(JournalRecords.settle(3, 9, 1, 2, T + 3, 4_096 * 3), 6),
                JournalRecords.marketAdded(4, 7, 7, 0, 8, T + 4, 4_096 * 4));
        refused("market 7 is not the next one", () -> begin(3, List.of(new AddedMarket(7, 6, 0)), late));
        refused("cannot have the assets 8:0", () -> begin(3, List.of(new AddedMarket(6, 8, 0)), late));
        refused("cannot have the assets 6:6", () -> begin(3, List.of(new AddedMarket(6, 6, 6)), late));
        begin(3, List.of(new AddedMarket(6, 6, 0)), late);
        project(4, 2, late);
        assertEquals("6:6:0:true,7:7:0:false", procs.query("SELECT string_agg(market_id || ':' || base_asset_id || ':' "
                + "|| quote_asset_id || ':' || at_history_start, ',' ORDER BY market_id) FROM money_market_asset "
                + "WHERE market_id > 5"));
        try (Connection db = DriverManager.getConnection(procs.jdbcUrl("core"), "core", "")) {
            CATALOG.bind(db); // the next start, on the same settings
        }
    }

    @Test
    public void theStartCheckIsNotAnsweredFromBelowTheStart() throws Exception {
        final InProcessJournalSource late = holding(5, 9);
        begin(5, late);
        try (InProcessProjector p = new InProcessProjector(procs, "core", endpoints(late))) {
            assertArrayEquals("nothing stored yet", new long[] {PostgresMoneyJournalStore.CANNOT_TELL,
                    PostgresMoneyJournalStore.CANNOT_TELL}, p.store.highestBefore(new long[] {T + 5, T + 100}));
            p.start();
            InProcessProjector.await(() -> p.hasRows(5), 60_000, () -> p.state.render());
            assertArrayEquals(new long[] {PostgresMoneyJournalStore.CANNOT_TELL, 6, 9},
                    p.store.highestBefore(new long[] {T + 5, T + 7, T + 100}));
        }
    }

    // ---- accept-totals ----------------------------------------------------------------------------------------------

    private static byte[] deposit(final long seq, final int asset, final long amount) {
        return JournalRecords.deposit(seq, 11, asset, amount, amount, T + seq, 4_096 * seq, 0x5EEDL, seq);
    }

    private static byte[] withdraw(final long seq, final int asset, final long amount) {
        return JournalRecords.withdraw(seq, 11, asset, amount, amount, T + seq, 4_096 * seq, 0x5EEDL, seq);
    }

    private static Map<Integer, BigInteger> core(final long asset0, final long asset1) {
        final Map<Integer, BigInteger> out = new HashMap<>();
        for (int asset = 0; asset < 6; asset++) {
            out.put(asset, BigInteger.ZERO);
        }
        out.put(0, BigInteger.valueOf(asset0));
        out.put(1, BigInteger.valueOf(asset1));
        return out;
    }

    private String accept(final long seq, final Map<Integer, BigInteger> totals) throws Exception {
        try (Connection db = DriverManager.getConnection(procs.jdbcUrl("core"), "core", "")) {
            return MoneyHistoryStart.acceptTotals(db, InProcessJournalSource.GENESIS, seq, totals, "Core's totals approved");
        }
    }

    /** Per asset, the opening amount and every stored deposit less withdrawal: what a money check compares. */
    private String sums() throws Exception {
        return procs.query("SELECT string_agg(asset_id || '=' || amount, ',' ORDER BY asset_id) FROM (SELECT asset_id, "
                + "sum(amount) AS amount FROM (SELECT asset_id, amount FROM money_history_start_totals UNION ALL "
                + "SELECT asset_id, CASE movement_type WHEN 2 THEN amount ELSE -amount END FROM money_journal "
                + "WHERE movement_type IN (2, 3) UNION ALL SELECT asset_id, CASE movement_type WHEN 2 THEN amount ELSE "
                + "-amount END FROM money_journal_pruned_totals WHERE movement_type IN (2, 3)) a GROUP BY asset_id) s "
                + "WHERE asset_id < 2");
    }

    @Test
    public void theAcceptedTotalsMakeTheSumsWholeToTheLastUnit() throws Exception {
        // before the start the core held 1000 of asset 0 and 7 of asset 1; nobody can say how they came
        final InProcessJournalSource late = source().publish(deposit(6, 0, 50), withdraw(7, 0, 20), deposit(8, 1, 3));
        refused("begins at the first movement", () -> accept(6, core(1, 1)));
        begin(6, late);
        project(8, 3, late);
        refused("journalSeq=5 is not a stored movement", () -> accept(5, core(1_000, 7)));
        refused("journalSeq=9 is not a stored movement", () -> accept(9, core(1_030, 10)));
        refused("the core would have held -1 before", () -> accept(8, core(29, 10)));
        final Map<Integer, BigInteger> missing = core(1_030, 7);
        missing.remove(5);
        refused("no total for asset 5", () -> accept(7, missing));
        final Map<Integer, BigInteger> more = core(1_030, 7);
        more.put(6, BigInteger.ONE);
        refused("totals of 7 assets", () -> accept(7, more));

        final String answer = accept(7, core(1_030, 7)); // as of 7: the deposit of 8 is not in it
        assertTrue(answer, answer.contains("\"provenFromUs\":" + (T + 7)));
        assertTrue(answer, answer.contains("\"0\":\"1000\",\"1\":\"7\""));
        assertEquals("0=1030,1=10", sums());
        refused("accepted already", () -> accept(8, core(1_031, 10)));

        late.publish(deposit(9, 0, 1), withdraw(10, 1, 10));
        project(10, 5, late);
        assertEquals("one unit more is one unit more", "0=1031,1=0", sums());
        assertEquals("the part before the start stays unknown", "5",
                procs.query("SELECT totals_unknown_through FROM money_journal_pruned"));
    }

    // ---- the command ------------------------------------------------------------------------------------------------

    private static String run(final int exit, final String... args) {
        final ByteArrayOutputStream err = new ByteArrayOutputStream();
        assertEquals(exit, MoneyHistoryStart.run(args, new PrintStream(new ByteArrayOutputStream()), new PrintStream(err)));
        return err.toString();
    }

    @Test
    public void theCommandLineIsStrict() {
        final int usage = MoneyHistoryStart.EXIT_USAGE;
        run(usage);
        run(usage, "start");
        run(usage, "heads", "--first-seq", "5");
        assertTrue(run(usage, "begin", "--first-seq", "5").contains("--reason is required"));
        assertTrue(run(usage, "begin", "--first-seq", "5", "--reason", " ").contains("--reason is required"));
        assertTrue(run(usage, "begin", "--reason", "x").contains("--first-seq must be"));
        run(usage, "begin", "--first-seq", "5", "--first-seq", "6", "--reason", "x");
        run(usage, "begin", "--first-seq", "5", "--reason", "x", "--force", "yes");
        run(usage, "begin", "--first-seq", "5", "--reason", "x", "--added-markets", "6:1:0");
        run(usage, "accept-totals", "--seq", "5", "--reason", "x");
        run(usage, "accept-totals", "--seq", "5", "--reason", "x", "--totals", "0=1,0=2");
        run(usage, "accept-totals", "--seq", "5", "--reason", "x", "--totals", "0=-1");
    }
}
