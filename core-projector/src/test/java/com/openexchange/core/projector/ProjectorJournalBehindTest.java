// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import org.junit.After;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.junit.Assume.assumeTrue;

/**
 * Every member lost the end of its log (all servers without power at once) after the projector had stored it: the
 * database is ahead, and the next movements get numbers it already holds. Without a new movement no record says so.
 * Real archives, a real Postgres.
 */
public class ProjectorJournalBehindTest {

    private static final long CHECK_MS = 200;

    private final ProjectorProcesses procs = new ProjectorProcesses();
    private final PrintStream err = System.err;
    private final ByteArrayOutputStream lines = new ByteArrayOutputStream();

    @After
    public void cleanUp() throws Exception {
        System.setErr(err);
        procs.close();
    }

    private InProcessProjector projector(final long lastsMs, final String... endpoints) {
        final InProcessProjector p = new InProcessProjector(procs, "core", List.of(endpoints), true, true, lastsMs);
        p.agent.sourceCheckInterval(CHECK_MS);
        return p.start();
    }

    /** The database holds 1..10 of this genesis. */
    private void storeTen() throws Exception {
        assumeTrue("no PostgreSQL server binaries (set PROJECTOR_PG_BIN)", procs.pgBin() != null);
        procs.startPostgres();
        try (InProcessJournalSource member = new InProcessJournalSource(procs)) {
            member.newRecording().publish(JournalRecords.range(1, 10));
            try (InProcessProjector p = projector(60_000, member.endpoint())) {
                InProcessProjector.await(() -> p.hasRows(10), 60_000, p.state::render);
            }
        }
        System.setErr(new PrintStream(lines, true));
    }

    private static void assertNeverCaughtUp(final InProcessProjector p) {
        assertEquals(p.state.render(), ProjectorState.NOT_COMPARED, p.state.epochHighWater);
        final String metrics = new ProjectorMetricsServer(p.state).render();
        assertFalse(metrics, metrics.contains("projector_epoch_high_water"));
        assertFalse(p.state.render(), p.state.halted);
    }

    private String line() {
        for (final String line : lines.toString().split("\n")) {
            if (line.contains("MONEY JOURNAL BEHIND THE DATABASE")) {
                return line;
            }
        }
        return "";
    }

    @Test(timeout = 180_000)
    public void allMembersBelowTheHighWaterRaiseAnAlertThatEndsByItself() throws Exception {
        storeTen();
        try (InProcessJournalSource a = new InProcessJournalSource(procs);
             InProcessJournalSource b = new InProcessJournalSource(procs)) {
            a.newRecording().publish(JournalRecords.range(1, 7));
            b.newRecording().publish(JournalRecords.range(1, 4)).newRecording(5); // restarted, nothing new
            final long start = System.nanoTime();
            try (InProcessProjector p = projector(3_000, a.endpoint(), b.endpoint())) {
                while (p.state.journalBehindRecords == 0) {
                    assertNeverCaughtUp(p);
                    assertTrue("no alert: " + p.state.render(), System.nanoTime() - start < 60_000_000_000L);
                    Thread.sleep(20);
                }
                assertTrue("not before it lasted", System.nanoTime() - start >= 3_000_000_000L);
                assertEquals(3, p.state.journalBehindRecords);
                assertNeverCaughtUp(p);
                final String line = line();
                assertTrue(line, line.startsWith("[PROJECTOR] ERROR MONEY JOURNAL BEHIND THE DATABASE") && line.contains(
                        a.endpoint() + "=7") && line.contains(b.endpoint() + "=4") && line.contains("journalSeq=10"));
                final String metrics = new ProjectorMetricsServer(p.state).render();
                assertTrue(metrics, metrics.contains("\nprojector_journal_behind_records 3\n"));
                final long until = System.nanoTime() + 5_000_000_000L;
                while (System.nanoTime() < until) {
                    assertNeverCaughtUp(p);
                    assertEquals(3, p.state.journalBehindRecords);
                    Thread.sleep(20);
                }
                assertEquals("one line", lines.toString().indexOf("BEHIND THE DATABASE"),
                        lines.toString().lastIndexOf("BEHIND THE DATABASE"));

                b.publish(JournalRecords.range(5, 11)); // a member that was only late
                InProcessProjector.await(() -> p.state.journalBehindRecords == 0 && p.hasRows(11), 60_000, p.state::render);
                assertFalse(p.state.render(), p.state.halted);
            }
        }
    }

    @Test(timeout = 180_000)
    public void aMemberThatCatchesUpInTimeRaisesNothing() throws Exception {
        storeTen();
        try (InProcessJournalSource a = new InProcessJournalSource(procs)) {
            a.newRecording().publish(JournalRecords.range(1, 7));
            try (InProcessProjector p = projector(6_000, a.endpoint())) {
                InProcessProjector.await(() -> p.state.duplicateRecords == 7, 60_000, p.state::render);
                Thread.sleep(2_000);
                assertNeverCaughtUp(p);
                a.publish(JournalRecords.range(8, 10));
                InProcessProjector.await(() -> p.state.epochHighWater == 10, 60_000, p.state::render);
                Thread.sleep(6_000);
                assertEquals(0, p.state.journalBehindRecords);
                assertEquals("", line());
            }
        }
    }

    @Test(timeout = 180_000)
    public void oneMemberThatHoldsTheEndIsEnough() throws Exception {
        storeTen();
        try (InProcessJournalSource a = new InProcessJournalSource(procs);
             InProcessJournalSource b = new InProcessJournalSource(procs)) {
            a.newRecording().publish(JournalRecords.range(1, 7));
            b.newRecording().publish(JournalRecords.range(1, 10));
            try (InProcessProjector p = projector(2_000, a.endpoint(), b.endpoint())) {
                InProcessProjector.await(() -> p.state.epochHighWater == 10, 60_000, p.state::render);
                assertEquals(b.endpoint(), p.state.journalSource);
                Thread.sleep(3_000);
                assertEquals(0, p.state.journalBehindRecords);
                assertEquals("", line());
            }
        }
    }

    /** A member that cannot be asked is named: it may be the one that holds the records. */
    @Test(timeout = 180_000)
    public void aMemberThatIsAwayIsNamed() throws Exception {
        storeTen();
        try (InProcessJournalSource a = new InProcessJournalSource(procs)) {
            a.newRecording().publish(JournalRecords.range(1, 7));
            final String away = "localhost:" + ProjectorProcesses.freePort();
            try (InProcessProjector p = projector(2_000, away, a.endpoint())) {
                InProcessProjector.await(() -> p.state.journalBehindRecords == 3, 120_000, p.state::render);
                assertNeverCaughtUp(p);
                assertTrue(line(), line().contains("not read: [" + away + "]"));
            }
        }
    }

    /** A trade settled as {@code seq} after the restore; for 11 the one the database has, at another place of the log. */
    private static byte[] tradeAgain(final long seq) {
        return JournalRecords.settle(seq, 500 + seq, 1_000_000L, 2_000_000L * seq, 1_700_000_000_000L + seq,
                4_096L * seq + 64);
    }

    private void parksAtTheFirstNumberUsedAgain(final InProcessProjector p, final String before) throws Exception {
        InProcessProjector.await(() -> p.state.halted || p.hasRows(14), 60_000, p.state::render);
        Thread.sleep(500);
        assertEquals(p.state.render(), "PAYLOAD_CONFLICT", p.state.haltReason);
        assertEquals("parked at the first number used again", 1, p.state.payloadConflicts);
        assertTrue(lines.toString(), lines.toString().contains("journalSeq=11 "));
        assertEquals("no stored row changed and none was added", before, p.store.canonicalDump());
        assertEquals(12L, p.scalar("SELECT MAX(journal_seq) FROM money_journal"));
    }

    /**
     * The core came back with the state of record 10, the database holds 1..12, and trades the match engine sent again
     * were settled as 11..14 before anybody asked the database. Nothing above 12 is stored: every start of a source reads
     * the journal from its first record and compares. The first trade is the very one the database has as 11, so only its
     * place in the log differs.
     */
    @Test(timeout = 180_000)
    public void tradesSettledPastTheDatabasesEndAreNotStored() throws Exception {
        storeTen();
        try (InProcessJournalSource member = new InProcessJournalSource(procs)) {
            member.newRecording().publish(JournalRecords.range(1, 12));
            final String before;
            try (InProcessProjector p = projector(60_000, member.endpoint())) {
                InProcessProjector.await(() -> p.hasRows(12), 60_000, p.state::render);
                before = p.store.canonicalDump();
                // the projector runs on while the member restarts
                member.newRecording().publish(tradeAgain(11), tradeAgain(12), tradeAgain(13), tradeAgain(14));
                parksAtTheFirstNumberUsedAgain(p, before);
            }
            lines.reset();
            try (InProcessProjector p = projector(60_000, member.endpoint())) { // and one that starts afterwards
                parksAtTheFirstNumberUsedAgain(p, before);
            }
        }
    }
}
