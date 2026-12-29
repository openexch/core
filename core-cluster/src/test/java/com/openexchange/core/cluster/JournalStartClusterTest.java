// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.testkit.RecordedLog;
import com.openexchange.core.cluster.DroppedEntriesJournalsClusterTest.Journal;
import com.openexchange.core.cluster.MoneyJournalRestoreClusterTest.Read;
import com.openexchange.core.cluster.MoneyJournalRestoreClusterTest.Three;
import com.openexchange.core.cluster.MoneyJournalRestoreClusterTest.Wiring;
import com.openexchange.core.cluster.OrderJournalRestoreClusterTest.Orders;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.core.infrastructure.archive.JournalRecordings;
import com.openexchange.core.infrastructure.journal.MoneyJournalTail;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import io.aeron.archive.ManyRecordings;
import io.aeron.cluster.RecordingLog;
import org.agrona.CloseHelper;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.TreeMap;

import static com.openexchange.core.cluster.MoneyJournalRestoreClusterTest.awaitRecorded;
import static com.openexchange.core.cluster.MoneyJournalRestoreClusterTest.cutLog;
import static com.openexchange.core.cluster.MoneyJournalRestoreClusterTest.journalSeq;
import static com.openexchange.core.cluster.MoneyJournalRestoreClusterTest.logEnd;
import static com.openexchange.core.cluster.MoneyJournalRestoreClusterTest.records;
import static com.openexchange.core.cluster.MoneyJournalRestoreClusterTest.start;
import static com.openexchange.core.cluster.MoneyJournalRestoreClusterTest.tail;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * A member's start ends when its journals' new recordings are in the archive's catalog and the catalog is on the disk:
 * a real single-member core whose log lost its end, with the journal records of the lost entries beside it.
 */
public class JournalStartClusterTest {

    /** The log ends at {@code end}, the state there is {@code held}; the journal holds {@code lost} up to its last. */
    private record Lost(long held, long end, long logRecordingId, TreeMap<Long, List<Read>> lost) {
    }

    private static long logRecording(final ShadowClusterRig.Member m) {
        try (RecordingLog recordingLog = new RecordingLog(m.clusterDir(), false)) {
            return recordingLog.findLastTermRecordingId();
        }
    }

    /** The member is down after this. {@code image}: one of the lost entries' state is on its disk. */
    private static Lost loseTheEnd(final StubStory s, final Wiring w, final boolean image) throws Exception {
        start(s);
        final RecordedLog first = s.log();
        s.produce(first, first.positions()[first.positions().length - 1]);
        s.deposits(3);
        s.snapshot();
        final long held = journalSeq(s);
        final long end = logEnd(s);
        s.deposits(30);
        awaitRecorded(s);
        if (image) {
            final RecordedLog all = s.log();
            s.produce(all, all.positions()[all.positions().length - 1]);
        }
        final TreeMap<Long, List<Read>> lost = records(s);
        assertEquals(held + 30, (long) lost.lastKey());
        kill(s, w);
        cutLog(s.m, end);
        return new Lost(held, end, logRecording(s.m), lost);
    }

    private static void kill(final StubStory s, final Wiring w) {
        s.rig.forgetAll();
        w.stopWriter();
        s.kill();
    }

    /** The member never became ready until {@code done}; its log is what it was. */
    private static void stopsBefore(final StubStory s, final Lost l, final java.util.function.BooleanSupplier done) {
        s.rig.await(() -> {
            assertTrue("a member without its journal's recording is not ready", !ServiceProbe.ready(s.m.service));
            return done.getAsBoolean();
        }, 90_000, () -> "the start did not wait: halts " + s.m.halts + " " + s.rig.errTee.lines);
        assertEquals("its log did not grow", l.end(), s.rig.archive(s.m).getStopPosition(l.logRecordingId()));
    }

    /** A start with everything in place; then other entries take the lost ones' numbers, and a reader gets only them. */
    private static void goesOn(final StubStory s, final Wiring w, final Lost l) throws Exception {
        w.runs = true;
        w.catalogForce = null;
        s.restart();
        s.awaitReady();
        assertEquals(List.of(), w.refusals);
        assertEquals(List.of(), s.m.halts);
        assertEquals(l.held(), journalSeq(s));
        assertEquals(l.held(), ((MoneyJournalTail.Known) tail(s)).seq());
        assertEquals("this member writes one of the two journals", "0", startProven(s));
        othersTakeTheNumbers(s, l);
    }

    private static String startProven(final StubStory s) {
        return ServiceProbe.seriesValue(ServiceProbe.metrics(s.m.service), "core_journal_start_proven");
    }

    private static void othersTakeTheNumbers(final StubStory s, final Lost l) throws Exception {
        s.connect(false);
        s.rig.passStartCheck(s.m); // it came from its own disk, and no projector answers
        s.deposits(1);
        s.deposits(11); // another user for every number than in the lost entries
        awaitRecorded(s);
        final TreeMap<Long, List<Read>> now = records(s);
        assertEquals(l.held() + 12, journalSeq(s));
        assertEquals("no gap", journalSeq(s), (long) now.size());
        final List<Long> wrong = new ArrayList<>();
        now.forEach((seq, reads) -> {
            assertEquals("record " + seq + " once", 1, reads.size());
            if (seq > l.held() == reads.get(0).bytes().equals(l.lost().get(seq).get(0).bytes())) {
                wrong.add(seq);
            }
        });
        assertEquals("numbers with another content than the log's", List.of(), wrong);
    }

    /** Thirty seconds on the real clock: the member's Aeron client outlives them, and the next start is right. */
    @Test(timeout = 300_000)
    public void aMemberWhoseWriterOpensNothingStopsWithTheLogItHad() throws Exception {
        try (StubStory s = new StubStory(26100, "journal-start-no-writer", StubStory.shadow()); Wiring w = new Wiring(s)) {
            final Lost l = loseTheEnd(s, w, false);
            w.runs = false;
            final long from = System.nanoTime();
            s.restart();
            stopsBefore(s, l, () -> !s.m.halts.isEmpty());
            final long ms = (System.nanoTime() - from) / 1_000_000;
            assertTrue("after its limit: " + ms, ms >= 30_000);
            assertEquals("not the exit that is never restarted", List.of(), w.refusals);
            assertEquals("the member's Aeron client is alive at the end of the wait", List.of(true), w.clientOpen);
            final String line = StubStory.line(s.rig.errTee.lines, "FATAL JOURNAL START");
            assertNotNull(line);
            assertTrue(line, line.contains("the money journal (its writer has not tried to open one) within 30000 ms")
                    && line.contains(" bytes free") && line.contains(s.m.archiveDir().getPath()));
            kill(s, w);
            goesOn(s, w, l);
        }
    }

    @Test(timeout = 300_000)
    public void aKillBeforeTheRecordingIsListedChangesNothing() throws Exception {
        try (StubStory s = new StubStory(26200, "journal-start-killed", StubStory.shadow()); Wiring w = new Wiring(s)) {
            final Lost l = loseTheEnd(s, w, false);
            for (int i = 0; i < 2; i++) {
                w.runs = false;
                s.restart();
                stopsBefore(s, l, () -> ServiceProbe.awaitingJournals(s.m.service));
                kill(s, w);
            }
            goesOn(s, w, l);
        }
    }

    /**
     * The order journal alone has no writer, the money journal's opened its recording. A member that goes on from there
     * gives the lost entries' numbers to other orders, up to an image; the next start takes that image over the old
     * recording, and a reader gets the lost entries' records under the new numbers.
     */
    @Test(timeout = 300_000)
    public void theOrderJournalsRecordingIsWaitedForToo() throws Exception {
        try (StubStory s = new StubStory(27000, "journal-start-orders", StubStory.shadow());
             Wiring w = new Wiring(s, true)) {
            start(s);
            final List<String> proven = new ArrayList<>(); // judged after the journal's content
            proven.add(startProven(s));
            final Orders orders = new Orders(s);
            orders.open();
            orders.place(5);
            final RecordedLog first = s.log();
            s.produce(first, first.positions()[first.positions().length - 1]);
            orders.place(2);
            s.snapshot();
            final long held = Journal.ORDER.seq(s);
            final long end = logEnd(s);
            orders.place(20);
            Journal.ORDER.awaitRecorded(s, -1);
            awaitRecorded(s);
            final TreeMap<Long, List<String>> lost = Journal.ORDER.read(s);
            assertEquals(Journal.ORDER.seq(s), (long) lost.lastKey());
            final long newest = Journal.ORDER.newestRecording(s);
            kill(s, w);
            cutLog(s.m, end);
            final long logRecordingId = logRecording(s.m);

            w.ordersRun = false;
            s.restart();
            s.rig.await(() -> ServiceProbe.awaitingJournals(s.m.service) || ServiceProbe.ready(s.m.service), 90_000,
                    () -> "neither a wait nor a start: halts " + s.m.halts + " " + s.rig.errTee.lines);
            boolean waits = true;
            for (int i = 0; i < 20; i++) {
                s.rig.pumpMs(100);
                waits &= ServiceProbe.awaitingJournals(s.m.service) && !ServiceProbe.ready(s.m.service);
            }
            proven.add(startProven(s));
            if (waits) {
                assertEquals("its log did not grow", end, s.rig.archive(s.m).getStopPosition(logRecordingId));
            } else {
                s.awaitReady();
                s.connect(false);
                orders.connect();
                orders.place(5);
                awaitRecorded(s);
                final RecordedLog log = s.log();
                s.produce(log, log.positions()[log.positions().length - 1]);
            }
            kill(s, w);

            w.ordersRun = true;
            s.restart();
            s.awaitReady();
            assertEquals(List.of(), w.refusals);
            assertEquals(List.of(), s.m.halts);
            proven.add(startProven(s));
            s.connect(false);
            orders.connect();
            orders.place(3);
            Journal.ORDER.awaitRecorded(s, newest);
            final long last = Journal.ORDER.seq(s);
            assertTrue("numbers of the lost entries: " + held + " < " + last + " <= " + lost.lastKey(), held < last
                    && last <= lost.lastKey());
            final TreeMap<Long, List<String>> now = Journal.ORDER.read(s);
            final List<Long> wrong = new ArrayList<>();
            now.forEach((seq, copies) -> {
                assertEquals("record " + seq + " once", 1, copies.size());
                if (seq > held && bytes(copies).equals(bytes(lost.get(seq)))) {
                    wrong.add(seq);
                }
            });
            System.out.println("[lost orders] state at the log's end " + held + ", lost up to " + lost.lastKey() + ", now "
                    + last + ", waited " + waits + ", " + s.pathLine());
            assertEquals("numbers a reader gets with the lost entries' records", List.of(), wrong);
            assertTrue("the start waited for the order journal", waits);
            assertEquals("no gap", last, (long) now.size());
            assertEquals("a usual start, one that waits for the order journal, a usual one", List.of("1", "0", "1"), proven);

            final int recordings = moneyRecordings(s);
            CloseHelper.close(w.writer);
            w.openWriter(s.m);
            s.rig.await(() -> moneyRecordings(s) == recordings + 1, 30_000, () -> "the writer opened no other recording");
            assertEquals("it is about the start", "1", startProven(s));
        }
    }

    private static String bytes(final List<String> copies) {
        return copies.get(0).substring(copies.get(0).indexOf(':') + 1);
    }

    private static int moneyRecordings(final StubStory s) {
        return JournalRecordings.list(s.rig.archive(s.m), "aeron:ipc", InfrastructureConstants.MONEY_JOURNAL_STREAM_ID)
                .size();
    }

    /** The recording is listed and empty, its catalog entry is not on the disk for sure: the member stops there. */
    @Test(timeout = 300_000)
    public void aCatalogThatCannotBeBroughtToTheDiskStopsTheMember() throws Exception {
        try (StubStory s = new StubStory(26300, "journal-start-force", StubStory.shadow()); Wiring w = new Wiring(s)) {
            final Lost l = loseTheEnd(s, w, false);
            w.catalogForce = () -> {
                throw new IOException("Input/output error");
            };
            s.restart();
            stopsBefore(s, l, () -> !s.m.halts.isEmpty());
            assertEquals(List.of(), w.refusals);
            assertNotNull(StubStory.line(s.rig.errTee.lines, "could not be brought to the disk: java.io.IOException:"
                    + " Input/output error"));
            assertEquals("the empty recording counts already", l.held(), ((MoneyJournalTail.Known) tail(s)).seq());
            kill(s, w);
            goesOn(s, w, l);
        }
    }

    /** Killed right after the start, again and again: one recording for each start, and none of them hides a record. */
    @Test(timeout = 300_000)
    public void repeatedStartsAddOneRecordingEach() throws Exception {
        try (StubStory s = new StubStory(26400, "journal-start-repeated", StubStory.shadow()); Wiring w = new Wiring(s)) {
            final Lost l = loseTheEnd(s, w, false);
            int before = -1;
            for (int i = 0; i < 3; i++) {
                s.restart();
                s.awaitReady();
                assertEquals(l.held(), ((MoneyJournalTail.Known) tail(s)).seq());
                final int now = moneyRecordings(s);
                assertTrue("recordings: " + before + ", " + now, before < 0 || now == before + 1);
                before = now;
                kill(s, w);
            }
            goesOn(s, w, l);
        }
    }

    /** The disk holds an image above the log: a start that ends in the wait leaves the next one the same question. */
    @Test(timeout = 300_000)
    public void anImageAboveTheLogIsAskedAboutAgainAfterAKill() throws Exception {
        try (StubStory s = new StubStory(26500, "journal-start-image", StubStory.shadow()); Wiring w = new Wiring(s)) {
            final Lost l = loseTheEnd(s, w, true);
            w.runs = false;
            s.restart();
            stopsBefore(s, l, () -> ServiceProbe.awaitingJournals(s.m.service));
            assertTrue(s.pathLine(), s.pathLine().contains("path=TAIL"));
            kill(s, w);
            goesOn(s, w, l);
            assertTrue(s.pathLine(), s.pathLine().contains("path=TAIL"));
            assertEquals(1, s.counter("core_skip_refused_by_journals_total"));
        }
    }

    /**
     * What the wait rests on: as long as it lasts, nothing in this member can make its log grow, bring an image from
     * elsewhere or cut a recording. Whoever moves one of them before the wait has to bring another reason why a member
     * that ends here finds its disk as it was.
     */
    @Test(timeout = 300_000)
    public void nothingThatMovesTheLogOrBringsAnImageRunsBeforeTheWaitIsOver() throws Exception {
        try (StubStory s = new StubStory(26600, "journal-start-order", StubStory.shadow()); Wiring w = new Wiring(s)) {
            final Lost l = loseTheEnd(s, w, false);
            w.runs = false;
            s.restart();
            stopsBefore(s, l, () -> ServiceProbe.awaitingJournals(s.m.service));
            for (int i = 0; i < 20; i++) {
                assertEquals("runs before the journals' recordings are listed", Set.of(), ServiceProbe.movers(s.m.service));
                s.rig.pumpMs(100);
            }
            assertTrue("it still waits", ServiceProbe.awaitingJournals(s.m.service));
            stopsBefore(s, l, () -> true);
            w.openWriter(s.m);
            s.awaitReady();
            assertTrue("they do run afterwards: " + ServiceProbe.movers(s.m.service), ServiceProbe.movers(s.m.service)
                    .containsAll(Set.of("logPruner", "shadowHousekeeping", "journalRetention")));
            assertEquals(l.held(), journalSeq(s));
            othersTakeTheNumbers(s, l);
        }
    }

    /** One of three lost its log's end and the leader sends the same entries again: written again, read once. */
    @Test(timeout = 400_000)
    public void theSameEntriesFromTheLeaderAreReadOnce() throws Exception {
        try (Three c = new Three(26700, true, false)) {
            c.deposits(15);
            final long all = c.allRecorded();
            final ShadowClusterRig.Member m = c.rig.followerOtherThan(c.rig.awaitLeader(null), null);
            final TreeMap<Long, List<Read>> before = records(c.rig, m);
            c.rig.forgetAll();
            CloseHelper.quietClose(c.writers[m.id]);
            c.rig.kill(m);
            cutLog(m, MoneyJournalRestoreClusterTest.newestSnapshot(m));
            c.rig.restart(m);
            c.rig.awaitReady(m, 120_000);
            assertEquals(all, c.allRecorded());
            assertEquals(List.of(), c.refusals.get(m.id));
            final TreeMap<Long, List<Read>> after = records(c.rig, m);
            assertEquals(before.keySet(), after.keySet());
            int again = 0;
            for (final long seq : after.keySet()) {
                assertEquals("record " + seq + " once", 1, after.get(seq).size());
                assertEquals("record " + seq, before.get(seq).get(0).bytes(), after.get(seq).get(0).bytes());
                again += after.get(seq).get(0).recordingId() == before.get(seq).get(0).recordingId() ? 0 : 1;
            }
            assertEquals("written again", 15, again);
        }
    }

    /** Dropped entries that are still in the log's recording: up to the finding's base it is the cluster's log. */
    @Test(timeout = 300_000)
    public void anOpenFindingOfDroppedEntriesLowersTheLogsEnd() throws Exception {
        try (StubStory s = new StubStory(26800, "journal-start-finding", StubStory.off()); Wiring w = new Wiring(s)) {
            start(s);
            final long base = logEnd(s);
            final long held = journalSeq(s);
            s.deposits(10);
            awaitRecorded(s);
            final long state = logEnd(s);
            final File dir = Files.createTempDirectory("finding").toFile();
            Files.copy(new File(s.m.clusterDir(), RecordingLog.RECORDING_LOG_FILE_NAME).toPath(),
                    new File(dir, RecordingLog.RECORDING_LOG_FILE_NAME).toPath());
            final java.util.function.Supplier<String> refusal = () -> ServiceProbe.beyondLog(s.rig.archive(s.m), dir, state,
                    held + 10, ShadowClusterRig.GENESIS);
            assertNull("the log reaches the state", refusal.get());
            final File mark = new File(dir, "dropped-entries.mark");
            Files.writeString(mark.toPath(), "dropped/1 term=0 applied=" + state + " later_term=1 base=" + base + "\n");
            final String line = refusal.get();
            assertNotNull("the entries from " + base + " to " + state + " are not in the cluster's log", line);
            assertTrue(line, line.contains("ends at " + base + ",")
                    && line.contains("money journal's records " + (held + 1) + " to " + (held + 10)));
            Files.writeString(mark.toPath(), "ready/1\n", java.nio.file.StandardOpenOption.APPEND);
            assertNull("the finding is over", refusal.get());
        }
    }

    /** What every start pays: printed, and far from the limit. */
    @Test(timeout = 300_000)
    public void theUsualWaitIsShort() throws Exception {
        try (StubStory s = new StubStory(26900, "journal-start-usual", StubStory.off()); Wiring w = new Wiring(s)) {
            start(s);
            s.snapshot();
            awaitRecorded(s);
            for (final int recordings : new int[] {0, 0, 20_000, 0}) {
                kill(s, w);
                if (recordings > 0) {
                    ManyRecordings.add(s.m.archiveDir(), recordings, StubStory.SEGMENT, 9_999);
                }
                s.restart();
                s.awaitReady();
                final String line = StubStory.line(s.rig.tee.lines, "[JOURNAL-START]");
                assertNotNull(line);
                System.out.println("[usual wait] " + recordings + " more recordings, catalog of "
                        + new File(s.m.archiveDir(), "archive.catalog").length() + " bytes: " + line);
                final long us = Long.parseLong(line.replaceAll(".*on the disk after ([0-9]+) us.*", "$1"));
                assertTrue(line, us < 10_000_000);
            }
        }
    }
}
