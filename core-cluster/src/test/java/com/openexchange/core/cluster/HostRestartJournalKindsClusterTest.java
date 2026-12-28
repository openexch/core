// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ShadowRestoreExternalDriverProcessTest.Node;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.core.infrastructure.archive.JournalRecordings;
import io.aeron.archive.CatalogView;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.HashMap;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The journal recordings of a core member's archive after a host restart at file sync level 0: the money journal
 * (stream 4101, kind {@code money_journal}) and the order journal (stream 4102, kind {@code order_journal}).
 *
 * <p>The common power loss takes the last page of a journal and leaves the log whole. The member cuts the torn record,
 * replays its log from the state it restores and records what was lost again, with the same numbers and bytes: it starts
 * by itself. {@code JournalCut} says why that holds and when it does not.</p>
 *
 * <p>Refused with exit 78, no file changed: a page lost in the middle of a journal, a journal left below the snapshot, a
 * log left below it. Control: the same host restart with everything intact boots, verifies and rejoins.</p>
 */
public class HostRestartJournalKindsClusterTest {

    /**
     * Member 2's archive holds the journals of what the member applied. Their writers run on threads of their own, so
     * a member that applied the whole log can still have an order journal recording without a segment file: every order
     * event is recorded, and each journal's newest segment has a page to lose.
     */
    private static void awaitJournalsRecorded(final ArchiveRestartRig rig) throws Exception {
        ArchiveRestartRig.await(() -> {
            final String metrics = rig.victimMetrics();
            final Long seq = ArchiveFiles.series(metrics, "core_order_journal_seq");
            return seq != null && seq > 0
                    && seq.equals(ArchiveFiles.series(metrics, "core_order_journal_recorded_seq"));
        }, 60_000, "member 2's archive to record every order event");
        for (final int streamId : new int[] {InfrastructureConstants.ORDER_JOURNAL_STREAM_ID,
            InfrastructureConstants.MONEY_JOURNAL_STREAM_ID}) {
            ArchiveRestartRig.await(() -> {
                final long recording = newestRecordingOrNone(rig.archiveDir(), streamId);
                final TreeMap<Long, File> segs = ArchiveFiles.segments(rig.archiveDir(), recording);
                return !segs.isEmpty() && pageToLose(segs.lastEntry().getValue()) > 0;
            }, 60_000, "member 2's journal on stream " + streamId + " to hold a page before its last one");
        }
    }

    /** The page before the last one that holds data in {@code segment}; not above 0 when there is none. */
    private static int pageToLose(final File segment) {
        try {
            return (ArchiveFiles.endOfData(Files.readAllBytes(segment.toPath())) / ArchiveFiles.PAGE - 1)
                    * ArchiveFiles.PAGE;
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** The newest recording of {@code streamId} in the archive. */
    private static long newestRecording(final File archiveDir, final int streamId) {
        final long newest = newestRecordingOrNone(archiveDir, streamId);
        assertTrue("a recording of stream " + streamId + " in " + archiveDir, newest >= 0);
        return newest;
    }

    private static long newestRecordingOrNone(final File archiveDir, final int streamId) {
        final long[] newest = {-1};
        CatalogView.listRecordings(archiveDir, (controlSessionId, correlationId, recordingId, startTimestamp,
                stopTimestamp, startPosition, stopPosition, initialTermId, segmentFileLength, termBufferLength,
                mtuLength, sessionId, stream, strippedChannel, originalChannel, sourceIdentity) -> {
            if (stream == streamId) {
                newest[0] = Math.max(newest[0], recordingId);
            }
        });
        return newest[0];
    }

    /** A lost page in the journal's newest segment, data after it; returns {segment, page, saved bytes}. */
    private static Object[] losePage(final File archiveDir, final long recordingId) throws Exception {
        final TreeMap<Long, File> segs = ArchiveFiles.segments(archiveDir, recordingId);
        final File segment = segs.lastEntry().getValue();
        final int page = pageToLose(segment);
        assertTrue("journal recording " + recordingId + " has a page before its last one: " + page, page > 0);
        final byte[] saved = ArchiveFiles.bytes(segment, page, page + ArchiveFiles.PAGE);
        ArchiveFiles.zero(segment, page, page + ArchiveFiles.PAGE);
        return new Object[]{segment, page, saved};
    }

    private static void assertCutRefused(final ArchiveRestartRig rig, final int streamId, final String kind)
            throws Exception {
        final long recording = newestRecording(rig.archiveDir(), streamId);
        final Object[] lost = losePage(rig.archiveDir(), recording);
        final Map<String, String> before = ArchiveFiles.digests(rig.archiveDir());
        rig.launchVictim();
        final int exit = rig.awaitVictimExit(90_000);
        final String log = rig.victim().log();
        assertEquals(kind + ": a cut of the journal is refused: " + log, 78, exit);
        assertEquals(kind + ": reason", "HOST_RESTART_CUT_UNSUPPORTED_KIND",
                ArchiveFiles.token(log, "[ARCHIVE-TAIL] REFUSED", "reason"));
        assertEquals(kind, ArchiveFiles.token(log, "[ARCHIVE-TAIL] REFUSED", "kind"));
        assertEquals(Long.toString(recording), ArchiveFiles.token(log, "[ARCHIVE-TAIL] REFUSED", "recording"));
        assertEquals("core", ArchiveFiles.token(log, "[ARCHIVE-TAIL] REFUSED", "archive"));
        final String why = ArchiveRestartRig.lineWith(log, "[JOURNAL-CUT] REFUSED journal=");
        assertTrue(why, why.contains("not at the journal's end"));
        assertEquals(kind + ": the archive is unchanged", before, ArchiveFiles.digests(rig.archiveDir()));
        assertFalse(kind + ": no loss flag",
                Files.exists(rig.archiveDir().toPath().resolve("oe-host-restart-loss.pending")));
        ArchiveFiles.write((File)lost[0], (int)lost[1], (byte[])lost[2]); // the page back
    }

    // ------------------------------------------------------------------ the end of a journal is lost, the log is whole

    private static final int[] BOTH = {InfrastructureConstants.ORDER_JOURNAL_STREAM_ID,
        InfrastructureConstants.MONEY_JOURNAL_STREAM_ID};

    private static String name(final int streamId) {
        return streamId == InfrastructureConstants.MONEY_JOURNAL_STREAM_ID ? "money" : "order";
    }

    private static File newestSegment(final Node n, final int streamId) {
        final File dir = ArchiveFiles.archiveDir(ArchiveRestartRig.state(n));
        final TreeMap<Long, File> segments = ArchiveFiles.segments(dir, newestRecording(dir, streamId));
        return segments.isEmpty() ? null : segments.lastEntry().getValue();
    }

    /** The journals' number behind the frame header and the message header. */
    private static long seqAt(final byte[] segment, final int frame) {
        return ByteBuffer.wrap(segment).order(ByteOrder.LITTLE_ENDIAN).getLong(frame + 32 + 8);
    }

    private static long lastSeq(final File segment) {
        try {
            final byte[] bytes = Files.readAllBytes(segment.toPath());
            final var frames = ArchiveFiles.walk(bytes);
            return frames.isEmpty() ? 0 : seqAt(bytes, frames.get(frames.size() - 1).offset());
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * The money journal goes on after one user has a balance: his opening record is shorter than a deposit's, whose 128
     * bytes would otherwise never lie across a page.
     */
    private static void armJournal(final ArchiveRestartRig rig) throws Exception {
        rig.load(1);
        rig.clients.armJournal();
        for (final Node n : rig.nodes) {
            ArchiveRestartRig.await(() -> Long.valueOf(1).equals(ArchiveFiles.series(rig.metrics(n),
                    "core_money_journal_enabled")), 60_000, "member " + n.nodeId + " to write its money journal");
        }
    }

    /** Both journals of each of {@code nodes} hold every record, and the last page of each holds the rest of a record. */
    private static void untilEveryLastPageBeginsInsideARecord(final ArchiveRestartRig rig, final List<Node> nodes)
            throws Exception {
        for (int i = 0; i < 200; i++) { // a page stays the last one for several rounds
            rig.awaitVictimCaughtUp();
            final Map<Integer, Boolean> torn = new TreeMap<>();
            for (final int stream : BOTH) {
                torn.put(stream, true);
                for (final Node n : nodes) {
                    awaitRecorded(rig, n);
                    torn.merge(stream, tornByItsLastPage(newestSegment(n, stream)), Boolean::logicalAnd);
                }
            }
            if (!torn.containsValue(false)) {
                return;
            }
            if (!torn.get(InfrastructureConstants.MONEY_JOURNAL_STREAM_ID)) {
                rig.load(10);
            }
            if (!torn.get(InfrastructureConstants.ORDER_JOURNAL_STREAM_ID)) {
                rig.orders(5);
            }
        }
        throw new AssertionError("no last page of both journals ever began inside a record");
    }

    /**
     * Without its last page {@code segment} ends in a torn record. A record whose bytes in that page are all zero is
     * whole without it, and then there is nothing to cut.
     */
    private static boolean tornByItsLastPage(final File segment) throws IOException {
        final byte[] all = Files.readAllBytes(segment.toPath());
        final int page = lastPage(segment);
        for (final var frame : ArchiveFiles.walk(all)) {
            if (page > 0 && frame.offset() < page && frame.offset() + frame.length() > page) {
                for (int at = page; at < frame.offset() + frame.length(); at++) {
                    if (all[at] != 0) {
                        return true;
                    }
                }
            }
        }
        return false;
    }

    private static void awaitRecorded(final ArchiveRestartRig rig, final Node n) throws Exception {
        for (final int stream : BOTH) {
            ArchiveRestartRig.await(() -> {
                final Long seq = ArchiveFiles.series(rig.metrics(n), stream
                        == InfrastructureConstants.MONEY_JOURNAL_STREAM_ID ? "core_journal_seq" : "core_order_journal_seq");
                final File segment = newestSegment(n, stream);
                return seq != null && seq > 0 && segment != null && lastSeq(segment) == seq;
            }, 60_000, "member " + n.nodeId + " to record its " + name(stream) + " journal");
        }
    }

    private static int lastPage(final File segment) throws IOException {
        return (ArchiveFiles.endOfData(Files.readAllBytes(segment.toPath())) - 1) / ArchiveFiles.PAGE * ArchiveFiles.PAGE;
    }

    /** What a reader of this running member gets: number to bytes, each number from the one recording that holds it. */
    private static TreeMap<Long, String> records(final Node n, final int streamId) throws Exception {
        final JournalRecordings.Chain chain = JournalRecordings.readable(
                JournalRecordings.list(n.archive(), "aeron:ipc", streamId),
                streamId == InfrastructureConstants.MONEY_JOURNAL_STREAM_ID ? JournalRecordings.MONEY
                        : JournalRecordings.ORDER);
        assertEquals(null, chain.refused());
        final TreeMap<Long, String> records = new TreeMap<>();
        for (final JournalRecordings.Part part : chain.parts()) {
            for (final File segment : ArchiveFiles.segments(ArchiveFiles.archiveDir(ArchiveRestartRig.state(n)),
                    part.recording().recordingId()).values()) {
                final byte[] bytes = Files.readAllBytes(segment.toPath());
                for (final var frame : ArchiveFiles.walk(bytes)) {
                    if (frame.type() == 1 && seqAt(bytes, frame.offset()) < part.endSeq()) {
                        assertEquals("a number is read once", null, records.put(seqAt(bytes, frame.offset()),
                                HexFormat.of().formatHex(bytes, frame.offset() + 32, frame.offset() + frame.length())));
                    }
                }
            }
        }
        return records;
    }

    /**
     * What {@code n}'s journal on {@code streamId} loses: its last page. Returns the bytes left of the torn record, up to
     * the last one that is not zero: nothing tells the zeros behind it from the lost page.
     */
    private static byte[] loseTheLastPage(final Node n, final int streamId) throws Exception {
        final File segment = newestSegment(n, streamId);
        final byte[] all = Files.readAllBytes(segment.toPath());
        final int page = lastPage(segment);
        int torn = 0;
        for (final var frame : ArchiveFiles.walk(all)) {
            torn = frame.offset() < page ? frame.offset() : torn;
        }
        ArchiveFiles.zero(segment, page, ArchiveFiles.endOfData(all));
        System.out.println("[journal end] member " + n.nodeId + " " + name(streamId) + " journal left at "
                + (seqAt(all, torn) - 1) + " of " + lastSeq(all));
        int end = page;
        while (all[end - 1] == 0) {
            end--;
        }
        return Arrays.copyOfRange(all, torn, end);
    }

    private static long lastSeq(final byte[] segment) {
        final var frames = ArchiveFiles.walk(segment);
        return seqAt(segment, frames.get(frames.size() - 1).offset());
    }

    /** {@code n} runs again: it cut these journals, kept the bytes, and a reader finds every record as it was. */
    private static void assertWrittenAgain(final ArchiveRestartRig rig, final Node n, final Map<Integer, byte[]> removed,
                                           final Map<Integer, TreeMap<Long, String>> before) throws Exception {
        final String log = n.log();
        final String metrics = rig.metrics(n);
        final Path dir = ArchiveFiles.archiveDir(ArchiveRestartRig.state(n)).toPath().resolve("oe-journal-cut");
        assertFalse(log, log.contains("FATAL") || log.contains("REFUSED"));
        for (final int stream : BOTH) {
            final byte[] bytes = removed.get(stream);
            final String cut = "core_journal_cuts_total{journal=\"" + name(stream) + "\"}";
            assertEquals(cut, Long.valueOf(bytes == null ? 0 : 1), ArchiveFiles.series(metrics, cut));
            if (bytes != null) {
                final String line = ArchiveRestartRig.lineWith(log, "[JOURNAL-CUT] CUT journal=" + name(stream));
                assertTrue(line, line.contains("ERROR") && line.contains(" bytes=" + bytes.length + " "));
                assertArrayEquals("the bytes are kept", bytes, Files.readAllBytes(Path.of(
                        ArchiveFiles.token(line, "[JOURNAL-CUT] CUT", "copy").replaceAll(":$", ""))));
            }
            assertFalse("compared", Files.exists(dir.resolve(name(stream) + ".cut")));
        }
        awaitRecorded(rig, n);
        for (final int stream : BOTH) {
            final TreeMap<Long, String> now = records(n, stream);
            assertEquals("no number is missing", now.lastKey() - now.firstKey() + 1, now.size());
            for (final var record : before.get(stream).entrySet()) {
                assertEquals("member " + n.nodeId + " " + name(stream) + " record " + record.getKey(), record.getValue(),
                        now.get(record.getKey()));
            }
        }
    }

    private static Map<Integer, TreeMap<Long, String>> read(final Node n) throws Exception {
        final Map<Integer, TreeMap<Long, String>> records = new TreeMap<>();
        for (final int stream : BOTH) {
            records.put(stream, records(n, stream));
        }
        return records;
    }

    private static void assertSameJournals(final ArchiveRestartRig rig) throws Exception {
        rig.awaitVictimCaughtUp();
        for (final Node n : rig.nodes) {
            awaitRecorded(rig, n);
        }
        final var first = read(rig.nodes.get(0));
        for (final Node n : rig.nodes) {
            final var other = read(n);
            for (final int stream : BOTH) {
                final TreeMap<Long, String> x = first.get(stream);
                final TreeMap<Long, String> y = other.get(stream);
                final long from = Math.max(x.firstKey(), y.firstKey());
                assertEquals("members 0 and " + n.nodeId + ": " + name(stream), x.tailMap(from), y.tailMap(from));
            }
        }
    }

    /** One member lost the last page of a journal: of the order journal, of the money journal, of both. */
    @Test(timeout = 1_200_000)
    public void aMemberWhoseJournalLostItsLastPageStartsByItself() throws Exception {
        for (final int[] lost : new int[][] {{BOTH[0]}, {BOTH[1]}, BOTH}) {
            aMemberLost(lost);
        }
    }

    private static void aMemberLost(final int[] lost) throws Exception {
        try (ArchiveRestartRig rig = new ArchiveRestartRig("host-restart-journal-end-", 24_900, true)) {
            rig.env.put("SNAPSHOT_MODE", "off");
            rig.start();
            armJournal(rig);
            rig.load(100);
            rig.orders(20);
            rig.awaitVictimCaughtUp();
            rig.snapshot();
            rig.load(500);
            rig.orders(100);
            untilEveryLastPageBeginsInsideARecord(rig, List.of(rig.victim()));
            final var before = read(rig.victim());
            rig.killVictim();
            final Map<Integer, byte[]> removed = new TreeMap<>();
            for (final int stream : lost) {
                removed.put(stream, loseTheLastPage(rig.victim(), stream));
            }
            ArchiveFiles.rewriteBootId(rig.archiveDir());
            if (lost.length == 2) { // killed between the cut and the comparison: the next start compares
                rig.launchVictim();
                final long deadline = System.nanoTime() + 60_000_000_000L;
                while (!rig.victim().log().contains("[JOURNAL-CUT] CUT journal=order")) {
                    assertTrue(rig.victim().log(), System.nanoTime() < deadline);
                    Thread.sleep(1);
                }
                rig.killVictim();
                assertTrue("killed before the comparison", Files.exists(rig.archiveDir().toPath()
                        .resolve("oe-journal-cut/money.cut")));
            }
            rig.restartVictimAndAwaitReady();
            rig.reconnect();
            assertWrittenAgain(rig, rig.victim(), removed, before);
            rig.load(20);
            rig.orders(5);
            rig.assertEqualState();
            assertSameJournals(rig);
        }
    }

    /** One power loss for all members: each lost the last page of both journals. */
    private static void allMembersStartByThemselves(final int port, final String snapshotMode) throws Exception {
        try (ArchiveRestartRig rig = new ArchiveRestartRig("journal-ends-" + snapshotMode + "-", port, true)) {
            rig.env.put("SNAPSHOT_MODE", snapshotMode);
            rig.start();
            armJournal(rig);
            rig.load(100);
            rig.orders(20);
            rig.awaitVictimCaughtUp();
            rig.snapshot();
            rig.load(500);
            rig.orders(100);
            untilEveryLastPageBeginsInsideARecord(rig, rig.nodes);
            final var before = read(rig.nodes.get(0));
            final long corr = rig.clients.corr;
            rig.clients.close();
            rig.clients = null;
            rig.kill(rig.nodes.toArray(new Node[0]));
            final Map<Node, Map<Integer, byte[]>> removed = new HashMap<>();
            for (final Node n : rig.nodes) {
                removed.put(n, new TreeMap<>());
                for (final int stream : BOTH) {
                    removed.get(n).put(stream, loseTheLastPage(n, stream));
                }
                ArchiveFiles.rewriteBootId(ArchiveFiles.archiveDir(ArchiveRestartRig.state(n)));
            }
            for (final Node n : rig.nodes) {
                rig.launch(n);
            }
            for (final Node n : rig.nodes) {
                n.awaitReady(180_000);
            }
            rig.reconnect();
            rig.clients.corr = corr;
            for (final Node n : rig.nodes) {
                assertWrittenAgain(rig, n, removed.get(n), before);
            }
            rig.load(50);
            if ("off".equals(snapshotMode)) {
                rig.assertEqualState();
            }
            assertSameJournals(rig);
        }
    }

    @Test(timeout = 900_000)
    public void allMembersStartByThemselvesWithFullImages() throws Exception {
        allMembersStartByThemselves(25_800, "off");
    }

    /** No shadow is on the disk: each member replays its whole log. */
    @Test(timeout = 900_000)
    public void allMembersStartByThemselvesInShadowMode() throws Exception {
        allMembersStartByThemselves(26_200, "shadow");
    }

    /**
     * The replay writes what is above the snapshot. A journal left below it, or a log that ends below it, is not cut: the
     * member stops, and no file in its archive changed.
     */
    @Test(timeout = 1_200_000)
    public void aJournalOrALogLeftBelowTheSnapshotRefusesTheCut() throws Exception {
        try (ArchiveRestartRig rig = new ArchiveRestartRig("journal-end-below-snapshot-", 26_600, true)) {
            rig.env.put("SNAPSHOT_MODE", "off");
            rig.start();
            armJournal(rig);
            rig.load(400);
            rig.orders(100);
            rig.loadUntilNewestSegmentHolds(12);
            untilEveryLastPageBeginsInsideARecord(rig, rig.nodes);
            rig.snapshot();
            rig.awaitVictimCaughtUp();
            rig.killVictim();
            ArchiveFiles.rewriteBootId(rig.archiveDir());
            for (final int stream : BOTH) {
                final File segment = newestSegment(rig.victim(), stream);
                final byte[] whole = Files.readAllBytes(segment.toPath());
                loseTheLastPage(rig.victim(), stream);
                final String log = assertRefusedAndUnchanged(rig, "HOST_RESTART_CUT_UNSUPPORTED_KIND");
                final String line = ArchiveRestartRig.lineWith(log, "[JOURNAL-CUT] REFUSED journal=" + name(stream));
                assertTrue(line, line.contains("ERROR") && line.contains("below the newest snapshot"));
                Files.write(segment.toPath(), whole);
            }

            final File journal = newestSegment(rig.victim(), BOTH[1]);
            final byte[] whole = Files.readAllBytes(journal.toPath());
            loseTheLastPage(rig.victim(), BOTH[1]);
            final ArchiveFiles.LogSegment tail = ArchiveFiles.newestLogSegment(rig.victimState());
            final byte[] log = Files.readAllBytes(tail.file().toPath());
            ArchiveFiles.zero(tail.file(), (tail.endOfData() / ArchiveFiles.PAGE - 3) * ArchiveFiles.PAGE, tail.endOfData());
            assertRefusedAndUnchanged(rig, "HOST_RESTART_CUT_");
            Files.write(tail.file().toPath(), log);
            Files.write(journal.toPath(), whole);

            rig.restartVictimAndAwaitReady(); // control: with the pages back it starts
            rig.reconnect();
            rig.load(20);
            rig.assertEqualState();
        }
    }

    private static String assertRefusedAndUnchanged(final ArchiveRestartRig rig, final String reason) throws Exception {
        final Map<String, String> before = ArchiveFiles.digests(rig.archiveDir());
        rig.launchVictim();
        final int exit = rig.awaitVictimExit(90_000);
        final String log = rig.victim().log();
        System.out.println("[journal end] " + ArchiveRestartRig.lineWith(log, "[ARCHIVE-TAIL] REFUSED"));
        assertEquals(log, 78, exit);
        assertTrue(log, ArchiveFiles.token(log, "[ARCHIVE-TAIL] REFUSED", "reason").startsWith(reason));
        assertEquals("the archive is unchanged", before, ArchiveFiles.digests(rig.archiveDir()));
        return log;
    }

    // ------------------------------------------------------------------ a hole in the middle

    @Test(timeout = 1_200_000)
    public void aLostWriteInAJournalRecordingAfterAHostRestartRefusesTheCut() throws Exception {
        try (ArchiveRestartRig rig = new ArchiveRestartRig("host-restart-journals-", 24_500, true)) {
            rig.start();
            armJournal(rig);
            rig.load(1_500);
            rig.orders(400); // order events for the order journal
            rig.awaitVictimCaughtUp();
            awaitJournalsRecorded(rig);
            rig.killVictim();
            ArchiveFiles.rewriteBootId(rig.archiveDir());

            assertCutRefused(rig, InfrastructureConstants.ORDER_JOURNAL_STREAM_ID, "order_journal");
            assertCutRefused(rig, InfrastructureConstants.MONEY_JOURNAL_STREAM_ID, "money_journal");

            // control: the same host restart with both journals intact
            rig.restartVictimAndAwaitReady();
            assertTrue("control: verified after the host restart: " + rig.victim().log(),
                    rig.victim().log().contains("[ARCHIVE-HOST-RESTART] VERIFIED archive=core"));
            assertEquals("control: nothing cut", Long.valueOf(0), ArchiveFiles.series(rig.victimMetrics(),
                    "core_archive_host_restart_cuts_total{archive=\"core\"}"));
            rig.load(100);
            rig.assertEqualState();
        }
    }
}
