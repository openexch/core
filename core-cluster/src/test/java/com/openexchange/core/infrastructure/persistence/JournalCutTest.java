// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.SnapshotEnvelope;
import com.openexchange.core.infrastructure.archive.JournalRecordings;
import com.openexchange.core.infrastructure.journal.MoneyJournalTail.Range;
import com.openexchange.core.infrastructure.persistence.JournalCut.Journal;
import com.openexchange.core.infrastructure.persistence.JournalCut.NotAllowed;
import io.aeron.ExclusivePublication;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.ArchivingMediaDriver;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.status.RecordingPos;
import io.aeron.cluster.RecordingLog;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.ExpandableArrayBuffer;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.io.RandomAccessFile;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * What is asked before a journal's end is cut, on the files of a real archive: 64 KiB segments, records of 160 bytes, so
 * a page nearly always begins inside one. No process runs here; the cluster tests hold the same with real members.
 */
public class JournalCutTest {

    private static final int SEGMENT = 64 * 1024;
    private static final int PAGE = 4096;
    private static final int FRAME = 160;

    @Rule
    public final TemporaryFolder dir = new TemporaryFolder();
    private File archiveDir;
    private File clusterDir;
    private final List<String> log = new ArrayList<>();
    private AeronArchive archive;
    private ArchivingMediaDriver driver;
    private int snapshots;

    @Before
    public void directories() throws Exception {
        archiveDir = new File(dir.getRoot(), "archive");
        clusterDir = dir.newFolder("cluster");
        new RecordingLog(clusterDir, true).close();
    }

    private void open() {
        final String aeron = new File(dir.getRoot(), "driver").getAbsolutePath();
        driver = ArchivingMediaDriver.launch(new MediaDriver.Context().aeronDirectoryName(aeron)
                .threadingMode(ThreadingMode.SHARED).dirDeleteOnShutdown(true),
                new Archive.Context().aeronDirectoryName(aeron).archiveDir(archiveDir).controlChannelEnabled(false)
                        .archiveClientContext(new AeronArchive.Context().controlResponseChannel("aeron:ipc"))
                        .replicationChannel("aeron:udp?endpoint=localhost:0").segmentFileLength(SEGMENT)
                        .threadingMode(ArchiveThreadingMode.SHARED));
        archive = AeronArchive.connect(new AeronArchive.Context().aeronDirectoryName(aeron)
                .controlRequestChannel("aeron:ipc").controlResponseChannel("aeron:ipc"));
    }

    private void close() {
        archive.close();
        driver.close();
    }

    /** A recording of {@code messages}; returns its id. */
    private long recorded(final String channel, final int stream, final byte[]... messages) throws Exception {
        final ExclusivePublication publication = archive.addRecordedExclusivePublication(channel, stream);
        final var counters = archive.context().aeron().countersReader();
        final long deadline = System.nanoTime() + 20_000_000_000L;
        int counter;
        while ((counter = RecordingPos.findCounterIdBySession(counters, publication.sessionId(), archive.archiveId())) < 0) {
            assertTrue(System.nanoTime() < deadline);
            Thread.sleep(1);
        }
        final long id = RecordingPos.getRecordingId(counters, counter);
        for (final byte[] message : messages) {
            while (publication.offer(new org.agrona.concurrent.UnsafeBuffer(message)) < 0) {
                assertTrue(System.nanoTime() < deadline);
                Thread.sleep(1);
            }
        }
        while (counters.getCounterValue(counter) < publication.position()) {
            assertTrue(System.nanoTime() < deadline);
            Thread.sleep(1);
        }
        publication.close();
        while (archive.getStopPosition(id) == AeronArchive.NULL_POSITION) {
            assertTrue(System.nanoTime() < deadline);
            Thread.sleep(1);
        }
        return id;
    }

    /** The journal's records {@code first..last}, the recording named after the first. */
    private long journal(final Journal journal, final long first, final long last) throws Exception {
        final byte[][] records = new byte[(int)(last - first + 1)][];
        for (int i = 0; i < records.length; i++) {
            records[i] = new byte[FRAME - 32];
            final var buffer = new org.agrona.concurrent.UnsafeBuffer(records[i]);
            buffer.setMemory(0, records[i].length, (byte)7);
            buffer.putLong(8, first + i, ByteOrder.LITTLE_ENDIAN);
        }
        return recorded(JournalRecordings.channel("aeron:ipc?term-length=64k", journal.prefix,
                new JournalRecordings.Name(first, 77)), journal.streamId, records);
    }

    /** A snapshot of service 0 at {@code journalSeq} and {@code eventSeq}, behind a message of the cluster's own. */
    private void snapshot(final long tag, final long journalSeq, final long eventSeq) throws Exception {
        final ExpandableArrayBuffer image = new ExpandableArrayBuffer(1024);
        image.putInt(0, SnapshotEnvelope.MAGIC, ByteOrder.LITTLE_ENDIAN);
        final int payload = SnapshotEnvelope.payloadOffset();
        image.putLong(payload, tag, ByteOrder.LITTLE_ENDIAN);
        image.putLong(payload + BalanceSnapshotCodec.JOURNAL_SEQ_OFFSET, journalSeq, ByteOrder.LITTLE_ENDIAN);
        image.putLong(payload + BalanceSnapshotCodec.EVENT_SEQ_OFFSET, eventSeq, ByteOrder.LITTLE_ENDIAN);
        final long id = recorded("aeron:ipc?term-length=64k", 107, new byte[64], Arrays.copyOf(image.byteArray(), 1024));
        try (RecordingLog recordingLog = new RecordingLog(clusterDir, false)) {
            recordingLog.appendSnapshot(id, 0, 0, 4_096L * ++snapshots, snapshots, 0);
            recordingLog.appendSnapshot(id, 0, 0, 4_096L * snapshots, snapshots, -1); // the consensus module's: complete
        }
    }

    /** The recording loses everything from {@code page} on; returns where its torn record begins. */
    private long tear(final long id, final int page) throws Exception {
        final File segment = segment(id, page / SEGMENT * SEGMENT);
        try (RandomAccessFile file = new RandomAccessFile(segment, "rw")) {
            file.seek(page % SEGMENT);
            file.write(new byte[SEGMENT - page % SEGMENT]);
        }
        return tornAt(page);
    }

    private File segment(final long id, final long base) {
        return new File(archiveDir, id + "-" + base + ".rec");
    }

    /** The record a page begins in: a term of 64 KiB holds 409 of them and padding. */
    private static long tornAt(final int page) {
        assertTrue("the page begins inside a record", page % SEGMENT % FRAME != 0);
        return page / SEGMENT * SEGMENT + page % SEGMENT / FRAME * FRAME;
    }

    private static long recordsBefore(final long position) {
        return position / SEGMENT * 409 + position % SEGMENT / FRAME;
    }

    private JournalCut cut() {
        return new JournalCut(archiveDir);
    }

    private void refused(final Journal journal, final long id, final long position, final String why) {
        final NotAllowed refusal = assertThrows(NotAllowed.class,
                () -> cut().allow(journal, id, position, clusterDir, log::add));
        assertTrue(refusal.getMessage(), refusal.getMessage().contains(why));
        assertFalse("nothing is marked", Files.exists(archiveDir.toPath().resolve(JournalCut.DIR + "/" + journal.text
                + ".cut")));
    }

    @Test(timeout = 60_000)
    public void aTornEndIsCopiedAndMarkedAndEveryLaterStartComparesIt() throws Exception {
        for (final Journal journal : Journal.values()) {
            open();
            final long id = journal(journal, 11, 210);
            close();
            final int page = 3 * PAGE;
            final byte[] before = Files.readAllBytes(segment(id, 0).toPath());
            final long at = tear(id, page);
            final long last = 10 + recordsBefore(at);
            final byte[] torn = Files.readAllBytes(segment(id, 0).toPath());

            final JournalCut cut = cut();
            cut.allow(journal, id, at, clusterDir, log::add);
            final Path copy = archiveDir.toPath().resolve(JournalCut.DIR).resolve(journal.text + "-" + id + "-" + at
                    + ".bytes");
            assertArrayEquals("the bytes of the torn record", Arrays.copyOfRange(before, (int)at, page),
                    Files.readAllBytes(copy));
            assertArrayEquals("the recording is as it was", torn, Files.readAllBytes(segment(id, 0).toPath()));

            for (final JournalCut start : List.of(cut, cut())) { // the process that cut, and one after a kill
                final boolean money = journal == Journal.MONEY;
                assertEquals("reaches the state", null, start.refusal(last, last, null));
                assertEquals(null, start.refusal(money ? last : 1L << 40, money ? 1L << 40 : last, null));
                final String text = start.refusal(last + 1, last + 1, null);
                assertTrue(text, text.startsWith("FATAL JOURNAL CUT BELOW THE STATE: this member's " + journal.text));
                assertTrue(text, text.contains("holds records up to " + last + " ") && text.contains("at record "
                        + (last + 1) + ":"));
                assertEquals("the operator's hole in the money journal", money,
                        start.refusal(last + 3, last + 3, new Range(last + 1, last + 3)) == null);
                for (final Range other : List.of(new Range(last + 1, last + 2), new Range(last + 2, last + 3),
                        new Range(last, last + 3), new Range(last + 1, last + 4), new Range(1, 2))) {
                    assertTrue("another hole: " + other, start.refusal(last + 3, last + 3, other) != null);
                }
                log.clear();
                start.report(log::add);
                assertTrue(log.toString(), log.get(0).startsWith("[JOURNAL-CUT] CUT journal=" + journal.text + " recording="
                        + id + " position=" + at + " bytes=" + (page - at) + " last_record=" + last + " copy=" + copy));
                final List<String> series = new ArrayList<>();
                start.metrics(series);
                assertTrue(series.toString(), series.contains("core_journal_cuts_total{journal=\"" + journal.text + "\"} 1")
                        && series.contains("core_journal_cut_bytes_total{journal=\"" + journal.text + "\"} " + (page - at)));
            }
            cut.compared();
            assertEquals("nothing left to compare", null, cut().refusal(Long.MAX_VALUE, Long.MAX_VALUE, null));
            assertEquals(null, cut.refusal(Long.MAX_VALUE, Long.MAX_VALUE, null));
            assertTrue("the copy stays", Files.exists(copy));
        }
    }

    @Test(timeout = 60_000)
    public void theLastRecordIsFoundInFrontOfASegmentToo() throws Exception {
        open();
        final long id = journal(Journal.MONEY, 1, 500);
        final long empty = journal(Journal.ORDER, 42, 80);
        close();
        final long at = SEGMENT;
        try (RandomAccessFile file = new RandomAccessFile(segment(id, SEGMENT), "rw")) { // the first record is torn
            file.seek(64);
            file.write(new byte[SEGMENT - 64]);
        }
        final JournalCut cut = cut();
        cut.allow(Journal.MONEY, id, at, clusterDir, log::add);
        assertEquals(null, cut.refusal(409, 0, null));
        assertTrue(cut.refusal(410, 0, null) != null);

        try (RandomAccessFile file = new RandomAccessFile(segment(empty, 0), "rw")) { // no record is left: the name says
            file.seek(64);
            file.write(new byte[SEGMENT - 64]);
        }
        cut.allow(Journal.ORDER, empty, 0, clusterDir, log::add);
        assertEquals(null, cut.refusal(0, 41, null));
        assertTrue(cut.refusal(0, 42, null) != null);
    }

    @Test(timeout = 60_000)
    public void damageAnywhereButAtTheEndIsNotCut() throws Exception {
        open();
        final long old = journal(Journal.MONEY, 1, 100);
        final long id = journal(Journal.MONEY, 101, 700);
        close();
        final int page = 3 * PAGE;
        final long at = tornAt(page);
        try (RandomAccessFile file = new RandomAccessFile(segment(id, 0), "rw")) { // one page of the middle
            file.seek(page);
            file.write(new byte[PAGE]);
        }
        refused(Journal.MONEY, id, at, "data behind the first lost record");
        tear(id, page);
        refused(Journal.MONEY, id, at, "holds data"); // the next segment
        refused(Journal.MONEY, old, at, "is not the newest one");
        Files.write(segment(id, SEGMENT).toPath(), new byte[SEGMENT]);
        try (RandomAccessFile file = new RandomAccessFile(segment(id, 0), "rw")) { // a hole in front of the cut
            file.seek(PAGE);
            file.write(new byte[512]);
        }
        refused(Journal.MONEY, id, at, "in front of the cut");
    }

    @Test(timeout = 60_000)
    public void aJournalLeftBelowAFullImageIsNotCut() throws Exception {
        for (final Journal journal : Journal.values()) {
            open();
            final long id = journal(journal, 1, 200);
            final int page = 3 * PAGE;
            final long at = tornAt(page);
            final long last = recordsBefore(at);
            final boolean money = journal == Journal.MONEY;
            snapshot(BalanceSnapshotCodec.LAYOUT_V12_TAG, money ? last : 9_000, money ? 9_000 : last);
            close();
            tear(id, page);
            log.clear();
            cut().allow(journal, id, at, clusterDir, log::add);
            assertEquals("it reaches the image", List.of(), log);

            Files.delete(archiveDir.toPath().resolve(JournalCut.DIR + "/" + journal.text + ".cut"));
            open();
            snapshot(BalanceSnapshotCodec.LAYOUT_V12_TAG, money ? last + 1 : 0, money ? 0 : last + 1);
            close();
            refused(journal, id, at, "records up to " + last + ", below the newest snapshot");

            open();
            snapshot(-99, 9_000, 9_000);
            close();
            cut().allow(journal, id, at, clusterDir, log::add);
            assertTrue("a stub names no record: " + log, log.get(0).contains("compared when the state is loaded"));
            clusterDir = dir.newFolder("cluster-" + journal.text);
            new RecordingLog(clusterDir, true).close();
        }
    }

    @Test(timeout = 60_000)
    public void withoutTheCopyThereIsNoCut() throws Exception {
        open();
        final long id = journal(Journal.ORDER, 1, 200);
        close();
        final long at = tear(id, 3 * PAGE);
        Files.write(archiveDir.toPath().resolve(JournalCut.DIR), new byte[1]); // no directory can be made there
        assertThrows(java.io.IOException.class,
                () -> cut().allow(Journal.ORDER, id, at, clusterDir, log::add));
        assertEquals(null, cut().refusal(Long.MAX_VALUE, Long.MAX_VALUE, null));
    }

    /** A mark that cannot be read: the member starts only when nothing had to be in the journal. */
    @Test
    public void aMarkOfAnotherFormCountsAsNoRecordLeft() throws Exception {
        final Path marks = archiveDir.toPath().resolve(JournalCut.DIR);
        Files.createDirectories(marks);
        Files.write(marks.resolve("money.cut"), "recording=1\n".getBytes());
        assertEquals(null, cut().refusal(0, 5, null));
        assertTrue(cut().refusal(1, 5, null).contains("holds records up to 0 "));
        assertEquals("up to the state; where it begins is not known here", null, cut().refusal(9, 5, new Range(7, 9)));
        assertTrue(cut().refusal(9, 5, new Range(7, 8)) != null);
    }
}
