// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.journal;

import com.openexchange.cluster.shadow.ShadowReplay;
import com.openexchange.cluster.testkit.RecordedLogFixture;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.client.AeronArchive;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.concurrent.Agent;
import org.agrona.concurrent.SystemNanoClock;
import org.agrona.concurrent.YieldingIdleStrategy;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.lang.reflect.Field;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.function.LongConsumer;
import java.util.function.Supplier;
import java.util.stream.LongStream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * A journal writer asks its archive nothing after its connect. The archive ends a session that leaves its responses
 * unread; with a ping every 5 ms and the smallest window that takes 2.6 s and the connect timeout.
 */
public class JournalWriterArchiveSessionTest {

    private static final String CONTROL = "aeron:ipc?term-length=64k";
    private static final long PING_MS = 5;
    private static final long CONNECT_TIMEOUT_MS = 1_000;

    @Rule
    public final TemporaryFolder dir = new TemporaryFolder();

    @Test(timeout = 60_000)
    public void theMoneyJournalWriterKeepsItsSession() throws Exception {
        final MoneyJournal journal = new MoneyJournal(1 << 16);
        journal.startsAt(1, 0); // a writer connects once this is known
        journal.onDeposit(1L, 300L, 0, 10L, 10L, 1L, 64L, 1L, 1L);
        idles(archive -> new MoneyJournalWriterAgent(journal, archive, "aeron:ipc?term-length=64k", 7_001));
    }

    @Test(timeout = 60_000)
    public void theOrderJournalWriterKeepsItsSession() throws Exception {
        final OrderJournal journal = new OrderJournal(OrderJournalSettings.with(Map.of()));
        journal.startsAt(1, 0); // a writer connects once this is known
        OrderJournalWriterTest.emit(journal, 1);
        idles(archive -> new OrderJournalWriterAgent(journal, archive, "aeron:ipc?term-length=64k",
                InfrastructureConstants.ORDER_JOURNAL_STREAM_ID, 0L));
    }

    /** The archive ends the session under a running writer: every later entry is recorded all the same, in order. */
    @Test(timeout = 60_000)
    public void theMoneyJournalIsRecordedOnAfterItsSessionEnded() throws Exception {
        final MoneyJournal journal = new MoneyJournal(1 << 16);
        journal.startsAt(1, 0); // a writer connects once this is known
        recordsOn(context -> new MoneyJournalWriterAgent(journal, context, "aeron:ipc?term-length=64k", 7_001), 7_001,
                seq -> journal.onDeposit(seq, 300L, 0, 10L, 10L, 1L, 64L, 1L, 1L));
    }

    @Test(timeout = 60_000)
    public void theOrderJournalIsRecordedOnAfterItsSessionEnded() throws Exception {
        final OrderJournal journal = new OrderJournal(OrderJournalSettings.with(Map.of()));
        journal.startsAt(1, 0); // a writer connects once this is known
        recordsOn(context -> new OrderJournalWriterAgent(journal, context, "aeron:ipc?term-length=64k",
                InfrastructureConstants.ORDER_JOURNAL_STREAM_ID, 0L), InfrastructureConstants.ORDER_JOURNAL_STREAM_ID,
                seq -> OrderJournalWriterTest.emit(journal, seq));
    }

    private static void recordsOn(final Function<Supplier<AeronArchive.Context>, Agent> writer, final int streamId,
                                  final LongConsumer append) throws Exception {
        try (RecordedLogFixture fx = new RecordedLogFixture()) {
            final Agent agent = writer.apply(() -> new AeronArchive.Context().aeronDirectoryName(fx.aeronDirectoryName())
                    .controlRequestChannel("aeron:ipc").controlResponseChannel("aeron:ipc"));
            try {
                append(append, 1, 50);
                work(agent, 500);
                final AeronArchive session = archiveOf(agent);
                assertTrue("close request sent", session.archiveProxy().closeSession(session.controlSessionId()));
                append(append, 51, 100);
                work(agent, 2_500); // the writer reads its responses once a second and finds the session gone
                assertNull("the test needs a session that ended", archiveOf(agent));
                append(append, 101, 150);
                work(agent, 500);
                assertEquals(LongStream.rangeClosed(1, 150).boxed().toList(), recorded(fx, streamId));
            } finally {
                agent.onClose();
            }
        }
    }

    private static AeronArchive archiveOf(final Agent agent) throws Exception {
        final Field field = JournalWriterAgent.class.getDeclaredField("archive");
        field.setAccessible(true);
        return (AeronArchive)field.get(agent);
    }

    private static void append(final LongConsumer append, final long from, final long to) {
        for (long seq = from; seq <= to; seq++) {
            append.accept(seq);
        }
    }

    private static void work(final Agent agent, final long ms) throws Exception {
        final long end = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(ms);
        while (System.nanoTime() - end < 0) {
            if (agent.doWork() == 0) {
                Thread.sleep(1);
            }
        }
    }

    /** The journal sequences of the stream's one recording, in the order they were recorded. */
    private static List<Long> recorded(final RecordedLogFixture fx, final int streamId) {
        final AeronArchive archive = fx.archive();
        final List<Long> recordings = new ArrayList<>();
        archive.listRecordingsForUri(0, 100, "aeron:ipc", streamId,
                (control, correlation, recordingId, started, stopped, start, stop, term, segment, termLength, mtu,
                 session, stream, stripped, original, source) -> recordings.add(recordingId));
        assertEquals("one recording, the publication never changed", 1, recordings.size());
        final long id = recordings.get(0);
        final List<Long> seqs = new ArrayList<>();
        new ShadowReplay(fx.aeron(), archive, SystemNanoClock.INSTANCE).readAll(id, 0, archive.getRecordingPosition(id),
                (buffer, offset, length, header) -> seqs.add(buffer.getLong(offset + 8, ByteOrder.LITTLE_ENDIAN)),
                System.nanoTime() + TimeUnit.SECONDS.toNanos(20)); // after the message header, both journals
        return seqs;
    }

    private void idles(final Function<Supplier<AeronArchive.Context>, Agent> writer) throws Exception {
        final String driverDir = new File(dir.getRoot(), "driver").getAbsolutePath();
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        try (MediaDriver driver = MediaDriver.launch(new MediaDriver.Context().aeronDirectoryName(driverDir)
                .threadingMode(ThreadingMode.SHARED).dirDeleteOnShutdown(true));
                Archive archive = Archive.launch(new Archive.Context().aeronDirectoryName(driverDir)
                        .archiveDir(new File(dir.getRoot(), "archive")).threadingMode(ArchiveThreadingMode.SHARED)
                        .controlChannelEnabled(false).localControlChannel(CONTROL)
                        .replicationChannel("aeron:udp?endpoint=localhost:0")
                        .archiveClientContext(new AeronArchive.Context()
                                .controlResponseChannel("aeron:udp?endpoint=localhost:0"))
                        .sessionLivenessCheckIntervalNs(TimeUnit.MILLISECONDS.toNanos(PING_MS))
                        .connectTimeoutNs(TimeUnit.MILLISECONDS.toNanos(CONNECT_TIMEOUT_MS)).errorHandler(errors::add))) {
            final Agent agent = writer.apply(() -> new AeronArchive.Context().aeronDirectoryName(driverDir)
                    .controlRequestChannel(CONTROL).controlRequestStreamId(archive.context().localControlStreamId())
                    .controlResponseChannel(CONTROL));
            try {
                final long end = System.nanoTime()
                        + TimeUnit.MILLISECONDS.toNanos(512 * PING_MS + CONNECT_TIMEOUT_MS + 2_000);
                final YieldingIdleStrategy idle = new YieldingIdleStrategy();
                while (System.nanoTime() - end < 0) {
                    try {
                        idle.idle(agent.doWork());
                    } catch (final Exception e) {
                        throw new AssertionError("the writer failed", e);
                    }
                }
                assertTrue("the test needs a writer that is connected", archiveOf(agent) != null);
                assertTrue("the archive reported " + errors, errors.isEmpty());
            } finally {
                agent.onClose();
            }
        }
    }
}
