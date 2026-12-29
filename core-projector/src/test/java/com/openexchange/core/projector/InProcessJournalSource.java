// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.projector;

import com.openexchange.core.infrastructure.archive.JournalRecordings;
import io.aeron.ExclusivePublication;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.ArchivingMediaDriver;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.status.RecordingPos;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.CloseHelper;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.status.CountersReader;

import java.nio.file.Path;
import java.util.concurrent.TimeUnit;

/**
 * In-process stand-in for one core member's money journal: an archiving driver of its own with its control endpoint
 * on UDP {@code localhost:<port>}, recording {@code aeron:ipc} stream 4101 as the core does. Each
 * {@link #newRecording()} stops the recording and {@link #publish} opens the next one, as a member restart does; it
 * appends raw record bytes and returns once the archive has recorded them.
 */
final class InProcessJournalSource implements AutoCloseable {

    static final String CHANNEL = "aeron:ipc?term-length=64k";
    static final long GENESIS = 77;

    final ProjectorProcesses procs;
    final int controlPort;
    private final ArchivingMediaDriver driver;
    private final AeronArchive archive;
    private ExclusivePublication pub;
    private int counterId;

    InProcessJournalSource(final ProjectorProcesses procs) throws Exception {
        this(procs, new Archive.Context());
    }

    /** As above, on {@code archiveContext} with the settings of its control sessions made. */
    InProcessJournalSource(final ProjectorProcesses procs, final Archive.Context archiveContext) throws Exception {
        this.procs = procs;
        controlPort = ProjectorProcesses.freePort();
        final String aeronDir = procs.shmName("projector-inproc-src-").toString();
        final Path archiveDir = procs.dir("projector-inproc-archive-");
        final String control = "aeron:udp?endpoint=localhost:" + controlPort;
        driver = ArchivingMediaDriver.launch(
                new MediaDriver.Context().aeronDirectoryName(aeronDir).threadingMode(ThreadingMode.SHARED)
                        .termBufferSparseFile(true).dirDeleteOnStart(true).dirDeleteOnShutdown(true),
                archiveContext.aeronDirectoryName(aeronDir).archiveDir(archiveDir.toFile())
                        .deleteArchiveOnStart(true).threadingMode(ArchiveThreadingMode.SHARED).controlChannel(control)
                        .replicationChannel("aeron:udp?endpoint=localhost:0").recordingEventsEnabled(false)
                        .segmentFileLength(1024 * 1024));
        archive = AeronArchive.connect(new AeronArchive.Context().aeronDirectoryName(aeronDir)
                .controlRequestChannel(control).controlResponseChannel("aeron:udp?endpoint=localhost:0"));
    }

    String endpoint() {
        return "localhost:" + controlPort;
    }

    /** Stop the current recording (if any); the next one is opened by, and named after, the first record published. */
    InProcessJournalSource newRecording() {
        CloseHelper.quietClose(pub);
        pub = null;
        return this;
    }

    /** Stop the current recording (if any) and start an empty one that says it starts at {@code firstSeq}. */
    InProcessJournalSource newRecording(final long firstSeq) throws InterruptedException {
        return openRecording(JournalRecordings.channel(CHANNEL, JournalRecordings.MONEY,
                new JournalRecordings.Name(firstSeq, GENESIS)));
    }

    /** As above with the whole channel given. */
    InProcessJournalSource openRecording(final String channel) throws InterruptedException {
        CloseHelper.quietClose(pub);
        pub = archive.addRecordedExclusivePublication(channel, ProjectorConfig.MONEY_JOURNAL_STREAM_ID);
        final CountersReader counters = archive.context().aeron().countersReader();
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while ((counterId = RecordingPos.findCounterIdBySession(counters, pub.sessionId(), archive.archiveId()))
                == CountersReader.NULL_COUNTER_ID) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("the archive did not start recording the new publication");
            }
            Thread.sleep(5);
        }
        return this;
    }

    /** Append each record as one message and wait until the archive has recorded them. */
    InProcessJournalSource publish(final byte[]... records) throws InterruptedException {
        if (pub == null) {
            newRecording(new UnsafeBuffer(records[0]).getLong(8));
        }
        for (final byte[] r : records) {
            final UnsafeBuffer b = new UnsafeBuffer(r);
            while (pub.offer(b, 0, r.length) < 0) {
                Thread.sleep(1);
            }
        }
        final CountersReader counters = archive.context().aeron().countersReader();
        final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        while (counters.getCounterValue(counterId) < pub.position()) {
            if (System.nanoTime() > deadline) {
                throw new IllegalStateException("the archive did not record the published records");
            }
            Thread.sleep(2);
        }
        return this;
    }

    /** The member's retention removes its oldest recording whole. */
    void purgeOldest() {
        archive.purgeRecording(JournalRecordings.list(archive, "aeron:ipc", ProjectorConfig.MONEY_JOURNAL_STREAM_ID)
                .get(0).recordingId());
    }

    /** The member's retention cuts the first {@code n} segments off its newest recording. */
    void purgeNewestSegments(final int n) {
        final var all = JournalRecordings.list(archive, "aeron:ipc", ProjectorConfig.MONEY_JOURNAL_STREAM_ID);
        archive.purgeSegments(all.get(all.size() - 1).recordingId(), n * 1024L * 1024L);
    }

    /** Replay sessions this archive runs now. */
    int replays() {
        return JournalSourceMain.replays(archive.context().aeron().countersReader());
    }

    @Override
    public void close() {
        CloseHelper.quietClose(pub);
        CloseHelper.quietClose(archive);
        CloseHelper.quietClose(driver);
    }
}
