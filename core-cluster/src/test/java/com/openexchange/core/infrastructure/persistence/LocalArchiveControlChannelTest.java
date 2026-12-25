// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.cluster.TestAuth;
import io.aeron.ChannelUri;
import io.aeron.ExclusivePublication;
import io.aeron.archive.Archive;
import io.aeron.archive.ArchiveThreadingMode;
import io.aeron.archive.client.AeronArchive;
import io.aeron.archive.status.RecordingPos;
import io.aeron.driver.MediaDriver;
import io.aeron.driver.ThreadingMode;
import org.agrona.SystemUtil;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.status.CountersReader;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * The control channel between a member and its own archive: its log buffers are sparse files in the driver directory that
 * fill up with the control traffic and are charged to the member, so their full size is what counts. Runs a driver and an
 * archive from the member's own contexts.
 */
public class LocalArchiveControlChannelTest {

    /** Three terms of 256 KiB, and the page of metadata Aeron appends. */
    private static final long MAX_LOG_BUFFER_BYTES = 3 * 256 * 1024 + 4096;
    /** One ping: the frame header (32), the message header (8) and the session id (8), aligned to a frame (32). */
    private static final long PING_FRAME_BYTES = 64;
    private static final int RECORDINGS = 200;

    @Rule
    public final TemporaryFolder dir = new TemporaryFolder();

    private ClusterConfig config() {
        final ClusterConfig cfg = ClusterConfig.create(TestAuth.memberEnv(), 0, List.of("localhost"),
                List.of("localhost"), 29_340, new File(dir.getRoot(), "state"), new CoreClusteredService());
        cfg.aeronDirectoryName(new File(dir.getRoot(), "driver").getAbsolutePath());
        cfg.idleStrategySupplier(BackoffIdleStrategy::new);
        cfg.mediaDriverContext().threadingMode(ThreadingMode.SHARED).dirDeleteOnShutdown(true);
        cfg.archiveContext().threadingMode(ArchiveThreadingMode.SHARED);
        return cfg;
    }

    @Test(timeout = 60_000)
    public void theLogBuffersStaySmallAndAListingLargerThanTheWindowIsComplete() {
        final ClusterConfig cfg = config();
        final ConcurrentLinkedQueue<Throwable> errors = new ConcurrentLinkedQueue<>();
        cfg.errorHandler(errors::add);
        try (MediaDriver driver = MediaDriver.launch(cfg.mediaDriverContext());
                Archive archive = Archive.launch(cfg.archiveContext());
                AeronArchive client = AeronArchive.connect(cfg.aeronArchiveContext().clone())) {
            final File[] files = new File(driver.aeronDirectoryName(), "publications")
                    .listFiles((d, name) -> name.endsWith(".logbuffer"));
            assertNotNull(files);
            assertEquals("the request and the response publication of one client", 2, files.length);
            for (final File f : files) {
                assertTrue(f.getName() + " is " + f.length() + " bytes", f.length() <= MAX_LOG_BUFFER_BYTES);
            }
            // descriptors carry the channel twice: with this alias about 180 KB for the listing, the window is 128 KB
            final String channel = "aeron:ipc?term-length=64k|alias=" + "x".repeat(300);
            for (int i = 0; i < RECORDINGS; i++) {
                try (ExclusivePublication p = client.addRecordedExclusivePublication(channel, 7_001)) {
                    while (RecordingPos.findCounterIdBySession(client.context().aeron().countersReader(), p.sessionId(),
                            client.archiveId()) == CountersReader.NULL_COUNTER_ID) {
                        Thread.onSpinWait(); // closed before its recording started, it would leave no descriptor
                    }
                    client.stopRecording(p);
                }
            }
            for (int i = 0; i < 20; i++) {
                final int[] seen = {0};
                assertEquals(RECORDINGS, client.listRecordingsForUri(0, 1_000, "alias=", 7_001,
                        (controlSessionId, correlationId, recordingId, startTimestamp, stopTimestamp, startPosition,
                         stopPosition, initialTermId, segmentFileLength, termBufferLength, mtuLength, sessionId,
                         streamId, strippedChannel, originalChannel, sourceIdentity) -> seen[0]++));
                assertEquals(RECORDINGS, seen[0]);
            }
            assertTrue("errors: " + errors, errors.isEmpty());
        }
    }

    /** The archive ends a session whose unread responses fill the window: pings alone must not get there. */
    @Test
    public void anIdleClientKeepsItsSessionForWeeks() {
        final ClusterConfig cfg = config();
        final String request = cfg.aeronArchiveContext().controlRequestChannel();
        assertEquals("both directions use the archive's local control channel", request,
                cfg.aeronArchiveContext().controlResponseChannel());
        assertEquals(request, cfg.archiveContext().localControlChannel());
        final long term = SystemUtil.parseSize("term-length", ChannelUri.parse(request).get("term-length"));
        final long pings = term / 2 / PING_FRAME_BYTES;
        final long days = TimeUnit.NANOSECONDS.toDays(cfg.archiveContext().sessionLivenessCheckIntervalNs() * pings);
        assertTrue("an idle archive client is cut off after " + days + " day(s)", days >= 60);
    }
}
