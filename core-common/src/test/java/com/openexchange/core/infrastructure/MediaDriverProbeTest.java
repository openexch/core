// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure;

import io.aeron.CncFileDescriptor;
import io.aeron.CommonContext;
import org.agrona.concurrent.UnsafeBuffer;
import org.agrona.concurrent.ringbuffer.ManyToOneRingBuffer;
import org.agrona.concurrent.ringbuffer.RingBufferDescriptor;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Stream;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * {@link MediaDriverProbe}: a cnc.dat deleted while it is probed (a driver restarting on the directory with its
 * delete-on-start setting) is "not active", never an exception; the rest of the verdict is Aeron's.
 */
public class MediaDriverProbeTest {

    private static final long HEARTBEAT_TIMEOUT_MS = 10_000;
    private static final int TO_DRIVER = 1024 + RingBufferDescriptor.TRAILER_LENGTH;
    private static final int OTHER = 1024;

    private Path root;
    private Path dir;

    @Before
    public void dirs() throws Exception {
        root = Files.createTempDirectory("driver-probe-");
        dir = Files.createDirectory(root.resolve("aeron"));
    }

    @After
    public void cleanUp() throws Exception {
        try (Stream<Path> walk = Files.walk(root)) {
            walk.sorted(Comparator.reverseOrder()).map(Path::toFile).forEach(File::delete);
        }
    }

    /** The bytes of an initialised cnc.dat whose driver heartbeat is {@code heartbeatMs}. */
    private static byte[] cnc(final long heartbeatMs) {
        final int length = CncFileDescriptor.META_DATA_LENGTH + TO_DRIVER + 4 * OTHER;
        final ByteBuffer bytes = ByteBuffer.allocateDirect(length);
        final UnsafeBuffer meta = CncFileDescriptor.createMetaDataBuffer(bytes);
        CncFileDescriptor.fillMetaData(meta, TO_DRIVER, OTHER, OTHER, OTHER, TimeUnit.SECONDS.toNanos(10), OTHER,
                0, 1, 4096);
        new ManyToOneRingBuffer(CncFileDescriptor.createToDriverBuffer(bytes, meta)).consumerHeartbeatTime(heartbeatMs);
        CncFileDescriptor.signalCncReady(meta);
        final byte[] out = new byte[length];
        bytes.get(0, out);
        return out;
    }

    private Path cncFile() {
        return dir.resolve(CncFileDescriptor.CNC_FILE);
    }

    @Test
    public void noDirectoryOrNoCncIsNotActive() {
        assertFalse(MediaDriverProbe.active(root.resolve("absent").toFile(), HEARTBEAT_TIMEOUT_MS));
        assertFalse(MediaDriverProbe.active(dir.toFile(), HEARTBEAT_TIMEOUT_MS));
    }

    @Test
    public void aCncNotSizedPastItsMetadataIsNotActive() throws Exception {
        Files.write(cncFile(), new byte[CncFileDescriptor.META_DATA_LENGTH]);
        assertFalse(MediaDriverProbe.active(dir.toFile(), HEARTBEAT_TIMEOUT_MS));
    }

    @Test
    public void theHeartbeatDecidesLikeAeron() throws Exception {
        Files.write(cncFile(), cnc(System.currentTimeMillis()));
        assertTrue("a fresh heartbeat is an active driver", MediaDriverProbe.active(dir.toFile(), HEARTBEAT_TIMEOUT_MS));
        assertEquals(true, CommonContext.isDriverActive(dir.toFile(), HEARTBEAT_TIMEOUT_MS, s -> { }));

        Files.write(cncFile(), cnc(0));
        assertFalse("the cnc.dat of a killed driver is not active",
                MediaDriverProbe.active(dir.toFile(), HEARTBEAT_TIMEOUT_MS));
        assertEquals(false, CommonContext.isDriverActive(dir.toFile(), HEARTBEAT_TIMEOUT_MS, s -> { }));
    }

    /**
     * A killed driver's cnc.dat appears and disappears while the probe runs, as when a restarting driver deletes it.
     * The control first shows that this churn reaches the window: Aeron's own check, which looks the file up by name
     * twice, throws within it. The probe, under the same churn, answers "not active" every time.
     */
    @Test(timeout = 120_000)
    public void aCncDeletedWhileProbedIsNotActiveNeverAnException() throws Exception {
        final Path stale = root.resolve("stale-cnc.dat");
        Files.write(stale, cnc(0));
        final AtomicBoolean churn = new AtomicBoolean(true);
        final Thread restarter = new Thread(() -> {
            while (churn.get()) {
                try {
                    Files.createLink(cncFile(), stale);
                    Files.delete(cncFile());
                } catch (final Exception e) {
                    throw new IllegalStateException(e);
                }
            }
        }, "driver-restart-churn");
        restarter.setDaemon(true);
        restarter.start();
        try {
            // NC: Aeron's own check throws under this churn. Two windows: the open after its existence check
            // (NoSuchFileException), and the second existence check inside the map, the CI failure
            // ("IllegalStateException: missing file for CnC file"). The control waits for the second.
            final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(60);
            IllegalStateException missing = null;
            long controlProbes = 0;
            long noSuchFile = 0;
            while (missing == null && System.nanoTime() < deadline) {
                controlProbes++;
                try {
                    CommonContext.isDriverActive(dir.toFile(), HEARTBEAT_TIMEOUT_MS, s -> { });
                } catch (final IllegalStateException e) {
                    assertTrue(e.toString(), e.getMessage() != null && e.getMessage().contains("missing file"));
                    missing = e;
                } catch (final Exception e) {
                    if (!(e instanceof NoSuchFileException)) {
                        throw e;
                    }
                    noSuchFile++;
                }
            }
            assertTrue("the churn never reached the window in " + controlProbes + " probes of Aeron's own check",
                    missing != null);
            System.out.println("NC unguarded driver check -> " + missing + " after " + controlProbes + " probes ("
                    + noSuchFile + " NoSuchFileException before it)");

            // the probe, as many probes as the control needed and ten times more
            final long probes = Math.max(100_000, controlProbes * 10);
            for (long i = 0; i < probes; i++) {
                assertFalse(MediaDriverProbe.active(dir.toFile(), HEARTBEAT_TIMEOUT_MS));
            }
            assertTrue("the churn ran throughout", restarter.isAlive());
        } finally {
            churn.set(false);
            restarter.join(10_000);
        }
    }
}
