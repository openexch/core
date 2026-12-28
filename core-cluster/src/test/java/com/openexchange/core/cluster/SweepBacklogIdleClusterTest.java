// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.application.engine.time.DeadlineIndex;
import com.openexchange.core.infrastructure.persistence.CoreClusteredService;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * A backlog of due deadlines on a real member that nobody talks to: no session ever connects, so the log holds the timer
 * entries alone. The sweeps follow each other as fast as the log takes them, not at the pace of the sweep period.
 */
public class SweepBacklogIdleClusterTest {

    private static final int PASSES = 400;
    private static final long SWEEP_PERIOD_MS = 100;

    @Rule
    public final TemporaryFolder tmp = new TemporaryFolder();

    @Test(timeout = 180_000)
    public void theSweepsFollowEachOtherWithoutAnyTraffic() throws Exception {
        final CoreClusteredService service = new CoreClusteredService();
        final DeadlineIndex index = service.engine().deadlines();
        // due since 1970, ids no record owns: what is measured is the pace, not the work of an expiry
        for (int i = 0; i < PASSES * DeadlineIndex.MOST_REQUESTS; i++) {
            index.add(1, i + 1_000_000_000L, DeadlineIndex.KIND_REQUEST_TTL);
        }
        for (int i = 0; i < PASSES * DeadlineIndex.MOST_ORDERS; i++) {
            index.add(1, i + 1_000_000_000L, DeadlineIndex.KIND_GTD);
        }
        final AtomicInteger stops = new AtomicInteger();
        final CoreRestoreRig.Node node = CoreRestoreRig.boot(tmp.newFolder("node"),
                new java.io.File(tmp.getRoot(), "driver").getAbsolutePath(), stops::incrementAndGet, service);
        try {
            awaitFires(service, 1);
            final long start = System.nanoTime();
            awaitFires(service, PASSES);
            final long ms = (System.nanoTime() - start) / 1_000_000;
            System.out.println("sweep backlog, idle member: " + PASSES + " sweeps in " + ms + " ms");
            assertTrue(PASSES + " sweeps took " + ms + " ms", ms < PASSES * SWEEP_PERIOD_MS / 4);
            Thread.sleep(3 * SWEEP_PERIOD_MS);
            assertEquals("the backlog is gone, so nothing asks for another sweep", PASSES, service.sweepTimerFires());
            assertEquals(0, stops.get());
        } finally {
            node.close();
        }
        assertTrue(index.isEmpty());
    }

    private static void awaitFires(final CoreClusteredService service, final long fires) throws InterruptedException {
        final long deadline = System.nanoTime() + 60_000_000_000L;
        while (service.sweepTimerFires() < fires) {
            assertTrue("sweeps " + service.sweepTimerFires() + " of " + fires, System.nanoTime() < deadline);
            Thread.sleep(1);
        }
    }
}
