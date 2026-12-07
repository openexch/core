// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ShadowClusterRig.Member;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * An idle leader appends only its liveness tick to the log. Three members, no sessions, 60 s: the commit position grows
 * by at most {@value #MAX_BYTES_PER_SECOND} B/s (the tick is one 64-byte TimerEvent every 500 ms, about 128 B/s), and
 * the egress drain backstop never fires because nothing is pending. Before the split the drain timer ticked every
 * ~11 ms on an idle leader: 5 805 B/s, about 500 MB of log a day.
 */
public class IdleLogGrowthClusterTest {

    private static final int PORT_BASE = 30800;
    static final long MAX_BYTES_PER_SECOND = 256;
    private static final long WINDOW_MS = 60_000;

    /** The standby rhythm's property; the rig itself turns the member interval off and the byte threshold is 1 GiB. */
    private static final String STANDBY_PROPERTY = "snapshot.standby.interval.minutes";

    @Test(timeout = 300_000)
    public void anIdleThreeMemberClusterGrowsItsLogByTheLivenessTickOnly() throws Exception {
        // No snapshot inside the window: the rig sets snapshot.interval.minutes=0, the 1 GiB byte threshold is out of
        // reach, and the standby rhythm (default 15 min, first due 15 min after the cadence arms) is turned off here.
        // The window asserts the consensus module's snapshot counter did not move, so a snapshot cannot hide in it.
        final String standbyBefore = System.getProperty(STANDBY_PROPERTY);
        System.setProperty(STANDBY_PROPERTY, "0");
        try (ShadowClusterRig rig = new ShadowClusterRig(PORT_BASE, "idle-log-growth")) {
            rig.bootAll();
            final Member leader = rig.awaitLeader(null);
            rig.pumpMs(2_000);

            final long snapshots0 = snapshots(leader);
            final long p0 = commit(leader);
            final long liveness0 = leader.service.livenessTimerFires();
            final long drains0 = leader.service.drainTimerFires();
            final long t0 = System.nanoTime();
            rig.pumpMs(WINDOW_MS);
            final long p1 = commit(leader);
            final double secs = (System.nanoTime() - t0) / 1e9;
            final long grown = p1 - p0;
            final long ticks = leader.service.livenessTimerFires() - liveness0;
            final double perSecond = grown / secs;
            System.out.printf("[idle-log] %.1f s: commit %d -> %d (+%d B, %.1f B/s, %.1f MB/day), liveness ticks %d,"
                            + " drain fires %d%n", secs, p0, p1, grown, perSecond, perSecond * 86_400 / 1e6, ticks,
                    leader.service.drainTimerFires() - drains0);

            assertEquals("no snapshot inside the window", snapshots0, snapshots(leader));
            assertTrue("the log still ticks while there is a leader (+" + grown + " B)", grown > 0);
            assertTrue("idle log growth " + perSecond + " B/s is above " + MAX_BYTES_PER_SECOND + " B/s",
                    perSecond <= MAX_BYTES_PER_SECOND);
            assertEquals("no drain backstop fire with nothing pending", drains0, leader.service.drainTimerFires());
            // the commit counter and the service's fire count are read apart: one tick may sit between them
            assertTrue("every idle byte is a 64-byte liveness TimerEvent (+" + grown + " B, " + ticks + " ticks)",
                    Math.abs(grown - ticks * 64) <= 64);
        } finally {
            if (standbyBefore == null) {
                System.clearProperty(STANDBY_PROPERTY);
            } else {
                System.setProperty(STANDBY_PROPERTY, standbyBefore);
            }
        }
    }

    private static long snapshots(final Member m) {
        return m.cfg.consensusModuleContext().snapshotCounter().get();
    }

    private static long commit(final Member m) {
        return m.cfg.consensusModuleContext().commitPositionCounter().get();
    }
}
