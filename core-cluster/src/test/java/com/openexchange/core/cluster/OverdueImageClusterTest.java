// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ShadowClusterRig.Client;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Every image outlasts the log window here (a 256k window, a serialize of 1.5 s). The first two are skipped, the third
 * is taken; with the other follower down none is taken any more, and the skip line names the member that is away.
 */
public class OverdueImageClusterTest {

    private static final int PORT_BASE = 23800;

    @Test(timeout = 600_000)
    public void theThirdImageIsTaken() throws Exception {
        try (ShadowClusterRig rig = slowImages("producer-overdue")) {
            final Member leader = rig.awaitLeader(null);
            final Member d = rig.members.get(ShadowProducerRoleTest.designated(rig, leader.id));
            rig.adopt(rig.connect(SessionClass.ADMIN, leader));
            final Client tool = rig.connect(SessionClass.TOOL, leader);
            ShadowProducerRoleTest.awaitArmed(rig);

            assertNull("the first is skipped", ShadowProducerRoleTest.written(rig, d, snapshotUnderLoad(rig, tool)));
            assertNull("the second is skipped", ShadowProducerRoleTest.written(rig, d, snapshotUnderLoad(rig, tool)));
            final long p3 = snapshotUnderLoad(rig, tool);
            rig.await(() -> ShadowProducerRoleTest.written(rig, d, p3) != null, 60_000, "the third image at " + p3);
            assertEquals("1", series(d, "shadow_producer_overdue_taken_total"));
            assertEquals("2", series(d, "shadow_producer_deferred_window_total"));
            rig.pumpMs(6_000);
            assertEquals("one producer is no pair", "3", series(d, "shadow_snapshots_without_pair"));
            assertTrue(Long.parseLong(series(d, "shadow_disk_full_seconds")) > 0);
            assertEquals("-1", series(leader, "shadow_snapshots_without_pair"));
        }
    }

    /**
     * No image was measured yet, so the time is the estimate at every snapshot: a measured time that puts an image off is
     * given up, and the one after it goes by the size of the state.
     */
    @Test(timeout = 600_000)
    public void noneIsTakenWhileAMemberIsAwayUntilTheDiskFills() throws Exception {
        try (ShadowClusterRig rig = slowImages("producer-overdue-away")) {
            final Member leader = rig.awaitLeader(null);
            final Member d = rig.members.get(ShadowProducerRoleTest.designated(rig, leader.id));
            final Member other = rig.members.get(3 - leader.id - d.id);
            rig.adopt(rig.connect(SessionClass.ADMIN, leader));
            final Client tool = rig.connect(SessionClass.TOOL, leader);
            ShadowProducerRoleTest.awaitArmed(rig);

            rig.kill(other);
            for (int i = 0; i < 4; i++) {
                final long p = snapshotUnderLoad(rig, tool);
                assertNull("member " + other.id + " is away: none is taken at " + p,
                        ShadowProducerRoleTest.written(rig, d, p));
            }
            assertEquals("4", series(d, "shadow_producer_deferred_window_total"));
            assertEquals("0", series(d, "shadow_producer_overdue_taken_total"));
            assertEquals("0", series(d, "shadow_producer_overdue_taken_disk_total"));

            ServiceProbe.producerFault(d.service, "diskUsedPct", 75);
            final long p = snapshotUnderLoad(rig, tool);
            rig.await(() -> ShadowProducerRoleTest.written(rig, d, p) != null, 60_000, "an image all the same at " + p);
            assertEquals("1", series(d, "shadow_producer_overdue_taken_disk_total"));
        }
    }

    /** Three members whose images outlast the log window. */
    private static ShadowClusterRig slowImages(final String name) throws Exception {
        final ShadowClusterRig rig = new ShadowClusterRig(PORT_BASE, name, 3, "4m|rcv-wnd=256k|so-rcvbuf=256k", 0);
        for (final Member m : rig.members) {
            m.settings = ShadowProducerRoleTest.producerSettings("SHADOW_PRODUCER_SERIALIZE_ESTIMATE_MS", "1500");
            m.beforeLaunch = svc -> {
                ServiceProbe.producerFault(svc, "producerSerializeDelayMs", 1_500L);
                ServiceProbe.producerFault(svc, "diskUsedPct", 50); // this host's disk decides nothing here
            };
        }
        rig.bootAll();
        return rig;
    }

    private static String series(final Member m, final String name) {
        return ServiceProbe.seriesValue(ServiceProbe.metricsText(m.service), name);
    }

    /** Eleven seconds of load, the guard's rate window, then a snapshot; long enough for the look at the others. */
    private static long snapshotUnderLoad(final ShadowClusterRig rig, final Client tool) throws Exception {
        final long end = System.currentTimeMillis() + 11_000;
        while (System.currentTimeMillis() < end) {
            tool.deposits(100);
            rig.pumpMs(20);
        }
        final long p = rig.snapshotAll();
        rig.pumpMs(3_000);
        return p;
    }
}
