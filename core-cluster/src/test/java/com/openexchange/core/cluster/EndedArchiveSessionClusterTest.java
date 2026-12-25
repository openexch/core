// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ShadowClusterRig.Client;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.ClusterConfig;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import org.junit.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertTrue;

/**
 * Three members whose archives end a control session that nobody reads: a member's snapshots must not depend on a
 * session that was opened long ago. The members' clients get the smallest response window (64k) and the
 * archive pings every 20 ms, so an unread session ends after about 15 s instead of hours.
 */
public class EndedArchiveSessionClusterTest {

    private static final int PORT_BASE = 31_000;
    private static final long PING_MS = 20;
    /** The window of a 64k term holds 512 pings; the archive then retries for its connect timeout (5 s). */
    static final long SESSION_ENDED_MS = 512 * PING_MS + 5_000 + 2_000;

    static void shortSessions(final ClusterConfig cfg) {
        cfg.clusteredServiceContext().archiveContext().controlResponseChannel("aeron:ipc?term-length=64k");
        cfg.aeronArchiveContext().controlResponseChannel("aeron:ipc?term-length=16m"); // the rig's own client
        cfg.archiveContext().sessionLivenessCheckIntervalNs(TimeUnit.MILLISECONDS.toNanos(PING_MS));
    }

    /**
     * Every member takes a full snapshot at the same log position, so a session that ended on all of them would fail the
     * snapshot on all of them at once.
     */
    @Test
    public void aSecondFullSnapshotAfterTheSessionsEndedIsTakenByEveryMember() throws Exception {
        try (ShadowClusterRig rig = new ShadowClusterRig(PORT_BASE, "ended-session-full")) {
            for (final Member m : rig.members) {
                m.settings = StubStory.off();
                m.afterConfig = member -> shortSessions(member.cfg);
            }
            rig.bootAll();
            final Member leader = rig.awaitLeader(null);
            rig.adopt(rig.connect(SessionClass.ADMIN, leader));
            final Client tool = rig.connect(SessionClass.TOOL, leader).withIdentity();
            tool.deposits(50);
            final long first = rig.snapshotAll();
            rig.pumpMs(SESSION_ENDED_MS);
            tool.deposits(50);
            final long second = rig.snapshotAll();
            assertTrue("a later snapshot: " + first + " then " + second, second > first);
            tool.deposits(50); // answered: the cluster goes on
            for (final Member m : rig.members) {
                assertTrue("member " + m.id + " halted: " + m.halts, m.halts.isEmpty());
                // not at once: the consensus module leaves its SNAPSHOT state a moment later
                rig.await(() -> ServiceProbe.ready(m.service), 10_000,
                        () -> "member " + m.id + ": " + ServiceProbe.readiness(m.service));
            }
        }
    }
}
