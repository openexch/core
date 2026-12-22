// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ShadowClusterRig.Client;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.ServiceThreadProbes;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;

/**
 * A refused registration in a real three-member cluster: the client reads the refusal before the cluster closes its
 * session, and every member drops the session at the same log position, also a member that replays the log.
 */
public class RefusedSessionClusterTest {

    private static final int PORT_BASE = 27600; // members 27600/27700/27800
    private static final int REFUSALS = 5;

    @Test(timeout = 240_000)
    public void theClientReadsTheRefusalAndEveryMemberClosesAtTheSamePosition() throws Exception {
        try (ShadowClusterRig rig = new ShadowClusterRig(PORT_BASE, "refused-session")) {
            rig.bootAll();
            final Member leader = rig.awaitLeader(null);
            final Member host = rig.followerOtherThan(leader, null);
            for (int i = 0; i < REFUSALS; i++) {
                final Client c = rig.connect(SessionClass.BRIDGE, host);
                final UnsafeBuffer buf = new UnsafeBuffer(new byte[128]);
                c.offer(buf, TestAuth.encodeRegisterSession(buf, 0x8E7L, SessionClass.BRIDGE, false, true, false, false,
                        false, false, false, false));
                rig.await(() -> c.in.closedBy != null, 30_000, "the refused session must be closed");
                assertEquals("refusals read before the close", 1L, c.in.count(f ->
                        f.startsWith("ADMINACK ref=80 result=REJECTED reason=NOT_RESUMABLE")));
                rig.forget(c);
            }
            rig.await(() -> rig.live().stream().allMatch(m -> ServiceThreadProbes.sessionCloses(m.service).size() >= REFUSALS),
                    30_000, "every member must apply the closes");
            final List<String> closes = ServiceThreadProbes.sessionCloses(leader.service);
            for (final Member m : rig.live()) {
                assertEquals("member " + m.id, closes, ServiceThreadProbes.sessionCloses(m.service));
            }
            final Member replayed = rig.followerOtherThan(leader, host);
            rig.kill(replayed);
            rig.restart(replayed);
            rig.await(() -> ServiceThreadProbes.sessionCloses(replayed.service).size() >= closes.size(), 60_000,
                    "the restarted member must replay the closes");
            assertEquals("replayed", closes, ServiceThreadProbes.sessionCloses(replayed.service));
        }
    }
}
