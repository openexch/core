// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.infrastructure.InfrastructureConstants;
import org.junit.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotSame;

/**
 * The process rigs' test sessions after a wait that does not poll them, on driver processes (the production mode).
 * The cluster closes a session that sent no keep-alive for its session timeout and drops what that session offers
 * afterwards: the offers succeed and no answer comes. A rig wait longer than the timeout (a member restart, a catch-up
 * wait on {@code /metrics}, a pause) followed by deposits on the old TOOL session waited out the full ack deadline for
 * acks the cluster would never send. The rig now replaces a session idle for half the timeout before it sends on it.
 */
public class IdleRigSessionProcessTest {

    @Test(timeout = 600_000)
    public void depositsAfterAnUnpolledWaitLongerThanTheSessionTimeoutAreAcknowledged() throws Exception {
        try (ArchiveRestartRig rig = new ArchiveRestartRig("idle-rig-session-", 18_300, false)) {
            rig.start();
            rig.load(20);
            final CoreRestoreRig.Session before = rig.clients.tool;
            // no poll and no keep-alive for longer than the session timeout: the cluster closes the session
            Thread.sleep(TimeUnit.NANOSECONDS.toMillis(InfrastructureConstants.SESSION_TIMEOUT_NS) + 2_000);
            rig.load(20);
            assertNotSame("the idle TOOL session was replaced before the deposits", before, rig.clients.tool);
            assertEquals("every deposit acknowledged on the new session", 40, rig.clients.tool.in.lastDepositAckCorr);
        }
    }
}
