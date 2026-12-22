// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ReplicaReGenesisMatrixTest.ExtraElection;
import com.openexchange.core.cluster.ReplicaReGenesisMatrixTest.Running;
import org.junit.Test;

import static com.openexchange.core.cluster.ReplicaReGenesisMatrixTest.PORT_BASE_RUNNING_FOLLOWS;
import static com.openexchange.core.cluster.ReplicaReGenesisMatrixTest.untilWindowA;

/**
 * The window-A row of {@link ReplicaReGenesisStandbyWindowTest} with the two clusters in different leadership terms.
 * The held ALIGNED image is refused by its term and never compared, so the genesis check alone has to fence, and the
 * STANDBY of the window is purged as well. The {@code GENESIS_CHECK_OFF} control there covers the same shape without
 * the check whenever its clusters elect different terms.
 *
 * <p>A class of its own for the fork timeout: that class is already close to it when window A needs every attempt.</p>
 */
public class ReplicaReGenesisOtherTermTest {

    @Test(timeout = 1_700_000)
    public void aNewHistoryInAnotherTermIsFencedAndPurged() throws Exception {
        final Running main = untilWindowA(PORT_BASE_RUNNING_FOLLOWS, "follows-other-term", ReplicaRig.off(),
                ExtraElection.OLD_CLUSTER);
        if (main.standby > 0 && main.oldTerm == main.newTerm) {
            throw new AssertionError("follows-other-term precondition: both clusters in term " + main.oldTerm);
        }
        ReplicaReGenesisStandbyWindowTest.assertFencedAndPurged(main, "follows-other-term");
    }
}
