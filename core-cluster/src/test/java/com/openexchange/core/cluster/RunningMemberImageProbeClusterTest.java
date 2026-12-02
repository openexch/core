// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import org.junit.Test;

import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The image probe of a running member never writes into its engine. A member restarted after the story replays it
 * while a second thread encodes that member's image as fast as it can, through {@link
 * ServiceProbe#imageOnServiceThread} (the encode runs on the service thread between applies); the member's image then
 * becomes equal to the leader's. The same shape with the encode on the probing thread ({@code ServiceProbe.image})
 * left the restarted member's first order event ring record all zeros for good: the ring allocates a chunk on first
 * touch, and the probe's allocation replaced the chunk the apply had just written (the nightly's "images never became
 * equal (sizes 7247 vs 7247)", ring section, first record).
 */
public class RunningMemberImageProbeClusterTest {

    private static final int PORT_BASE = 16600;

    @Test(timeout = 600_000)
    public void aProbeEncodingARestartedMemberDuringItsReplayLeavesItsImageEqualToTheLeaders() throws Exception {
        try (ReplicaRig r = new ReplicaRig(new ShadowClusterRig(PORT_BASE, "image-probe", 3, "64k", 64 * 1024))) {
            r.bootAll();
            final Member leader = r.rig.awaitLeader(null);
            final Member f1 = r.rig.followerOtherThan(leader, null);
            final Member f2 = r.rig.followerOtherThan(leader, f1);
            r.story(f1, 4);
            r.rig.kill(f2);
            r.rig.restart(f2);
            final AtomicBoolean stop = new AtomicBoolean();
            final AtomicLong encodes = new AtomicLong();
            final AtomicReference<Throwable> failure = new AtomicReference<>();
            final Thread probe = new Thread(() -> {
                while (!stop.get()) {
                    try {
                        ServiceProbe.imageOnServiceThread(f2.service, ShadowClusterRig.IMAGE_PROBE_MS);
                        encodes.incrementAndGet();
                    } catch (final IllegalStateException notYet) {
                        // before the first duty cycle, or the encode of a pre-genesis engine: probe again
                    } catch (final Throwable t) {
                        failure.compareAndSet(null, t);
                        return;
                    }
                }
            }, "image-probe");
            probe.start();
            try {
                r.rig.awaitImagesEqual(f2, leader, 60_000);
            } finally {
                stop.set(true);
                probe.join();
            }
            assertNull("the probing thread failed", failure.get());
            assertTrue("the probing thread encoded the restarted member's image during its replay: " + encodes,
                    encodes.get() > 0);
            System.out.println("GREEN image probe: member " + f2.id + " encoded " + encodes + " times on its service"
                    + " thread while it replayed; its image equals the leader's");
        }
    }
}
