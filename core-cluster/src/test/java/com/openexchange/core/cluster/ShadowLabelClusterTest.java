// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.replica.ReplicaConfig;
import com.openexchange.cluster.shadow.ProducerKind;
import com.openexchange.cluster.shadow.ShadowKind;
import com.openexchange.cluster.testkit.RecordedLog;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import com.openexchange.core.infrastructure.persistence.TestShadowProducer.Who;
import org.junit.Test;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * Restores of a three-member cluster with a replica, by what the image says it is an image of: a follower meets, at the
 * snapshot's own position, an older image under that position and a copy of another format version, refuses both by
 * name and restores from the next path; then the leader is lost and comes back, across the leader change, from a copy
 * it pulls from the replica. Both images equal the leader's.
 */
public class ShadowLabelClusterTest {

    private static final int PORT_BASE = 30300;
    private static final int SEGMENT = 64 * 1024;

    @Test
    public void aFollowerPassesOverMislabelledCopiesAndAnOldLeaderRestoresFromTheReplica() throws Exception {
        try (ReplicaRig r = new ReplicaRig(new ShadowClusterRig(PORT_BASE, "shadow-label", 3, "64k", SEGMENT))) {
            final ReplicaConfig cfg = r.builder(ReplicaRig.SLOT, "replica").build();
            for (final Member m : r.rig.members) {
                m.settings = ShadowClusterRig.shadowSettings("SHADOW_PULL_SOURCES", cfg.archiveControlEndpoint(),
                        "SHADOW_PULL_PERIOD_MS", "1000", "SHADOW_DEEP_READ_PACE_MS", "0");
            }
            r.bootAll();
            final Member leader = r.rig.awaitLeader(null);
            final Member f = r.rig.followerOtherThan(leader, null);
            final Member g = r.rig.followerOtherThan(leader, f);
            r.story(g, 4);
            r.tool.deposits(300);
            final long pCm = r.rig.snapshotAll();
            r.tool.deposits(80);
            r.rig.awaitImagesEqual(f, leader, 60_000);

            // at P_cm: S(x) under P_cm's own label, and a version 1 copy; below it a genuine one
            final RecordedLog log = r.rig.captureCommitted(f);
            final int cm = StubStory.indexOf(log, pCm);
            final long x = log.positions()[cm - 20];
            final long base = log.positions()[cm - 6];
            final int name = 200;
            r.rig.producer(f).produceRelabelled(new Who(ProducerKind.FOLLOWER, name), log, x, pCm);
            r.rig.producer(f).produceOldFormat(new Who(ProducerKind.FOLLOWER, name + 1), log, pCm);
            assertTrue(r.rig.producer(f).produce(new Who(ProducerKind.FOLLOWER, name + 2), log, base).ok());
            r.rig.tee.clear();
            r.rig.kill(f);
            r.tool.deposits(40);
            r.rig.restart(f);
            r.rig.awaitReady(f, 120_000);
            r.rig.awaitImagesEqual(f, leader, 60_000);
            assertTrue(f.halts.toString(), f.halts.isEmpty());
            final String path = StubStory.line(r.rig.tee.lines, "restored path=");
            assertTrue(path, path.contains("restored path=TAIL P_s=" + base + " "));
            assertEquals("the older image under P_cm", 1, ServiceProbe.refused(f.service, "LABEL_MISMATCH"));
            assertEquals("the copy of another format", 1, ServiceProbe.refused(f.service, "VERSION_UNSUPPORTED"));
            System.out.println("GREEN label: " + path.trim());

            // the replica shadows a snapshot of each leader; the old leader holds no copy and pulls one from it
            r.startReplica(cfg);
            r.awaitBootstrapped(ReplicaRig.WAIT_MS);
            r.awaitCaughtUp(60_000);
            r.tool.deposits(300);
            r.depositUntilCommitPast(SEGMENT + SEGMENT / 4);
            final long p1 = r.rig.snapshotAll();
            r.awaitVerified(p1, ShadowKind.ALIGNED, 120_000);
            assertTrue("the leader holds no shadow",
                    ShadowPullerClusterTest.shadowRecordings(r.rig, leader).isEmpty());
            final long boundary = p1 / SEGMENT * SEGMENT;
            assertEquals("the leader's log no longer starts at 0", boundary, r.rig.purgeLogTo(leader, boundary));
            r.moveClientsTo(f);
            r.rig.kill(leader);
            final Member next = r.rig.awaitLeader(leader);
            r.moveClientsTo(next);
            r.tool.deposits(200);
            final long p2 = r.rig.snapshotAll();
            assertTrue(p2 > p1);
            r.awaitVerified(p2, ShadowKind.ALIGNED, 120_000);
            r.tool.deposits(40);
            r.rig.tee.clear();
            r.rig.errTee.clear();
            r.rig.restart(leader);
            r.rig.awaitReady(leader, 180_000);
            assertTrue(leader.halts + " " + r.rig.errTee.lines, leader.halts.isEmpty());
            final String pulled = StubStory.line(r.rig.tee.lines, "[shadow restore] 3b pulled shadow");
            assertNotNull("restored from a pulled copy: " + r.rig.tee.lines, pulled);
            r.rig.awaitImagesEqual(leader, next, 90_000);
            System.out.println("GREEN old leader from the replica: " + pulled.trim() + "; "
                    + StubStory.line(r.rig.tee.lines, "restored path="));
        }
    }
}
