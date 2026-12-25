// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.shadow.ShadowEntry;
import com.openexchange.cluster.shadow.ShadowKind;
import com.openexchange.core.cluster.ShadowClusterRig.Client;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import io.aeron.cluster.service.Cluster;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.agrona.concurrent.IdleStrategy;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.LockSupport;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * A leader change without a process restart, long after the members opened their archive sessions. The old leader's
 * consensus module stops for 3 s, another member takes over, and the same processes go on in their new roles: the new
 * designated follower wrote no shadow before, and the old leader pulled none. Three members and a replica, two producers.
 */
public class LeaderChangeWithOldSessionsClusterTest {

    private static final int PORT_BASE = 31_000;
    private static final int SEGMENT = 64 * 1024;
    private static final long PAUSE_MS = 3_000;
    /** Longer than a pull may take before it is given up (SHADOW_PULL_TIMEOUT_MS). */
    private static final long WAIT_MS = Long.getLong("core.old.sessions.wait.ms", 150_000);
    /** Waits for the pulls and the purge with ended sessions too, and prints what happened. */
    private static final boolean REPORT_ALL = Boolean.getBoolean("core.old.sessions.report");

    /** Backs off like the rig's members, and stands still until a given time. */
    private static final class Pausable implements IdleStrategy {
        private final BackoffIdleStrategy delegate = new BackoffIdleStrategy();
        private final long[] untilNs;

        Pausable(final long[] untilNs) {
            this.untilNs = untilNs;
        }

        private void pause() {
            long left;
            synchronized (untilNs) {
                left = untilNs[0] == 0 ? 0 : untilNs[0] - System.nanoTime();
            }
            for (final long end = System.nanoTime() + left; left > 0; left = end - System.nanoTime()) {
                LockSupport.parkNanos(left);
            }
        }

        @Override
        public void idle(final int workCount) {
            pause();
            delegate.idle(workCount);
        }

        @Override
        public void idle() {
            pause();
            delegate.idle();
        }

        @Override
        public void reset() {
            delegate.reset();
        }
    }

    /**
     * The archive ended every session that nobody read: the new producer still writes its image. The pulls and the
     * purge are asked for only with {@code -Dcore.old.sessions.report=true}: the puller comes from cluster-kit, and in
     * 0.1.70 it does not read the responses of its own clients. As soon as the pom takes cluster-kit 0.1.77 this test
     * must ask for all three, like {@link #theNewRolesWritePullAndPurge()}.
     */
    @Test(timeout = 900_000)
    public void theNewProducerWritesAfterTheSessionsEnded() throws Exception {
        story(true);
    }

    /** The members as configured: the new producer writes, both followers pull, and every member purges its log. */
    @Test(timeout = 900_000)
    public void theNewRolesWritePullAndPurge() throws Exception {
        story(false);
    }

    private static boolean happens(final ShadowClusterRig rig, final java.util.function.BooleanSupplier done) {
        try {
            rig.await(done, WAIT_MS, "not within " + WAIT_MS + " ms");
            return true;
        } catch (final AssertionError late) {
            return false;
        }
    }

    private static void story(final boolean sessionsEnd) throws Exception {
        final long[][] pausedUntil = new long[3][1];
        try (ReplicaRig r = new ReplicaRig(new ShadowClusterRig(PORT_BASE, "old-sessions-" + sessionsEnd, 3, "64k",
                SEGMENT))) {
            final ShadowClusterRig rig = r.rig;
            final com.openexchange.cluster.replica.ReplicaConfig cfg = r.builder(ReplicaRig.SLOT, "replica").build();
            for (final Member m : rig.members) {
                final List<Member> peers = new ArrayList<>(rig.members);
                peers.remove(m);
                m.settings = ShadowProducerRoleTest.producerSettings("SHADOW_PULL_SOURCES", cfg.archiveControlEndpoint()
                        + "," + rig.sources(peers.toArray(new Member[0])), "SHADOW_PULL_PERIOD_MS", "1000",
                        "SHADOW_ANCHOR_RULE", "two-producers");
                m.afterConfig = member -> {
                    member.cfg.consensusModuleContext().idleStrategySupplier(() -> new Pausable(pausedUntil[member.id]));
                    if (sessionsEnd) {
                        EndedArchiveSessionClusterTest.shortSessions(member.cfg);
                    }
                };
            }
            r.bootAll();
            final Member old = rig.awaitLeader(null);
            final Member host = rig.followerOtherThan(old, null);
            r.story(host, 4);
            r.startReplica(cfg);
            r.awaitBootstrapped(ReplicaRig.WAIT_MS);
            r.awaitCaughtUp(60_000);
            ShadowProducerRoleTest.awaitArmed(rig);
            r.tool.deposits(400);
            if (sessionsEnd) {
                rig.pumpMs(EndedArchiveSessionClusterTest.SESSION_ENDED_MS);
            }

            synchronized (pausedUntil[old.id]) {
                pausedUntil[old.id][0] = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(PAUSE_MS);
            }
            final Member leader = rig.awaitLeader(old);
            // a follower by role, and ready as of the last poll, before its own election has even begun
            final long[] readySince = {0};
            rig.await(() -> {
                final long now = System.nanoTime();
                if (old.role() != Cluster.Role.FOLLOWER || !ServiceProbe.ready(old.service)
                        || ServiceProbe.leadershipTermId(old.service) != ServiceProbe.leadershipTermId(leader.service)) {
                    readySince[0] = 0;
                    return false;
                }
                readySince[0] = readySince[0] == 0 ? now : readySince[0];
                return now - readySince[0] > TimeUnit.SECONDS.toNanos(1);
            }, 60_000, () -> "the old leader follows: " + ServiceProbe.readiness(old.service));
            assertEquals("the old leader's process went on", 1, old.starts);
            final Member producer = rig.members.get(ShadowProducerRoleTest.designated(rig, leader.id));
            final List<Member> followers = new ArrayList<>(rig.members);
            followers.remove(leader);
            r.awaitCaughtUp(60_000);
            final Client tool = rig.connect(SessionClass.TOOL, host).withIdentity();
            final long[] pulled = new long[3];
            final long[] start = new long[3];
            for (final Member m : rig.members) {
                pulled[m.id] = ServiceProbe.pull(m.service, "shadow_pull_total");
                start[m.id] = rig.logStart(m);
            }

            // With ended sessions one image is the whole claim: the housekeeping that keeps the writer's session runs on
            // the log pruner's thread, and the pruner of cluster-kit 0.1.70 stops when its own session ended.
            final int snapshots = sessionsEnd && !REPORT_ALL ? 1 : 3;
            boolean wrote = true;
            for (int s = 0; s < snapshots && wrote; s++) {
                tool.deposits(1_500); // more than a segment of log
                final long p = ShadowProducerRoleTest.snapshotForShadow(rig, producer);
                wrote = happens(rig, () -> ShadowProducerRoleTest.written(rig, producer, p) != null);
                if (wrote) {
                    final ShadowEntry image = ShadowProducerRoleTest.written(rig, producer, p);
                    assertEquals("the image of the new producer and of the replica at " + p,
                            r.awaitVerified(p, ShadowKind.ALIGNED, 120_000).representative().header().payloadDigest(),
                            image.header().payloadDigest());
                }
            }
            final String who = "leader " + old.id + " -> " + leader.id + ", producer " + producer.id;
            if (sessionsEnd && !REPORT_ALL) {
                assertTrue("no shadow of the new producer (" + who + ")", wrote);
                return;
            }
            final StringBuilder missing = new StringBuilder(wrote ? "" : " no shadow of the new producer;");
            for (final Member m : followers) {
                if (!happens(rig, () -> ServiceProbe.pull(m.service, "shadow_pull_total") > pulled[m.id])) {
                    missing.append(" member ").append(m.id).append(" pulled nothing;");
                }
            }
            for (final Member m : rig.members) {
                if (!happens(rig, () -> rig.logStart(m) > start[m.id])) {
                    missing.append(" member ").append(m.id).append(" purged nothing (").append(start[m.id]).append(");");
                }
            }
            System.out.println("[TEST] sessions ended=" + sessionsEnd + ", " + who + ": "
                    + (missing.length() == 0 ? "written, pulled and purged on every member" : missing));
            assertEquals(who, "", missing.toString());
        }
    }
}
