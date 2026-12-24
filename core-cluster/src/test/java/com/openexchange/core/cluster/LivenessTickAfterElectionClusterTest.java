// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ShadowClusterRig.Client;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.ServiceThreadProbes;
import io.aeron.cluster.service.Cluster;
import org.junit.Test;

import java.util.LinkedHashSet;
import java.util.Set;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The log never goes idle while there is a leader. The core leader arms its liveness tick
 * ({@code LIVENESS_TICK_MS}, 500 ms) when it gains leadership, not at the next ingress message, so after an election
 * with connected but quiet sessions the new leader's commit position advances within 1 s (cluster time keeps moving,
 * which is what the replica's time-lag readiness input reads). The egress drain backstop plays no part: it is armed
 * only while egress is pending.
 *
 * <p>E7c guard: any later change to the timer policy must keep a liveness tick of at most 1 s; this test is that
 * guard.</p>
 */
public class LivenessTickAfterElectionClusterTest {

    private static final int PORT_BASE = 14000;
    /** E7c: the liveness tick bound. */
    static final long TICK_BOUND_MS = 1_000;

    @Test(timeout = 300_000)
    public void theCommitPositionAdvancesWithinOneSecondAfterALeaderChangeWithQuietSessions() throws Exception {
        try (ShadowClusterRig rig = new ShadowClusterRig(PORT_BASE, "replica-liveness-tick")) {
            rig.bootAll();
            final Member leader = rig.awaitLeader(null);
            final Member host = rig.followerOtherThan(leader, null);
            final Client admin = rig.connect(SessionClass.ADMIN, host);
            rig.adopt(admin);
            final Client tool = rig.connect(SessionClass.TOOL, host);
            tool.deposits(3);

            // precondition: the first leader's term event armed the liveness tick, so the quiet log ticks
            final String before = advance(rig, leader, "before the leader change");
            System.out.println("[E7a] first leader " + leader.id + ": " + before);

            long term = ServiceThreadProbes.lastTerm(leader.service).id();
            rig.kill(leader);
            final long killedAt = System.nanoTime();
            final Set<String> withoutQuorum = new LinkedHashSet<>();
            while (true) {
                // from the term that a quorum committed: before it no timer can fire. No session sends anything
                final SweepAfterElectionClusterTest.Applied a =
                        SweepAfterElectionClusterTest.awaitOwnTerm(rig, term, killedAt, withoutQuorum);
                term = a.term().id();
                final long firedMs = awaitTick(rig, a);
                if (firedMs < 0) {
                    withoutQuorum.add("member " + a.leader().id + " after it applied term " + term);
                    continue;
                }
                final String after = advance(rig, a.leader(), "after the leader change with quiet sessions");
                assertFalse("the sessions stayed connected (quiet, not closed)", tool.session.client.isClosed());
                System.out.println("GREEN E7a liveness tick after election: leader " + a.leader().id + " fired " + firedMs
                        + " ms after it applied term " + term + ", then " + after + "; leaders without a quorum before: "
                        + withoutQuorum);
                return;
            }
        }
    }

    /**
     * The milliseconds from the applied term to the first tick of its leader, which never led before; -1 when it lost its
     * quorum. The commit position alone does not show the tick: a new term brings other timer entries of its own.
     */
    private static long awaitTick(final ShadowClusterRig rig, final SweepAfterElectionClusterTest.Applied a) {
        final Member m = a.leader();
        final long[] at = {-1};
        final long watchMs = TICK_BOUND_MS + 3 * rig.leaderHeartbeatTimeoutMs;
        rig.await(() -> {
            final long ms = (System.nanoTime() - a.term().appliedAtNs()) / 1_000_000;
            if (m.service.livenessTimerFires() > 0) {
                at[0] = ms;
                return true;
            }
            return !leads(a) || ms > watchMs;
        }, watchMs + 5_000, "tick poll");
        if (at[0] < 0 && !leads(a)) {
            return -1;
        }
        assertTrue("LATE TICK: leader " + m.id + " kept its quorum and its liveness tick "
                + (at[0] < 0 ? "did not fire within " + watchMs : "fired only " + at[0]) + " ms after it applied term "
                + a.term().id() + " (bound " + TICK_BOUND_MS + " ms)", at[0] >= 0 && at[0] <= TICK_BOUND_MS);
        return at[0];
    }

    private static boolean leads(final SweepAfterElectionClusterTest.Applied a) {
        return a.leader().role() == Cluster.Role.LEADER
                && ServiceThreadProbes.lastTerm(a.leader().service).id() == a.term().id();
    }

    /** Polls the leader's commit position for {@link #TICK_BOUND_MS}; fails with the named text if it never moves. */
    private static String advance(final ShadowClusterRig rig, final Member leader, final String when) {
        final long p0 = commit(leader);
        final long t0 = System.currentTimeMillis();
        final long[] p = {p0};
        final long[] at = {-1};
        try {
            rig.await(() -> {
                p[0] = commit(leader);
                if (p[0] > p0) {
                    at[0] = System.currentTimeMillis() - t0;
                    return true;
                }
                return System.currentTimeMillis() - t0 > TICK_BOUND_MS;
            }, TICK_BOUND_MS + 5_000, "commit poll");
        } catch (final AssertionError timeout) {
            // the poll above ends itself at the bound; a rig timeout is the same verdict
        }
        if (at[0] < 0) {
            throw new AssertionError("E7a: the commit position did not advance within " + TICK_BOUND_MS + " ms "
                    + when + " (member " + leader.id + " commit " + p0 + " -> " + p[0] + "): the log is idle while"
                    + " there is a leader");
        }
        return "commit " + p0 + " -> " + p[0] + " within " + at[0] + " ms";
    }

    private static long commit(final Member m) {
        return m.cfg.consensusModuleContext().commitPositionCounter().get();
    }
}
