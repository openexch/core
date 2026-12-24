// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.infrastructure.persistence.CoreClusteredService;
import com.openexchange.core.infrastructure.persistence.ServiceThreadProbes;
import io.aeron.cluster.service.Cluster;
import org.junit.Test;

import java.util.LinkedHashSet;
import java.util.Set;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * Money path, same shape as the drain belt: the deadline sweep is re-armed after an election. With
 * GTD deadlines pending and connected but quiet sessions, the new leader's sweep fires within its interval
 * ({@code SWEEP_PERIOD_MS}, 100 ms) after it applied its term, instead of waiting for the next ingress message. The
 * NewLeadershipTermEvent is the first legal callback after the gain (scheduling is refused inside onRoleChange);
 * {@code armSweepIfNeeded()} is a no-op when the index is empty. No new timer site ({@code scheduleTimer(} stays at 2).
 */
public class SweepAfterElectionClusterTest {

    private static final int PORT_BASE = 16000;
    /** {@code CoreClusteredService.SWEEP_PERIOD_MS}. */
    static final long SWEEP_PERIOD_MS = 100;
    /** The interval plus scheduling slack: the sweep must fire within this after the new term is applied. */
    static final long BOUND_MS = 10 * SWEEP_PERIOD_MS;

    /**
     * The gateway client's new-leader timeout. Aeron's default is 2 x the members' leader heartbeat
     * timeout (the rig's 1 s, so 2 s), and an election after the kill takes 2 038..2 320 ms here
     * (measured before the fix): a client whose egress image closed at the kill timed out before the
     * NewLeaderEvent and closed. A test setting, not a product defect: the earlier precondition retry is removed.
     */
    static final long CLIENT_NEW_LEADER_TIMEOUT_MS = 10_000;

    /** Longer than the leader heartbeat timeout of the rig: the first leader of the election gives up. */
    private static final long HELD_BACK_MS = 2_000;
    private static final long ELECTIONS_MS = 60_000;

    @Test(timeout = 900_000)
    public void theDeadlineSweepFiresWithinItsIntervalAfterALeaderChangeWithQuietSessions() throws Exception {
        sweepAfterALeaderChange(PORT_BASE, 0);
    }

    /**
     * The remaining follower votes and then joins the new term late. Until it does, the new leader has no quorum: its term
     * is not committed and no timer can fire. The sweep starts all the same once a term is.
     */
    @Test(timeout = 900_000)
    public void theDeadlineSweepStartsWithTheFirstTermThatGetsAQuorum() throws Exception {
        sweepAfterALeaderChange(PORT_BASE, HELD_BACK_MS);
    }

    private static void sweepAfterALeaderChange(final int portBase, final long heldBackMs) throws Exception {
        try (ReplicaRig r = new ReplicaRig(portBase, "replica-sweep-" + heldBackMs)) {
            r.rig.clientNewLeaderTimeoutNs = TimeUnit.MILLISECONDS.toNanos(CLIENT_NEW_LEADER_TIMEOUT_MS + 2 * heldBackMs);
            final HeldBackMember[] hold = new HeldBackMember[r.rig.members.size()];
            for (final Member m : r.rig.members) {
                hold[m.id] = new HeldBackMember();
                m.afterConfig = member -> hold[member.id].install(member.cfg.consensusModuleContext());
            }
            r.bootAll();
            final Member leader = r.rig.awaitLeader(null);
            final Member host = r.rig.followerOtherThan(leader, null);
            r.story(host, 2); // GTD orders, expiring in a day: the deadline index is non-empty
            final long before = leader.service.sweepTimerFires();
            r.rig.pumpMs(500);
            assertTrue("precondition: the first leader's sweep ticks (" + before + " -> "
                    + leader.service.sweepTimerFires() + ")", leader.service.sweepTimerFires() > before);
            final long oldTerm = ServiceThreadProbes.lastTerm(leader.service).id();

            r.rig.kill(leader);
            if (heldBackMs > 0) {
                final Member third = r.rig.followerOtherThan(host, null);
                hold[host.id].holdWhenElected(third.cfg.consensusModuleContext(), heldBackMs);
                hold[third.id].holdWhenElected(host.cfg.consensusModuleContext(), heldBackMs);
            }
            final long killedAt = System.nanoTime();
            // no session sends anything from here on
            final Set<String> withoutQuorum = new LinkedHashSet<>();
            long after = oldTerm;
            while (true) {
                final Applied a = awaitOwnTerm(r, after, killedAt, withoutQuorum);
                final long firedMs = awaitSweep(r, a);
                if (firedMs == LOST_QUORUM) {
                    withoutQuorum.add("member " + a.leader.id + " after it applied term " + a.term.id());
                    after = a.term.id();
                    continue;
                }
                assertFalse("the sessions stayed connected (quiet, not closed)", r.gw.session.client.isClosed());
                final boolean held = hold[0].held() || hold[1].held() || hold[2].held();
                assertEquals("fixture: a follower was held back", heldBackMs > 0, held);
                if (held) {
                    final long appliedMs = (a.term.appliedAtNs() - killedAt) / 1_000_000;
                    assertTrue("fixture: the term was applied " + appliedMs + " ms after the kill", appliedMs > heldBackMs);
                }
                System.out.println("GREEN sweep after election: leader " + a.leader.id + " fired " + firedMs + " ms after it applied"
                        + " term " + a.term.id() + ", held back " + heldBackMs + " ms; leaders without a quorum before: "
                        + withoutQuorum);
                return;
            }
        }
    }

    private record Applied(Member leader, ServiceThreadProbes.Term term) { }

    /** A leader that has applied the term it leads, which takes a quorum. */
    private static Applied awaitOwnTerm(final ReplicaRig r, final long after, final long killedAt,
                                        final Set<String> withoutQuorum) {
        final Applied[] found = new Applied[1];
        final Member[] last = new Member[1];
        r.rig.await(() -> {
            Member leads = null;
            for (final Member m : r.rig.live()) {
                if (m.role() == Cluster.Role.LEADER) {
                    leads = m;
                    final ServiceThreadProbes.Term t = ServiceThreadProbes.lastTerm(m.service);
                    if (t != null && t.id() > after && t.leaderMemberId() == m.id) {
                        found[0] = new Applied(m, t);
                    }
                }
            }
            if (last[0] != null && last[0] != leads && found[0] == null) {
                withoutQuorum.add("member " + last[0].id + " before it applied its term");
            }
            last[0] = leads;
            return found[0] != null;
        }, Math.max(1, ELECTIONS_MS - (System.nanoTime() - killedAt) / 1_000_000), () -> "NO QUORUM: no leader applied a term"
                + " of its own within " + ELECTIONS_MS + " ms after the kill, so no timer could fire; leaders that lost their"
                + " quorum: " + withoutQuorum);
        return found[0];
    }

    private static final long LOST_QUORUM = -1;

    /** The milliseconds from the applied term to the first sweep of its leader, or {@link #LOST_QUORUM}. */
    private static long awaitSweep(final ReplicaRig r, final Applied a) {
        final CoreClusteredService service = a.leader.service;
        final long[] at = {LOST_QUORUM};
        // past the bound for as long as a leader takes to notice that it lost its quorum: only then are the two told apart
        final long watchMs = BOUND_MS + 3 * r.rig.leaderHeartbeatTimeoutMs;
        r.rig.await(() -> {
            final long ms = (System.nanoTime() - a.term.appliedAtNs()) / 1_000_000;
            if (service.sweepTimerFires() > a.term.sweepFires()) {
                at[0] = ms;
                return true;
            }
            return a.leader.role() != Cluster.Role.LEADER || ServiceThreadProbes.lastTerm(service).id() != a.term.id()
                    || ms > watchMs;
        }, watchMs + 5_000, "sweep poll");
        final boolean leads = a.leader.role() == Cluster.Role.LEADER
                && ServiceThreadProbes.lastTerm(service).id() == a.term.id();
        if (at[0] == LOST_QUORUM && !leads) {
            return LOST_QUORUM;
        }
        assertTrue("LATE SWEEP: leader " + a.leader.id + " kept its quorum and its sweep "
                + (at[0] < 0 ? "did not fire within " + watchMs : "fired only " + at[0]) + " ms after it applied term "
                + a.term.id() + " (bound " + BOUND_MS + " ms): GTD expiry waits for the next ingress",
                at[0] >= 0 && at[0] <= BOUND_MS);
        return at[0];
    }
}
