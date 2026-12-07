// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.cluster.replica.BackupEvents;
import com.openexchange.cluster.replica.ReplicaConfig;
import io.aeron.cluster.service.Cluster;
import org.junit.Test;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Leader loss under order load (nightly), the two named states, each driven to happen rather than waited for (Aeron
 * {@code appointedLeaderId}: a member appointed to another never nominates itself, but still votes):
 * <ol>
 *   <li>(i) the replica's supplier S wins: the third member O is restarted appointed to S, the leader L is stopped,
 *       and S is the only member that can nominate itself. The re-validation moves the backup out of BACKING_UP
 *       ({@code shadow_replica_backup_state} RESET_BACKUP or BACKUP_QUERY) within one query interval plus
 *       {@code core.lag.promotion.slack.ms}, and the supplier is a follower again ({@code supplier_is_leader} 0, a new
 *       supplier id) within the recovery bound below, counted from that re-validation (recorded, not asserted: whether
 *       {@code supplier_is_leader} ever read 1, since with the FOLLOWER source the next response already names a
 *       follower, and {@code shadow_replica_backup_resets_total}, which counts possible-failure events only).</li>
 *   <li>(ii) the other follower wins: L is back without an appointment and the new supplier is O (the only follower
 *       while L was down); S is stopped and L is the only member that can nominate itself. {@code supplier_is_leader}
 *       stays 0, the resets do not move, the supplier is unchanged and the applied position passes the commit position
 *       at the stop (the lag continues).</li>
 * </ol>
 * <p>Each stop happens at a quiet moment, on purpose. Before it the generator is held until nothing is in flight and
 * every live member's commit position reads the same value right after a commit ({@link ReplicaLoadRig#holdLoadUntilQuiet}),
 * so the two remaining members' logs end at the same position. The reason: in Aeron's {@code Election.canvass} a member
 * appointed to another ({@code appointedLeaderId}) returns before it can nominate itself, so the only possible
 * candidate is the one member left that is not appointed away, and it needs the other one. That member nominates only
 * when its log is not behind the other's canvass position ({@code ClusterMember.isQuorumCandidate}), and the other
 * refuses it the vote when its own log is ahead ({@code Election.onRequestVote}, {@code compareLog}). With the load
 * running at the stop the appointed-away member can be ahead, and then no leader is elected at all. With equal logs the named winner is the only possible outcome. The load
 * resumes right after the stop, so the election and the recovery still run under load. The winner is asserted:
 * another winner is a failure, never a skip.</p>
 *
 * <p>The recovery bound of (i) follows Aeron's {@code ClusterBackupAgent} with the FOLLOWER source: a response from a
 * member that leads is refused, that member is excluded and the backup resets with a full cool-down; the query cycle
 * also spends one response timeout on each member that does not answer (the stopped leader stays in the endpoint
 * list). From the re-validation the worst case is one response timeout before the first reset, the cool-down, a
 * response timeout on the stopped member, the promoted supplier's refused response and a second cool-down, another
 * response timeout, then the follower's response: two cool-downs plus three response timeouts plus the slack. The lag
 * of each state stays inside the term unless the backup went through RESET_BACKUP in it (a reset waits out the
 * cool-down while the load grows the log: recorded with the state), and the P_cm after both has its ALIGNED, VERIFIED
 * and equal to the members' image. Each state records the backup state changes with their times since the stop.</p>
 *
 * <p>The replica runs a 13 000 ms backup query interval (the shortest above window + 1000 that logs no CRITICAL line).
 * Control {@code -Dcore.lag.nc=QUERY_INTERVAL_DEFAULT}: the default 60 000 ms interval, the window still the row's;
 * (i) then fails with {@code promotion re-validation outside <n> s}.</p>
 */
public class LeaderLossSupplierPromotionTest {

    private static final int PORT_BASE = 18200; // members 18200..18400, the replica slot 18500
    private static final long QUERY_INTERVAL_MS = 13_000;
    private static final long SLACK_MS = Long.getLong("core.lag.promotion.slack.ms", 5_000);
    private static final boolean CONTROL = "QUERY_INTERVAL_DEFAULT".equals(System.getProperty("core.lag.nc", ""));

    @Test(timeout = 1_800_000)
    public void aPromotedSupplierIsRevalidatedAndAnUnchangedOneKeepsFollowing() throws Exception {
        try (ReplicaLoadRig x = new ReplicaLoadRig(PORT_BASE, "leader-loss", 3, "1m", 0)) {
            x.bootMembers();
            final long queryMs = CONTROL ? ReplicaConfig.DEFAULT_BACKUP_QUERY_INTERVAL_MS : QUERY_INTERVAL_MS;
            x.startReplica(x.builder(ReplicaRig.SLOT, "replica").backupQueryIntervalMs(queryMs).build());
            final long cooldownMs = x.r.replica.config().backupCooldownMs();
            final long responseMs = ReplicaConfig.DEFAULT_BACKUP_RESPONSE_TIMEOUT_MS;
            final long revalidateMs = QUERY_INTERVAL_MS + SLACK_MS;
            final long backToFollowerMs = 2 * cooldownMs + 3 * responseMs + SLACK_MS;
            System.out.println("[lag] leader loss: query interval " + queryMs + " ms (row window from "
                    + QUERY_INTERVAL_MS + " ms), cool-down " + cooldownMs + " ms, response timeout " + responseMs
                    + " ms, re-validation window " + revalidateMs + " ms, back to a follower within "
                    + backToFollowerMs + " ms of the re-validation" + (CONTROL ? " (control)" : ""));
            x.startLoad();
            x.rig.pumpMs(5_000);

            final BackupEvents events = x.r.replica.events();
            final boolean[] sawSupplierLeader = {false};
            final java.util.Set<Long> states = new java.util.TreeSet<>();
            final List<String> timeline = new ArrayList<>();
            final long[] stateClock = {0, -1}; // {the stop's time, the last state seen}
            x.rig.duringAwait.add(() -> {
                if (x.r.replica != null) {
                    sawSupplierLeader[0] |= x.r.replica.events().supplierIsLeader();
                    final long state = x.r.metric("shadow_replica_backup_state");
                    states.add(state);
                    if (state != stateClock[1]) {
                        stateClock[1] = state;
                        timeline.add(state + "@" + (System.currentTimeMillis() - stateClock[0]));
                    }
                }
            });
            final List<String> outcomes = new ArrayList<>();

            // (i): the supplier is the only member that can win
            final Member l = x.rig.awaitLeader(null);
            final int s = events.supplierMemberId();
            assertTrue("the supplier " + s + " is a follower (leader " + l.id + ")", s >= 0 && s != l.id);
            final Member supplier = member(x, s);
            final Member o = other(x, l, supplier);
            o.afterConfig = m -> m.cfg.consensusModuleContext().appointedLeaderId(s);
            x.kill(o);
            rejoin(x, o);
            assertEquals("the supplier after member " + o.id + " came back appointed to it", s,
                    events.supplierMemberId());
            {
                final long resets0 = events.resets();
                final Stop stop = stop(x, l, sawSupplierLeader, states, timeline, stateClock);
                assertEquals("the appointed supplier won (roles " + x.rig.roles() + ")", s, stop.next.id);
                try {
                    x.rig.await(() -> states.contains(6L) || states.contains(0L), revalidateMs, "re-validation");
                } catch (final AssertionError late) {
                    throw new AssertionError("promotion re-validation outside " + revalidateMs / 1000.0 + " s:"
                            + " backup states " + states + ", backup_resets_total " + resets0 + " -> "
                            + events.resets() + ", supplier " + events.supplierMemberId() + " is_leader "
                            + events.supplierIsLeader() + ", state changes " + timeline);
                }
                final long revalidatedAt = System.currentTimeMillis();
                x.rig.await(() -> !events.supplierIsLeader() && events.supplierMemberId() >= 0
                                && events.supplierMemberId() != s
                                && x.r.replica.follower().appliedPosition() > stop.commitAtKill,
                        backToFollowerMs,
                        () -> "the promoted supplier " + s + " was not replaced by a follower within "
                                + backToFollowerMs + " ms of the re-validation: supplier " + events.supplierMemberId()
                                + " is_leader " + events.supplierIsLeader() + ", state changes (state@ms since the"
                                + " stop) " + timeline + " " + x.r.probe().detail());
                // recorded, not asserted (measured): with REPLICA_BACKUP_SOURCE=FOLLOWER the backup's next response
                // already names a follower, so the gauge of the last response may never read 1
                final boolean sawOne = sawSupplierLeader[0] || events.supplierWasLeaderEver();
                outcomes.add("(i) supplier " + s + " promoted, re-validated after " + (revalidatedAt - stop.t0)
                        + " ms, new supplier " + events.supplierMemberId() + " after "
                        + (System.currentTimeMillis() - stop.t0) + " ms, state changes " + timeline
                        + ", backup_resets_total " + resets0 + " -> " + events.resets()
                        + ", supplier_is_leader read 1: " + sawOne);
                lagOfTheState(x, states, outcomes);
            }
            rejoin(x, l);

            // (ii): the supplier is O now (the only follower while L was down); L is the only member that can win
            final int s2 = events.supplierMemberId();
            assertEquals("the supplier after (i) is member " + o.id, o.id, s2);
            {
                final long resets0 = events.resets();
                final Stop stop = stop(x, supplier, sawSupplierLeader, states, timeline, stateClock);
                assertEquals("the unappointed member won (roles " + x.rig.roles() + ")", l.id, stop.next.id);
                x.rig.await(() -> x.r.replica.follower().appliedPosition() > stop.commitAtKill, backToFollowerMs,
                        () -> "the replica stopped following after member " + l.id + " won (supplier " + s2
                                + "): applied " + x.r.replica.follower().appliedPosition() + " commit at the stop "
                                + stop.commitAtKill + ", state changes " + timeline);
                x.rig.pumpMs(Math.max(0, stop.t0 + revalidateMs - System.currentTimeMillis()));
                assertEquals("supplier_is_leader stays 0 when the other follower won", false, sawSupplierLeader[0]);
                assertEquals("backup_resets_total unchanged when the other follower won", resets0, events.resets());
                assertEquals("the supplier is unchanged", s2, events.supplierMemberId());
                outcomes.add("(ii) member " + l.id + " won, supplier " + s2 + " kept, resets unchanged " + resets0
                        + ", state changes " + timeline);
                lagOfTheState(x, states, outcomes);
            }
            rejoin(x, supplier);

            x.sampler.assertObserved();
            final long p = x.snapshot();
            x.assertAlignedEqual(p);
            final Map<String, Object> extra = new LinkedHashMap<>();
            extra.put("query_interval_ms", queryMs);
            extra.put("outcomes", outcomes);
            extra.put("generator", x.endLoad());
            x.sampler.writeSummary(extra);
            assertTrue("no fatal: " + x.r.fatals, x.r.fatals.isEmpty());
            System.out.println("GREEN leader loss under load: " + outcomes);
        }
    }

    /** What one stop left: the time, the commit position at it and the member that won the election after it. */
    private record Stop(long t0, long commitAtKill, Member next) {
    }

    /**
     * Holds the load until the members' logs end at one position, clears the state record, stops {@code leader},
     * releases the load and waits for the next leader.
     */
    private static Stop stop(final ReplicaLoadRig x, final Member leader, final boolean[] sawSupplierLeader,
                             final java.util.Set<Long> states, final List<String> timeline, final long[] stateClock) {
        x.holdLoadUntilQuiet();
        final long commitAtKill = x.commit();
        sawSupplierLeader[0] = false;
        states.clear();
        timeline.clear();
        x.sampler.mark();
        final long t0 = System.currentTimeMillis();
        stateClock[0] = t0;
        stateClock[1] = -1;
        x.kill(leader);
        x.releaseLoad();
        return new Stop(t0, commitAtKill, x.rig.awaitLeader(leader));
    }

    /**
     * The lag of the state just driven: inside the term unless the backup reset (a reset costs the cool-down before the
     * next query, and the lag grows with the load meanwhile: recorded, bounded by the recovery).
     */
    private static void lagOfTheState(final ReplicaLoadRig x, final java.util.Set<Long> states,
                                      final List<String> outcomes) {
        final long max = x.sampler.windowMax;
        final boolean reset = states.contains(6L);
        final String line = outcomes.remove(outcomes.size() - 1) + ", max commit-applied " + max + " B"
                + (reset ? " through a backup reset" : "");
        outcomes.add(line);
        System.out.println("[lag] " + line);
        if (!reset && max > x.termBytes) {
            throw new AssertionError("max commit-applied " + max + " B above the term " + x.termBytes + " B without a"
                    + " backup reset: " + line);
        }
    }

    private static Member member(final ReplicaLoadRig x, final int id) {
        for (final Member m : x.rig.members) {
            if (m.id == id) {
                return m;
            }
        }
        throw new AssertionError("no member " + id);
    }

    private static Member other(final ReplicaLoadRig x, final Member a, final Member b) {
        for (final Member m : x.rig.members) {
            if (m != a && m != b) {
                return m;
            }
        }
        throw new AssertionError("no third member besides " + a.id + " and " + b.id);
    }

    /** Restarts the stopped member and waits until it follows again. */
    private static void rejoin(final ReplicaLoadRig x, final Member m) {
        final long commitAtRestart = x.commit();
        x.restart(m);
        x.rig.await(() -> m.cfg.consensusModuleContext().commitPositionCounter().get() >= commitAtRestart
                && m.role() == Cluster.Role.FOLLOWER, 120_000, "member " + m.id + " never rejoined");
    }
}
