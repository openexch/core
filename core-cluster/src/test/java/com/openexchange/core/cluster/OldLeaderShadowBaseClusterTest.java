// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.replica.ReplicaConfig;
import com.openexchange.cluster.shadow.LogicalShadow;
import com.openexchange.cluster.shadow.ShadowKind;
import com.openexchange.core.cluster.ShadowClusterRig.Client;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.journal.MoneyJournal;
import com.openexchange.core.infrastructure.journal.MoneyJournalWriterAgent;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import org.agrona.CloseHelper;
import org.agrona.concurrent.AgentRunner;
import org.agrona.concurrent.BackoffIdleStrategy;
import org.junit.Test;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * A leader in {@code shadow} mode purged its log behind shadows only the other nodes hold. It is stopped, and the
 * others take more snapshots than {@code SHADOW_RETAIN_N}, while the retention floor still keeps the log it needs.
 * When it comes back, some node must still hold a shadow it can restore from: the real producers write (the designated
 * follower and the replica), the money journal is on, as in a deployment.
 *
 * <ul>
 *   <li>{@link #theNewLeaderStaysLeader}: leadership moves once, when the old leader stops.</li>
 *   <li>{@link #leadershipMovesAgainMeanwhile}: after some snapshots the new
 *       leader restarts and the third member leads, and more snapshots follow.</li>
 * </ul>
 */
public class OldLeaderShadowBaseClusterTest {

    private static final int SEGMENT = 64 * 1024;
    private static final long PERIOD_MS = 1000;
    /** More than {@code SHADOW_RETAIN_N} (3), and more than the pins on top of it. */
    private static final int SNAPSHOTS_WHILE_AWAY = 6;

    @Test(timeout = 1_200_000)
    public void theNewLeaderStaysLeader() throws Exception {
        story(26200, false);
    }

    @Test(timeout = 1_200_000)
    public void leadershipMovesAgainMeanwhile() throws Exception {
        story(28700, true);
    }

    private static void story(final int portBase, final boolean moveAgain) throws Exception {
        final Map<Integer, AgentRunner> writers = new HashMap<>();
        final ReplicaRig r = new ReplicaRig(new ShadowClusterRig(portBase, "old-leader-base-" + moveAgain, 3, "64k",
                SEGMENT));
        try {
            final ShadowClusterRig rig = r.rig;
            final ReplicaConfig cfg = r.builder(ReplicaRig.SLOT, "replica").build();
            for (final Member m : rig.members) {
                final List<Member> peers = new ArrayList<>(rig.members);
                peers.remove(m);
                m.settings = ShadowProducerRoleTest.producerSettings("SHADOW_PULL_SOURCES",
                        cfg.archiveControlEndpoint() + "," + rig.sources(peers.toArray(new Member[0])),
                        "SHADOW_PULL_PERIOD_MS", Long.toString(PERIOD_MS));
                moneyJournal(m, writers);
            }
            rig.bootAll();
            final Member old = rig.awaitLeader(null);
            Client tool = connect(rig, old, null);
            rig.adopt(rig.connect(SessionClass.ADMIN, old));
            rig.armMoneyJournal(rig.connect(SessionClass.ADMIN, old));
            r.startReplica(cfg);
            r.awaitBootstrapped(ReplicaRig.WAIT_MS);
            r.awaitCaughtUp(60_000);

            // the old leader purges behind shadows it does not hold
            long pCm = 0;
            for (int i = 0; i < 3; i++) {
                pCm = snapshot(r, tool);
            }
            final long needed = pCm;
            rig.await(() -> rig.logStart(old) > 0, 90_000, () -> "the leader never purged: remote floor "
                    + ServiceProbe.housekeeping(old.service, "shadow_leader_remote_floor_position"));
            assertEquals("leadership was stable", io.aeron.cluster.service.Cluster.Role.LEADER, old.role());
            assertTrue("the leader holds no shadow",
                    ShadowPullerClusterTest.shadowRecordings(rig, old).isEmpty());
            final long start = rig.logStart(old);
            System.out.println("[old-leader] member " + old.id + " led, P_cm=" + needed + ", log start " + start);

            rig.forgetAll();
            rig.kill(old);
            CloseHelper.quietClose(writers.get(old.id));
            Member lead = rig.awaitLeader(old);
            final Member third = rig.followerOtherThan(lead, old);
            tool = connect(rig, lead, tool);
            snapshotsWhileAway(r, tool);
            if (moveAgain) {
                // the first new leader kept its images while it led (a leader pulls nothing); as a follower it goes on
                final Member first = lead;
                rig.forgetAll();
                for (int moves = 0; lead != third; moves++) {
                    assertTrue("the third member never became leader", moves < 8);
                    rig.kill(lead);
                    CloseHelper.quietClose(writers.get(lead.id));
                    rig.restart(lead);
                    rig.pumpMs(3_000);
                    lead = rig.awaitLeader(old);
                }
                System.out.println("[old-leader] leadership moved from member " + first.id + " to " + lead.id);
                tool = connect(rig, lead, tool);
                snapshotsWhileAway(r, tool);
            }
            final StringBuilder held = new StringBuilder();
            for (final Member m : rig.live()) {
                held.append(" member ").append(m.id).append(m == lead ? " (leader)" : "").append(" log start ")
                        .append(rig.logStart(m)).append(" shadows ").append(positions(rig, m)).append(';');
                assertTrue("the peers must still keep the log the old leader needs: member " + m.id + " starts at "
                        + rig.logStart(m) + ", P_cm " + needed, rig.logStart(m) <= needed);
            }
            held.append(" replica ").append(r.allShadowPositions());
            System.out.println("[old-leader] away at P_cm=" + needed + ":" + held);

            rig.forgetAll();
            rig.tee.clear();
            rig.errTee.clear();
            rig.restart(old);
            rig.await(() -> !old.halts.isEmpty() || !rig.tee.all("restored path=").isEmpty(), 180_000,
                    () -> "the old leader neither restored nor halted: " + rig.tee.lines + rig.errTee.lines);
            assertTrue("the old leader cannot start: no node kept a shadow for its P_cm=" + needed + " (" + held
                    + ") -> " + StubStory.line(rig.errTee.lines, "FATAL shadow restore"), old.halts.isEmpty());
            rig.awaitImagesEqual(old, lead, 90_000);
            System.out.println("GREEN old leader back (moved again: " + moveAgain + "): "
                    + rig.tee.all("restored path="));
        } finally {
            r.close();
            writers.values().forEach(CloseHelper::quietClose);
        }
    }

    /** Traffic of more than one log segment, one snapshot, and the replica's verified shadow of it. */
    private static long snapshot(final ReplicaRig r, final Client tool) {
        tool.deposits(700);
        final long p = r.rig.snapshotAll();
        r.awaitVerified(p, ShadowKind.ALIGNED, 120_000);
        return p;
    }

    private static void snapshotsWhileAway(final ReplicaRig r, final Client tool) throws Exception {
        for (int i = 0; i < SNAPSHOTS_WHILE_AWAY; i++) {
            snapshot(r, tool);
            r.rig.pumpMs(3 * PERIOD_MS);
        }
    }

    private static List<Long> positions(final ShadowClusterRig rig, final Member m) {
        final List<Long> at = new ArrayList<>();
        for (final LogicalShadow s : rig.scan(m).usable()) {
            at.add(s.logPosition());
        }
        return at;
    }

    private static Client connect(final ShadowClusterRig rig, final Member host, final Client before)
            throws InterruptedException {
        final Client c = rig.connect(SessionClass.TOOL, host);
        if (before != null) {
            c.corr = before.corr;
        }
        return c;
    }

    /** The money journal's ring and writer agent, new on every boot of the member. */
    private static void moneyJournal(final Member m, final Map<Integer, AgentRunner> writers) {
        final MoneyJournal[] ring = {null};
        m.beforeLaunch = svc -> {
            ring[0] = new MoneyJournal(16 * 1024 * 1024);
            svc.setMoneyJournalSink(ring[0]);
        };
        m.beforeContainer = mm -> {
            final AgentRunner w = new AgentRunner(new BackoffIdleStrategy(), Throwable::printStackTrace, null,
                    new MoneyJournalWriterAgent(ring[0], mm.cfg.aeronArchiveContext().clone()::clone,
                            InfrastructureConstants.MONEY_JOURNAL_CHANNEL,
                            InfrastructureConstants.MONEY_JOURNAL_STREAM_ID));
            CloseHelper.quietClose(writers.put(mm.id, w));
            AgentRunner.startOnThread(w);
        };
    }
}
