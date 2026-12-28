// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.replica.ReplicaConfig;
import com.openexchange.cluster.shadow.ShadowFloor;
import com.openexchange.cluster.shadow.ShadowKind;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import org.junit.Test;

import java.io.PrintStream;
import java.util.ArrayList;
import java.util.List;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Which copies witness a snapshot, and whether every live member's anchor and log start still move, in the states a cluster of
 * three members and a replica goes through: healthy, a follower restarted, the designated follower restarted, the
 * leader lost, the old leader back, the other follower down, the designated follower down (nightly).
 */
public class ShadowWitnessStatesTest {

    private static final int PORT_BASE = 25200;
    private static final int SEGMENT = 64 * 1024;
    private static final Pattern PULLED = Pattern.compile("pulled \\S*\\.p(\\d+)\\.t\\d+\\.r([RF])(\\d+)\\.\\S* rec=\\d+ from (\\S+) ");

    private final List<String> table = new ArrayList<>();
    private ReplicaRig r;
    private CoreRestoreRig.Tee tee;
    private int seen;

    @Test(timeout = 1_800_000)
    public void aSnapshotHasTwoWitnessesInEveryStateWithTwoProducers() throws Exception {
        final PrintStream prior = System.out;
        try (ReplicaRig rig = new ReplicaRig(new ShadowClusterRig(PORT_BASE, "witness-states", 3, "64k", SEGMENT))) {
            r = rig;
            tee = new CoreRestoreRig.Tee(System.out, "[SHADOW-PULL] pulled ");
            System.setOut(tee);
            final Member l = healthy();
            final Member d = r.rig.members.get(ShadowProducerRoleTest.designated(r.rig, l.id));
            final Member o = r.rig.followerOtherThan(l, d);

            snapshot("healthy, first", true, false);
            snapshot("healthy", true, true);
            restart(o);
            standing("other follower restarted, no snapshot yet");
            snapshot("other follower restarted", true, true);
            restart(d);
            standing("designated restarted, no snapshot yet");
            snapshot("designated restarted", true, true);

            // a leader never purges past a member that is down: here the anchor moves and the log start waits for it
            r.moveClientsTo(o);
            r.rig.kill(l);
            final Member n = r.rig.awaitLeader(l);
            r.moveClientsTo(n);
            final boolean up = ShadowProducerRoleTest.designated(r.rig, n.id) != l.id;
            final String designated = " (designated " + (up ? "up)" : "down)");
            snapshot("leader lost, first" + designated, up, false);
            snapshot("leader lost, second" + designated, up, false);
            back(l);
            standing("old leader back, no snapshot yet");
            snapshot("old leader back, first", true, false);
            snapshot("old leader back, second", true, true);

            final Member nd = r.rig.members.get(ShadowProducerRoleTest.designated(r.rig, n.id));
            final Member no = r.rig.followerOtherThan(n, nd);
            r.rig.kill(no);
            snapshot("other follower down, first", true, false);
            snapshot("other follower down, second", true, false);
            back(no);
            snapshot("other follower back, first", true, false);
            snapshot("other follower back, second", true, true);
            r.rig.kill(nd);
            snapshot("designated down, first", false, false);
            snapshot("designated down, second", false, false);
            back(nd);
            snapshot("designated back, first", true, false);
            snapshot("designated back, second", true, true);
        } finally {
            System.setOut(prior);
            table.forEach(line -> System.out.println("[witness-states] " + line));
        }
    }

    /**
     * The exchange does not wait for a slow follower: here the designated one stands still while more than its window of
     * log arrives, so it loses the log and gets it back from the leader's archive. It has no image of the snapshot
     * taken in that time, which then has one witness and purges nothing; it writes the next one, and the log is purged.
     */
    @Test(timeout = 600_000)
    public void aDesignatedFollowerThatLostTheLogIsAWitnessAgainAtTheNextSnapshot() throws Exception {
        final PrintStream prior = System.out;
        try (ReplicaRig rig = new ReplicaRig(new ShadowClusterRig(PORT_BASE, "witness-lost-log", 3, "64k", SEGMENT))) {
            r = rig;
            tee = new CoreRestoreRig.Tee(System.out, "[SHADOW-PULL] pulled ");
            System.setOut(tee);
            final Member l = healthy();
            final Member d = r.rig.members.get(ShadowProducerRoleTest.designated(r.rig, l.id));
            final Member o = r.rig.followerOtherThan(l, d);
            snapshot("healthy, first", true, false);
            snapshot("healthy", true, true);
            final TreeMap<Integer, Long> before = new TreeMap<>();
            r.rig.live().forEach(m -> before.put(m.id, r.rig.logStart(m)));

            final CountDownLatch held = new CountDownLatch(1);
            final CountDownLatch release = new CountDownLatch(1);
            final Thread hold = new Thread(() -> ServiceProbe.onServiceThread(d.service, () -> {
                held.countDown();
                return release.await(30, TimeUnit.SECONDS);
            }, 60_000), "hold-designated");
            hold.start();
            try {
                assertTrue("the designated follower stands still", held.await(30, TimeUnit.SECONDS));
                for (int i = 0; i < 15; i++) { // three terms of log; the other follower reads each batch, so commits go on
                    r.tool.deposits(100, null);
                    final long commit = l.cfg.consensusModuleContext().commitPositionCounter().get();
                    r.rig.await(() -> o.cfg.consensusModuleContext().commitPositionCounter().get() >= commit, 30_000,
                            "the other follower reaches " + commit);
                }
            } finally {
                release.countDown();
                hold.join(60_000);
            }
            final long lost = r.rig.snapshotAll();
            r.awaitVerified(lost, ShadowKind.ALIGNED, 120_000);
            r.rig.awaitReady(d, 120_000);
            ShadowProducerRoleTest.awaitArmed(r.rig);
            r.rig.pumpMs(12_000); // two wakes of the pruner
            row("designated lost the log", lost, before);
            assertNull("no image of the designated follower at " + lost, ShadowProducerRoleTest.written(r.rig, d, lost));
            for (final Member m : r.rig.live()) {
                assertEquals("nothing is purged behind one witness, member " + m.id, (long)before.get(m.id),
                        r.rig.logStart(m));
            }
            assertEquals("the leader did not change", l.id, r.rig.awaitLeader(null).id);
            snapshot("designated has the log again", true, true);
        } finally {
            System.setOut(prior);
            table.forEach(line -> System.out.println("[witness-states] " + line));
        }
    }

    /** Three members and a replica, every producer armed, the log past its first segment. Returns the leader. */
    private Member healthy() throws Exception {
        final ReplicaConfig cfg = r.builder(ReplicaRig.SLOT, "replica").build();
        for (final Member m : r.rig.members) {
            final List<Member> peers = new ArrayList<>(r.rig.members);
            peers.remove(m);
            m.settings = ShadowProducerRoleTest.producerSettings("SHADOW_PULL_SOURCES", cfg.archiveControlEndpoint()
                    + "," + r.rig.sources(peers.toArray(new Member[0])), "SHADOW_PULL_PERIOD_MS", "1000",
                    // the 64k log term leaves no room for the default estimate of a first serialize after a restart
                    "SHADOW_PRODUCER_SERIALIZE_ESTIMATE_MS", "1");
        }
        r.bootAll();
        final Member l = r.rig.awaitLeader(null);
        r.story(l, 4);
        r.startReplica(cfg);
        r.awaitBootstrapped(ReplicaRig.WAIT_MS);
        r.awaitCaughtUp(60_000);
        ShadowProducerRoleTest.awaitArmed(r.rig);
        r.tool.deposits(400);
        r.depositUntilCommitPast(SEGMENT + SEGMENT / 4);
        return l;
    }

    private void restart(final Member m) {
        r.rig.kill(m);
        r.rig.pumpMs(1_000);
        back(m);
    }

    /** Back on its directories, its writer armed: a snapshot before that finds no producer on a designated member. */
    private void back(final Member m) {
        r.rig.restart(m);
        r.rig.awaitReady(m, 120_000);
        ShadowProducerRoleTest.awaitArmed(r.rig);
    }

    /** Read beside the pruner, never through its archive client: this thread keeps the clients' sessions alive. */
    private ShadowFloor.Evaluation floor(final Member m) {
        final List<long[]> snapshots = r.rig.snapshots(m);
        final long[] newest = snapshots.isEmpty() ? new long[] {-1, -1} : snapshots.get(snapshots.size() - 1);
        return ServiceProbe.shadowFloorEvaluation(m.service, newest[0], newest[1]);
    }

    private void standing(final String state) {
        r.rig.pumpMs(3_000);
        row(state, -1, new TreeMap<>());
    }

    /**
     * One interval of log and a snapshot. With {@code anchors}, every live follower must count two witnesses at the
     * snapshot; with {@code moves}, every live member's log start must move. What is not required is given a while and
     * reported as it is.
     */
    private void snapshot(final String state, final boolean anchors, final boolean moves) {
        final TreeMap<Integer, Long> before = new TreeMap<>();
        r.rig.live().forEach(m -> before.put(m.id, r.rig.logStart(m)));
        r.tool.deposits(700);
        final long p = r.rig.snapshotAll();
        final long end = System.nanoTime() + 90_000_000_000L;
        while (System.nanoTime() < end && !((!anchors || anchored(p)) && (!moves || moved(before)))) {
            r.rig.pumpMs(500);
        }
        if (!moves) {
            r.rig.pumpMs(15_000);
        }
        row(state, p, before);
        final String line = state + ": " + table.get(table.size() - 1);
        assertTrue("a follower counts fewer than two witnesses at the snapshot, " + line, !anchors || anchored(p));
        assertTrue("a log start did not move, " + line, !moves || moved(before));
    }

    private boolean anchored(final long p) {
        return r.rig.live().stream().filter(m -> !ServiceProbe.isLeader(m.service)).map(this::floor)
                .allMatch(e -> e.anchorPosition() == p && e.witnesses() >= 2);
    }

    private boolean moved(final TreeMap<Integer, Long> before) {
        return r.rig.live().stream().allMatch(m -> r.rig.logStart(m) > before.get(m.id));
    }

    private void row(final String state, final long p, final TreeMap<Integer, Long> before) {
        final StringBuilder sb = new StringBuilder(state).append(" | P=").append(p);
        for (final Member m : r.rig.live()) {
            final ShadowFloor.Evaluation e = floor(m);
            sb.append(" | m").append(m.id).append(ServiceProbe.isLeader(m.service) ? "(L) " : " ").append(e.kind())
                    .append(" anchor=").append(e.anchorPosition()).append(" witnesses=").append(e.witnesses())
                    .append(" logStart=").append(before.getOrDefault(m.id, -1L)).append("->").append(r.rig.logStart(m));
            if (ServiceProbe.isLeader(m.service)) {
                sb.append(" remoteFloor=").append(ServiceProbe.housekeeping(m.service,
                        "shadow_leader_remote_floor_position"));
            }
        }
        int own = 0;
        final List<String> relayed = new ArrayList<>();
        for (; seen < tee.lines.size(); seen++) {
            final Matcher x = PULLED.matcher(tee.lines.get(seen));
            if (!x.find()) {
                sb.append(" | UNPARSED ").append(tee.lines.get(seen));
                continue;
            }
            final int id = Integer.parseInt(x.group(3));
            boolean member = false;
            boolean origin = false;
            for (final Member m : r.rig.members) {
                if (r.rig.archiveEndpoint(m).equals(x.group(4))) {
                    member = true;
                    origin = "F".equals(x.group(2)) && m.id == id;
                }
            }
            if (origin || (!member && "R".equals(x.group(2)))) {
                own++;
            } else {
                relayed.add(x.group(2) + id + "@" + x.group(1) + " from " + x.group(4));
            }
        }
        sb.append(" | pulled from its producer ").append(own).append(", relayed ").append(relayed);
        table.add(sb.toString());
        System.out.println("[witness-states] " + sb);
    }
}
