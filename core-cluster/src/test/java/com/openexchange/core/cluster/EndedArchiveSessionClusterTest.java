// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.shadow.ShadowEntry;
import com.openexchange.core.cluster.ShadowClusterRig.Client;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.ClusterConfig;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import org.junit.Test;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertTrue;

/**
 * Three members whose archives end a control session that nobody reads: a member's snapshots and shadow writes must not
 * depend on a session that was opened long ago. The members' clients get the smallest response window (64k) and the
 * archive pings every 20 ms, so an unread session ends after about 15 s instead of hours.
 */
public class EndedArchiveSessionClusterTest {

    private static final int PORT_BASE = 31_000;
    private static final long PING_MS = 20;
    /** The window of a 64k term holds 512 pings; the archive then retries for its connect timeout (5 s). */
    static final long SESSION_ENDED_MS = 512 * PING_MS + 5_000 + 2_000;

    static void shortSessions(final ClusterConfig cfg) {
        cfg.clusteredServiceContext().archiveContext().controlResponseChannel("aeron:ipc?term-length=64k");
        cfg.aeronArchiveContext().controlResponseChannel("aeron:ipc?term-length=16m"); // the rig's own client
        cfg.archiveContext().sessionLivenessCheckIntervalNs(TimeUnit.MILLISECONDS.toNanos(PING_MS));
    }

    /**
     * Every member takes a full snapshot at the same log position, so a session that ended on all of them would fail the
     * snapshot on all of them at once.
     */
    @Test
    public void aSecondFullSnapshotAfterTheSessionsEndedIsTakenByEveryMember() throws Exception {
        try (ShadowClusterRig rig = new ShadowClusterRig(PORT_BASE, "ended-session-full")) {
            for (final Member m : rig.members) {
                m.settings = StubStory.off();
                m.afterConfig = member -> shortSessions(member.cfg);
            }
            rig.bootAll();
            final Member leader = rig.awaitLeader(null);
            rig.adopt(rig.connect(SessionClass.ADMIN, leader));
            final Client tool = rig.connect(SessionClass.TOOL, leader).withIdentity();
            tool.deposits(50);
            final long first = rig.snapshotAll();
            rig.pumpMs(SESSION_ENDED_MS);
            tool.deposits(50);
            final long second = rig.snapshotAll();
            assertTrue("a later snapshot: " + first + " then " + second, second > first);
            tool.deposits(50); // answered: the cluster goes on
            for (final Member m : rig.members) {
                assertTrue("member " + m.id + " halted: " + m.halts, m.halts.isEmpty());
                // not at once: the consensus module leaves its SNAPSHOT state a moment later
                rig.await(() -> ServiceProbe.ready(m.service), 10_000,
                        () -> "member " + m.id + ": " + ServiceProbe.readiness(m.service));
            }
        }
    }

    /** The designated follower's writer was armed long before its first write: it reads its session meanwhile. */
    @Test
    public void aWriterThatWroteNothingForLongStillWrites() throws Exception {
        shadowWrite(false);
    }

    /** The archive ended the writer's session: a new writer is armed and the next snapshot has its shadow. */
    @Test
    public void aWriterWhoseSessionEndedIsReplaced() throws Exception {
        shadowWrite(true);
    }

    /**
     * The session ends right before a write, before anyone could notice: that write fails and says so, the snapshot is
     * taken by every member all the same, and the next snapshot has its shadow again.
     */
    @Test
    public void aSessionThatEndsRightBeforeAWriteCostsOnlyThatWrite() throws Exception {
        try (ShadowClusterRig rig = new ShadowClusterRig(PORT_BASE, "ended-session-write")) {
            for (final Member m : rig.members) {
                m.settings = ShadowProducerRoleTest.producerSettings();
            }
            rig.bootAll();
            final Member leader = rig.awaitLeader(null);
            rig.adopt(rig.connect(SessionClass.ADMIN, leader));
            final Client tool = rig.connect(SessionClass.TOOL, leader).withIdentity();
            tool.deposits(50);
            ShadowProducerRoleTest.awaitArmed(rig);
            // over the rig's own stderr filter, which passes lines on without println
            final CoreRestoreRig.Tee err = new CoreRestoreRig.Tee(System.err, "[SHADOW-PRODUCER]");
            final java.io.PrintStream prior = System.err;
            System.setErr(err);
            try {
                final Member first = rig.members.get(ShadowProducerRoleTest.designated(rig, rig.awaitLeader(null).id));
                final int[] tries = {0};
                final long p = ShadowProducerRoleTest.snapshotForShadow(rig, first, () -> {
                    if (tries[0]++ > 0) { // the sessions of the skipped snapshot are being replaced
                        rig.pumpMs(12_000);
                        ShadowProducerRoleTest.awaitArmed(rig);
                    }
                    for (final Member m : rig.members) {
                        ServiceProbe.endWriterArchiveSession(m.service);
                    }
                }); // every member takes it, whatever happens to the shadow
                final String failure = "the ALIGNED write at P_cm=" + p + " failed";
                rig.await(() -> logged(err, failure) || ShadowProducerRoleTest.written(rig, first, p) != null, 60_000,
                        () -> "neither a shadow at " + p + " nor a line that its write failed");
                System.out.println("[TEST] write on the ended session: "
                        + (logged(err, failure) ? "failed and logged" : "the writer was replaced in time"));
                rig.pumpMs(12_000);
                ShadowProducerRoleTest.awaitArmed(rig);
                tool.deposits(50);
                final Member second = rig.members.get(ShadowProducerRoleTest.designated(rig, rig.awaitLeader(null).id));
                final long next = ShadowProducerRoleTest.snapshotForShadow(rig, second);
                rig.await(() -> ShadowProducerRoleTest.written(rig, second, next) != null, 60_000,
                        () -> "no shadow at the next snapshot " + next);
            } finally {
                System.setErr(prior);
            }
        }
    }

    /**
     * The session ends while a write is on its way: the write says it failed, but the archive recorded all of it. What it
     * left is a whole image, and the next write takes a higher sequence.
     */
    @Test
    public void aSessionThatEndsDuringAWriteLeavesAWholeImage() throws Exception {
        sessionEndsDuringAWrite(false);
    }

    /**
     * The same write aborted: without its session the writer cannot remove the torn recording. It is never usable, and
     * the housekeeping removes it once the new writer is armed.
     */
    @Test
    public void aTornWriteWithoutItsSessionIsSwept() throws Exception {
        sessionEndsDuringAWrite(true);
    }

    private static void sessionEndsDuringAWrite(final boolean abort) throws Exception {
        try (ShadowClusterRig rig = new ShadowClusterRig(PORT_BASE, "ended-session-midway-" + abort)) {
            for (final Member m : rig.members) {
                m.settings = ShadowProducerRoleTest.producerSettings();
                m.beforeLaunch = service -> ServiceProbe.slowWriter(service, 4_000);
            }
            rig.bootAll();
            final Member leader = rig.awaitLeader(null);
            rig.adopt(rig.connect(SessionClass.ADMIN, leader));
            final Client tool = rig.connect(SessionClass.TOOL, leader).withIdentity();
            tool.deposits(50);
            ShadowProducerRoleTest.awaitArmed(rig);
            final Member producer = rig.members.get(ShadowProducerRoleTest.designated(rig, leader.id));
            final CoreRestoreRig.Tee err = new CoreRestoreRig.Tee(System.err, "[SHADOW-PRODUCER]");
            final java.io.PrintStream prior = System.err;
            System.setErr(err);
            try {
                final long p = ShadowProducerRoleTest.snapshotForShadow(rig, producer);
                rig.await(() -> ServiceProbe.shadowWriteInFlight(producer.service)
                        && copies(rig, producer, p).size() == 1, 3_000, "a write in flight at " + p);
                ServiceProbe.endWriterArchiveSession(producer.service);
                if (abort) {
                    ServiceProbe.abortShadowWrite(producer.service);
                }
                rig.await(() -> logged(err, "the ALIGNED write at P_cm=" + p + " failed"), 60_000,
                        () -> "no line that the write at " + p + " did not finish: " + err.lines);
                if (abort) {
                    rig.await(() -> copies(rig, producer, p).isEmpty(), 60_000,
                            () -> "the torn recording was not removed: " + copies(rig, producer, p));
                } else {
                    rig.await(() -> ShadowProducerRoleTest.written(rig, producer, p) != null, 60_000,
                            () -> "the recording at " + p + " is not whole: " + copies(rig, producer, p));
                }
                rig.pumpMs(12_000);
                ShadowProducerRoleTest.awaitArmed(rig);
                tool.deposits(50);
                final long next = ShadowProducerRoleTest.snapshotForShadow(rig, producer);
                rig.await(() -> ShadowProducerRoleTest.written(rig, producer, next) != null, 60_000,
                        () -> "no shadow at the next snapshot " + next);
                assertTrue("the sequence goes on above the one that was lost: " + copies(rig, producer, next),
                        ShadowProducerRoleTest.written(rig, producer, next).alias().producerSeq() > 1);
                assertTrue("a torn write is never usable", !abort
                        || ShadowProducerRoleTest.written(rig, producer, p) == null);
            } finally {
                System.setErr(prior);
            }
        }
    }

    /** Every recording of {@code m}'s own shadow at {@code p}, usable or not. */
    private static List<ShadowEntry> copies(final ShadowClusterRig rig, final Member m, final long p) {
        return rig.scan(m).all().stream().filter(e -> e.alias() != null && e.alias().logPosition() == p
                && e.alias().producerId() == m.id).toList();
    }

    private static boolean logged(final CoreRestoreRig.Tee err, final String text) {
        return err.lines.stream().anyMatch(line -> line.contains(text));
    }

    private static void shadowWrite(final boolean endSession) throws Exception {
        try (ShadowClusterRig rig = new ShadowClusterRig(PORT_BASE, "ended-session-writer-" + endSession)) {
            for (final Member m : rig.members) {
                m.settings = ShadowProducerRoleTest.producerSettings();
                if (!endSession) {
                    m.afterConfig = member -> shortSessions(member.cfg);
                }
            }
            rig.bootAll();
            Member leader = rig.awaitLeader(null);
            rig.adopt(rig.connect(SessionClass.ADMIN, leader));
            final Client tool = rig.connect(SessionClass.TOOL, leader).withIdentity();
            tool.deposits(50);
            ShadowProducerRoleTest.awaitArmed(rig);
            if (!endSession) {
                rig.pumpMs(SESSION_ENDED_MS);
            }
            // a replaced writer is replaced again; with short sessions the log pruner, whose thread keeps the writer's
            // session, may stop after the first snapshot (cluster-kit 0.1.70)
            for (int s = 0; s < (endSession ? 2 : 1); s++) {
                if (endSession) {
                    for (final Member m : rig.members) {
                        ServiceProbe.endWriterArchiveSession(m.service);
                    }
                    rig.pumpMs(12_000); // two wakes of the housekeeping and more
                    ShadowProducerRoleTest.awaitArmed(rig);
                }
                tool.deposits(50);
                leader = rig.awaitLeader(null);
                final long[] before = ShadowProducerRoleTest.writes(rig);
                final Member producer = rig.members.get(ShadowProducerRoleTest.designated(rig, leader.id));
                ShadowProducerRoleTest.assertProducedBy(rig, leader,
                        ShadowProducerRoleTest.snapshotForShadow(rig, producer), before);
            }
        }
    }
}
