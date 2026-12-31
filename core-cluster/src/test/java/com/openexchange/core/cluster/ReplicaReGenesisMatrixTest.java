// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.cluster.replica.ReplicaNegativeControl;
import com.openexchange.cluster.replica.ReplicaReadiness;
import com.openexchange.cluster.shadow.ShadowEntry;
import com.openexchange.cluster.shadow.ShadowKind;
import org.agrona.IoUtil;
import org.junit.Test;

import java.io.File;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * ONE matrix, on a real three-member core with the in-JVM replica. A re-genesis (every member wiped, a new genesis
 * ADOPTed) under a replica that restores its old-history shadow from a local shadow at the restore point p1:
 *
 * <pre>
 *                      new history SHORTER than p1     new history LONGER than p1
 *   cluster/ KEPT      cell keptShorter                cell keptLonger
 *   cluster/ WIPED     cell wipedShorter               cell wipedLonger
 * </pre>
 *
 * <p>Every cell: no fence and never ready while the new cluster has no member snapshot; then the new cluster's first
 * member snapshot, and the replica fences with the cluster-genesis text in full
 * ({@code FATAL replica: cluster genesis <g2> != local shadows <g1>; wipe BASE_DIR}) within one member cadence (the
 * test's manual snapshot) plus one query interval; nothing of the new history is written to a shadow, and
 * {@code /ready} is never 200. The genesis check compares against the member snapshot the live member's backup
 * response named, never against the local RecordingLog's newest-by-position (which,
 * with {@code cluster/} kept, is the OLD history's snapshot).</p>
 *
 * <p>A kept {@code cluster/} holds a log that is no beginning of the new cluster's. After
 * {@code SHADOW_REBOOTSTRAP_REPLAY_FAILURES} refused replays in a row the replica asks for its restart (exit 3), which
 * can come before the genesis check reads the first named snapshot. The cells then do what the unit does: close the
 * replica (the close moves {@code cluster/} aside), start it again on the same directory and wait on. The fence with
 * the cluster-genesis text is required all the same, and {@code keptLongerRestarted} makes that restart happen before
 * the new cluster has a member snapshot.</p>
 *
 * <p>Control {@code GENESIS_CHECK_OFF}: every cell fails with {@code cell <cell>: not fenced with the cluster-genesis
 * text}. The alignment trust still keeps every new-history frame out of the shadows under the control (asserted
 * first).</p>
 *
 * <p>Rows for a replica that keeps RUNNING across the re-genesis (VERIFIED, {@code cluster/} kept); the window-A row
 * ({@code standbyInANewHistoryIsPurgedAtTheHistoryFence}, a STANDBY written in the new history and purged at the
 * history fence) is {@link ReplicaReGenesisStandbyWindowTest}, a class of its own: its attempts at window A make it the
 * longest and the most variable row, and a test class runs in one fork under the surefire fork timeout.</p>
 * <ul>
 *   <li>{@code aVerifiedReplicaNotFollowingANewHistoryFencesAtTheNamedSnapshot}: the new history is SHORTER than what
 *       the replica applied, so L is not extended; the new cluster's first snapshot lands between the replica's last
 *       EQUAL position and its applied position, where it applied no SNAPSHOT action: a VERIFIED replica fences
 *       (the applied-past text, or the genesis check). Control {@code TICK_UNVERIFIED_ONLY} with
 *       {@code GENESIS_CHECK_OFF} -> {@code VERIFIED replica kept following another history}.</li>
 * </ul>
 */
public class ReplicaReGenesisMatrixTest {

    private static final int PORT_BASE_KEPT_SHORTER = 20800;
    private static final int PORT_BASE_KEPT_LONGER = 17200;
    private static final int PORT_BASE_KEPT_LONGER_RESTARTED = 21400;
    private static final int PORT_BASE_WIPED_SHORTER = 20200;
    private static final int PORT_BASE_WIPED_LONGER = 17800;
    private static final long REGENESIS = 0x2EED5EEDL;
    /** The old history's length before p1 in a SHORTER cell, so the new history's first snapshot lies below it. */
    private static final long OLD_HISTORY_BYTES = 4L * 1024 * 1024;
    /**
     * The fence bound allows one unanswered backup query: two backup cycles (the replica's
     * query interval plus its cool-down, read from the running replica's settings) plus the retrieval time of the new
     * cluster's first snapshot; this allowance is that retrieval time (the snapshot and its decode), stated here and
     * logged with the measured value and the backup queries and responses per cell.
     */
    private static final long RETRIEVAL_ALLOWANCE_MS = 15_000;

    static long fenceBoundMs(final ReplicaRig r) {
        return 2 * (r.replica.config().backupQueryIntervalMs() + r.replica.config().backupCooldownMs())
                + RETRIEVAL_ALLOWANCE_MS;
    }
    /** {@code RestartSec} of the replica's unit. */
    private static final long UNIT_RESTART_MS = 2_000;
    /** The replica's default for {@code SHADOW_REBOOTSTRAP_REPLAY_FAILURES}. */
    private static final int REPLAY_FAILURES = com.openexchange.cluster.replica.ReplicaConfig
            .DEFAULT_REBOOTSTRAP_REPLAY_FAILURES;
    /** Fresh rigs for the restarted cell: no replay is refused when a new frame happens to end at the old stop. */
    private static final int RESTART_ATTEMPTS = 3;
    /** The verify wait (a setting; at least 2 x 12 000 + 12 000 with the rig's query interval). */
    private static final long VERIFY_WAIT_MS = 60_000;

    static String clusterGenesisText(final long clusterGenesis, final long localGenesis) {
        return "FATAL replica: cluster genesis " + clusterGenesis + " != local shadows " + localGenesis
                + "; wipe BASE_DIR";
    }

    @Test(timeout = 1_500_000)
    public void keptShorter() throws Exception {
        cell(PORT_BASE_KEPT_SHORTER, "keptShorter", false, true);
    }

    @Test(timeout = 1_500_000)
    public void keptLonger() throws Exception {
        cell(PORT_BASE_KEPT_LONGER, "keptLonger", false, false);
    }

    /**
     * Cell keptLonger with the restart forced: the first refused replay decides it, and the replica starts before the
     * new cluster has a member snapshot, so nothing can fence it first. The restarted replica must end in the fence.
     */
    @Test(timeout = 1_500_000)
    public void keptLongerRestarted() throws Exception {
        for (int attempt = 1; attempt <= RESTART_ATTEMPTS; attempt++) {
            final int restarts = cell(PORT_BASE_KEPT_LONGER_RESTARTED, "keptLongerRestarted", false, false, 1, false);
            if (restarts > 0) {
                System.out.println("GREEN keptLongerRestarted: fenced after " + restarts + " restart(s)");
                return;
            }
            System.out.println("[regenesis] keptLongerRestarted: attempt " + attempt + " saw no refused replay");
        }
        throw new AssertionError("keptLongerRestarted: the replica was never restarted in " + RESTART_ATTEMPTS
                + " attempts");
    }

    @Test(timeout = 1_500_000)
    public void wipedShorter() throws Exception {
        cell(PORT_BASE_WIPED_SHORTER, "wipedShorter", true, true);
    }

    @Test(timeout = 1_500_000)
    public void wipedLonger() throws Exception {
        cell(PORT_BASE_WIPED_LONGER, "wipedLonger", true, false);
    }

    private void cell(final int portBase, final String cell, final boolean wipeClusterDir, final boolean shorter)
            throws Exception {
        cell(portBase, cell, wipeClusterDir, shorter, REPLAY_FAILURES, true);
    }

    /** One cell, with its control when {@code control}; returns how often the replica was restarted before its fence. */
    private int cell(final int portBase, final String cell, final boolean wipeClusterDir, final boolean shorter,
                     final int replayFailures, final boolean control) throws Exception {
        try (ReplicaRig r = new ReplicaRig(portBase, "replica-regenesis-" + cell)) {
            r.bootAll();
            final Member leader = r.rig.awaitLeader(null);
            final Member host = r.rig.followerOtherThan(leader, null);
            r.story(host, 4);
            r.startReplica(r.builder(ReplicaRig.SLOT, "replica").build());
            r.awaitBootstrapped(ReplicaRig.WAIT_MS);
            final long t0 = System.currentTimeMillis();
            if (shorter) {
                while (r.commit() < OLD_HISTORY_BYTES) {
                    r.traffic(60, 12);
                    if (System.currentTimeMillis() - t0 > 600_000) {
                        throw new AssertionError("cell " + cell + " setup: the old history never reached "
                                + OLD_HISTORY_BYTES + " B (commit " + r.commit() + ")");
                    }
                }
            }
            r.awaitCaughtUp(120_000);
            final long p1 = r.rig.snapshotAll();
            r.awaitVerified(p1, ShadowKind.ALIGNED, 120_000);
            final long g1 = r.replica.follower().knownGenesis();
            final long oldStop = r.replica.follower().recordedPosition();
            final long oldApplied = r.replica.follower().appliedPosition();
            final long oldAppliedTime = r.replica.follower().appliedClusterTime();
            final Set<Long> oldShadows = shadowRecordings(r);
            r.stopReplica();
            final long stoppedAtMs = System.currentTimeMillis();
            System.out.println("[regenesis] " + cell + ": old genesis " + g1 + " VERIFIED ALIGNED at p1=" + p1 + ", L stop "
                    + oldStop + ", shadows " + oldShadows);

            // re-genesis: every member wiped and booted fresh, a new genesis ADOPTed, NO member snapshot yet
            r.rig.forgetAll();
            final Member leader2 = bootInTermZero(r, cell);
            r.rig.adoptGenesis = REGENESIS;
            final long regenesisAtMs = System.currentTimeMillis();
            final Member host2 = r.rig.followerOtherThan(leader2, null);
            r.story(host2, 4);
            if (!shorter) {
                while (r.commit() <= oldStop + 4096) {
                    r.traffic(30, 6);
                }
            }
            System.out.println("[regenesis] " + cell + ": re-genesised (" + REGENESIS + "), commit " + r.commit()
                    + ", no member snapshot yet, cluster/ " + (wipeClusterDir ? "WIPED" : "KEPT"));
            if (wipeClusterDir) {
                IoUtil.delete(new File(r.replicaBase("replica"), "cluster"), false);
            }
            // the control phase restarts from a copy of the dir as it is here: the first phase's backup records the
            // new history into L and rebuilds cluster/ (a WIPED cell would no longer be wiped). The history fence
            // keeps the shadows at or below the restore point p1 (asserted after the first phase)
            copyTree(r.replicaBase("replica").toPath(), r.replicaBase("replica-saved").toPath());
            r.windowGap();

            final String genesisText = clusterGenesisText(REGENESIS, g1);
            final TailEvidence tail = wipeClusterDir ? null : new TailEvidence(oldStop, oldApplied, oldAppliedTime, stoppedAtMs,
                    regenesisAtMs);
            final int restarts = phase(r, cell, ReplicaRig.off(), p1, shorter, oldShadows, tail, replayFailures);
            if (!r.fatals.contains(genesisText)) {
                throw new AssertionError("cell " + cell + ": not fenced with the cluster-genesis text '" + genesisText + "' within "
                        + "the bound of the first post-ADOPT member snapshot (restarts " + restarts + "): fatals "
                        + r.fatals + " detail " + r.probe().detail());
            }
            assertTrue("/ready never 200", !r.probe().ready());
            if (!r.allShadowPositions().contains(p1)) {
                throw new AssertionError("cell " + cell + ": the history fence purged the restore point's shadow at "
                        + p1 + " (the last copy of the old history): positions " + r.allShadowPositions());
            }
            System.out.println("[regenesis] " + cell + ": " + r.fatals.get(0) + "; the shadow at p1=" + p1
                    + " kept, restarts " + restarts);
            r.stopReplica();
            if (!control) {
                return restarts;
            }

            r.windowGap();
            IoUtil.delete(r.replicaBase("replica"), false);
            copyTree(r.replicaBase("replica-saved").toPath(), r.replicaBase("replica").toPath());
            RestoreDrillDryRun.nc("cell " + cell + " GENESIS_CHECK_OFF", "cell " + cell + ": not fenced with the cluster-genesis text",
                    () -> {
                        phase(r, cell + " NC", ReplicaRig.off(ReplicaNegativeControl.GENESIS_CHECK_OFF), p1, shorter,
                                oldShadows, null, replayFailures);
                        if (!r.fatals.contains(genesisText)) {
                            throw new AssertionError("cell " + cell + ": not fenced with the cluster-genesis text under the"
                                    + " control: fatals " + r.fatals);
                        }
                    });
            System.out.println("GREEN cell " + cell + " p1=" + p1 + ": genesis check fenced");
            return restarts;
        }
    }

    /**
     * Every member wiped and booted fresh, with a log that begins in term 0. Now and then the first election of new
     * members ends without a leader and the log begins in term 1. A replica that restarts beside such a log refuses the
     * old shadow by its term, before any member snapshot names the other genesis, and replays the log: no case of the
     * genesis check, which these cells are about. Returns the leader.
     */
    private static Member bootInTermZero(final ReplicaRig r, final String cell) throws Exception {
        for (int attempt = 1; ; attempt++) {
            for (final Member m : r.rig.members) {
                r.rig.kill(m);
            }
            for (final Member m : r.rig.members) {
                IoUtil.delete(m.baseDir, false);
            }
            for (final Member m : r.rig.members) {
                r.rig.restart(m);
                r.hook(m);
            }
            final Member leader = r.rig.awaitLeader(null);
            r.rig.logRecordingId(leader); // the first term is entered
            final long term = r.rig.terms(leader).stream().mapToLong(t -> t[0]).max().orElseThrow();
            if (term == 0) {
                return leader;
            }
            System.out.println("[regenesis] " + cell + ": the new log begins in term " + term + ", booted again");
            assertTrue("cell " + cell + ": no new log began in term 0 in " + attempt + " boots", attempt < 5);
        }
    }

    // ------------------------------------------------------------------- a running replica across a re-genesis

    static final int PORT_BASE_RUNNING_FOLLOWS = 24400;
    static final int PORT_BASE_RUNNING_FOLLOWS_NC_GENESIS = 25000;
    static final int PORT_BASE_RUNNING_FOLLOWS_NC_PURGE = 25600;
    private static final int PORT_BASE_RUNNING_PAST = 26200;
    private static final int PORT_BASE_RUNNING_PAST_NC = 26800;
    static final long REGENESIS_RUNNING = 0x3EED5EEDL;

    /**
     * The replica follows the new history only when one of its frames ends where L stopped at the re-genesis (a few
     * hundred bytes past the stop read before the members were killed): at any other position the archive refuses to
     * replay ({@code replayPosition=<P> ... does not point to a valid frame}, at every backup cycle after). The rig
     * makes a frame end there ({@link ReplicaRig#frameEndAtTheReplicasLogStop}); a liveness tick between the frames it
     * counts on can still move it. Each run of the window-A shape is tried up to this many times (a fresh rig each); a
     * row that never reached it fails with the last attempt's positions and probe.
     */
    static final int WINDOW_A_ATTEMPTS = 3;

    private static final int PORT_BASE_GENESIS_START = 31000;
    private static final int PORT_BASE_GENESIS_START_NC = 31600;
    private static final long REGENESIS_GENESIS_START = 0x4EED5EEDL;

    /**
     * A replica that started at GENESIS (no local shadow named its genesis; it learned it from the ADOPT) keeps running
     * while every member is wiped and another genesis ADOPTed, {@code cluster/} kept; the new history stays below the
     * old L stop, so L is not extended. The new cluster's first member snapshot is named: the genesis check, armed at
     * the ADOPT, compares it against the adopted genesis and fences with the cluster-genesis text (exit 1). Control
     * {@code GENESIS_CHECK_OFF} -> {@code a genesis-start replica followed another history without a fence}.
     */
    @Test(timeout = 1_800_000)
    public void genesisStartReplicaFencesOnAKeptReGenesis() throws Exception {
        final String[] fatal = genesisStart(PORT_BASE_GENESIS_START, "genesis-start", ReplicaRig.off());
        assertGenesisStartFenced(fatal);
        System.out.println("GREEN genesis-start replica fenced on a kept re-genesis: " + fatal[0]);
        RestoreDrillDryRun.nc("genesis-start GENESIS_CHECK_OFF", "a genesis-start replica followed another history"
                + " without a fence", () -> {
                    try {
                        assertGenesisStartFenced(genesisStart(PORT_BASE_GENESIS_START_NC, "genesis-start-nc",
                                ReplicaRig.off(ReplicaNegativeControl.GENESIS_CHECK_OFF)));
                    } catch (final AssertionError | RuntimeException e) {
                        throw e;
                    } catch (final Exception e) {
                        throw new IllegalStateException(e);
                    }
                });
    }

    private static void assertGenesisStartFenced(final String[] fatal) {
        if (fatal[0] == null || !fatal[0].equals(fatal[1])) {
            throw new AssertionError("a genesis-start replica followed another history without a fence: fatal "
                    + fatal[0] + ", expected " + fatal[1] + "; " + fatal[2]);
        }
    }

    /** {fatal or null, the expected cluster-genesis text, the readiness detail at the end}. */
    private static String[] genesisStart(final int portBase, final String cell, final Set<ReplicaNegativeControl> off)
            throws Exception {
        try (ReplicaRig r = new ReplicaRig(portBase, "replica-regenesis-" + cell)) {
            r.bootAll();
            final Member leader = r.rig.awaitLeader(null);
            r.story(r.rig.followerOtherThan(leader, null), 4);
            r.startReplica(r.builder(ReplicaRig.SLOT, "replica").verifyWaitMs(VERIFY_WAIT_MS).testHooks(r.faults, off)
                    .build());
            r.awaitBootstrapped(ReplicaRig.WAIT_MS);
            assertEquals(ReplicaReadiness.RestorePath.GENESIS, r.replica.readiness().restorePath());
            // the old history runs well past where the new one's first snapshot will land
            while (r.commit() < 1024 * 1024) {
                r.traffic(60, 12);
            }
            r.awaitCaughtUp(120_000);
            final long p1 = r.rig.snapshotAll();
            r.awaitVerified(p1, ShadowKind.ALIGNED, 120_000);
            final long g1 = r.replica.follower().knownGenesis();
            final long oldStop = r.replica.follower().recordedPosition();
            System.out.println("[regenesis] " + cell + ": GENESIS start, VERIFIED at " + p1 + ", genesis " + g1
                    + ", L stop " + oldStop + "; re-genesis with the replica running, cluster/ kept");

            r.rig.forgetAll();
            for (final Member m : r.rig.members) {
                r.rig.kill(m);
            }
            for (final Member m : r.rig.members) {
                IoUtil.delete(m.baseDir, false);
            }
            for (final Member m : r.rig.members) {
                r.rig.restart(m);
                r.hook(m);
            }
            r.rig.adoptGenesis = REGENESIS_GENESIS_START;
            final Member leader2 = r.rig.awaitLeader(null);
            r.story(r.rig.followerOtherThan(leader2, null), 4);
            assertTrue("precondition: the new history stays below the old L stop " + oldStop + " (commit "
                    + r.commit() + ")", r.commit() < oldStop);
            final long first = r.rig.snapshotAll();
            final long bound = fenceBoundMs(r) + r.replica.config().fencePurgeWaitMs();
            try {
                r.rig.await(() -> !r.fatals.isEmpty() || !r.holds.isEmpty(), bound, "fence");
            } catch (final AssertionError timeout) {
                // judged by the caller
            }
            final String detail = "first new snapshot at " + first + ", bound " + bound + " ms, holds " + r.holds
                    + ", /ready " + r.probe().detail();
            System.out.println("[regenesis] " + cell + ": fatals " + r.fatals + "; " + detail);
            return new String[] {r.fatals.isEmpty() ? null : r.fatals.get(0),
                clusterGenesisText(REGENESIS_GENESIS_START, g1), detail};
        }
    }

    /**
     * The window-A shape, tried until the STANDBY of the new history was written and an extra election led to two different
     * terms (or the attempts ran out).
     */
    static Running untilWindowA(final int portBase, final String cell, final Set<ReplicaNegativeControl> off) {
        return untilWindowA(portBase, cell, off, ExtraElection.NONE);
    }

    static Running untilWindowA(final int portBase, final String cell, final Set<ReplicaNegativeControl> off,
                                final ExtraElection election) {
        Running last = null;
        for (int attempt = 1; attempt <= WINDOW_A_ATTEMPTS; attempt++) {
            last = running(portBase, cell + (attempt == 1 ? "" : "-" + attempt), true, off, election);
            // an extra election is there for two different terms, and the other cluster can need a second ballot too
            final boolean terms = election == ExtraElection.NONE || last.oldTerm != last.newTerm;
            if (last.standby > 0 && terms) {
                return last;
            }
            System.out.println("[regenesis] running " + cell + ": attempt " + attempt + (last.standby > 0
                    ? " had both clusters in term " + last.oldTerm : " did not reach window A"));
        }
        return last;
    }

    @Test(timeout = 2_400_000)
    public void aVerifiedReplicaNotFollowingANewHistoryFencesAtTheNamedSnapshot() throws Exception {
        final Running main = running(PORT_BASE_RUNNING_PAST, "past", false, ReplicaRig.off(), ExtraElection.NONE);
        if (main.fatal == null || !(main.fatal.startsWith(AlignmentTrustTexts.differs(main.firstSnapshot))
                || main.fatal.equals(clusterGenesisText(REGENESIS_RUNNING, main.oldGenesis)))) {
            throw new AssertionError("past: not fenced as another history: fatal " + main.fatal + ", holds "
                    + main.holds + ", restarts " + main.restarts);
        }
        System.out.println("GREEN running re-genesis not followed: " + main.fatal);
        RestoreDrillDryRun.nc("past TICK_UNVERIFIED_ONLY+GENESIS_CHECK_OFF",
                "VERIFIED replica kept following another history", () -> {
                    final Running nc = running(PORT_BASE_RUNNING_PAST_NC, "past-nc", false,
                            ReplicaRig.off(ReplicaNegativeControl.TICK_UNVERIFIED_ONLY,
                                    ReplicaNegativeControl.GENESIS_CHECK_OFF), ExtraElection.NONE);
                    if (nc.fatal == null && nc.holds.isEmpty()) {
                        throw new AssertionError("VERIFIED replica kept following another history (applied "
                                + nc.applied + ", the new cluster's snapshot at " + nc.firstSnapshot + ")");
                    }
                });
    }

    /** The history fence texts (the kit's, package-private there). */
    static final class AlignmentTrustTexts {
        static String differs(final long position) {
            return "FATAL replica: state at " + position + " differs from member snapshot (history mismatch or"
                    + " divergence)";
        }
    }

    /**
     * The cluster that elects a second leader before its first traffic, so its snapshots are of a higher term than
     * they would be. It can also happen by itself: an election at boot that needs a second ballot.
     */
    enum ExtraElection { NONE, OLD_CLUSTER, NEW_CLUSTER }

    /**
     * Kills the leader once its election is over on every member, waits for the next one and brings the member back;
     * returns the new leader.
     */
    private static Member electAgain(final ReplicaRig r) throws Exception {
        r.rig.awaitLeader(null);
        r.rig.awaitElectionsClosed();
        final Member first = r.rig.awaitLeader(null);
        r.rig.kill(first);
        final Member next = r.rig.awaitLeader(first);
        r.rig.restart(first);
        r.hook(first);
        return next;
    }

    /** The leadership term of {@code m}'s snapshot at {@code position}. */
    private static long snapshotTerm(final ReplicaRig r, final Member m, final long position) {
        for (final long[] s : r.rig.snapshots(m)) {
            if (s[0] == position) {
                return s[2];
            }
        }
        throw new AssertionError("member " + m.id + " has no snapshot at " + position);
    }

    /** What one running-replica re-genesis produced. */
    static final class Running {
        long oldGenesis;
        /** The leadership terms of the old cluster's last snapshot and of the new cluster's first one. */
        long oldTerm = -1;
        long newTerm = -1;
        long standby = -1;
        long firstSnapshot = -1;
        long applied;
        String fatal;
        List<String> holds = List.of();
        /** The restarts the replica asked for: it stopped following and cannot fence any more. */
        List<String> restarts = List.of();
        long purgedAtFatal = -1;
        boolean standbyKept;
        long staleNamed;
        long otherGenesis;
        /** ALIGNED images dropped because no member snapshot could be compared within the verify wait. */
        long verifyTimeouts;
        boolean newShadowsKept;
        String notReached;
    }

    /**
     * A VERIFIED replica keeps running while every member is wiped and a new genesis adopted. {@code follows}: the
     * new history passes the old L stop (the backup extends L, the replica applies new frames) and a STANDBY toggle in
     * it is written before anything new is named; else the new history stays below what the replica applied and its
     * first snapshot lands between the replica's last EQUAL and its applied position. Then the new cluster's first
     * snapshot; waits for the fence (or a hold) within the fence bound plus the purge wait.
     */
    private static Running running(final int portBase, final String cell, final boolean follows,
                                   final Set<ReplicaNegativeControl> off, final ExtraElection election) {
        try {
            return runningChecked(portBase, cell, follows, off, election);
        } catch (final RuntimeException | Error e) {
            throw e;
        } catch (final Exception e) {
            throw new IllegalStateException("running " + cell + ": " + e, e);
        }
    }

    private static Running runningChecked(final int portBase, final String cell, final boolean follows,
                                          final Set<ReplicaNegativeControl> off, final ExtraElection election)
            throws Exception {
        final Running out = new Running();
        try (ReplicaRig r = new ReplicaRig(portBase, "replica-regenesis-running-" + cell)) {
            r.bootAll();
            final Member leader = election == ExtraElection.OLD_CLUSTER ? electAgain(r) : r.rig.awaitLeader(null);
            r.story(r.rig.followerOtherThan(leader, null), 4);
            r.startReplica(r.builder(ReplicaRig.SLOT, "replica").verifyWaitMs(VERIFY_WAIT_MS).testHooks(r.faults, off)
                    .build());
            r.awaitBootstrapped(ReplicaRig.WAIT_MS);
            r.awaitCaughtUp(120_000);
            long p1 = r.rig.snapshotAll();
            r.awaitVerified(p1, ShadowKind.ALIGNED, 120_000);
            if (follows) {
                // a replica that knows its genesis from a local shadow (a genesis start has none to protect, so its
                // genesis check passes for good): restart it on its dir, then VERIFIED again before the re-genesis
                r.stopReplica();
                r.windowGap();
                r.startReplica(r.builder(ReplicaRig.SLOT, "replica").verifyWaitMs(VERIFY_WAIT_MS)
                        .testHooks(r.faults, off).build());
                r.awaitBootstrapped(ReplicaRig.WAIT_MS);
                assertEquals(ReplicaReadiness.RestorePath.LOCAL_SHADOW, r.replica.readiness().restorePath());
                r.awaitCaughtUp(120_000);
                r.traffic(10, 2);
                p1 = r.rig.snapshotAll();
                r.awaitVerified(p1, ShadowKind.ALIGNED, 120_000);
            }
            if (!follows) {
                // the replica applies well past its last EQUAL, so the new cluster's first snapshot can land between
                while (r.commit() < p1 + 2L * 1024 * 1024) {
                    r.traffic(60, 12);
                }
                r.awaitCaughtUp(120_000);
            }
            out.oldGenesis = r.replica.follower().knownGenesis();
            out.oldTerm = snapshotTerm(r, r.rig.followerOtherThan(r.rig.awaitLeader(null), null), p1);
            final long oldStop = r.replica.follower().recordedPosition();
            final long oldApplied = r.replica.follower().appliedPosition();
            System.out.println("[regenesis] running " + cell + ": VERIFIED at " + p1 + ", L stop " + oldStop
                    + ", applied " + oldApplied + "; re-genesis with the replica running");

            r.rig.forgetAll();
            for (final Member m : r.rig.members) {
                r.rig.kill(m);
            }
            for (final Member m : r.rig.members) {
                IoUtil.delete(m.baseDir, false);
            }
            for (final Member m : r.rig.members) {
                r.rig.restart(m);
                r.hook(m);
            }
            r.rig.adoptGenesis = REGENESIS_RUNNING;
            final Member leader2 = election == ExtraElection.NEW_CLUSTER ? electAgain(r) : r.rig.awaitLeader(null);
            final Member host2 = r.rig.followerOtherThan(leader2, null);
            r.story(host2, 4);
            if (follows) {
                r.frameEndAtTheReplicasLogStop(cell);
                while (r.commit() <= oldStop + 4096) {
                    r.traffic(30, 6);
                }
                // window A: a STANDBY in the new history before its first snapshot is named
                final int frames = r.actionFrames(host2, 1).size();
                r.toggle(io.aeron.cluster.ClusterControl.ToggleState.STANDBY_SNAPSHOT);
                final long[] q = {-1};
                r.rig.await(() -> {
                    final List<Long> f = r.actionFrames(host2, 1);
                    if (f.size() > frames) {
                        q[0] = f.get(f.size() - 1);
                    }
                    return q[0] > 0;
                }, 30_000, "no flags-1 action in the new history");
                r.traffic(10, 0);
                try {
                    r.awaitVerified(q[0], ShadowKind.STANDBY, ReplicaRig.WAIT_MS);
                    out.standby = q[0];
                    System.out.println("[regenesis] running " + cell + ": STANDBY at " + q[0] + " written in the new"
                            + " history (applied " + r.replica.follower().appliedPosition() + ")");
                } catch (final AssertionError notWritten) {
                    out.notReached = "the replica applied " + r.replica.follower().appliedPosition() + ", recorded "
                            + r.replica.follower().recordedPosition() + " of the new log (old L stop " + oldStop
                            + "), the STANDBY action at " + q[0] + " never reached it: " + r.probe().detail();
                    System.out.println("[regenesis] running " + cell + ": window A not reached: " + out.notReached);
                }
            } else {
                final long target = p1 + (oldApplied - p1) / 2;
                while (r.commit() < target) {
                    r.traffic(30, 6);
                }
                if (r.commit() >= oldApplied) {
                    throw new AssertionError("running " + cell + " precondition: the new history passed the applied "
                            + oldApplied);
                }
            }
            r.traffic(5, 0);
            out.firstSnapshot = r.rig.snapshotAll();
            out.newTerm = snapshotTerm(r, host2, out.firstSnapshot);
            System.out.println("[regenesis] running " + cell + ": the new cluster's first snapshot at "
                    + out.firstSnapshot + " (old L stop " + oldStop + ", replica applied "
                    + r.replica.follower().appliedPosition() + ")");
            final long bound = fenceBoundMs(r) + r.replica.config().fencePurgeWaitMs();
            final Set<Long> beforeFence = shadowRecordings(r);
            final long[] purged = {-1};
            final boolean[] second = {false};
            try {
                r.rig.await(() -> {
                    if (!r.fatals.isEmpty() && purged[0] < 0) {
                        purged[0] = r.metric("shadow_poisoned_purged_total");
                    }
                    if (!second[0] && follows && r.fatals.isEmpty()
                            && r.replica.events().newestReportedServiceSnapshot() >= out.firstSnapshot) {
                        // after the naming: a second STANDBY must be suspended (or the fence already latched)
                        second[0] = true;
                        r.toggle(io.aeron.cluster.ClusterControl.ToggleState.STANDBY_SNAPSHOT);
                    }
                    return !r.fatals.isEmpty() || !r.holds.isEmpty() || !r.restarts.isEmpty();
                }, bound, "fence");
            } catch (final AssertionError timeout) {
                // judged by the caller
            }
            out.fatal = r.fatals.isEmpty() ? null : r.fatals.get(0);
            out.holds = List.copyOf(r.holds);
            out.restarts = List.copyOf(r.restarts);
            out.purgedAtFatal = purged[0];
            out.applied = r.replica.follower().appliedPosition();
            out.staleNamed = r.metric("shadow_oracle_stale_named_total");
            out.otherGenesis = r.metric("shadow_oracle_other_genesis_total");
            out.verifyTimeouts = r.metric("shadow_align_verify_timeouts_total");
            out.standbyKept = out.standby > 0 && r.allShadowPositions().contains(out.standby);
            for (final long pos : r.allShadowPositions()) {
                out.newShadowsKept |= pos > p1;
            }
            System.out.println("[regenesis] running " + cell + ": shadow recordings before the fence " + beforeFence
                    + ", positions after " + r.allShadowPositions());
            final String line = "[regenesis] running " + cell + ": old term " + out.oldTerm + ", new term "
                    + out.newTerm + ", fatal " + out.fatal + ", holds " + out.holds + ", restarts " + out.restarts
                    + ", poisoned purged when the fatal was seen " + out.purgedAtFatal + ", total "
                    + r.metric("shadow_poisoned_purged_total") + ", STANDBY at " + out.standby + " still present "
                    + out.standbyKept + ", stale_named_total " + out.staleNamed + " (second STANDBY toggled "
                    + second[0] + "), other_genesis_total " + out.otherGenesis + ", verify_timeouts_total "
                    + out.verifyTimeouts + ", bound " + bound + " ms";
            System.out.println(line);
            writeEvidence(cell, line);
        }
        return out;
    }

    private static void writeEvidence(final String cell, final String line) {
        final File dir = new File(System.getProperty("user.dir"), "target/replica-evidence/history-fence");
        if (dir.isDirectory() || dir.mkdirs()) {
            try {
                java.nio.file.Files.writeString(new File(dir, cell + ".log").toPath(), line + "\n");
            } catch (final java.io.IOException e) {
                throw new java.io.UncheckedIOException(e);
            }
        }
    }

    /**
     * One replica start: restored from a local shadow at {@code p1}; no fence and never ready for two query cycles
     * without a post-ADOPT member snapshot; then that snapshot (asserted below or above {@code p1} per the cell) and
     * up to the fence bound ({@link #fenceBoundMs}) for the fence; no new shadow (judged before the fence text). A
     * restart the replica asks for is done, and the bound then counts from that start. Returns the restarts.
     */
    private static int phase(final ReplicaRig r, final String cell, final Set<ReplicaNegativeControl> off,
                             final long p1, final boolean shorter, final Set<Long> oldShadows, final TailEvidence tail,
                             final int replayFailures) {
        final java.util.function.Supplier<com.openexchange.cluster.replica.ReplicaConfig> config = () ->
                r.builder(ReplicaRig.SLOT, "replica").verifyWaitMs(VERIFY_WAIT_MS).testHooks(r.faults, off)
                        .rebootstrapReplayFailures(replayFailures).build();
        int restarts = 0;
        r.startReplica(config.get());
        r.rig.await(() -> r.replica.follower().bootstrapDone() || !r.fatals.isEmpty(), ReplicaRig.WAIT_MS,
                () -> "cell " + cell + ": no bootstrap decision: " + r.probe().detail());
        assertTrue("cell " + cell + " bootstrap: " + r.fatals, r.fatals.isEmpty());
        assertEquals(ReplicaReadiness.RestorePath.LOCAL_SHADOW, r.replica.readiness().restorePath());
        assertEquals(p1, r.replica.follower().restoredPosition());
        if (tail != null) {
            tailEvidence(r, cell, tail);
        }
        final long idleUntil = System.currentTimeMillis() + 2 * 12_000;
        while (System.currentTimeMillis() < idleUntil) {
            assertTrue("cell " + cell + ": fenced before any post-ADOPT member snapshot: " + r.fatals,
                    r.fatals.isEmpty());
            assertTrue("cell " + cell + ": ready before any post-ADOPT member snapshot", !r.probe().ready());
            if (!r.restarts.isEmpty()) {
                restartAsTheUnitDoes(r, cell, config, ++restarts);
            }
            r.rig.pumpMs(500);
        }
        final long q = r.rig.snapshotAll();
        final long snapAt = System.currentTimeMillis();
        if (shorter ? q >= p1 : q <= p1) {
            throw new AssertionError("cell " + cell + " precondition: the new history's first member snapshot at " + q
                    + " is not " + (shorter ? "below" : "above") + " the restore point " + p1);
        }
        System.out.println("[regenesis] " + cell + ": first post-ADOPT member snapshot at " + q + (shorter ? " < " : " > ")
                + "p1=" + p1 + ", replica applied " + r.replica.follower().appliedPosition() + ", "
                + r.probe().detail());
        final long bound = fenceBoundMs(r);
        final long[] seen = {-2, -2, -2, -2};
        final boolean[] ready = {false};
        long from = snapAt; // the snapshot, or the last start after it
        while (true) {
            try {
                r.rig.await(() -> {
                    ready[0] |= r.probe().ready();
                    final long[] now = {r.replica.events().queries(), r.replica.events().responses(),
                            r.replica.events().resets(), r.replica.events().newestReportedServiceSnapshot()};
                    if (!java.util.Arrays.equals(now, seen)) {
                        System.arraycopy(now, 0, seen, 0, 4);
                        System.out.println("[regenesis] " + cell + " +" + (System.currentTimeMillis() - snapAt) + " ms: backup"
                                + " queries=" + now[0] + " responses=" + now[1] + " resets=" + now[2] + " newestNamed="
                                + now[3] + " state=" + r.replica.metrics().body().lines()
                                .filter(l -> l.startsWith("shadow_replica_backup_state ")).findFirst().orElse("?"));
                    }
                    return !r.fatals.isEmpty() || !r.restarts.isEmpty() || !newShadows(r, oldShadows).isEmpty();
                }, Math.max(0, from + bound - System.currentTimeMillis()), "y1");
            } catch (final AssertionError timeout) {
                break; // judged by the caller
            }
            if (!r.fatals.isEmpty() || r.restarts.isEmpty() || !newShadows(r, oldShadows).isEmpty()) {
                break;
            }
            from = restartAsTheUnitDoes(r, cell, config, ++restarts);
        }
        final long measured = System.currentTimeMillis() - snapAt;
        System.out.println("[regenesis] " + cell + ": bound = 2 x (query interval "
                + r.replica.config().backupQueryIntervalMs() + " + cool-down " + r.replica.config().backupCooldownMs()
                + ") + retrieval " + RETRIEVAL_ALLOWANCE_MS + " = " + bound + " ms; measured "
                + (r.fatals.isEmpty() ? "no fence after " + measured : measured + " ms to the fence")
                + "; backup queries=" + r.replica.events().queries() + " responses="
                + r.replica.events().responses() + " resets=" + r.replica.events().resets() + " restarts=" + restarts);
        System.out.println("[regenesis] " + cell + ": " + (r.fatals.isEmpty() ? "no fence" : "fenced "
                + measured + " ms after the member snapshot") + ": " + r.fatals
                + " detail " + r.probe().detail());
        final Set<Long> fresh = newShadows(r, oldShadows);
        if (!fresh.isEmpty()) {
            throw new AssertionError("cell " + cell + ": a new-history frame reached a shadow: new shadow recordings "
                    + fresh + " " + r.describeScan());
        }
        assertTrue("cell " + cell + ": ready before the fence", !ready[0]);
        return restarts;
    }

    /**
     * The replica asked for its restart (exit 3): what the process and its unit do then. The close moves
     * {@code cluster/} aside after the backup and the archive closed, and the replica starts again on the same
     * directory. As often as the replica's own loop guard allows. Returns when it was started.
     */
    private static long restartAsTheUnitDoes(final ReplicaRig r, final String cell,
            final java.util.function.Supplier<com.openexchange.cluster.replica.ReplicaConfig> config, final int restart) {
        final String reason = r.restarts.get(0);
        final int allowed = r.replica.config().rebootstrapMaxConsecutive();
        System.out.println("[regenesis] " + cell + ": restart " + restart + " of at most " + allowed + ": " + reason);
        assertTrue("cell " + cell + ": exit 3: " + reason, reason.startsWith("3 replica re-bootstrap: "));
        assertTrue("cell " + cell + ": more restarts than the loop guard allows (" + allowed + "): " + reason,
                restart <= allowed);
        assertTrue("cell " + cell + ": ready while it waits for its restart", !r.probe().ready());
        final com.openexchange.cluster.replica.ReplicaProcess closed = r.replica;
        r.stopReplica();
        final File moved = ReplicaReBootstrapTest.assertMovedAfterTheBackupClosed(closed, r.replicaBase("replica"));
        r.rig.pumpMs(UNIT_RESTART_MS);
        final long startedAt = System.currentTimeMillis();
        r.startReplica(config.get());
        r.rig.await(() -> r.replica.follower().bootstrapDone() || !r.fatals.isEmpty(), ReplicaRig.WAIT_MS,
                () -> "cell " + cell + ": no bootstrap decision after the restart: " + r.probe().detail());
        System.out.println("[regenesis] " + cell + ": restarted, cluster/ moved to " + moved.getName() + "; "
                + r.replica.readiness().restorePath() + " at " + r.replica.follower().restoredPosition() + ", fatals "
                + r.fatals);
        return startedAt;
    }

    /** What the kept cells read past the stop the test recorded for the old L. */
    private record TailEvidence(long oldStop, long oldApplied, long oldAppliedClusterTime, long stoppedAtMs, long regenesisAtMs) {
    }

    /**
     * The frames of L between the stop the test recorded for the old L (the first replica's last 100 ms
     * status read) and the stop the restarted replica found at bootstrap, before its own backup records anything new.
     * Each frame's kind, position, term and timestamp, against the first replica's stop and the re-genesis wall times.
     */
    private static void tailEvidence(final ReplicaRig r, final String cell, final TailEvidence tail) {
        final long l = r.replica.follower().logRecordingId();
        final long stop = r.replicaArchive().getStopPosition(l);
        final long recorded = stop >= 0 ? stop : r.replicaArchive().getRecordingPosition(l);
        System.out.println("[regenesis] " + cell + ": old L=" + l + " test-read stop " + tail.oldStop() + " (applied "
                + tail.oldApplied() + ", clusterTime " + tail.oldAppliedClusterTime() + "), stop at the restart's"
                + " bootstrap " + stop + " (recorded " + recorded + "), " + (recorded - tail.oldStop()) + " B past it;"
                + " first replica stopped at wall " + tail.stoppedAtMs() + ", re-genesis at wall " + tail.regenesisAtMs()
                + ", replica applied " + r.replica.follower().appliedPosition());
        if (recorded <= tail.oldStop()) {
            return;
        }
        final com.openexchange.cluster.testkit.RecordedLog frames =
                com.openexchange.core.infrastructure.persistence.TestShadowProducer.captureLog(r.replica.aeron(),
                        r.replicaArchive(), l, tail.oldStop(), recorded);
        long maxTs = Long.MIN_VALUE;
        for (final com.openexchange.cluster.testkit.LogFrame f : frames.frames()) {
            maxTs = Math.max(maxTs, f.timestamp());
            System.out.println("[regenesis] " + cell + ":   frame " + f.kind() + " at " + f.position() + " term "
                    + f.leadershipTermId() + " timestamp " + f.timestamp());
        }
        System.out.println("[regenesis] " + cell + ": " + frames.size() + " frame(s) past the test-read stop; newest frame"
                + " timestamp " + maxTs + " us vs first replica stop wall " + tail.stoppedAtMs() + " ms and re-genesis wall "
                + tail.regenesisAtMs() + " ms: " + (maxTs / 1_000L <= tail.stoppedAtMs() ? "OLD history (recorded before the first"
                + " replica's backup closed)" : "NOT before the first replica stopped"));
    }

    /** A copy of a stopped replica's dir (archive, catalog, cluster/), file by file. */
    private static void copyTree(final java.nio.file.Path from, final java.nio.file.Path to) {
        try (java.util.stream.Stream<java.nio.file.Path> walk = java.nio.file.Files.walk(from)) {
            for (final java.nio.file.Path p : (Iterable<java.nio.file.Path>)walk::iterator) {
                final java.nio.file.Path target = to.resolve(from.relativize(p));
                if (java.nio.file.Files.isDirectory(p)) {
                    java.nio.file.Files.createDirectories(target);
                } else {
                    java.nio.file.Files.copy(p, target, java.nio.file.StandardCopyOption.REPLACE_EXISTING);
                }
            }
        } catch (final java.io.IOException e) {
            throw new java.io.UncheckedIOException(e);
        }
    }

    private static Set<Long> shadowRecordings(final ReplicaRig r) {
        final Set<Long> ids = new TreeSet<>();
        for (final ShadowEntry e : r.freshScan().all()) {
            ids.add(e.recordingId());
        }
        return ids;
    }

    private static Set<Long> newShadows(final ReplicaRig r, final Set<Long> old) {
        final Set<Long> ids = shadowRecordings(r);
        ids.removeAll(old);
        return ids;
    }
}
