// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.replica.ReplicaNegativeControl;
import com.openexchange.core.cluster.ReplicaReGenesisMatrixTest.AlignmentTrustTexts;
import com.openexchange.core.cluster.ReplicaReGenesisMatrixTest.Running;
import org.junit.Test;

import static com.openexchange.core.cluster.ReplicaReGenesisMatrixTest.PORT_BASE_RUNNING_FOLLOWS;
import static com.openexchange.core.cluster.ReplicaReGenesisMatrixTest.PORT_BASE_RUNNING_FOLLOWS_NC_GENESIS;
import static com.openexchange.core.cluster.ReplicaReGenesisMatrixTest.PORT_BASE_RUNNING_FOLLOWS_NC_PURGE;
import static com.openexchange.core.cluster.ReplicaReGenesisMatrixTest.REGENESIS_RUNNING;
import static com.openexchange.core.cluster.ReplicaReGenesisMatrixTest.WINDOW_A_ATTEMPTS;
import static com.openexchange.core.cluster.ReplicaReGenesisMatrixTest.clusterGenesisText;
import static com.openexchange.core.cluster.ReplicaReGenesisMatrixTest.untilWindowA;

/**
 * The window-A row of the re-genesis matrix ({@link ReplicaReGenesisMatrixTest} holds the four cells and the other
 * running-replica rows, and the shape this row drives), on a real three-member core with the in-JVM replica that keeps
 * RUNNING across the re-genesis (VERIFIED, {@code cluster/} kept).
 *
 * <p>{@code standbyInANewHistoryIsPurgedAtTheHistoryFence}: the new history passes the old L stop, so the backup
 * extends L and the replica applies new-history frames. A STANDBY toggle there, before the new cluster has any
 * snapshot, is written (nothing new is named: the freshness rule allows it, and nothing can know yet). The new
 * cluster's first snapshot is then named: the replica fences as another history (the compare reads another genesis, or
 * the genesis check fires first), the STANDBY shadow of the window is purged BEFORE the exit
 * ({@code shadow_poisoned_purged_total >= 1} when the fatal is seen), and it is gone from the archive. Controls:
 * {@code GENESIS_CHECK_OFF} -> {@code not fenced as another history}: with both clusters in one leadership term the
 * compare latches a byte mismatch hold, with different terms (an election at boot can need a second ballot) it refuses
 * the image by its term and drops it after the verify wait;
 * {@code SUSPECT_PURGE_OFF} -> {@code poisoned shadow at <Q> kept after a history fence}. Window A needs a
 * frame of the new history to end where the replica's copy of the old log stopped: the archive refuses to resume at any
 * other position ({@code replayPosition=<P> ... does not point to a valid frame}). The rig grows the new history to
 * such a frame end ({@link ReplicaRig#frameEndAtTheReplicasLogStop}), and window A is tried up to
 * {@code WINDOW_A_ATTEMPTS} times ({@link ReplicaReGenesisMatrixTest#untilWindowA}). Window A not reached in every
 * attempt, by the row or by a control, is a failure with the last attempt's positions and probe, never a skip.</p>
 *
 * <p>A class of its own because each attempt at window A is a fresh rig of up to about two and a half minutes on a CI
 * runner, and the row and its two controls take up to {@code 3 x WINDOW_A_ATTEMPTS} of them: in one class with the
 * matrix cells the total ran from about 23 to over 30 minutes, past the surefire fork timeout of one test class.</p>
 */
public class ReplicaReGenesisStandbyWindowTest {

    @Test(timeout = 5_400_000)
    public void standbyInANewHistoryIsPurgedAtTheHistoryFence() throws Exception {
        final Running main = untilWindowA(PORT_BASE_RUNNING_FOLLOWS, "follows", ReplicaRig.off());
        assertFencedAndPurged(main, "follows");
        final Running ncGenesis = untilWindowA(PORT_BASE_RUNNING_FOLLOWS_NC_GENESIS, "follows-nc-genesis",
                ReplicaRig.off(ReplicaNegativeControl.GENESIS_CHECK_OFF));
        if (ncGenesis.standby < 0) {
            throw new AssertionError("NC follows GENESIS_CHECK_OFF not evaluated: window A not reached in "
                    + WINDOW_A_ATTEMPTS + " attempts: " + ncGenesis.notReached);
        }
        RestoreDrillDryRun.nc("follows GENESIS_CHECK_OFF", "not fenced as another history",
                () -> assertFenced(ncGenesis, "follows"));
        // what the compare did instead depends on the terms the two clusters happened to elect
        if (ncGenesis.oldTerm == ncGenesis.newTerm) {
            if (ncGenesis.holds.isEmpty()) {
                throw new AssertionError("NC follows GENESIS_CHECK_OFF: both clusters in term " + ncGenesis.oldTerm
                        + ", and the other history was not latched as a byte mismatch hold");
            }
        } else if (!ncGenesis.holds.isEmpty() || ncGenesis.verifyTimeouts < 1) {
            throw new AssertionError("NC follows GENESIS_CHECK_OFF: old term " + ncGenesis.oldTerm + ", new term "
                    + ncGenesis.newTerm + ": the ALIGNED image was not refused by its term and dropped: holds "
                    + ncGenesis.holds + ", verify timeouts " + ncGenesis.verifyTimeouts);
        }
        final Running ncPurge = untilWindowA(PORT_BASE_RUNNING_FOLLOWS_NC_PURGE, "follows-nc-purge",
                ReplicaRig.off(ReplicaNegativeControl.SUSPECT_PURGE_OFF));
        if (ncPurge.standby < 0) {
            throw new AssertionError("NC follows SUSPECT_PURGE_OFF not evaluated: window A not reached in "
                    + WINDOW_A_ATTEMPTS + " attempts: " + ncPurge.notReached);
        }
        RestoreDrillDryRun.nc("follows SUSPECT_PURGE_OFF", "kept after a history fence", () -> {
            if (ncPurge.standbyKept) {
                throw new AssertionError("poisoned shadow at " + ncPurge.standby + " kept after a history fence");
            }
        });
    }

    /** Fenced as another history, never held as a byte mismatch. */
    private static void assertFenced(final Running run, final String cell) {
        if (run.fatal == null || !(run.fatal.startsWith(AlignmentTrustTexts.differs(run.firstSnapshot))
                || run.fatal.equals(clusterGenesisText(REGENESIS_RUNNING, run.oldGenesis)))) {
            throw new AssertionError(cell + ": not fenced as another history: fatal " + run.fatal + ", holds "
                    + run.holds + ", restarts " + run.restarts);
        }
        if (!run.holds.isEmpty()) {
            throw new AssertionError("a kept re-genesis was latched as a byte mismatch hold: " + run.holds);
        }
    }

    static void assertFencedAndPurged(final Running run, final String cell) {
        assertFenced(run, cell);
        if (run.newShadowsKept) {
            throw new AssertionError(cell + ": a shadow above the last EQUAL position survived the history fence");
        }
        // the fence above holds in every case; the purge rows and their controls need window A
        System.out.println("[regenesis] running " + cell + ": fenced: " + run.fatal + "; nothing of the new history"
                + " survived" + (run.standby < 0 ? "; window A not reached: " + run.notReached : ""));
        if (run.standby < 0) {
            throw new AssertionError(cell + ": window A not reached in " + WINDOW_A_ATTEMPTS + " attempts: "
                    + run.notReached);
        }
        if (run.purgedAtFatal < 1) {
            throw new AssertionError(cell + ": the fatal came before the suspect purge (purged " + run.purgedAtFatal
                    + " when the fatal was seen)");
        }
        if (run.standbyKept) {
            throw new AssertionError("poisoned shadow at " + run.standby + " kept after a history fence");
        }
        System.out.println("GREEN running re-genesis " + cell + ": STANDBY at " + run.standby + " written in the"
                + " window, purged (" + run.purgedAtFatal + ") before the fatal: " + run.fatal
                + "; stale_named_total " + run.staleNamed + "; other_genesis_total " + run.otherGenesis);
    }
}
