// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ShadowRestoreExternalDriverProcessTest.Node;
import org.junit.Test;

import java.nio.file.Files;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A member that must cut its log after a host restart below the position its peers still hold can never catch up: the
 * peers purged that range while it was down. Three production member processes ({@link ArchiveRestartRig}), file sync
 * level 0, the retention floor only reported (so the peers purge past member 2's position), 128 KiB segments.
 *
 * <ol>
 *   <li>(a) external drivers, every peer answers at boot: member 2 reads the peers' log starts before launch and
 *       refuses with exit 78 {@code HOST_RESTART_CUT_BELOW_PEER_LOG_START}, naming the cut and the peers' starts; no
 *       file changes.</li>
 *   <li>(b) embedded drivers, the peers' log starts cannot be read at boot (no driver before launch): member 2 cuts,
 *       raises its loss flag and joins; the leader cannot serve the cut range, and the catch-up watchdog stops the
 *       member with exit 78 {@code HOST_RESTART_CUT_BELOW_LEADER_LOG_START}, naming both positions.</li>
 * </ol>
 */
public class HostRestartLeaderPurgedClusterTest {

    private static ArchiveRestartRig rig(final String name, final int portBase, final boolean embedded)
            throws Exception {
        final ArchiveRestartRig rig = new ArchiveRestartRig(name, portBase, embedded);
        rig.env.put("RETENTION_FLOOR", "report"); // the purge passes member 2's reported position
        rig.env.put("RETENTION_RECHECK_MAX_MS", "1000");
        return rig;
    }

    private static long logStart(final Node n) {
        return n.archive().getStartPosition(n.logRecordingId());
    }

    /**
     * Member 2 down at its end of data {@code end}: load and snapshot until members 0 and 1 purged their logs past
     * it. Returns the lowest of their log starts.
     */
    private static long purgePast(final ArchiveRestartRig rig, final long end) throws Exception {
        final long deadline = System.currentTimeMillis() + 300_000;
        while (true) {
            rig.load(1_000);
            rig.snapshot();
            final long until = System.currentTimeMillis() + 15_000;
            while (System.currentTimeMillis() < until) {
                final long s0 = logStart(rig.nodes.get(0));
                final long s1 = logStart(rig.nodes.get(1));
                if (s0 > end && s1 > end) {
                    System.err.println("[HOST-RESTART-TEST] peers purged past " + end + ": starts " + s0 + ", " + s1);
                    return Math.min(s0, s1);
                }
                Thread.sleep(500);
            }
            assertTrue("members 0 and 1 purged past " + end + " (starts " + logStart(rig.nodes.get(0)) + ", "
                    + logStart(rig.nodes.get(1)) + ")", System.currentTimeMillis() < deadline);
        }
    }

    /** Member 2 down, the peers purged past it, then a lost page in its log and another boot id. */
    private static long[] stage(final ArchiveRestartRig rig) throws Exception {
        rig.start();
        rig.load(1_500);
        rig.awaitVictimCaughtUp();
        rig.killVictim();
        final ArchiveFiles.LogSegment seg = ArchiveFiles.newestLogSegment(rig.victimState());
        final long end = seg.position(seg.endOfData());
        final long peersStart = purgePast(rig, end);
        final long[] cut = HostRestartCutClusterTest.zeroPage(rig, 0);
        assertTrue("the cut is below the peers' log start", cut[0] < peersStart);
        ArchiveFiles.rewriteBootId(rig.archiveDir());
        return new long[]{cut[0], cut[1], peersStart};
    }

    @Test(timeout = 1_500_000)
    public void everyPeerAnswersAndTheCutIsBelowEveryPeersLogStartRefusesAtBoot() throws Exception {
        try (ArchiveRestartRig rig = rig("host-restart-purged-", 23_500, false)) {
            final long[] staged = stage(rig);
            final Map<String, String> before = ArchiveFiles.digests(rig.archiveDir());
            rig.launchVictim();
            final int exit = rig.awaitVictimExit(120_000);
            final String log = rig.victim().log();
            assertEquals("(a) refused: " + log, 78, exit);
            assertEquals("(a) reason: " + log, "HOST_RESTART_CUT_BELOW_PEER_LOG_START",
                    ArchiveFiles.token(log, "[ARCHIVE-TAIL] REFUSED", "reason"));
            final String line = ArchiveRestartRig.lineWith(log, "[ARCHIVE-TAIL] REFUSED");
            assertTrue("(a) the line names the cut: " + line, line.contains("cut_position=" + staged[0]));
            assertTrue("(a) the line names the peers' log starts: " + line,
                    line.contains(Long.toString(logStart(rig.nodes.get(0))))
                            && line.contains(Long.toString(logStart(rig.nodes.get(1)))));
            assertEquals("(a) the refusal changed no file", before, ArchiveFiles.digests(rig.archiveDir()));
            assertFalse("(a) no loss flag",
                    Files.exists(rig.archiveDir().toPath().resolve("oe-host-restart-loss.pending")));
        }
    }

    @Test(timeout = 1_500_000)
    public void peersUnreadableAtBootTheCatchupWatchdogStopsTheCutMemberNamingBothPositions() throws Exception {
        try (ArchiveRestartRig rig = rig("host-restart-purged-", 24_000, true)) {
            final long[] staged = stage(rig);
            rig.launchVictim();
            final int exit = rig.awaitVictimExit(300_000);
            final String log = rig.victim().log();
            assertEquals("(b) stopped by the catch-up watchdog: " + ShadowRestoreExternalDriverProcessTest.tail(log),
                    78, exit);
            assertTrue("(b) the boot cut the log: " + log, log.contains("[ARCHIVE-HOST-RESTART] CUT")
                    && log.contains("cut_position=" + staged[0]));
            final String line = ArchiveRestartRig.lineWith(log, "HOST_RESTART_CUT_BELOW_LEADER_LOG_START");
            assertTrue("(b) the watchdog names the reason: " + ShadowRestoreExternalDriverProcessTest.tail(log),
                    !line.isEmpty());
            assertTrue("(b) the line names this member's position (the cut) and the leader's log start: " + line,
                    line.contains("log position " + staged[0]) && line.contains("log start position "));
            assertTrue("(b) the loss flag stays pending",
                    Files.exists(rig.archiveDir().toPath().resolve("oe-host-restart-loss.pending")));
        }
    }
}
