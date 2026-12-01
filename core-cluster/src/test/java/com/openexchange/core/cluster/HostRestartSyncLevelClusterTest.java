// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import org.junit.Test;

import java.nio.file.Files;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A host restart of a member that ran at file sync level 1: every block it acknowledged was forced first, so after the
 * restart only the one block that may have been in flight can be cut. Three production member processes on embedded
 * drivers ({@link ArchiveRestartRig}), 128 KiB log terms in 512 KiB archive segments (so the newest segment spans
 * several terms); member 2 runs at level 1, is killed with SIGKILL, gets another boot id in its host state file and a
 * zeroed page in the newest segment of its log.
 *
 * <ol>
 *   <li>(a) the zeroed page lies in an earlier term than the end of the data: a forced write did not survive, which
 *       a host restart at level 1 cannot explain. The member refuses with exit 78
 *       {@code HOST_RESTART_DAMAGE_BELOW_TAIL}, and no file changes.</li>
 *   <li>(b) the zeroed page lies in the last term in use, within one block of the end: the in-flight block
 *       ({@code INFLIGHT_BLOCK}). The member cuts it as a tail repair, raises no loss flag, rejoins and catches up;
 *       the three members hold the same state.</li>
 *   <li>(d) a process run at level 0 since the last host boot, then level 1 configured: the host state file records
 *       the lowest level since the boot (0), so the host restart is treated as level 0: the damage is cut and the
 *       loss flag raised.</li>
 * </ol>
 *
 * <p>Case (c) of the contract (the in-flight class switched off by a seam, case (b) then refused as
 * {@code DATA_AFTER_TAIL}) needs the kit's package-private seam: it is the kit's own control test, not reachable from
 * a production process.</p>
 */
public class HostRestartSyncLevelClusterTest {

    private static final int SEGMENT = 512 * 1024;

    /** Load until member 2's newest log segment holds data in at least two of its terms. */
    private static ArchiveFiles.LogSegment loadUntilTwoTermsInTheNewestSegment(final ArchiveRestartRig rig)
            throws Exception {
        for (int i = 0; i < 40; i++) {
            rig.load(500);
            rig.awaitVictimCaughtUp();
            final ArchiveFiles.LogSegment seg = ArchiveFiles.newestLogSegment(rig.victimState());
            if (seg.endOfData() > ArchiveRestartRig.TERM + 8 * ArchiveFiles.PAGE
                    && seg.endOfData() < SEGMENT - 2 * ArchiveRestartRig.TERM) {
                return seg;
            }
        }
        throw new AssertionError("member 2's newest log segment never held two terms of data");
    }

    @Test(timeout = 1_800_000)
    public void aHostRestartAtLevelOneCutsOnlyTheInFlightBlockAndRefusesDamageBelowIt() throws Exception {
        try (ArchiveRestartRig rig = new ArchiveRestartRig("host-restart-level-", 23_000, true)) {
            rig.env.put("ARCHIVE_SEGMENT_LENGTH", "512k");
            rig.victimEnv.put("ARCHIVE_FILE_SYNC_LEVEL", "1");
            rig.start();
            loadUntilTwoTermsInTheNewestSegment(rig);
            rig.killVictim();

            // (a) a lost page in an earlier term of the newest segment than the end of the data
            ArchiveFiles.LogSegment seg = ArchiveFiles.newestLogSegment(rig.victimState());
            final int lastTerm = (seg.endOfData() - 1) / ArchiveRestartRig.TERM;
            assertTrue("the data of the newest segment spans two terms: " + seg.endOfData(), lastTerm >= 1);
            final byte[] saved = Files.readAllBytes(seg.file().toPath());
            final int[] below = ArchiveFiles.losePage(seg, ArchiveFiles.PAGE,
                    lastTerm * ArchiveRestartRig.TERM - 2 * ArchiveFiles.PAGE);
            ArchiveFiles.rewriteBootId(rig.archiveDir());
            final Map<String, String> before = ArchiveFiles.digests(rig.archiveDir());
            rig.launchVictim();
            final int exit = rig.awaitVictimExit(90_000);
            final String refusedLog = rig.victim().log();
            assertEquals("(a) a lost forced write is refused: " + refusedLog, 78, exit);
            assertEquals("(a) reason: " + refusedLog, "HOST_RESTART_DAMAGE_BELOW_TAIL",
                    ArchiveFiles.token(refusedLog, "[ARCHIVE-TAIL] REFUSED", "reason"));
            assertEquals("(a) the damage named", Long.toString(seg.position(below[0])),
                    ArchiveFiles.token(refusedLog, "[ARCHIVE-TAIL] REFUSED", "damage_position"));
            assertEquals("(a) the refusal changed no file", before, ArchiveFiles.digests(rig.archiveDir()));
            assertFalse("(a) no loss flag",
                    Files.exists(rig.archiveDir().toPath().resolve("oe-host-restart-loss.pending")));
            Files.write(seg.file().toPath(), saved); // the page back: the case (b) damage alone

            // (b) a lost page inside the in-flight block: the last term in use, within one block of the end
            final int[] inflight = ArchiveFiles.losePage(seg, lastTerm * ArchiveRestartRig.TERM + ArchiveFiles.PAGE,
                    seg.endOfData() - ArchiveFiles.PAGE);
            final long cutAt = seg.position(inflight[0]);
            rig.restartVictimAndAwaitReady();
            String metrics = rig.victimMetrics();
            assertEquals("(b) the in-flight block is one tail repair of the log: " + metrics, Long.valueOf(1),
                    ArchiveFiles.series(metrics, "core_archive_tail_repairs_total{archive=\"core\",kind=\"log\"}"));
            assertEquals("(b) not a host-restart cut", Long.valueOf(0),
                    ArchiveFiles.series(metrics, "core_archive_host_restart_cuts_total{archive=\"core\"}"));
            assertEquals("(b) no loss flag", Long.valueOf(0), ArchiveFiles.series(metrics, ArchiveRestartRig.GAUGE));
            final String log = rig.victim().log();
            assertTrue("(b) the boot line names the in-flight block and the cut: " + log,
                    log.contains("class=INFLIGHT_BLOCK") && log.contains("action=cut " + cutAt));
            rig.load(100);
            rig.assertEqualState();

            // (d) a run at level 0 since this host boot, then a host restart with level 1 configured
            rig.killVictim();
            rig.victimEnv.put("ARCHIVE_FILE_SYNC_LEVEL", "0");
            rig.restartVictimAndAwaitReady();
            assertTrue("(d) the host state file records level 0 since the boot",
                    Files.readString(rig.archiveDir().toPath().resolve(ArchiveFiles.HOST_FILE))
                            .contains("min_sync_level_since_boot=0"));
            rig.load(1_000);
            rig.awaitVictimCaughtUp();
            rig.killVictim();
            // above the snapshot the equal-state check of (b) took: a cut below the newest snapshot is refused (reseed)
            final long[] cut = HostRestartCutClusterTest.zeroPage(rig,
                    ArchiveRestartRig.newestSnapshot(rig.victim()) + 1);
            ArchiveFiles.rewriteBootId(rig.archiveDir());
            rig.victimEnv.put("ARCHIVE_FILE_SYNC_LEVEL", "1");
            rig.restartVictimAndAwaitReady();
            HostRestartCutClusterTest.assertCut(rig, cut, "(d) level 0 since the boot");
            assertTrue("(d) the boot ran at effective level 0: " + rig.victim().log(), ArchiveRestartRig.lineWith(
                    rig.victim().log(), "[ARCHIVE-HOST-RESTART] CUT").contains("effective_sync_level=0"));
            rig.load(100);
            rig.assertEqualState();
            ArchiveRestartRig.ack(rig.archiveDir(), "reviewed (d)");
            metrics = rig.victimMetrics();
            assertEquals("(d) acknowledged", Long.valueOf(0), ArchiveFiles.series(metrics, ArchiveRestartRig.GAUGE));
        }
    }
}
