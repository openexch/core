// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.File;
import java.nio.file.Files;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * A member whose host restarted (another kernel boot id in its archive's host state file) at file sync level 0 checks
 * its newest log segments, cuts its log at the first lost write, rejoins and catches up, and stays flagged until an
 * operator acknowledges the possible loss; on embedded media drivers and on driver processes. Three production member
 * processes ({@link ArchiveRestartRig}); a host restart of member 2 is simulated: it is killed with SIGKILL, its host
 * state file gets another boot id, and one 4096-byte page of its acknowledged log is zeroed (the page a lost write
 * leaves behind).
 *
 * <ol>
 *   <li>Control, a host restart without damage: nothing is cut ({@code VERIFIED}), and the loss flag is raised anyway
 *       with the end position (a lost suffix reads like a clean end); the acknowledgement clears it without a
 *       restart.</li>
 *   <li>A page zeroed in the middle of the data, frames after it: the log is cut at the damaged frame's start, the
 *       counters, the ERROR line, the boot record and the flag say so, later data is gone, the member catches up and
 *       all three hold the same state at one snapshot position. The acknowledgement clears the gauge without a
 *       restart.</li>
 *   <li>Control, a process restart over a zeroed page (the same boot id): refused with exit 78 (a process restart never
 *       cuts), files unchanged. Then the same page after a host restart (another boot id), above the newest snapshot
 *       (a cut below it is refused): cut at the damaged frame, flagged again.</li>
 * </ol>
 */
@RunWith(Parameterized.class)
public class HostRestartCutClusterTest {

    @Parameterized.Parameters(name = "embedded={0}")
    public static Object[] modes() {
        return new Object[]{true, false};
    }

    private final boolean embedded;

    public HostRestartCutClusterTest(final boolean embedded) {
        this.embedded = embedded;
    }

    /** The gauge goes to 0 on the running member, without a restart. */
    private static void assertAckClearsGauge(final ArchiveRestartRig rig, final String note) throws Exception {
        ArchiveRestartRig.ack(rig.archiveDir(), note);
        assertFalse("the pending flag was moved aside",
                Files.exists(rig.archiveDir().toPath().resolve("oe-host-restart-loss.pending")));
        assertEquals("the gauge is 0 after the acknowledgement, same process", Long.valueOf(0),
                ArchiveFiles.series(rig.victimMetrics(), ArchiveRestartRig.GAUGE));
        assertFalse("the health body no longer carries the loss text",
                rig.victimHealth().contains(ArchiveRestartRig.LOSS_TEXT));
        assertTrue("member 2 is the same process", rig.victim().engine.isAlive());
    }

    /** {@code cut}: {cut position, end of data, data bytes removed} as {@link #zeroPage} measured them. */
    static void assertCut(final ArchiveRestartRig rig, final long[] cut, final String round) throws Exception {
        assertCut(rig, cut[0], cut[1], cut[2], round);
    }

    static void assertCut(final ArchiveRestartRig rig, final long cut, final long previousEnd, final long removed,
                          final String round) throws Exception {
        final String metrics = rig.victimMetrics();
        assertEquals(round + ": one cut of the log: " + metrics, Long.valueOf(1),
                ArchiveFiles.series(metrics, "core_archive_host_restart_cuts_total{archive=\"core\",kind=\"log\"}"));
        // the bytes removed are the data of each segment file from the cut on (from the cut to the segment's last
        // non-zero byte, then each later segment's data), not the distance to the old end: a full segment's zero
        // tail (the end of a term's padding frame) is not data
        assertEquals(round + ": cut bytes = the data removed from the cut on", Long.valueOf(removed), ArchiveFiles.series(
                metrics, "core_archive_host_restart_cut_bytes_total{archive=\"core\",kind=\"log\"}"));
        final long recording = ArchiveFiles.logRecordingId(rig.victimState());
        assertEquals(round + ": cut position", Long.valueOf(cut), ArchiveFiles.series(metrics,
                "core_archive_host_restart_cut_position{archive=\"core\",recording=\"" + recording + "\"}"));
        assertEquals(round + ": the loss gauge", Long.valueOf(1),
                ArchiveFiles.series(metrics, ArchiveRestartRig.GAUGE));
        final String log = rig.victim().log();
        assertEquals(round + ": the CUT line names the old end", Long.toString(previousEnd),
                ArchiveFiles.token(log, "[ARCHIVE-HOST-RESTART] CUT", "previous_end"));
        assertEquals(round + ": the CUT line names the cut: " + log, Long.toString(cut),
                ArchiveFiles.token(log, "[ARCHIVE-HOST-RESTART] CUT", "cut_position"));
        assertTrue(round + ": the CUT line is an ERROR line: " + log,
                ArchiveRestartRig.lineWith(log, "[ARCHIVE-HOST-RESTART] CUT").contains("ERROR"));
        final String record = Files.readString(new File(rig.archiveDir(), "oe-tail-repairs.log").toPath());
        assertTrue(round + ": the boot record names the cut: " + record,
                record.contains("cut_position=" + cut) && record.contains("host_restart=1"));
        final String health = rig.victimHealth();
        assertTrue(round + ": the health body carries the loss text and the cut: " + health,
                health.contains(ArchiveRestartRig.LOSS_TEXT) && health.contains("cut at " + cut));
        final String pending = Files.readString(rig.archiveDir().toPath().resolve("oe-host-restart-loss.pending"));
        assertTrue(round + ": the flag file names the cut: " + pending, pending.contains("cut_position=" + cut));
        // the later segment files are deleted before launch (the member has written new ones while catching up since)
        assertTrue(round + ": the CUT line counts the deleted later segment files: " + log,
                ArchiveFiles.token(log, "[ARCHIVE-HOST-RESTART] CUT", "segments_deleted") != null);
    }

    /**
     * Zero a page of member 2's log above {@code minPosition}, in the middle third of the newest segment's data when
     * it holds enough, else of the one before it ({@link ArchiveFiles#losePage}). Returns {cut position (the damaged
     * frame's start), end of data (old end), data bytes from the cut on (per segment file: to its last non-zero
     * byte)}.
     */
    static long[] zeroPage(final ArchiveRestartRig rig, final long minPosition) throws Exception {
        final List<ArchiveFiles.LogSegment> segs = ArchiveFiles.newestLogSegments(rig.victimState(), 2);
        final long end = segs.get(0).position(segs.get(0).endOfData());
        AssertionError last = null;
        for (final ArchiveFiles.LogSegment seg : segs) {
            if (seg.endOfData() < 12 * ArchiveFiles.PAGE || seg.position(seg.endOfData()) <= minPosition) {
                continue;
            }
            // a page boundary one page above minPosition at least: the damaged frame starts at most one frame below it
            final int from = (int)Math.max(seg.endOfData() / 3, minPosition - seg.base() + ArchiveFiles.PAGE);
            try {
                final int[] at = ArchiveFiles.losePage(seg, from, seg.endOfData());
                long removed = seg.endOfData() - at[0];
                for (final ArchiveFiles.LogSegment above : segs) {
                    if (above.base() > seg.base()) {
                        removed += above.endOfData();
                    }
                }
                System.err.println("[HOST-RESTART-TEST] zeroed page " + seg.position(at[1]) + ", damaged frame at "
                        + seg.position(at[0]) + ", end of data " + end + ", data bytes from it " + removed);
                return new long[]{seg.position(at[0]), end, removed};
            } catch (final AssertionError e) {
                last = e;
            }
        }
        throw new AssertionError("no page to zero above " + minPosition + " in the newest two segments", last);
    }

    @Test(timeout = 1_800_000)
    public void aMemberAfterAHostRestartCutsAtTheFirstLostWriteRejoinsAndStaysFlaggedUntilAcknowledged()
            throws Exception {
        try (ArchiveRestartRig rig = new ArchiveRestartRig("host-restart-cut-", embedded ? 22_000 : 22_500,
                embedded)) {
            rig.start();
            rig.load(1_500);
            rig.awaitVictimCaughtUp();
            final String bootId = ArchiveFiles.hostBootId(rig.archiveDir());

            // 1. control: a host restart without damage
            rig.killVictim();
            final ArchiveFiles.LogSegment clean = ArchiveFiles.newestLogSegment(rig.victimState());
            assertTrue("the host state file exists", ArchiveFiles.rewriteBootId(rig.archiveDir()) != null);
            rig.restartVictimAndAwaitReady();
            String metrics = rig.victimMetrics();
            assertEquals("control 1: nothing cut: " + metrics, Long.valueOf(0),
                    ArchiveFiles.series(metrics, "core_archive_host_restart_cuts_total{archive=\"core\"}"));
            assertTrue("control 1: the log was verified: " + rig.victim().log(),
                    rig.victim().log().contains("[ARCHIVE-HOST-RESTART] VERIFIED archive=core"));
            assertEquals("control 1: flagged with the end position (a lost suffix reads as a clean end)",
                    Long.valueOf(1), ArchiveFiles.series(metrics, ArchiveRestartRig.GAUGE));
            assertTrue("control 1: the flag names the end position",
                    Files.readString(rig.archiveDir().toPath().resolve("oe-host-restart-loss.pending"))
                            .contains("end_position=" + clean.position(clean.walkEnd())));
            assertEquals("the host state file has this boot's id again", bootId,
                    ArchiveFiles.hostBootId(rig.archiveDir()));
            assertAckClearsGauge(rig, "control: clean host restart");

            // 2. a page under a straddling frame
            rig.load(1_500);
            rig.awaitVictimCaughtUp();
            rig.killVictim();
            final long[] cut2 = zeroPage(rig, 0);
            ArchiveFiles.rewriteBootId(rig.archiveDir());
            rig.restartVictimAndAwaitReady();
            assertCut(rig, cut2, "cut 2");
            rig.load(100);
            rig.assertEqualState();
            assertAckClearsGauge(rig, "reviewed cut 2");

            // 3. control: the same boot id over a zeroed page is refused; then the host restart cuts
            rig.load(1_500);
            // a process restart checks the newest segment only: the lost page goes there
            rig.loadUntilNewestSegmentHolds(20);
            rig.killVictim();
            // above the snapshot the equal-state check took: a cut below the newest snapshot is refused (reseed)
            final long snapshot = ArchiveRestartRig.newestSnapshot(rig.victim());
            assertTrue("the equal-state check took a snapshot above cut 2", snapshot > cut2[0]);
            final long[] cut3 = zeroPage(rig, snapshot + 1);
            final Map<String, String> before = ArchiveFiles.digests(rig.archiveDir());
            rig.launchVictim();
            final int exit = rig.awaitVictimExit(90_000);
            final String refusedLog = rig.victim().log();
            assertEquals("control 3: a process restart over a lost page is refused: " + refusedLog, 78, exit);
            final String reason = ArchiveFiles.token(refusedLog, "[ARCHIVE-TAIL] REFUSED", "reason");
            assertTrue("control 3: refused as data after the tail or an interior CRC mismatch: " + reason,
                    "DATA_AFTER_TAIL".equals(reason) || "INTERIOR_CRC_MISMATCH".equals(reason));
            assertEquals("control 3: the refusal changed no file", before, ArchiveFiles.digests(rig.archiveDir()));
            assertFalse("control 3: no loss flag",
                    Files.exists(rig.archiveDir().toPath().resolve("oe-host-restart-loss.pending")));

            ArchiveFiles.rewriteBootId(rig.archiveDir());
            rig.restartVictimAndAwaitReady();
            assertCut(rig, cut3, "cut 3");
            rig.load(100);
            rig.assertEqualState();
            assertAckClearsGauge(rig, "reviewed cut 3");
        }
    }
}
