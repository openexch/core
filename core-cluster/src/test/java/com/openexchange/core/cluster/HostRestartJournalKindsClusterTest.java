// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.core.infrastructure.persistence.CoreArchiveBoot;
import io.aeron.archive.CatalogView;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.util.Map;
import java.util.TreeMap;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The journal recordings of a core member's archive after a host restart at file sync level 0: the money journal
 * (stream 4101, kind {@code money_journal}) and the order journal (stream 4102, kind {@code order_journal}).
 *
 * <p>Whether a cut journal stays continuous for its readers (the first sequence the recovered engine writes follows
 * the last one kept) is not shown by any test of this engine: the order journal declares a hole it cannot regenerate
 * when it finds itself behind the restored state, and the money journal re-emits only from the snapshot it loads. So
 * the member does not cut a journal: a lost write in a journal recording after a host restart stops it with exit 78
 * {@code HOST_RESTART_CUT_UNSUPPORTED_KIND} (reseed), and no file changes. This is the outcome for both kinds until a
 * continuity test passes and the kind joins {@link CoreArchiveBoot#CONTINUITY_PROVEN}. The kit's shadow and floor
 * marker kinds (4301, 4305) are refused the same way (they are not in that set); this cluster runs without shadows.</p>
 *
 * <p>Control: the same host restart with both journals intact boots, verifies and rejoins.</p>
 */
public class HostRestartJournalKindsClusterTest {

    /**
     * Member 2's archive holds the journals of what the member applied. Their writers run on threads of their own, so
     * a member that applied the whole log can still have an order journal recording without a segment file: every order
     * event is recorded, and each journal's newest segment has a page to lose.
     */
    private static void awaitJournalsRecorded(final ArchiveRestartRig rig) throws Exception {
        ArchiveRestartRig.await(() -> {
            final String metrics = rig.victimMetrics();
            final Long seq = ArchiveFiles.series(metrics, "core_order_journal_seq");
            return seq != null && seq > 0
                    && seq.equals(ArchiveFiles.series(metrics, "core_order_journal_recorded_seq"));
        }, 60_000, "member 2's archive to record every order event");
        for (final int streamId : new int[] {InfrastructureConstants.ORDER_JOURNAL_STREAM_ID,
            InfrastructureConstants.MONEY_JOURNAL_STREAM_ID}) {
            ArchiveRestartRig.await(() -> {
                final long recording = newestRecordingOrNone(rig.archiveDir(), streamId);
                final TreeMap<Long, File> segs = ArchiveFiles.segments(rig.archiveDir(), recording);
                return !segs.isEmpty() && pageToLose(segs.lastEntry().getValue()) > 0;
            }, 60_000, "member 2's journal on stream " + streamId + " to hold a page before its last one");
        }
    }

    /** The page before the last one that holds data in {@code segment}; not above 0 when there is none. */
    private static int pageToLose(final File segment) {
        try {
            return (ArchiveFiles.endOfData(Files.readAllBytes(segment.toPath())) / ArchiveFiles.PAGE - 1)
                    * ArchiveFiles.PAGE;
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** The newest recording of {@code streamId} in the archive. */
    private static long newestRecording(final File archiveDir, final int streamId) {
        final long newest = newestRecordingOrNone(archiveDir, streamId);
        assertTrue("a recording of stream " + streamId + " in " + archiveDir, newest >= 0);
        return newest;
    }

    private static long newestRecordingOrNone(final File archiveDir, final int streamId) {
        final long[] newest = {-1};
        CatalogView.listRecordings(archiveDir, (controlSessionId, correlationId, recordingId, startTimestamp,
                stopTimestamp, startPosition, stopPosition, initialTermId, segmentFileLength, termBufferLength,
                mtuLength, sessionId, stream, strippedChannel, originalChannel, sourceIdentity) -> {
            if (stream == streamId) {
                newest[0] = Math.max(newest[0], recordingId);
            }
        });
        return newest[0];
    }

    /** A lost page in the journal's newest segment, data after it; returns {segment, page, saved bytes}. */
    private static Object[] losePage(final File archiveDir, final long recordingId) throws Exception {
        final TreeMap<Long, File> segs = ArchiveFiles.segments(archiveDir, recordingId);
        final File segment = segs.lastEntry().getValue();
        final int page = pageToLose(segment);
        assertTrue("journal recording " + recordingId + " has a page before its last one: " + page, page > 0);
        final byte[] saved = ArchiveFiles.bytes(segment, page, page + ArchiveFiles.PAGE);
        ArchiveFiles.zero(segment, page, page + ArchiveFiles.PAGE);
        return new Object[]{segment, page, saved};
    }

    private static void assertCutRefused(final ArchiveRestartRig rig, final int streamId, final String kind)
            throws Exception {
        final long recording = newestRecording(rig.archiveDir(), streamId);
        final Object[] lost = losePage(rig.archiveDir(), recording);
        final Map<String, String> before = ArchiveFiles.digests(rig.archiveDir());
        rig.launchVictim();
        final int exit = rig.awaitVictimExit(90_000);
        final String log = rig.victim().log();
        assertEquals(kind + ": a cut of the journal is refused: " + log, 78, exit);
        assertEquals(kind + ": reason", "HOST_RESTART_CUT_UNSUPPORTED_KIND",
                ArchiveFiles.token(log, "[ARCHIVE-TAIL] REFUSED", "reason"));
        assertEquals(kind, ArchiveFiles.token(log, "[ARCHIVE-TAIL] REFUSED", "kind"));
        assertEquals(Long.toString(recording), ArchiveFiles.token(log, "[ARCHIVE-TAIL] REFUSED", "recording"));
        assertEquals("core", ArchiveFiles.token(log, "[ARCHIVE-TAIL] REFUSED", "archive"));
        assertEquals(kind + ": the archive is unchanged", before, ArchiveFiles.digests(rig.archiveDir()));
        assertFalse(kind + ": no loss flag",
                Files.exists(rig.archiveDir().toPath().resolve("oe-host-restart-loss.pending")));
        ArchiveFiles.write((File)lost[0], (int)lost[1], (byte[])lost[2]); // the page back
    }

    @Test(timeout = 1_200_000)
    public void aLostWriteInAJournalRecordingAfterAHostRestartRefusesTheCut() throws Exception {
        assertTrue("no journal kind is proven continuous", CoreArchiveBoot.CONTINUITY_PROVEN.isEmpty());
        try (ArchiveRestartRig rig = new ArchiveRestartRig("host-restart-journals-", 24_500, true)) {
            rig.start();
            rig.clients.armJournal();
            rig.load(1_500);
            rig.orders(400); // order events for the order journal
            rig.awaitVictimCaughtUp();
            awaitJournalsRecorded(rig);
            rig.killVictim();
            ArchiveFiles.rewriteBootId(rig.archiveDir());

            assertCutRefused(rig, InfrastructureConstants.ORDER_JOURNAL_STREAM_ID, "order_journal");
            assertCutRefused(rig, InfrastructureConstants.MONEY_JOURNAL_STREAM_ID, "money_journal");

            // control: the same host restart with both journals intact
            rig.restartVictimAndAwaitReady();
            assertTrue("control: verified after the host restart: " + rig.victim().log(),
                    rig.victim().log().contains("[ARCHIVE-HOST-RESTART] VERIFIED archive=core"));
            assertEquals("control: nothing cut", Long.valueOf(0), ArchiveFiles.series(rig.victimMetrics(),
                    "core_archive_host_restart_cuts_total{archive=\"core\"}"));
            rig.load(100);
            rig.assertEqualState();
        }
    }
}
