// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ShadowRestoreExternalDriverProcessTest.Node;
import com.openexchange.core.infrastructure.InfrastructureConstants;
import com.openexchange.core.infrastructure.archive.JournalRecordings;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * All three members on one server, and the server loses its power: every member's log lost its last pages, its journals
 * did not, so they hold records past the end of the log. The newest snapshot is below that end. The members start
 * through the production entry point, archive boot included, and by themselves.
 */
public class OneServerPowerLossClusterTest {

    private static void allLoseTheEndOfTheLog(final int port, final String snapshotMode) throws Exception {
        try (ArchiveRestartRig rig = new ArchiveRestartRig("one-server-" + snapshotMode + "-", port, true)) {
            rig.env.put("SNAPSHOT_MODE", snapshotMode);
            rig.start();
            rig.clients.armJournal();
            rig.load(1_500);
            rig.orders(20);
            rig.awaitVictimCaughtUp();
            final long snapshot = rig.snapshot();
            rig.load(400);
            // three pages are cut from it; the orders and the leader's ticks (64 B every 500 ms) must not fill it
            rig.loadUntilNewestSegmentHolds(5);
            rig.orders(20);
            rig.awaitVictimCaughtUp();
            for (final Node n : rig.nodes) {
                ArchiveRestartRig.await(() -> {
                    final String metrics = rig.metrics(n);
                    final Long seq = ArchiveFiles.series(metrics, "core_order_journal_seq");
                    return seq != null && seq > 0
                            && seq.equals(ArchiveFiles.series(metrics, "core_order_journal_recorded_seq"));
                }, 60_000, "member " + n.nodeId + " to record its order journal");
            }
            Thread.sleep(2_000); // the money journal's writer, which has no such gauge

            final long corr = rig.clients.corr;
            rig.clients.close();
            rig.clients = null;
            rig.kill(rig.nodes.toArray(new Node[0]));
            for (final Node n : rig.nodes) {
                final ArchiveFiles.LogSegment log = ArchiveFiles.newestLogSegment(ArchiveRestartRig.state(n));
                // the appointed leader keeps a page more, as the others must vote for it
                final int from = (log.endOfData() / ArchiveFiles.PAGE - (n.nodeId == 0 ? 2 : 3)) * ArchiveFiles.PAGE;
                assertTrue("the log ends above the snapshot " + snapshot + ": the newest segment, from " + log.position(0)
                        + ", holds " + log.endOfData() + " bytes", from > 0 && log.position(from) - 1_024 > snapshot);
                ArchiveFiles.zero(log.file(), from, log.endOfData());
                ArchiveFiles.rewriteBootId(ArchiveFiles.archiveDir(ArchiveRestartRig.state(n)));
                System.out.println("[one-server] member " + n.nodeId + " snapshot " + snapshot + ", log lost ["
                        + log.position(from) + ", " + log.position(log.endOfData()) + ")");
            }

            for (final Node n : rig.nodes) {
                rig.launch(n);
            }
            for (final Node n : rig.nodes) {
                n.awaitReady(180_000);
            }
            rig.reconnect();
            rig.clients.corr = corr;
            rig.load(100);
            for (final Node n : rig.nodes) {
                for (final int stream : new int[] {InfrastructureConstants.MONEY_JOURNAL_STREAM_ID,
                    InfrastructureConstants.ORDER_JOURNAL_STREAM_ID}) {
                    final String prefix = stream == InfrastructureConstants.MONEY_JOURNAL_STREAM_ID
                            ? JournalRecordings.MONEY : JournalRecordings.ORDER;
                    final List<JournalRecordings.Part> parts = JournalRecordings.readable(
                            JournalRecordings.list(n.archive(), "aeron:ipc", stream), prefix).parts();
                    final JournalRecordings.Part now = parts.get(parts.size() - 1);
                    assertTrue("member " + n.nodeId + " writes a recording of its own now: " + parts,
                            now.recording().isActive() && now.recording().recordingId() > 0);
                    if ("off".equals(snapshotMode)) {
                        assertEquals("the old one and the new one: " + parts, 2, parts.size());
                        assertEquals("the old one counts up to the snapshot", now.name().firstSeq(), parts.get(0).endSeq());
                        assertTrue(parts.toString(), now.name().firstSeq() > 1);
                    } else { // no shadow is on the disk: the whole log is replayed, and every record written again
                        assertEquals("the new one replaces the old one: " + parts, 1, parts.size());
                        assertEquals(parts.toString(), 1, now.name().firstSeq());
                    }
                }
                assertTrue("a host restart was seen: " + n.log(), n.log().contains("[ARCHIVE-HOST-RESTART]"));
                assertTrue("no refusal: " + n.log(), !n.log().contains("REFUSED") && !n.log().contains("FATAL"));
            }
            if ("off".equals(snapshotMode)) {
                rig.assertEqualState();
            } else { // a member's own snapshot is a stub without a state hash: the logs and the journals' ends
                final long applied = rig.awaitVictimCaughtUp();
                for (final Node n : rig.nodes) {
                    ArchiveRestartRig.assertLogBytesEqual(rig.nodes.get(0), n, applied);
                    for (final String seq : new String[] {"core_journal_seq", "core_order_journal_seq"}) {
                        final Long first = ArchiveFiles.series(rig.metrics(rig.nodes.get(0)), seq);
                        assertTrue(seq + "=" + first, first != null && first > 0);
                        assertEquals("member " + n.nodeId + " " + seq, first, ArchiveFiles.series(rig.metrics(n), seq));
                    }
                }
            }
            System.out.println("GREEN one server, SNAPSHOT_MODE=" + snapshotMode + ": three members started by themselves");
        }
    }

    @Test(timeout = 900_000)
    public void theMembersStartByThemselvesWithFullImages() throws Exception {
        allLoseTheEndOfTheLog(25_000, "off");
    }

    @Test(timeout = 900_000)
    public void theMembersStartByThemselvesInShadowMode() throws Exception {
        allLoseTheEndOfTheLog(25_400, "shadow");
    }
}
