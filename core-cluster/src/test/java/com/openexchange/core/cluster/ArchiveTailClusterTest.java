// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ShadowRestoreExternalDriverProcessTest.Node;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;

import java.io.File;
import java.nio.file.Files;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * A member killed with SIGKILL whose log recording ends in a torn frame boots, repairs the tail and rejoins, on
 * embedded media drivers and on driver processes ({@link ArchiveRestartRig}: three production member processes).
 *
 * <p>The tear is the shape a killed write leaves: the newest DATA frame that straddles a 4096-byte page keeps its
 * bytes up to the page boundary, everything from the boundary on reads zero (its CRC no longer matches and nothing
 * follows it). Aeron alone refuses such a tail at launch ("Found potentially incomplete last fragment"); the archive
 * boot removes the torn frame, keeps its bytes as evidence and lets Aeron launch on the frames before it.</p>
 *
 * <p>Round 1: member 2 alone is killed and torn; it repairs, rejoins and catches up while the others keep serving.
 * Round 2: members 1 and 2 are killed at once (no quorum) and both are torn; both repair and the cluster serves again.
 * After each round: the same snapshot state hash on all three members at one log position, and the same log bytes on
 * members 0 and 2 up to the position all three applied.</p>
 */
@RunWith(Parameterized.class)
public class ArchiveTailClusterTest {

    @Parameterized.Parameters(name = "embedded={0}")
    public static Object[] modes() {
        return new Object[]{true, false};
    }

    private final boolean embedded;

    public ArchiveTailClusterTest(final boolean embedded) {
        this.embedded = embedded;
    }

    /** Tear the newest log frame of a stopped member; returns the torn frame's log position. */
    private static long tear(final Node n) throws Exception {
        final ArchiveFiles.LogSegment seg = ArchiveFiles.newestLogSegment(ArchiveRestartRig.state(n));
        final ArchiveFiles.Frame torn = ArchiveFiles.tearLastFrame(seg);
        System.err.println("[ARCHIVE-TAIL-TEST] member " + n.nodeId + ": tore recording " + seg.recordingId()
                + " frame at " + seg.position(torn.offset()) + " length " + torn.length() + " (end of data was "
                + seg.position(seg.endOfData()) + ")");
        return seg.position(torn.offset());
    }

    private static void assertRepaired(final ArchiveRestartRig rig, final Node n, final long tornAt, final int round)
            throws Exception {
        final String metrics = rig.metrics(n);
        final String who = "round " + round + ", member " + n.nodeId + ": ";
        assertEquals(who + "one tail repair of the log, this boot: " + metrics, Long.valueOf(1),
                ArchiveFiles.series(metrics, "core_archive_tail_repairs_total{archive=\"core\",kind=\"log\"}"));
        assertEquals(who + "no host-restart cut", Long.valueOf(0),
                ArchiveFiles.series(metrics, "core_archive_host_restart_cuts_total{archive=\"core\"}"));
        assertEquals(who + "no loss flag", Long.valueOf(0), ArchiveFiles.series(metrics, ArchiveRestartRig.GAUGE));
        final String log = n.log();
        assertTrue(who + "the boot line names the torn frame: " + log,
                log.contains("class=TORN") && log.contains("action=zeroed " + tornAt + "-"));
        final File archive = ArchiveFiles.archiveDir(ArchiveRestartRig.state(n));
        final String record = Files.readString(new File(archive, "oe-tail-repairs.log").toPath());
        assertTrue(who + "the boot record has the done line: " + record,
                record.contains("class=TORN") && record.contains("phase=done"));
        final File[] evidence = new File(archive, "oe-tail-evidence").listFiles();
        assertNotNull(who + "the evidence directory exists", evidence);
        assertTrue(who + "evidence kept for each repair", evidence.length >= 1);
    }

    @Test(timeout = 1_500_000)
    public void aKilledMemberWithATornLogTailRepairsAndRejoinsAloneAndWithASecondMemberDown() throws Exception {
        try (ArchiveRestartRig rig = new ArchiveRestartRig("archive-tail-", embedded ? 21_000 : 21_500, embedded)) {
            rig.start();
            rig.load(1_500);
            rig.awaitVictimCaughtUp();
            rig.straddlePages();

            // round 1: member 2 alone
            rig.killVictim();
            final long torn1 = tear(rig.victim());
            rig.load(200); // the others keep serving
            rig.restartVictimAndAwaitReady();
            assertRepaired(rig, rig.victim(), torn1, 1);
            rig.load(100);
            rig.assertEqualState();

            // round 2: members 1 and 2 at once (no quorum until both are back), both torn
            rig.load(800);
            rig.awaitVictimCaughtUp();
            rig.straddlePages();
            final long corr = rig.clients.corr;
            rig.clients.close();
            rig.clients = null; // no quorum while both are down: new sessions after both are back
            final Node m1 = rig.nodes.get(1);
            rig.kill(m1, rig.victim());
            final long tornM1 = tear(m1);
            final long torn2 = tear(rig.victim());
            rig.launch(m1);
            rig.launchVictim();
            m1.awaitReady(180_000);
            rig.victim().awaitReady(180_000);
            assertRepaired(rig, m1, tornM1, 2);
            assertRepaired(rig, rig.victim(), torn2, 2);
            rig.reconnect();
            rig.clients.corr = corr;
            rig.load(100);
            rig.assertEqualState();
        }
    }
}
