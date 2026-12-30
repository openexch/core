// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** Defaults, each bound at min-1 / min / max / max+1, a non-integer, and the timeout-to-interval rule. */
public class ElectionTimingSettingsTest {

    @org.junit.Rule
    public final org.junit.rules.TemporaryFolder tmp = new org.junit.rules.TemporaryFolder();

    private static final ElectionTimingSettings.Key INTERVAL = ElectionTimingSettings.Key.CORE_LEADER_HEARTBEAT_INTERVAL_MS;
    private static final ElectionTimingSettings.Key TIMEOUT = ElectionTimingSettings.Key.CORE_LEADER_HEARTBEAT_TIMEOUT_MS;
    private static final ElectionTimingSettings.Key ELECTION = ElectionTimingSettings.Key.CORE_ELECTION_TIMEOUT_MS;

    @Test
    public void defaultsAreTheValuesTheClusterRanWithBefore() {
        final ElectionTimingSettings s = ElectionTimingSettings.with(Map.of());
        assertEquals(TimeUnit.MILLISECONDS.toNanos(100), s.heartbeatIntervalNs());
        assertEquals(TimeUnit.SECONDS.toNanos(1), s.heartbeatTimeoutNs());
        assertEquals(TimeUnit.SECONDS.toNanos(1), s.electionTimeoutNs());
    }

    @Test
    public void overridesAreApplied() {
        final ElectionTimingSettings s = ElectionTimingSettings.with(Map.of(
                INTERVAL, "200", TIMEOUT, "900", ELECTION, " 2500 "));
        assertEquals(TimeUnit.MILLISECONDS.toNanos(200), s.heartbeatIntervalNs());
        assertEquals(TimeUnit.MILLISECONDS.toNanos(900), s.heartbeatTimeoutNs());
        assertEquals(TimeUnit.MILLISECONDS.toNanos(2500), s.electionTimeoutNs());
    }

    @Test
    public void everyBoundIsEnforcedWithANamedText() {
        refused(Map.of(INTERVAL, "9"), "CORE_LEADER_HEARTBEAT_INTERVAL_MS=9 out of range [10,600000]");
        ElectionTimingSettings.with(Map.of(INTERVAL, "10"));
        refused(Map.of(INTERVAL, "600001"), "CORE_LEADER_HEARTBEAT_INTERVAL_MS=600001 out of range [10,600000]");
        refused(Map.of(TIMEOUT, "99"), "CORE_LEADER_HEARTBEAT_TIMEOUT_MS=99 out of range [100,600000]");
        ElectionTimingSettings.with(Map.of(INTERVAL, "10", TIMEOUT, "100"));
        refused(Map.of(TIMEOUT, "600001"), "CORE_LEADER_HEARTBEAT_TIMEOUT_MS=600001 out of range [100,600000]");
        refused(Map.of(ELECTION, "99"), "CORE_ELECTION_TIMEOUT_MS=99 out of range [100,600000]");
        ElectionTimingSettings.with(Map.of(ELECTION, "100"));
        ElectionTimingSettings.with(Map.of(ELECTION, "600000"));
        refused(Map.of(ELECTION, "600001"), "CORE_ELECTION_TIMEOUT_MS=600001 out of range [100,600000]");
        refused(Map.of(ELECTION, "1s"), "CORE_ELECTION_TIMEOUT_MS='1s' is not an integer");
    }

    @Test
    public void aTimeoutShorterThanThreeIntervalsIsRefused() {
        refused(Map.of(INTERVAL, "400", TIMEOUT, "1000"),
                "CORE_LEADER_HEARTBEAT_TIMEOUT_MS=1000 must be at least 3 x CORE_LEADER_HEARTBEAT_INTERVAL_MS (400)");
        ElectionTimingSettings.with(Map.of(INTERVAL, "300", TIMEOUT, "900"));
    }

    @Test
    public void aHeartbeatTimeoutThatIsNotBelowThePeerWindowIsRefused() {
        final ElectionTimingSettings s = ElectionTimingSettings.with(Map.of());
        s.requireWithinPeerWindow(1_001);
        final IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> s.requireWithinPeerWindow(1_000));
        assertEquals("CORE_LEADER_HEARTBEAT_TIMEOUT_MS=1000 must be below ENGINE_REJOIN_PEER_WINDOW_MS (1000)",
                e.getMessage());
    }

    @Test
    public void theMemberReadsTheSettingsInsteadOfConstants() throws Exception {
        final String src = Files.readString(Path.of(
                "src/main/java/com/openexchange/core/infrastructure/persistence/AeronCluster.java"));
        assertTrue(src.contains(".leaderHeartbeatIntervalNs(electionTiming.heartbeatIntervalNs())"));
        assertTrue(src.contains(".leaderHeartbeatTimeoutNs(electionTiming.heartbeatTimeoutNs())"));
        assertTrue(src.contains(".electionTimeoutNs(electionTiming.electionTimeoutNs())"));
        assertTrue(src.contains(".startupCanvassTimeoutNs(electionTiming.startupCanvassTimeoutNs())"));
    }

    @Test
    public void aTimeoutThatTheConsensusModuleWouldRefuseIsRefusedByName() {
        for (final long ms : new long[] {1_001, 2_000, 5_000}) {
            refused(Map.of(TIMEOUT, String.valueOf(ms)), "CORE_LEADER_HEARTBEAT_TIMEOUT_MS=" + ms
                    + " must be at most 1000: it must fit 2 times into the 2000 ms a starting member waits for the others");
        }
    }

    /** The library itself is asked, for each value: this class allows what starts, and nothing else. */
    @Test
    public void theRuleIsTheLibrarysOwn() throws Exception {
        for (final long ms : new long[] {300, 500, 667, 700, 999, 1_000, 1_001, 1_500, 2_000, 5_000, 600_000}) {
            boolean allowed = true;
            try {
                ElectionTimingSettings.with(Map.of(TIMEOUT, String.valueOf(ms)));
            } catch (final IllegalArgumentException refused) {
                allowed = false;
            }
            assertEquals("heartbeat timeout " + ms, libraryStarts(ms), allowed);
        }
    }

    private boolean libraryStarts(final long heartbeatTimeoutMs) throws Exception {
        final java.io.File dir = tmp.newFolder();
        final io.aeron.cluster.ConsensusModule.Context ctx = new io.aeron.cluster.ConsensusModule.Context()
                .clusterDir(dir).aeronDirectoryName(new java.io.File(dir, "no-driver").getPath())
                .clusterMembers("0,localhost:1,localhost:2,localhost:3,localhost:4,localhost:5")
                .ingressChannel("aeron:udp").replicationChannel("aeron:udp?endpoint=localhost:0")
                .leaderHeartbeatTimeoutNs(TimeUnit.MILLISECONDS.toNanos(heartbeatTimeoutMs))
                .startupCanvassTimeoutNs(ElectionTimingSettings.with(Map.of()).startupCanvassTimeoutNs());
        // the first thing after the check is a look for the driver, by this clock: nothing is opened
        ctx.epochClock(() -> {
            throw new IllegalStateException("past the check");
        });
        final RuntimeException end = assertThrows(RuntimeException.class, ctx::conclude);
        final String text = String.valueOf(end.getMessage());
        assertTrue(text, text.equals("past the check") || text.contains("must be a multiple of leaderHeartbeatTimeoutNs"));
        return text.equals("past the check");
    }

    private static void refused(final Map<ElectionTimingSettings.Key, String> values, final String text) {
        final IllegalArgumentException e =
                assertThrows(IllegalArgumentException.class, () -> ElectionTimingSettings.with(values));
        assertEquals(text, e.getMessage());
    }
}
