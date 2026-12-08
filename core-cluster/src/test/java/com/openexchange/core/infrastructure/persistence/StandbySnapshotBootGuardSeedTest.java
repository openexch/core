// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.SeedFromPeer;
import com.openexchange.cluster.SeedRecord;
import io.aeron.cluster.ConsensusModule;
import io.aeron.cluster.RecordingLog;
import org.agrona.IoUtil;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.io.File;
import java.nio.file.Files;
import java.util.List;

import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The boot guard's G-R3 with a peer seed: it admits exactly the seed written for this member and cluster, and refuses
 * the same seed on another member, a {@code recording.log} whose standby entries differ from the seed file, and
 * {@code acceptStandbySnapshots} even with a valid seed.
 */
public class StandbySnapshotBootGuardSeedTest {

    private File root;
    private File clusterDir;

    @Before
    public void setUp() throws Exception {
        root = Files.createTempDirectory("core-guard-seed-").toFile();
        clusterDir = new File(root, ClusterConfig.CLUSTER_SUB_DIR);
        final SeedRecord seed = new SeedRecord("core", 0, 1, 1_048_576, 3, 524_288, 1_764_000_000_000L,
                List.of(snap(-1, 12), snap(0, 11))).forTarget(2, "localhost:9104");
        SeedFromPeer.checkTarget(clusterDir, new File(root, "archive"), 2, seed);
        SeedFromPeer.write(clusterDir, seed);
    }

    @After
    public void tearDown() {
        IoUtil.delete(root, true);
    }

    private static SeedRecord.Snapshot snap(final int serviceId, final long recordingId) {
        return new SeedRecord.Snapshot(serviceId, recordingId, 0, 4_096 + recordingId, 7, -12, 106 + serviceId + 1,
                1_408, 65_536, 131_072);
    }

    private ConsensusModule.Context member(final int memberId) {
        return new ConsensusModule.Context().acceptStandbySnapshots(false).clusterDir(clusterDir)
                .clusterMemberId(memberId).clusterId(0);
    }

    @Test
    public void theSeedsMemberBoots() {
        StandbySnapshotBootGuard.enforce(member(2));
    }

    @Test
    public void anotherMemberRefuses() {
        final String why = assertThrows(StandbySnapshotBootGuard.Refused.class,
                () -> StandbySnapshotBootGuard.enforce(member(0))).getMessage();
        assertTrue(why, why.contains("this is cluster 0 member 0"));
    }

    @Test
    public void aTamperedEndpointRefuses() {
        IoUtil.delete(new File(clusterDir, RecordingLog.RECORDING_LOG_FILE_NAME), false);
        try (RecordingLog log = new RecordingLog(clusterDir, true)) {
            log.appendStandbySnapshot(11, 3, 524_288, 1_048_576, 1_764_000_000_000L, 0, "10.9.9.9:9104");
            log.appendStandbySnapshot(12, 3, 524_288, 1_048_576, 1_764_000_000_000L, -1, "10.9.9.9:9104");
        }
        final String why = assertThrows(StandbySnapshotBootGuard.Refused.class,
                () -> StandbySnapshotBootGuard.enforce(member(2))).getMessage();
        assertTrue(why, why.contains("differ from " + SeedFromPeer.SEED_FILE));
    }

    @Test
    public void acceptStandbySnapshotsStaysRefusedWithASeed() {
        final String why = assertThrows(StandbySnapshotBootGuard.Refused.class,
                () -> StandbySnapshotBootGuard.enforce(member(2).acceptStandbySnapshots(true))).getMessage();
        assertTrue(why, why.contains("acceptStandbySnapshots=true"));
    }
}
