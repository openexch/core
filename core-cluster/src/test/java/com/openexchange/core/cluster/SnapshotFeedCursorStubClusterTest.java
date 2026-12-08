// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.cluster.ShadowClusterRig.Client;
import com.openexchange.core.cluster.ShadowClusterRig.Member;
import com.openexchange.core.infrastructure.generated.ConfigDecision;
import com.openexchange.core.infrastructure.generated.MeEngineConfigEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;

/**
 * On a real single-member core in {@code SNAPSHOT_MODE=shadow}: the service snapshot is a stub, which holds no feed
 * state, so {@code core_snapshot_feed_cursor} and {@code core_snapshot_feed_epoch} read -1 at the stub's position even
 * though the live feed is bound and its cursor is ahead (a consumer must not purge the ME journal on a stub). Reporting
 * the live cursor for a stub fails this test.
 */
public class SnapshotFeedCursorStubClusterTest {

    private static final int PORT_BASE = 25300;

    private static int bump(final UnsafeBuffer buf, final long genesis, final long journalSeq) {
        final MeEngineConfigEncoder e = new MeEngineConfigEncoder().wrapAndApplyHeader(buf, 0, new MessageHeaderEncoder())
                .egressSeq(100 + journalSeq).journalSeq(journalSeq).meEpoch(genesis).configVersion(journalSeq)
                .behaviorVersion(2).ledgerCapacity(CoreRestoreRig.ME_CAPACITY).maxWireVersion(CoreRestoreRig.ME_WIRE)
                .decision(ConfigDecision.BUMP);
        return MessageHeaderEncoder.ENCODED_LENGTH + e.encodedLength();
    }

    @Test
    public void aStubSnapshotReportsNoFeedCursorWhileTheLiveCursorIsAhead() throws Exception {
        try (ShadowClusterRig rig = new ShadowClusterRig(PORT_BASE, "core-snapshot-feed-cursor-stub", 1, "16m", 0)) {
            final Member m = rig.members.get(0);
            m.settings = StubStory.shadow();
            rig.boot(m);
            rig.awaitLeader(null);
            final Client admin = rig.connect(SessionClass.ADMIN, m);
            rig.adopt(admin);
            final Client bridge = rig.bindMe(m); // FRESH at journalSeq 1
            final UnsafeBuffer buf = new UnsafeBuffer(new byte[512]);
            bridge.offer(buf, bump(buf, rig.adoptGenesis, 2));
            bridge.offer(buf, bump(buf, rig.adoptGenesis, 3));
            rig.await(() -> m.service.engine().feed().lastAppliedJournalSeq() == 3L, 60_000,
                    "the live feed cursor must reach 3");

            final long pCm = rig.snapshotAll();
            assertFalse("the service snapshot is a stub: " + rig.tee.all("kind="),
                    rig.tee.all("logPosition=" + pCm + " kind=stub").isEmpty());
            final String body = ServiceProbe.nodeMetricsText(m.service);
            assertEquals(body, Long.toString(pCm), ServiceProbe.seriesValue(body, "core_snapshot_last_log_position"));
            assertNull("a stub has no state hash", ServiceProbe.seriesValue(body, "core_snapshot_state_hash"));
            assertEquals("live cursor 3 and epoch " + rig.adoptGenesis + ", but the stub holds no feed state: " + body,
                    List.of("-1", "-1"), List.of(ServiceProbe.seriesValue(body, "core_snapshot_feed_cursor"),
                            ServiceProbe.seriesValue(body, "core_snapshot_feed_epoch")));
            assertEquals(3L, m.service.engine().feed().lastAppliedJournalSeq());
            System.out.println("GREEN stub snapshot at " + pCm + " reports feed cursor -1 with the live cursor at 3");
        }
    }
}
