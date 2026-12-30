// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.core.infrastructure.generated.FeedHaltReason;
import com.openexchange.core.infrastructure.generated.FeedLatchClearEncoder;
import com.openexchange.core.infrastructure.generated.MeCommandOutcomeEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/** Differing duplicates on three real member processes: every member, the next leader, a restart from a snapshot. */
public class DifferingDuplicatesProcessTest {

    private static final long USER = 1, ONE = HoldMembers.ONE, LANE_A = 7_000_000_001L, LANE_B = 7_000_000_002L;

    @Rule(order = 0)
    public final StartOver startOver = new StartOver();

    @Rule(order = 1)
    public final TemporaryFolder tmp = new TemporaryFolder();

    private HoldMembers m;

    @Test(timeout = 600_000)
    public void theNextLeaderAndARestoredCoreReportTheSame() throws Exception {
        try (HoldMembers rig = new HoldMembers(tmp.getRoot().toPath())) {
            m = rig;
            m.startAll();
            m.connectAll();
            m.connect(SessionClass.BRIDGE, LANE_A);
            m.genesis();
            assertEquals("DEPOSITED", m.deposit(USER, CoreRestoreRig.usd(), 1_000 * ONE));
            bridge(m.enc.meFresh(ShadowClusterRig.GENESIS));
            m.await("bound", () -> m.metric("core_consume_position") == 1);
            m.openGate();
            final long first = order();
            final long second = order();
            created(first, 601, 2);
            assertEquals("FEED cursor=2 halted=FALSE differing=0 last=0 from=0 comparable=2", m.feed(SessionClass.BRIDGE, 0));

            // another copy of entry 2: the lane is blocked, and an old query with a record behind it books nothing
            created(first, 699, 2);
            final String once = " differing=1 last=2 from=" + LANE_A;
            assertEquals("FEED cursor=2 halted=TRUE" + once + " comparable=2", m.feed(SessionClass.BRIDGE, 0));
            created(second, 602, 3);
            assertEquals("FEED cursor=2 halted=TRUE" + once + " comparable=2", m.feed(SessionClass.BRIDGE, 1));
            created(second, 602, 3);
            assertEquals("FEED cursor=3 halted=FALSE" + once + " comparable=3", m.feed(SessionClass.BRIDGE, 1));

            // an operator skips entry 4: another copy of it is not compared, and the report names the entry below
            final int length = m.enc.createApplied(second, USER, 1, 602, ShadowClusterRig.GENESIS, 4);
            m.enc.buf.putByte(MessageHeaderEncoder.ENCODED_LENGTH + MeCommandOutcomeEncoder.resultEncodingOffset(), (byte) 9);
            bridge(length);
            assertEquals("FEED cursor=3 halted=TRUE" + once + " comparable=3", m.feed(SessionClass.BRIDGE));
            assertEquals("ACCEPTED", m.admin(76, MessageHeaderEncoder.ENCODED_LENGTH + new FeedLatchClearEncoder()
                    .wrapAndApplyHeader(m.enc.buf, 0, new MessageHeaderEncoder()).correlationId(0x76)
                    .haltReason(FeedHaltReason.SOURCE_SCHEMA).journalSeq(4).encodedLength()));
            created(second, 699, 4);
            assertEquals("FEED cursor=4 halted=FALSE" + once + " comparable=3", m.feed(SessionClass.BRIDGE));
            everyMember(1, 2);

            final int old = m.awaitLeader();
            m.kill(old);
            m.awaitLeaderOtherThan(old);
            m.connectAll();
            assertEquals("the next leader", "FEED cursor=4 halted=FALSE" + once + " comparable=3", m.feed(SessionClass.TOOL));
            m.connect(SessionClass.BRIDGE, LANE_B);
            created(second, 699, 3);
            final String twice = "FEED cursor=4 halted=TRUE differing=2 last=3 from=" + LANE_B + " comparable=3";
            assertEquals(twice, m.feed(SessionClass.BRIDGE));
            m.start(old);
            everyMember(2, 3);

            m.snapshot();
            m.killAll();
            m.startAll();
            m.connectAll();
            assertEquals("after a restart of all", twice, m.feed(SessionClass.TOOL));
            everyMember(2, 3);
            for (int i = 0; i < 3; i++) {
                assertTrue("member " + i + " started from a snapshot", m.log(i).contains("[SNAPSHOT] restored"));
            }
        }
    }

    private void everyMember(final long count, final long seq) {
        for (int i = 0; i < 3; i++) {
            final int member = i;
            m.await("member " + i + " counts " + count,
                    () -> HoldMembers.metric(member, "core_feed_duplicate_mismatch_total") == count
                            && HoldMembers.metric(member, "core_feed_duplicate_mismatch_last_seq") == seq);
        }
    }

    private void created(final long order, final long leg, final long entry) {
        bridge(m.enc.createApplied(order, USER, 1, leg, ShadowClusterRig.GENESIS, entry));
    }

    private void bridge(final int length) {
        m.clients.get(SessionClass.BRIDGE).offer(m.enc.buf, length);
    }

    private long order() {
        final String ack = m.order(USER, true, ONE / 10, ONE);
        assertTrue(ack, ack.startsWith("ACK "));
        return Long.parseLong(ack.substring(4));
    }
}
