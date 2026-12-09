// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.MemberCompat;
import com.openexchange.core.domain.Asset;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.CoreMemberCompat;
import com.openexchange.core.infrastructure.persistence.ServiceProbe;
import org.junit.Test;

import java.nio.ByteOrder;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * The ingress gate judges a frame where every member applies the log, so every member must judge it alike. A padded
 * deposit (a block one byte longer than its version's root, and a frame with one trailing byte) is refused by every
 * member of a three-member cluster, including a follower that was down while the frames were appended and reads
 * them when it catches up; the members' state images are equal.
 *
 * <p>A build that accepted the longer block (g2) would credit it: such a build may never share a log with this one,
 * which is what the generation of {@link CoreMemberCompat#MEMBER_COMPAT} states (the validator refuses another
 * generation at connect, at a log term and at a snapshot).</p>
 */
public class PaddedFrameEveryMemberClusterTest {

    private static final long PADDED_USER = 77L;

    @Test
    public void theExactLayoutIsAGenerationBoundary() {
        final MemberCompat own = CoreMemberCompat.MEMBER_COMPAT;
        assertEquals("the exact ingress layout is generation 3", 3, own.generation());
        for (final int level : new int[] {0, 1, own.level(), own.level() + 1, MemberCompat.MAX_LEVEL}) {
            assertFalse("a g2 build (accepts a longer block) never shares a cluster with " + own,
                    own.compatibleWith(MemberCompat.of(2, level)));
        }
    }

    @Test(timeout = 600_000)
    public void aPaddedDepositIsRefusedByEveryMemberAndByAMemberThatCatchesUp() throws Exception {
        try (ShadowClusterRig rig = new ShadowClusterRig(29100, "core-padded-frame")) {
            rig.bootAll();
            for (final ShadowClusterRig.Member m : rig.members) {
                rig.awaitReady(m, 120_000);
            }
            final ShadowClusterRig.Member leader = rig.awaitLeader(null);
            final ShadowClusterRig.Client admin = rig.connect(SessionClass.ADMIN, leader);
            rig.adopt(admin);
            final ShadowClusterRig.Client tool = rig.connect(SessionClass.TOOL, leader);
            tool.deposits(5);

            // a follower is down while the padded frames are appended: it meets them when it catches up
            final ShadowClusterRig.Member late = rig.followerOtherThan(leader, null);
            rig.kill(late);

            final CoreRestoreRig.Encoders enc = new CoreRestoreRig.Encoders();
            // 1. the root block declared one byte longer, the frame one byte longer: a g2 build applied this
            int length = enc.deposit(9_001, PADDED_USER, Asset.USD.id(), ShadowClusterRig.ONE);
            final int root = enc.buf.getShort(0, ByteOrder.LITTLE_ENDIAN) & 0xFFFF;
            enc.buf.putShort(0, (short)(root + 1), ByteOrder.LITTLE_ENDIAN);
            enc.buf.putByte(length, (byte)0);
            tool.offer(enc.buf, length + 1);
            // 2. the exact block with one trailing byte
            length = enc.deposit(9_002, PADDED_USER, Asset.USD.id(), ShadowClusterRig.ONE);
            enc.buf.putByte(length, (byte)0);
            tool.offer(enc.buf, length + 1);

            tool.deposits(5); // the log moves past the padded frames
            rig.restart(late);
            rig.awaitReady(late, 120_000);
            tool.deposits(1); // acked: the late member has caught up to a point after the padded frames

            for (final ShadowClusterRig.Member m : rig.members) {
                rig.await(() -> shapeRejects(m) == 2, 60_000,
                        () -> "member " + m.id + " refused " + shapeRejects(m) + " padded frames, not 2");
            }
            for (final ShadowClusterRig.Member m : rig.members) {
                if (m != leader) {
                    rig.awaitImagesEqual(leader, m, 60_000);
                }
            }
            for (final ShadowClusterRig.Member m : rig.members) {
                assertTrue("no fail-fast on member " + m.id + ": " + m.halts, m.halts.isEmpty());
            }
        }
    }

    private static long shapeRejects(final ShadowClusterRig.Member m) {
        return ServiceProbe.onServiceThread(m.service, () -> m.service.demuxer().frameShapeRejectCount(), 10_000);
    }
}
