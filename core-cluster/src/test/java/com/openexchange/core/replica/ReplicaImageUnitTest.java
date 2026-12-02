// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.replica;

import com.openexchange.cluster.SnapshotEnvelope;
import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import com.openexchange.core.infrastructure.persistence.ClusterTimeUnitRefused;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.concurrent.TimeUnit;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The replica starts mid-log from a shadow image, where no term event precedes its first entry until the next
 * election, so its replay container cannot see the log's unit there: the image's cluster time unit byte is what stops
 * a replica of one unit from applying a log of another. A replica bound to milliseconds (a replica of the previous
 * unit) refuses a microsecond image by name, on its live engine and on the genesis check's scratch engine, and applies
 * nothing; the self-check of a member's image round-trips it at the image's own unit.
 */
public class ReplicaImageUnitTest {

    /** A sealed image of a genesis on an engine of {@code time}. */
    private static UnsafeBuffer image(final ClusterTime time, final int[] length) {
        final CoreEngine e = new CoreEngine(time);
        e.setEventSink(new com.openexchange.core.determinism.RecordingCoreSink());
        V3Genesis.boot(e, time.millis(1_700_000_000_000L));
        final ExpandableArrayBuffer b = new ExpandableArrayBuffer(4_096);
        final int payload = BalanceSnapshotCodec.serialize(e, b, SnapshotEnvelope.payloadOffset());
        length[0] = new SnapshotEnvelope().seal(b, payload);
        final byte[] out = new byte[length[0]];
        b.getBytes(0, out);
        return new UnsafeBuffer(out);
    }

    @Test
    public void aMillisecondReplicaRefusesAMicrosecondImageByNameAndAppliesNothing() {
        final int[] n = new int[1];
        final UnsafeBuffer us = image(ClusterTime.of(TimeUnit.MICROSECONDS), n);
        final CoreShadowReplicaMain.Binding replica = new CoreShadowReplicaMain.Binding(
                ClusterTime.of(TimeUnit.MILLISECONDS), () -> { });
        final IllegalStateException live = assertThrows(IllegalStateException.class,
                () -> replica.engine().restore(us, n[0]));
        assertTrue(live.toString(), live instanceof ClusterTimeUnitRefused);
        assertEquals("[CLUSTER-TIME] snapshot image unit MICROSECONDS != bound MILLISECONDS", live.getMessage());
        assertFalse("nothing applied", replica.applier().engine().configured());
        assertEquals("[CLUSTER-TIME] snapshot image unit MICROSECONDS != bound MILLISECONDS",
                assertThrows(IllegalStateException.class, () -> replica.imageGenesisId(us, n[0])).getMessage());
    }

    /** Control: the replica of the image's unit restores it and reads its genesis. */
    @Test
    public void aReplicaOfTheImagesUnitRestoresIt() {
        final int[] n = new int[1];
        final UnsafeBuffer us = image(ClusterTime.of(TimeUnit.MICROSECONDS), n);
        final CoreShadowReplicaMain.Binding replica = new CoreShadowReplicaMain.Binding(
                com.openexchange.core.TestClusterTime.US, () -> { });
        assertTrue("a genesis id", replica.imageGenesisId(us, n[0]) != 0L);
        replica.engine().restore(us, n[0]);
        assertTrue(replica.applier().engine().configured());
    }

    /** The self-check verifies the round trip at the image's own unit (it binds the byte, not a configuration). */
    @Test
    public void theSelfCheckRoundTripsAnImageAtItsOwnUnit() {
        final int[] n = new int[1];
        assertTrue(new ApplierSelfCheck().verify(image(ClusterTime.of(TimeUnit.MICROSECONDS), n), n[0]));
        assertTrue(new ApplierSelfCheck().verify(image(ClusterTime.of(TimeUnit.MILLISECONDS), n), n[0]));
    }
}
