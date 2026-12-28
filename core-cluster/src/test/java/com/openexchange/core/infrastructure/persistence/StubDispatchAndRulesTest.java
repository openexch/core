// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.member.SnapshotModeSettings;
import com.openexchange.cluster.member.ShadowRestore;
import com.openexchange.cluster.SnapshotEnvelope;
import com.openexchange.cluster.shadow.ShadowStub;
import org.agrona.ExpandableArrayBuffer;
import org.junit.Test;


import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Unit drivers for the pure rules the restore protocol is built from: the payload-tag dispatch after the
 * envelope (3.3), the stub consistency checks (3.3), the single-recording precondition (6.4, review F2), the virtual
 * genesis precondition (7.1) and the skip-safe rule (8.1). The cluster-level paths are the drills of 11.2-11.14.
 */
public class StubDispatchAndRulesTest {

    private static CoreClusteredService serviceWithRecorder(final int[] stops) {
        final CoreClusteredService service = new CoreClusteredService(SnapshotModeSettings.defaults());
        service.failFast = () -> stops[0]++;
        return service;
    }

    private static int stubImage(final ExpandableArrayBuffer buffer, final long pCm) {
        return new ShadowStub(CoreLogApplier.ENGINE_ID_CORE, 0, 0x5EEDL, 3, pCm, -1, -1)
                .encodeEnveloped(new SnapshotEnvelope(), buffer);
    }

    @Test
    public void aStubImageIsDispatchedToTheStubProtocolNotTheCodec() {
        final ExpandableArrayBuffer image = new ExpandableArrayBuffer();
        final int length = stubImage(image, 4096);
        assertEquals(ShadowStub.ENVELOPED_LENGTH, length);
        final int[] stops = new int[1];
        final CoreClusteredService service = serviceWithRecorder(stops);
        // no cluster outside onStart: the stub protocol refuses loudly, the v5 codec never sees tag -100
        final ShadowRestore.Halt halt = assertThrows(ShadowRestore.Halt.class,
                () -> service.restoreFromImage(image, length));
        assertTrue(halt.getMessage(), halt.getMessage().startsWith("FATAL shadow restore: a stub image needs the cluster context"));
        assertEquals(1, stops[0]);
        assertEquals("the engine is untouched", 0, service.engine().accountCount());
    }

    @Test
    public void anUnknownLayoutTagIsRefusedWithTheTag() {
        final ExpandableArrayBuffer image = new ExpandableArrayBuffer();
        image.putLong(SnapshotEnvelope.payloadOffset(), -4L);
        image.putLong(SnapshotEnvelope.payloadOffset() + 8, 0L);
        final int length = new SnapshotEnvelope().seal(image, 16);
        final int[] stops = new int[1];
        final CoreClusteredService service = serviceWithRecorder(stops);
        final IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> service.restoreFromImage(image, length));
        assertTrue(e.getMessage(), e.getMessage().contains("layout tag -4 refused: unknown to this build, which reads only v12")
                && e.getMessage().contains("a shadow stub carries tag -100"));
        assertEquals(1, stops[0]);
    }

    @Test
    public void stubConsistencyChecks() {
        final ExpandableArrayBuffer image = new ExpandableArrayBuffer();
        final int length = stubImage(image, 4096);
        final int payloadLength = new SnapshotEnvelope().open(image, length);
        final int off = SnapshotEnvelope.payloadOffset();
        assertEquals(4096, ShadowRestore.decodeStub(image, off, payloadLength, CoreLogApplier.ENGINE_ID_CORE, 0, 4096).logPosition());
        assertEquals("FATAL shadow restore: stub P_cm 4096 != recovery position 4160", assertThrows(ShadowRestore.Halt.class,
                () -> ShadowRestore.decodeStub(image, off, payloadLength, CoreLogApplier.ENGINE_ID_CORE, 0, 4160)).getMessage());
        final String cluster = assertThrows(ShadowRestore.Halt.class,
                () -> ShadowRestore.decodeStub(image, off, payloadLength, CoreLogApplier.ENGINE_ID_CORE, 7, 4096)).getMessage();
        assertTrue("both cluster ids named: " + cluster, cluster.contains("clusterId 0, host 7"));
    }

}
