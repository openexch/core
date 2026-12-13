// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.cluster;

import com.openexchange.cluster.SnapshotEnvelope;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.ExpandableArrayBuffer;
import org.junit.Test;

import java.util.Arrays;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

/**
 * {@link ShadowClusterRig#imageDiff} reads the layout the codec writes: a change in one named field of a real enveloped
 * image is reported as that field (and the CRC32C trailer), never as a section.
 */
public class ImageDiffTest {

    private static final long NOW = 1_700_000_000_000L;

    private static CoreEngine engine() {
        final CoreEngine e = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        e.setEventSink(new RecordingCoreSink());
        e.setConfigFailFast(() -> {
            throw new AssertionError("no cross-check stop expected");
        });
        V3Genesis.boot(e, NOW);
        return e;
    }

    private static byte[] image(final CoreEngine e) {
        final ExpandableArrayBuffer buffer = new ExpandableArrayBuffer(4096);
        final int payload = BalanceSnapshotCodec.serialize(e, buffer, SnapshotEnvelope.payloadOffset());
        final int n = new SnapshotEnvelope().seal(buffer, payload);
        return Arrays.copyOf(buffer.byteArray(), n);
    }

    /** The diff text without its trailing "images in <dir>" part. */
    private static String fields(final String diff) {
        final int at = diff.indexOf("images in ");
        return at < 0 ? diff : diff.substring(0, at);
    }

    @Test
    public void equalImagesShowNoField() {
        final byte[] a = image(engine());
        assertEquals("", fields(ShadowClusterRig.imageDiff(a, a.clone())));
    }

    @Test
    public void aLastLogTimeChangeIsReportedAsLastLogTimeAndTheTrailer() {
        final CoreEngine e = engine();
        final byte[] a = image(e);
        e.setLastLogTime(e.getLastLogTime() + 100_000);
        final byte[] b = image(e);
        final String diff = fields(ShadowClusterRig.imageDiff(a, b));
        assertTrue(diff, diff.startsWith("lastLogTime " + (e.getLastLogTime() - 100_000) + " vs " + e.getLastLogTime()
                + "; "));
        assertTrue(diff, diff.contains("crc32c "));
        assertFalse("no section differs: " + diff, diff.contains("section"));
        assertFalse("the parse lands on the payload end: " + diff, diff.contains("sections end at"));
        assertFalse(diff, diff.contains("unparsed"));
    }

    @Test
    public void aByteOfTheLastSectionIsReportedAsThatSection() {
        final byte[] a = image(engine());
        final byte[] b = a.clone();
        final int lastPayloadByte = a.length - SnapshotEnvelope.TRAILER_LENGTH - 1;
        b[lastPayloadByte] ^= 1;
        final String diff = fields(ShadowClusterRig.imageDiff(a, b));
        assertTrue(diff, diff.startsWith("section " + BalanceSnapshotCodec.SECTION_ORDER_EVENT_RING + " ("));
        assertFalse(diff, diff.contains("lastLogTime"));
        assertFalse(diff, diff.contains("sections end at"));
    }

    @Test
    public void theUnitByteIsReportedByName() {
        final byte[] a = image(engine());
        final byte[] b = a.clone();
        b[SnapshotEnvelope.payloadOffset() + BalanceSnapshotCodec.UNIT_OFFSET] = BalanceSnapshotCodec.UNIT_MILLISECONDS;
        final String diff = fields(ShadowClusterRig.imageDiff(a, b));
        assertTrue(diff, diff.startsWith("clusterTimeUnit " + BalanceSnapshotCodec.UNIT_MICROSECONDS + " vs "
                + BalanceSnapshotCodec.UNIT_MILLISECONDS + "; "));
        assertFalse(diff, diff.contains("section"));
    }
}
