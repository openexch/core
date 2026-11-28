// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.projection.SettlementProjector;
import com.openexchange.core.determinism.RecordingCoreSink;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotEquals;

/**
 * Two members on different jars (money-schema 11, and the next jar standing in as 12) fed one log: v11 commands, v12
 * frames, the raise, more v12 frames. Until the raise both write the same snapshot bytes at every position, because the
 * v12 frames are dropped from the header on both. At the raise the member on the earlier jar stops itself with the
 * node-local text; the other one continues and applies v12.
 *
 * <p>This proves the wire gate, not that two jars write equal bytes: both members run this jar's compiled codecs and
 * differ only in their supported version. Two real jars whose OrderEvent differs write different replay-ring and order
 * journal bytes for one log, because those follow the jar's OrderEvent length; equal bytes across such jars needs the
 * ring and the journal encoded at the recorded ceiling, and a two-build test of its own. Until then
 * {@code MoneySchemaRollGuardTest} makes every OrderEvent change a declared genesis bump.</p>
 */
public class MixedJarWireDeterminismTest {

    private static final long ONE = 100_000_000L;

    private static final class Member {
        final CoreEngine engine = new CoreEngine();
        final CoreSbeDemuxer demuxer;
        final List<String> stops = new ArrayList<>();

        Member(final int jarMax) {
            engine.setEventSink(new RecordingCoreSink());
            engine.coreConfig().setSupportedMaxWireVersion(jarMax);
            engine.setConfigFailFast(() -> stops.add(engine.coreConfig().crossCheck()));
            demuxer = new CoreSbeDemuxer(engine, new SettlementProjector(engine), jarMax);
        }

        void apply(final byte[] frame, final long ts) {
            demuxer.dispatchTrusted(new UnsafeBuffer(frame), 0, frame.length, ts);
        }

        byte[] image() {
            final ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
            final int length = BalanceSnapshotCodec.serialize(engine, buf, 0);
            return Arrays.copyOf(buf.byteArray(), length);
        }
    }

    private static String sha256(final byte[] b) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(b));
    }

    /** Equal bytes and equal SHA-256, or a failure that names the position. */
    static void assertSameImages(final int position, final byte[] a, final byte[] b) throws Exception {
        assertArrayEquals("two jars wrote different snapshot bytes at log position " + position, a, b);
        assertEquals("SHA-256 at log position " + position, sha256(a), sha256(b));
    }

    @Test
    public void beforeTheRaiseTheJarsAgreeByteForByteAndAtTheRaiseTheEarlierJarStops() throws Exception {
        final WireVersionFrames f = new WireVersionFrames();
        final List<byte[]> beforeRaise = new ArrayList<>();
        beforeRaise.add(f.coreConfig(11, 1, 1, 1, 11));
        long corr = 100;
        for (int i = 0; i < 6; i++) {
            final long user = 1 + (i % 3);
            beforeRaise.add(f.deposit(11, corr++, user, 0, (10 + i) * ONE));
            beforeRaise.add(f.deposit(12, corr++, user, 0, 1_000 * ONE)); // the next producer, too early
            beforeRaise.add(f.withdraw(11, corr++, user, 0, ONE));
            beforeRaise.add(f.withdraw(12, corr++, user, 0, 5 * ONE)); // too early, too
        }
        beforeRaise.add(f.coreConfig(12, corr++, 2, 1, 12)); // a raise encoded above the ceiling: dropped by both

        final Member atThis = new Member(11);
        final Member atNext = new Member(12);
        long ts = 1_700_000_000_000L;
        int position = 0;
        for (final byte[] frame : beforeRaise) {
            atThis.apply(frame, ts);
            atNext.apply(frame, ts);
            ts++;
            position++;
            assertSameImages(position, atThis.image(), atNext.image());
        }
        assertEquals(13L, atThis.demuxer.aboveCeilingDropCount());
        assertEquals(13L, atNext.demuxer.aboveCeilingDropCount());
        assertEquals(List.of(), atThis.stops);

        // the raise, encoded at v11
        final byte[] raise = f.coreConfig(11, corr++, 2, 1, 12);
        atThis.apply(raise, ts);
        atNext.apply(raise, ts);
        ts++;
        assertEquals("the earlier jar stops at the raise",
                List.of("recorded maxWireVersion=12 is above this jar's money-schema version 11"), atThis.stops);
        assertEquals(List.of(), atNext.stops);
        assertSameImages(++position, atThis.image(), atNext.image());

        // the next jar continues and applies v12
        final byte[] before = atNext.image();
        atNext.apply(f.deposit(12, corr++, 1, 0, 3 * ONE), ts++);
        atNext.apply(f.withdraw(12, corr, 1, 0, ONE), ts);
        assertNotEquals("v12 frames now move state", sha256(before), sha256(atNext.image()));
        assertEquals(13L, atNext.demuxer.aboveCeilingDropCount());
    }
}
