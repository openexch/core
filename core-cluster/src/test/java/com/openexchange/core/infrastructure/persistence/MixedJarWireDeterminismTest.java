// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.TestBuilds;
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
 * Two members on different jars (money-schema 12, and the next jar standing in as 13) fed one log: v12 commands, v13
 * frames, the raise, more v13 frames. Until the raise both write the same snapshot bytes at every position, because the
 * v13 frames are dropped from the header on both. At the raise the member on the earlier jar stops itself with the
 * node-local text; the other one continues and applies v15.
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
        final CoreEngine engine = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        final CoreSbeDemuxer demuxer;
        final List<String> stops = new ArrayList<>();

        Member(final int jarMax) {
            engine.setEventSink(new RecordingCoreSink());
            TestBuilds.install(engine, TestBuilds.ofWire(jarMax));
            engine.setConfigFailFast(() -> stops.add("stop"));
            demuxer = new CoreSbeDemuxer(engine, jarMax);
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
        beforeRaise.add(f.coreConfig(14, 1, 1, 5, 14));
        long corr = 100;
        for (int i = 0; i < 6; i++) {
            final long user = 1 + (i % 3);
            beforeRaise.add(f.deposit(14, corr++, user, 0, (10 + i) * ONE));
            beforeRaise.add(f.deposit(15, corr++, user, 0, 1_000 * ONE)); // the next producer, too early
            beforeRaise.add(f.withdraw(14, corr++, user, 0, ONE));
            beforeRaise.add(f.withdraw(15, corr++, user, 0, 5 * ONE)); // too early, too
        }
        beforeRaise.add(f.coreConfig(15, corr++, 2, 5, 15)); // a raise encoded above the ceiling: dropped by both

        final Member atThis = new Member(14);
        final Member atNext = new Member(15);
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

        // the raise, encoded at v14: refused by both while this build leads the term
        final byte[] raise = f.coreConfig(14, corr++, 2, 5, 15);
        atThis.apply(raise, ts);
        atNext.apply(raise, ts);
        ts++;
        assertSameImages(++position, atThis.image(), atNext.image());
        assertEquals(List.of(), atThis.stops);
        assertEquals(List.of(), atNext.stops);
        assertEquals(14L, atNext.engine.coreConfig().recordedMaxWireVersion());

        // the next build leads: it takes the raise, and this one stops with nothing changed
        TestBuilds.term(atThis.engine.coreConfig(), 1);
        TestBuilds.term(atNext.engine.coreConfig(), 1);
        assertSameImages(position, atThis.image(), atNext.image());
        final byte[] beforeTheStop = atThis.image();
        atThis.apply(raise, ts);
        atNext.apply(raise, ts);
        ts++;
        assertEquals("the earlier jar stops at the raise", List.of("stop"), atThis.stops);
        assertArrayEquals("before anything changes", beforeTheStop, atThis.image());
        assertEquals(List.of(), atNext.stops);
        assertEquals(15L, atNext.engine.coreConfig().recordedMaxWireVersion());

        // the next jar continues and applies v15
        final byte[] before = atNext.image();
        atNext.apply(f.deposit(15, corr++, 1, 0, 3 * ONE), ts++);
        atNext.apply(f.withdraw(15, corr, 1, 0, ONE), ts);
        assertNotEquals("v15 frames now move state", sha256(before), sha256(atNext.image()));
        assertEquals(13L, atNext.demuxer.aboveCeilingDropCount());
    }
}
