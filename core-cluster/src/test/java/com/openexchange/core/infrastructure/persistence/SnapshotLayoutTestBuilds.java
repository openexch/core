// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.SnapshotLayouts;
import com.openexchange.core.application.engine.CoreEngine;
import org.agrona.DirectBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;

/**
 * Builds that do not exist yet, for the layout tests: the build after this one, which adopts a next layout (v10) at
 * behaviour 5 and still carries v9, and the build after that, which has retired v9.
 *
 * <p>The v10 here is a stand-in, not a design: the v9 body under tag -10 with one trailing marker long. It is enough
 * to prove the mechanism, because the tests only need a second layout whose bytes differ and whose reader refuses
 * anything else.</p>
 */
public final class SnapshotLayoutTestBuilds {

    public static final long LAYOUT_V10_TAG = -10L;
    public static final long LAYOUT_V11_TAG = -11L;
    /** The behaviour version that adopts the stand-in v10. */
    public static final int V10_BEHAVIOR = 5;
    private static final long V10_TRAILER = 0x7777_7777_7777_7777L;

    /** The layout this build writes and reads. */
    public static final BalanceSnapshotCodec.Layout V9 = BalanceSnapshotCodec.LAYOUTS.current().codec();

    /** The stand-in next layout. */
    public static final BalanceSnapshotCodec.Layout V10 = new BalanceSnapshotCodec.Layout() {
        @Override
        public int write(final CoreEngine engine, final MutableDirectBuffer dst, final int offset) {
            final int length = V9.write(engine, dst, offset);
            dst.putLong(offset, LAYOUT_V10_TAG);
            dst.putLong(offset + length, V10_TRAILER);
            return length + 8;
        }

        @Override
        public BalanceSnapshotCodec.Decoded read(final DirectBuffer src, final int offset, final int length,
                                                 final CoreEngine engine) {
            if (length < 16 || src.getLong(offset) != LAYOUT_V10_TAG || src.getLong(offset + length - 8) != V10_TRAILER) {
                throw new IllegalStateException("balance snapshot: not a v10 image");
            }
            final byte[] body = new byte[length - 8];
            src.getBytes(offset, body);
            final UnsafeBuffer asV9 = new UnsafeBuffer(body);
            asV9.putLong(0, BalanceSnapshotCodec.LAYOUT_V9_TAG);
            final BalanceSnapshotCodec.Decoded d = V9.read(asV9, 0, body.length, engine);
            return new BalanceSnapshotCodec.Decoded(d.lastAppliedTradeId, d.consumePosition, d.journalSeq, d.lastLogTime,
                    d.accountCount, d.holdCount, d.sectionCount, d.bytesConsumed + 8);
        }

        @Override
        public long peekEventSeq(final DirectBuffer src, final int payloadOffset, final int payloadLength) {
            return src.getLong(payloadOffset + BalanceSnapshotCodec.EVENT_SEQ_OFFSET);
        }
    };

    /** This build's behaviours plus the one that adopts v10. */
    public static final int[] NEXT_BEHAVIORS = {1, 2, 3, 4, V10_BEHAVIOR};

    /** The build after this one: writes v9 up to behaviour 4 and v10 from behaviour 5, reads both. */
    public static final SnapshotLayouts<BalanceSnapshotCodec.Layout> NEXT_BUILD =
            SnapshotLayouts.<BalanceSnapshotCodec.Layout>of("balance snapshot")
                    .current(10, LAYOUT_V10_TAG, V10_BEHAVIOR, V10)
                    .previous(9, BalanceSnapshotCodec.LAYOUT_V9_TAG, 1L, V9)
                    .retired(8, BalanceSnapshotCodec.LAYOUT_V8_TAG)
                    .retired(7, BalanceSnapshotCodec.LAYOUT_V7_TAG)
                    .retired(6, BalanceSnapshotCodec.LAYOUT_V6_TAG)
                    .retired(5, BalanceSnapshotCodec.LAYOUT_V5_TAG)
                    .retired(4, BalanceSnapshotCodec.LAYOUT_V4_TAG)
                    .build();

    /** Two builds on: v9 is retired. Its v11 codec is never reached by the tests. */
    public static final SnapshotLayouts<BalanceSnapshotCodec.Layout> BUILD_AFTER_NEXT =
            SnapshotLayouts.<BalanceSnapshotCodec.Layout>of("balance snapshot")
                    .current(11, LAYOUT_V11_TAG, V10_BEHAVIOR + 1L, V10)
                    .previous(10, LAYOUT_V10_TAG, V10_BEHAVIOR, V10)
                    .retired(9, BalanceSnapshotCodec.LAYOUT_V9_TAG)
                    .build();

    private SnapshotLayoutTestBuilds() {
    }

    /** What the shadow restore's peek does with a full image carrying {@code tag}. */
    public static void shadowPeekRequireFullImage(final long tag) {
        new ShadowRestore.Peek(0, 0, false, tag).requireFullImage();
    }
}
