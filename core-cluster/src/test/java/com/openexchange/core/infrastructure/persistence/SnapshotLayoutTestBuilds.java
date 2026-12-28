// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.member.ShadowRestore;
import com.openexchange.cluster.SnapshotLayouts;
import com.openexchange.core.application.engine.CoreEngine;
import org.agrona.DirectBuffer;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.MutableDirectBuffer;

/** This build's layout, and stand-ins for the builds that follow it: layout 13 has the sections of 12 under its own tag. */
public final class SnapshotLayoutTestBuilds {
    public static final long LAYOUT_V13_TAG = -13L;
    public static final long LAYOUT_V14_TAG = -14L;
    public static final BalanceSnapshotCodec.Layout V12 = BalanceSnapshotCodec.LAYOUTS.current().codec();
    public static final BalanceSnapshotCodec.Layout V13 = new Retagged(LAYOUT_V13_TAG);

    /** The next build: behaviour 6 writes layout 13, behaviour 5 still writes 12. */
    public static final SnapshotLayouts<BalanceSnapshotCodec.Layout> NEXT_BUILD =
            SnapshotLayouts.<BalanceSnapshotCodec.Layout>of("balance snapshot")
                    .current(13, LAYOUT_V13_TAG, 6, V13)
                    .previous(12, BalanceSnapshotCodec.LAYOUT_V12_TAG, 5, V12)
                    .build();

    /** Two builds on: layout 12 is retired. */
    public static final SnapshotLayouts<BalanceSnapshotCodec.Layout> BUILD_AFTER_NEXT =
            SnapshotLayouts.<BalanceSnapshotCodec.Layout>of("balance snapshot")
                    .current(14, LAYOUT_V14_TAG, 7, new Retagged(LAYOUT_V14_TAG))
                    .previous(13, LAYOUT_V13_TAG, 6, V13)
                    .retired(12, BalanceSnapshotCodec.LAYOUT_V12_TAG)
                    .build();

    private SnapshotLayoutTestBuilds() {
    }

    /** What the shadow restore's peek does with a full image carrying {@code tag}. */
    public static void shadowPeekRequireFullImage(final long tag) {
        new ShadowRestore.Peek(0, 0, false, tag).requireFullImage(BalanceSnapshotCodec.LAYOUTS);
    }

    private record Retagged(long tag) implements BalanceSnapshotCodec.Layout {
        @Override
        public int write(final CoreEngine engine, final MutableDirectBuffer dst, final int offset) {
            final int length = V12.write(engine, dst, offset);
            dst.putLong(offset, tag);
            return length;
        }

        @Override
        public BalanceSnapshotCodec.Decoded read(final DirectBuffer src, final int offset, final int length,
                                                 final CoreEngine engine) {
            final ExpandableArrayBuffer copy = new ExpandableArrayBuffer(length);
            copy.putBytes(0, src, offset, length);
            copy.putLong(0, BalanceSnapshotCodec.LAYOUT_V12_TAG);
            return V12.read(copy, 0, length, engine);
        }

        @Override
        public long peekEventSeq(final DirectBuffer src, final int payloadOffset, final int payloadLength) {
            return V12.peekEventSeq(src, payloadOffset, payloadLength);
        }
    }
}
