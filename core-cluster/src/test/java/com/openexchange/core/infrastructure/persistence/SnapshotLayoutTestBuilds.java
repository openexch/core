// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.SnapshotLayouts;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine;

/** Real balance layouts used for mixed-version tests, plus the future build that retires v9. */
public final class SnapshotLayoutTestBuilds {
    public static final long LAYOUT_V10_TAG = BalanceSnapshotCodec.LAYOUT_V10_TAG;
    public static final long LAYOUT_V11_TAG = -11L;
    public static final int V10_BEHAVIOR = CoreConfigStateMachine.CATALOG_BEHAVIOR_VERSION;
    public static final BalanceSnapshotCodec.Layout V9 = BalanceSnapshotCodec.LAYOUTS.previous().codec();
    public static final BalanceSnapshotCodec.Layout V10 = BalanceSnapshotCodec.LAYOUTS.current().codec();

    public static final SnapshotLayouts<BalanceSnapshotCodec.Layout> OLD_BUILD =
            SnapshotLayouts.<BalanceSnapshotCodec.Layout>of("balance snapshot")
                    .current(9, BalanceSnapshotCodec.LAYOUT_V9_TAG, 4, V9)
                    .build();
    public static final int[] NEXT_BEHAVIORS = CoreConfigStateMachine.SUPPORTED_BEHAVIOR_VERSIONS;
    public static final SnapshotLayouts<BalanceSnapshotCodec.Layout> NEXT_BUILD = BalanceSnapshotCodec.LAYOUTS;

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
