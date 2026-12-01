// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core;

import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.infrastructure.persistence.CoreLogApplier;

import java.util.concurrent.TimeUnit;

/** The cluster time unit the tests run the engine at: milliseconds, the unit every profile sets today. */
public final class TestClusterTime {

    public static final ClusterTime MS = ClusterTime.of(TimeUnit.MILLISECONDS);

    /**
     * {@code applier} with milliseconds bound, as a member binds before its first entry (the snapshot's unit, or the
     * first term event) and the replica binds its configured unit: for tests that apply entries without a term event
     * first (a log read from mid-term, a shadow tail).
     */
    public static CoreLogApplier bound(final CoreLogApplier applier) {
        applier.bindClusterTime(TimeUnit.MILLISECONDS, "test");
        return applier;
    }

    private TestClusterTime() {
    }
}
