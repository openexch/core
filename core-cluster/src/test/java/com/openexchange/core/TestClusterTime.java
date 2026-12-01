// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core;

import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.cluster.time.ClusterTimeUnitSetting;
import com.openexchange.core.infrastructure.persistence.CoreLogApplier;

import java.util.concurrent.TimeUnit;

/** The cluster time unit the tests run the engine at: microseconds, the one unit this build runs. */
public final class TestClusterTime {

    public static final ClusterTime US = ClusterTime.of(TimeUnit.MICROSECONDS);

    /** {@code CLUSTER_TIME_UNIT=us}, as ClusterConfig parses it. */
    public static ClusterTimeUnitSetting configured() {
        return ClusterTimeUnitSetting.from(k -> ClusterTimeUnitSetting.ENV.equals(k) ? "us" : null, k -> null);
    }

    /**
     * {@code applier} with microseconds bound, as a member binds before its first entry (the snapshot's unit, or the
     * first term event) and the replica binds its configured unit: for tests that apply entries without a term event
     * first (a log read from mid-term, a shadow tail).
     */
    public static CoreLogApplier bound(final CoreLogApplier applier) {
        applier.bindClusterTime(TimeUnit.MICROSECONDS, "test");
        return applier;
    }

    private TestClusterTime() {
    }
}
