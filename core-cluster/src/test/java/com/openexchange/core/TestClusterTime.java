// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core;

import com.openexchange.cluster.time.ClusterTime;

import java.util.concurrent.TimeUnit;

/** The cluster time unit the tests run the engine at: milliseconds, the unit every profile sets today. */
public final class TestClusterTime {

    public static final ClusterTime MS = ClusterTime.of(TimeUnit.MILLISECONDS);

    private TestClusterTime() {
    }
}
