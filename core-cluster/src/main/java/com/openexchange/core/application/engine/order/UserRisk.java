// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.domain.Market;

/**
 * Per-user replicated risk state (risk spec B2; layout section 3, 80 B): fixed-window rate counters keyed
 * on log time and the net filled position per market. Open-order and clientOrderId indexes are derived
 * (see {@link OrderStore}).
 */
public final class UserRisk {

    public static final int MARKET_SLOTS = Market.MAX_ID + 1; // marketId 1..Market.MAX_ID, slot 0 unused
    public static final int SNAPSHOT_BYTES = 8 + 8 + 4 + 8 + 4 + MARKET_SLOTS * 8;

    public final long userId;
    public long secBucket;
    public int secCount;
    public long minBucket;
    public int minCount;
    public final long[] position = new long[MARKET_SLOTS];

    public UserRisk(final long userId) {
        this.userId = userId;
    }

    /**
     * Roll the windows to the buckets of {@code logTime}; counts reset when their bucket changes. The bucket numbers
     * are the same on every cluster time unit: {@code oneSecond} and {@code oneMinute} are those periods in cluster
     * units ({@code time.seconds(1)}, {@code time.minutes(1)}).
     */
    public void roll(final ClusterTime time, final long oneSecond, final long oneMinute, final long logTime) {
        final long sec = time.bucket(logTime, oneSecond);
        if (sec != secBucket) {
            secBucket = sec;
            secCount = 0;
        }
        final long min = time.bucket(logTime, oneMinute);
        if (min != minBucket) {
            minBucket = min;
            minCount = 0;
        }
    }
}
