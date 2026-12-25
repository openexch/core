// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.domain.Market;

/**
 * Per-user replicated risk state (risk spec B2; layout section 3, 32 B plus 8 B per slot): fixed-window rate counters keyed
 * on log time and the net filled position per market. Side reservations are rebuilt from the live orders.
 */
public final class UserRisk {

    public static final int MARKET_SLOTS = Market.MAX_ID + 1; // before a catalog is recorded, slot 0 unused
    public static final int SNAPSHOT_BYTES = snapshotBytes(MARKET_SLOTS);

    public final long userId;
    public long secBucket;
    public int secCount;
    public long minBucket;
    public int minCount;
    public final long[] position;
    // Unsigned quantities. Reversing a full short to a full long can require up to twice Long.MAX_VALUE.
    // A rate-limit row can exist after a rejected order. Allocate side quantities on first admission.
    private long[] reserved;

    public UserRisk(final long userId) {
        this(userId, MARKET_SLOTS);
    }

    UserRisk(final long userId, final int marketSlots) {
        this.userId = userId;
        this.position = new long[marketSlots];
    }

    /**
     * Signed endpoint if all orders on this side fill, including the proposed increase.
     * Long.MIN_VALUE denotes an unrepresentable endpoint. Both the available room and the
     * reserved quantity are in [0, 2 * Long.MAX_VALUE], so compare before subtracting.
     */
    long projected(final int market, final int side, final long increase) {
        final long pos = position[market];
        final long room = side == OrderEngine.SIDE_BUY ? Long.MAX_VALUE - pos : Long.MAX_VALUE + pos;
        final long open = reserved == null ? 0 : reserved[2 * market + side];
        if (pos == Long.MIN_VALUE || Long.compareUnsigned(open, room) > 0
                || Long.compareUnsigned(increase, room - open) > 0) {
            return Long.MIN_VALUE;
        }
        return side == OrderEngine.SIDE_BUY ? pos + open + increase : pos - open - increase;
    }

    boolean withinLimit(final int market, final long limit) {
        final long upper = projected(market, OrderEngine.SIDE_BUY, 0);
        final long lower = projected(market, OrderEngine.SIDE_SELL, 0);
        return upper != Long.MIN_VALUE && upper <= limit && lower >= -limit;
    }

    /** Called only after a successful projection. */
    void reserve(final int market, final int side, final long quantity) {
        if (reserved == null) {
            reserved = new long[position.length * 2];
        }
        reserved[2 * market + side] += quantity;
    }

    void release(final int market, final int side, final long quantity) {
        final int slot = 2 * market + side;
        if (reserved == null || quantity < 0 || Long.compareUnsigned(reserved[slot], quantity) < 0) {
            throw new IllegalStateException("position reservation underflow for user " + userId + " market " + market);
        }
        reserved[slot] -= quantity;
    }

    void clearReservations() {
        if (reserved != null) {
            java.util.Arrays.fill(reserved, 0L);
        }
    }

    public static int snapshotBytes(final int marketSlots) {
        return 32 + marketSlots * Long.BYTES;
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
