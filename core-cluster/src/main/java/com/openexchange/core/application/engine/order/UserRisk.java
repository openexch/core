// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.cluster.time.ClusterTime;
import com.openexchange.core.application.engine.config.CoreConfigStateMachine;
import com.openexchange.core.domain.Market;

import java.util.Arrays;
import java.util.function.IntSupplier;

/**
 * Per-user replicated risk state (risk spec B2; layout section 3, 32 B plus 8 B per slot): fixed-window rate counters keyed
 * on log time and the net filled position per market. Side reservations are rebuilt from the live orders.
 *
 * <p>The per-market arrays have the catalog's width at the time the user was created. The catalog may gain markets later:
 * a market past the end reads as zero, and the first admission in it grows the arrays ({@link #ensureMarket}). The width
 * is node-local, never state: nothing durable or client-visible may depend on it. A market outside the catalog throws on
 * a read and on a write alike.</p>
 */
public final class UserRisk {

    public static final int MARKET_SLOTS = Market.MAX_ID + 1; // before a catalog is recorded, slot 0 unused
    public static final int SNAPSHOT_BYTES = snapshotBytes(MARKET_SLOTS);

    public final long userId;
    /** The catalog's market slots now; read only for a market past the arrays' end. */
    private final IntSupplier catalogSlots;
    public long secBucket;
    public int secCount;
    public long minBucket;
    public int minCount;
    private long[] position;
    // Unsigned quantities. Reversing a full short to a full long can require up to twice Long.MAX_VALUE.
    // A rate-limit row can exist after a rejected order. Allocate side quantities on first admission.
    // When present it is always 2 * position.length long.
    private long[] reserved;

    public UserRisk(final long userId) {
        this(userId, () -> MARKET_SLOTS);
    }

    UserRisk(final long userId, final IntSupplier catalogSlots) {
        this.userId = userId;
        this.catalogSlots = catalogSlots;
        this.position = new long[catalogSlots.getAsInt()];
    }

    public long position(final int market) {
        if (market >= 0 && market < position.length) {
            return position[market];
        }
        requireListed(market);
        return 0L;
    }

    /** The hard end of growth, for an id the arrays do not hold. Such an id passed a caller's check it should not have. */
    private void requireListed(final int market) {
        if (market < 0 || market > CoreConfigStateMachine.MAX_MARKETS || market >= catalogSlots.getAsInt()) {
            throw new IndexOutOfBoundsException("market " + market + " of user " + userId + " is not in the catalog of "
                    + (catalogSlots.getAsInt() - 1));
        }
    }

    public void setPosition(final int market, final long value) {
        ensureMarket(market);
        position[market] = value;
    }

    /** Make room for {@code market}; no position or reservation changes. Both arrays are replaced together. */
    void ensureMarket(final int market) {
        if (market < 0 || market >= position.length) {
            requireListed(market);
            final long[] grown = Arrays.copyOf(position, market + 1);
            final long[] grownReserved = reserved == null ? null : Arrays.copyOf(reserved, 2 * grown.length);
            position = grown;
            reserved = grownReserved;
        }
    }

    private long reserved(final int slot) {
        return reserved != null && slot < reserved.length ? reserved[slot] : 0L;
    }

    /**
     * Signed endpoint if all orders on this side fill, including the proposed increase.
     * Long.MIN_VALUE denotes an unrepresentable endpoint. Both the available room and the
     * reserved quantity are in [0, 2 * Long.MAX_VALUE], so compare before subtracting.
     */
    long projected(final int market, final int side, final long increase) {
        final long pos = position(market);
        final long room = side == OrderEngine.SIDE_BUY ? Long.MAX_VALUE - pos : Long.MAX_VALUE + pos;
        final long open = reserved(2 * market + side);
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
        ensureMarket(market);
        if (reserved == null) {
            reserved = new long[position.length * 2];
        }
        reserved[2 * market + side] += quantity;
    }

    void release(final int market, final int side, final long quantity) {
        final int slot = 2 * market + side;
        if (reserved == null || quantity < 0 || Long.compareUnsigned(reserved(slot), quantity) < 0) {
            throw new IllegalStateException("position reservation underflow for user " + userId + " market " + market);
        }
        if (quantity != 0) {
            reserved[slot] -= quantity; // not zero, so covered: the slot is inside the array
        }
    }

    void clearReservations() {
        if (reserved != null) {
            Arrays.fill(reserved, 0L);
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
