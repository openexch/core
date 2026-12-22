// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain.commands;

/** Pooled CreateOrder (money-schema v6 template 50), fields as on the wire; codes are wire codes. */
public final class CreateOrderCommand {
    public long correlationId;
    public long userId;
    public long clientOrderIdHigh;
    public long clientOrderIdLow;
    public long requestIdHigh;
    public long requestIdLow;
    public int marketId;
    public int side;
    public int orderType;
    public int timeInForce;
    public long price;
    public long quantity;
    public long budget;
    public long stopPrice;
    public long trailingDelta;
    public long displayQty;
    public long expiresAtUs;
    public int flags;
    /** Reused by {@link #fingerprint()}; it carries nothing between calls. */
    private final long[] fields = new long[15];

    public void reset() {
        correlationId = 0; userId = 0; clientOrderIdHigh = 0; clientOrderIdLow = 0; requestIdHigh = 0; requestIdLow = 0;
        marketId = 0; side = 0; orderType = 0; timeInForce = 0; price = 0; quantity = 0; budget = 0; stopPrice = 0;
        trailingDelta = 0; displayQty = 0; expiresAtUs = 0; flags = 0;
    }

    /**
     * Payload fingerprint for requestId replay detection: every field but correlationId and the requestId itself. The
     * fields go through an array and one loop, never nested {@link #mix} calls: the market id is also an array index
     * in the create apply, and C2 follows every path from an index through its uses, which nested steps multiply
     * (see {@link com.openexchange.core.application.engine.EntryDigest}).
     */
    public long fingerprint() {
        final long[] f = fields;
        f[0] = userId; f[1] = clientOrderIdHigh; f[2] = clientOrderIdLow; f[3] = marketId;
        f[4] = side; f[5] = orderType; f[6] = timeInForce; f[7] = price; f[8] = quantity;
        f[9] = budget; f[10] = stopPrice; f[11] = trailingDelta; f[12] = displayQty; f[13] = expiresAtUs;
        f[14] = flags;
        long h = 0x9E3779B97F4A7C15L;
        for (int i = 0; i < f.length; i++) {
            h = mix(h, f[i]);
        }
        return h;
    }

    public static long mix(long h, long v) {
        h ^= v + 0x9E3779B97F4A7C15L + (h << 6) + (h >>> 2);
        h *= 0xBF58476D1CE4E5B9L;
        return h ^ (h >>> 31);
    }
}
