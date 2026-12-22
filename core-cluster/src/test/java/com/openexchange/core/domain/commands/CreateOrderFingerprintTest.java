// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.domain.commands;

import org.junit.Test;

import java.util.SplittableRandom;

import static org.junit.Assert.assertEquals;

/**
 * The create fingerprint is stored with the requestId in replicated state: its value must stay exactly that of the
 * nested formula it replaced. That formula is kept here, its mixing step included.
 */
public class CreateOrderFingerprintTest {

    private static final int ROUNDS = 300_000;
    private static final long[] EDGES = {0, 1, -1, 2, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE - 1, Long.MIN_VALUE + 1,
            Integer.MAX_VALUE, Integer.MIN_VALUE, 0xFFFF_FFFFL, 1L << 32, 0x9E3779B97F4A7C15L, 0xBF58476D1CE4E5B9L};

    private final SplittableRandom random = new SplittableRandom(20_261_222L);

    @Test
    public void equalsTheNestedFormula() {
        final CreateOrderCommand c = new CreateOrderCommand(); // one pooled instance, as in the demuxer
        assertEquals("zero", nested(c), c.fingerprint());
        for (int i = 0; i < ROUNDS; i++) {
            c.correlationId = v(); c.userId = v(); c.clientOrderIdHigh = v(); c.clientOrderIdLow = v();
            c.requestIdHigh = v(); c.requestIdLow = v(); c.marketId = (int) v(); c.side = (int) v(); c.orderType = (int) v();
            c.timeInForce = (int) v(); c.price = v(); c.quantity = v(); c.budget = v(); c.stopPrice = v();
            c.trailingDelta = v(); c.displayQty = v(); c.expiresAtUs = v(); c.flags = (int) v();
            assertEquals("create " + i, nested(c), c.fingerprint());
        }
    }

    /** Every field at the same extreme value. */
    @Test
    public void uniformExtremesEqualTheNestedFormula() {
        final CreateOrderCommand c = new CreateOrderCommand();
        for (final long e : EDGES) {
            c.userId = c.clientOrderIdHigh = c.clientOrderIdLow = c.price = c.quantity = c.budget = c.stopPrice = e;
            c.trailingDelta = c.displayQty = c.expiresAtUs = e;
            c.marketId = c.side = c.orderType = c.timeInForce = c.flags = (int) e;
            assertEquals(nested(c), c.fingerprint());
        }
    }

    /** A field: extreme, small or any 64 bits. */
    private long v() {
        switch (random.nextInt(3)) {
            case 0: return EDGES[random.nextInt(EDGES.length)];
            case 1: return random.nextLong(-1_000, 1_000_000);
            default: return random.nextLong();
        }
    }

    private static long nested(final CreateOrderCommand c) {
        long h = 0x9E3779B97F4A7C15L;
        h = step(h, c.userId); h = step(h, c.clientOrderIdHigh); h = step(h, c.clientOrderIdLow); h = step(h, c.marketId);
        h = step(h, c.side); h = step(h, c.orderType); h = step(h, c.timeInForce); h = step(h, c.price); h = step(h, c.quantity);
        h = step(h, c.budget); h = step(h, c.stopPrice); h = step(h, c.trailingDelta); h = step(h, c.displayQty);
        h = step(h, c.expiresAtUs);
        return step(h, c.flags);
    }

    private static long step(long h, final long v) {
        h ^= v + 0x9E3779B97F4A7C15L + (h << 6) + (h >>> 2);
        h *= 0xBF58476D1CE4E5B9L;
        return h ^ (h >>> 31);
    }
}
