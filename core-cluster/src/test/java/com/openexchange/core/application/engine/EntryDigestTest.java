// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine;

import com.openexchange.core.application.engine.order.MeOutcomeView;
import org.junit.Test;

import java.util.SplittableRandom;

import static org.junit.Assert.assertEquals;

/**
 * The entry digests are replicated state: {@link EntryDigest} must give exactly the value of the nested formula it
 * replaced. That formula is kept here, its mixing step included, and compared on random fields mixed with extreme ones.
 */
public class EntryDigestTest {

    private static final int ROUNDS = 300_000;
    private static final long[] EDGES = {0, 1, -1, 2, Long.MAX_VALUE, Long.MIN_VALUE, Long.MAX_VALUE - 1, Long.MIN_VALUE + 1,
            Integer.MAX_VALUE, Integer.MIN_VALUE, 0xFFFF_FFFFL, 1L << 32, 0x9E3779B97F4A7C15L, 0xBF58476D1CE4E5B9L};

    private final SplittableRandom random = new SplittableRandom(20_261_222L);
    /** One instance for every kind, as in the engine: nothing of the previous entry may leak into the next. */
    private final EntryDigest d = new EntryDigest();

    @Test
    public void everyKindEqualsTheNestedFormula() {
        for (int i = 0; i < ROUNDS; i++) {
            trade(i);
            terminal(i);
            outcome(i);
        }
    }

    /** Every field at the same extreme value. */
    @Test
    public void uniformExtremesEqualTheNestedFormula() {
        for (final long e : EDGES) {
            final int n = (int) e;
            assertEquals(nestedTrade(e, e, e, n, e, e, e, e, e, e, true, e, e, e, e),
                    CoreEngine.tradeDigest(d, e, e, e, n, e, e, e, e, e, e, true, e, e, e, e));
            assertEquals(nestedTerminal(e, e, e, e, n, n, n, e, e, e),
                    CoreEngine.terminalDigest(d, e, e, e, e, n, n, n, e, e, e));
        }
    }

    private void trade(final int i) {
        final long a = v(), b = v(), c = v(), e = v(), f = v(), g = v(), h = v(), p = v(), q = v(), t = v(), x = v(), y = v(), z = v();
        final int m = (int) v();
        final boolean buy = random.nextBoolean();
        assertEquals("trade " + i, nestedTrade(a, b, c, m, e, f, g, h, p, q, buy, t, x, y, z),
                CoreEngine.tradeDigest(d, a, b, c, m, e, f, g, h, p, q, buy, t, x, y, z));
    }

    private void terminal(final int i) {
        final long a = v(), b = v(), c = v(), e = v(), t = v(), x = v(), z = v();
        final int m = (int) v(), s = (int) v(), r = (int) v();
        assertEquals("terminal " + i, nestedTerminal(a, b, c, e, m, s, r, t, x, z),
                CoreEngine.terminalDigest(d, a, b, c, e, m, s, r, t, x, z));
    }

    private void outcome(final int i) {
        final MeOutcomeView v = new MeOutcomeView();
        v.egressSeq = v(); v.journalSeq = v(); v.commandIdHigh = v(); v.commandIdLow = v(); v.userId = v(); v.omsOrderId = v();
        v.oldOrderId = v(); v.price = v(); v.quantity = v(); v.budget = v(); v.marketId = (int) v(); v.commandKind = (int) v();
        v.result = (int) v(); v.orderId = v(); v.reason = (int) v(); v.oldCancelled = random.nextBoolean(); v.meTimestamp = v();
        v.meEpoch = v(); v.orderType = (int) v(); v.orderSide = (int) v(); v.appliedPosition = v(); v.status = (int) v();
        v.timeInForce = (int) v(); v.expectedOldRemaining = v(); v.ledgerSize = v(); v.ledgerCapacity = v();
        v.behaviorVersion = v();
        assertEquals("outcome " + i, nestedOutcome(v), CoreEngine.outcomeDigest(d, v));
    }

    /** A field: extreme, small or any 64 bits. */
    private long v() {
        switch (random.nextInt(3)) {
            case 0: return EDGES[random.nextInt(EDGES.length)];
            case 1: return random.nextLong(-1_000, 1_000_000);
            default: return random.nextLong();
        }
    }

    private static long step(final long h, final long v) {
        long x = (h ^ 0x9E3779B97F4A7C15L) * 0xBF58476D1CE4E5B9L + v;
        x = (x ^ (x >>> 30)) * 0xBF58476D1CE4E5B9L;
        x = (x ^ (x >>> 27)) * 0x94D049BB133111EBL;
        x ^= x >>> 31;
        return x == 0 ? 1 : x;
    }

    private static long nestedTrade(long egressSeq, long journalSeq, long tradeId, int marketId, long takerLegId, long takerUserId,
                                    long makerLegId, long makerUserId, long price, long quantity, boolean takerIsBuy,
                                    long meTimestamp, long takerOmsOrderId, long makerOmsOrderId, long meEpoch) {
        return step(step(step(step(step(step(step(step(step(step(step(step(step(step(
                step(0x61L, egressSeq), journalSeq), tradeId), marketId), takerLegId), takerUserId), makerLegId), makerUserId),
                price), quantity), takerIsBuy ? 1 : 0), meTimestamp), takerOmsOrderId), makerOmsOrderId), meEpoch);
    }

    private static long nestedTerminal(long egressSeq, long journalSeq, long legId, long userId, int marketId, int statusCode,
                                       int meRejectReason, long meTimestamp, long omsOrderId, long meEpoch) {
        return step(step(step(step(step(step(step(step(step(step(step(0x63L, egressSeq),
                journalSeq), legId), userId), marketId), statusCode), meRejectReason), meTimestamp), omsOrderId), meEpoch), 0);
    }

    private static long nestedOutcome(final MeOutcomeView v) {
        long h = step(0x64L, v.egressSeq);
        h = step(h, v.journalSeq);
        h = step(h, v.commandIdHigh);
        h = step(h, v.commandIdLow);
        h = step(h, v.userId);
        h = step(h, v.omsOrderId);
        h = step(h, v.oldOrderId);
        h = step(h, v.price);
        h = step(h, v.quantity);
        h = step(h, v.budget);
        h = step(h, v.marketId);
        h = step(h, v.commandKind);
        h = step(h, v.result);
        h = step(h, v.orderId);
        h = step(h, v.reason);
        h = step(h, v.oldCancelled ? 1 : 0);
        h = step(h, v.meTimestamp);
        h = step(h, v.meEpoch);
        h = step(h, v.orderType);
        h = step(h, v.orderSide);
        h = step(h, v.appliedPosition);
        h = step(h, v.status);
        h = step(h, v.timeInForce);
        h = step(h, v.expectedOldRemaining);
        h = step(h, v.ledgerSize);
        h = step(h, v.ledgerCapacity);
        return step(h, v.behaviorVersion);
    }
}
