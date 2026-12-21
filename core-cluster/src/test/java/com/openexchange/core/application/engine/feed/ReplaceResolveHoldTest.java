// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.feed;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.application.engine.order.ReleaseTestSupport;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.FixedPoint;
import com.openexchange.core.domain.commands.WithdrawCommand;
import org.junit.Test;

import java.math.BigInteger;
import java.util.List;
import java.util.Random;

import static com.openexchange.core.application.engine.feed.V3Rig.BTC;
import static com.openexchange.core.application.engine.feed.V3Rig.KIND_AMEND;
import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static com.openexchange.core.application.engine.feed.V3Rig.USD;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * An amend's accept holds the worst case of its window, so a resolving replace only ever releases. For a buy, with R the
 * old leg's remaining, L the new leg, op and np the old and new prices and m = min(R, L), the accept holds
 * {@code max(floor(op*R), floor(np*L), floor(op*m + np*(L-m)))}; a sell holds {@code max(R, L)}. When the replace resolves
 * (the AMEND APPLIED outcome, or a trade on the new leg first) the hold comes down to the new leg's cost: a buy keeps
 * {@code floor(newPrice * remaining)}, a sell the remaining quantity; the surplus goes back to available and nothing is
 * ever taken from it. A refused amend gives back exactly what its accept took.
 */
public class ReplaceResolveHoldTest {

    private static final int BUY = 0;
    private static final int SELL = 1;
    private static final int APPLIED = 0;
    private static final long OLD_BUY_LEG = 505L;
    private static final long SELL_LEG = 606L;
    private static final long NEW_BUY_LEG = 707L;

    /** A rig with the buyer's deposit, a seller of {@code sellQty} at {@code sellPx}; the trade ids run from 1. */
    private static final class Book {
        final V3Rig r = V3Rig.open();
        long buy;
        long sell;
        long tradeId;

        Book(final long usd, final long buyPx, final long buyQty, final long sellPx, final long sellQty) {
            r.deposit(1, USD, usd);
            r.deposit(2, BTC, 1_000 * ONE);
            buy = r.create(r.limit(1, BUY, buyPx, buyQty));
            sell = r.create(r.limit(2, SELL, sellPx, sellQty));
            r.ack(buy, 0, OLD_BUY_LEG);
            r.ack(sell, 0, SELL_LEG);
        }

        /** The seller takes {@code qty} at {@code px} from the buy's leg {@code buyLeg}. */
        boolean fill(final long buyLeg, final long px, final long qty) {
            return r.trade(++tradeId, sell, SELL_LEG, 2, buy, buyLeg, 1, px, qty, false);
        }

        boolean resolve() {
            return r.outcome(buy, 1, KIND_AMEND, APPLIED, NEW_BUY_LEG, 0, false);
        }

        long hold() {
            return r.engine.account(1).holdRemaining(buy);
        }

        long available() {
            return r.engine.account(1).available(USD);
        }

        /** The buyer withdraws all of its free quote; returns the amount. */
        long withdrawAll() {
            final long free = available();
            if (free > 0) {
                final WithdrawCommand w = new WithdrawCommand();
                w.reset();
                w.setCorrelationId(0);
                w.setUserId(1);
                w.setAssetId(USD);
                w.setAmount(free);
                r.engine.applyCommand(CoreEngine.CMD_WITHDRAW, w, r.now);
                assertEquals("the withdrawal of " + free + " applied", 0L, available());
            }
            return free;
        }
    }

    /** The bound the accept holds for a buy (the test's own copy, one floor over the sum in exact arithmetic). */
    private static long worst(final long op, final long np, final long r, final long l) {
        final long m = Math.min(r, l);
        final long sum = BigInteger.valueOf(op).multiply(BigInteger.valueOf(m))
                .add(BigInteger.valueOf(np).multiply(BigInteger.valueOf(l - m)))
                .divide(BigInteger.valueOf(FixedPoint.SCALE_FACTOR)).longValueExact();
        return Math.max(Math.max(FixedPoint.multiply(op, r), FixedPoint.multiply(np, l)), sum);
    }

    /** What a window can need at most, by enumeration: floor(op*R), and every w in [0, min(R, L)] split as the ME places it. */
    private static long needed(final long op, final long np, final long r, final long l) {
        long best = FixedPoint.multiply(op, r);
        for (long w = 0; w <= Math.min(r, l); w++) {
            best = Math.max(best, FixedPoint.multiply(op, w) + FixedPoint.multiply(np, l - w));
        }
        return best;
    }

    private static void assertNoRefusal(final V3Rig r) {
        assertEquals("no trade refused: " + r.renders(), 0, r.count(CoreEngineEvent.SettleRejected.class));
    }

    // ---------------------------------------------------------------- the example

    @Test
    public void aBuyAmendedDownInPriceWithOldLegFillsInTheWindowPaysItsTrueCost() {
        final Book b = new Book(2_000 * ONE, 100 * ONE, 10 * ONE, 90 * ONE, 10 * ONE);
        assertEquals(1_000 * ONE, b.hold());
        b.r.amend(1, b.buy, 90 * ONE, 0);
        assertEquals("the worst case is the old leg filling completely", 1_000 * ONE, b.hold());
        b.r.mark();
        assertTrue("4 on the old leg at 100", b.fill(OLD_BUY_LEG, 100 * ONE, 4 * ONE));
        assertEquals(600 * ONE, b.hold());
        assertTrue(b.resolve());
        assertEquals("the hold is the new leg's cost, 6 x 90", 540 * ONE, b.hold());
        assertTrue("6 on the new leg at 90", b.fill(NEW_BUY_LEG, 90 * ONE, 6 * ONE));
        assertNoRefusal(b.r);
        assertNull("filled", b.r.order(b.buy));
        assertEquals("paid 400 + 540", (2_000 - 940) * ONE, b.r.total(1, USD));
        assertEquals(0L, b.r.locked(1, USD));
    }

    @Test
    public void theSameWindowResolvedByANewLegTradeReleasesAfterItsSettlement() {
        final Book b = new Book(2_000 * ONE, 100 * ONE, 10 * ONE, 90 * ONE, 10 * ONE);
        b.r.amend(1, b.buy, 90 * ONE, 0);
        assertTrue(b.fill(OLD_BUY_LEG, 100 * ONE, 4 * ONE));
        b.r.mark();
        assertTrue("2 on the new leg before the outcome resolves the replace", b.fill(NEW_BUY_LEG, 90 * ONE, 2 * ONE));
        assertEquals("the hold is the cost of the 4 left, 4 x 90", 360 * ONE, b.hold());
        // only the settlement's own four balance lines precede Settled; the release of the surplus follows it
        final List<CoreEngineEvent> ev = b.r.events();
        int settled = -1;
        int before = 0;
        int after = 0;
        for (int i = 0; i < ev.size(); i++) {
            if (ev.get(i) instanceof CoreEngineEvent.Settled) {
                settled = i;
            } else if (ev.get(i) instanceof CoreEngineEvent.Balance) {
                if (settled < 0) {
                    before++;
                } else {
                    after++;
                }
            }
        }
        assertTrue(b.r.renders().toString(), settled >= 0);
        assertEquals("the settlement's four lines before Settled: " + b.r.renders(), 4, before);
        assertEquals("the release after Settled: " + b.r.renders(), 1, after);
        assertTrue(b.fill(NEW_BUY_LEG, 90 * ONE, 4 * ONE));
        assertNoRefusal(b.r);
        assertNull(b.r.order(b.buy));
        assertEquals((2_000 - 940) * ONE, b.r.total(1, USD));
        assertEquals(0L, b.r.locked(1, USD));
    }

    // ---------------------------------------------------------------- the worst case at the accept

    @Test
    public void theAcceptHoldsTheWorstCaseSoAWithdrawalCannotStarveTheNewLeg() {
        // 10 @ 100 amended to 20 @ 60: R = 10, L = 20, m = 10; worst = max(1000, 1200, 10 x 100 + 10 x 60) = 1600
        final Book b = new Book(2_000 * ONE, 100 * ONE, 10 * ONE, 60 * ONE, 20 * ONE);
        b.r.amend(1, b.buy, 60 * ONE, 20 * ONE);
        assertTrue(b.r.order(b.buy).has(CoreOrder.F_REPLACE_PENDING));
        assertEquals("the accept holds the worst case", 1_600 * ONE, b.hold());
        assertTrue("9 of the old leg at 100", b.fill(OLD_BUY_LEG, 100 * ONE, 9 * ONE));
        assertEquals(400 * ONE, b.withdrawAll());
        b.r.mark();
        assertTrue(b.resolve());
        assertEquals("the 11 left at 60", 660 * ONE, b.hold());
        assertEquals("the resolve only released: 700 held came down to 660", 40 * ONE, b.available());
        assertTrue(b.fill(NEW_BUY_LEG, 60 * ONE, 11 * ONE));
        assertNoRefusal(b.r);
        assertNull(b.r.order(b.buy));
        assertEquals("paid 900 + 660", (2_000 - 400 - 1_560) * ONE, b.r.total(1, USD));
        assertEquals(0L, b.r.locked(1, USD));
    }

    @Test
    public void anAmendWhoseWorstCaseAvailableCannotCoverIsRefusedAndChangesNothing() {
        final Book b = new Book(1_599 * ONE, 100 * ONE, 10 * ONE, 60 * ONE, 20 * ONE); // 599 free, 600 needed
        final long held = b.hold();
        final long free = b.available();
        b.r.mark();
        b.r.amend(1, b.buy, 60 * ONE, 20 * ONE);
        final CoreEngineEvent.OrderReject rej = b.r.first(CoreEngineEvent.OrderReject.class);
        assertEquals(CoreRejectReason.INSUFFICIENT_FUNDS, rej.reason());
        assertFalse("no window", b.r.order(b.buy).has(CoreOrder.F_REPLACE_PENDING));
        assertEquals(held, b.hold());
        assertEquals(free, b.available());
    }

    @Test
    public void aHigherNewPriceHoldsTheNewNotional() {
        // 10 @ 100 amended to 10 @ 110: worst = max(1000, 1100, 10 x 100 + 0) = 1100
        final Book b = new Book(2_000 * ONE, 100 * ONE, 10 * ONE, 100 * ONE, 10 * ONE);
        b.r.amend(1, b.buy, 110 * ONE, 0);
        assertEquals(1_100 * ONE, b.hold());
    }

    // ---------------------------------------------------------------- abort

    @Test
    public void aRefusedAmendGivesBackExactlyItsTopUp() {
        final Book b = new Book(2_000 * ONE, 100 * ONE, 10 * ONE, 100 * ONE, 20 * ONE);
        b.r.amend(1, b.buy, 60 * ONE, 20 * ONE);
        assertEquals("topped up by 600", 1_600 * ONE, b.hold());
        assertTrue(b.fill(OLD_BUY_LEG, 100 * ONE, 4 * ONE));
        assertTrue(b.r.outcome(b.buy, 1, KIND_AMEND, ReleaseTestSupport.REJECTED, 0L, 0, false));
        final CoreOrder o = b.r.order(b.buy);
        assertFalse("the window is closed", o.has(CoreOrder.F_REPLACE_PENDING));
        assertEquals("the old leg's 6 x 100", 600 * ONE, b.hold());
        assertEquals((2_000 - 400 - 600) * ONE, b.available());
    }

    @Test
    public void theOldLegFilledCompletelyInTheWindowReleasesOnceAndLeavesNothingLocked() {
        final Book b = new Book(2_000 * ONE, 100 * ONE, 10 * ONE, 60 * ONE, 20 * ONE);
        b.r.amend(1, b.buy, 60 * ONE, 20 * ONE);
        assertTrue(b.fill(OLD_BUY_LEG, 100 * ONE, 10 * ONE));
        assertNull("the core ends the order FILLED", b.r.order(b.buy));
        assertEquals("the whole hold, top-up included, came back", 1_000 * ONE, b.available());
        b.r.mark();
        b.r.outcome(b.buy, 1, KIND_AMEND, ReleaseTestSupport.UNKNOWN_LEG, 0L, 0, false); // the ME no longer has the leg
        assertEquals("no second release", 0, b.r.count(CoreEngineEvent.Balance.class));
        assertEquals(0L, b.r.locked(1, USD));
        assertEquals((2_000 - 1_000) * ONE, b.r.total(1, USD));
    }

    // ---------------------------------------------------------------- the new leg's rows, downward

    @Test
    public void b8_aNewLegTradeAboveTheLoweredPriceIsRefused() {
        final Book b = new Book(2_000 * ONE, 100 * ONE, 10 * ONE, 90 * ONE, 10 * ONE);
        b.r.amend(1, b.buy, 90 * ONE, 0);
        b.r.mark();
        assertFalse(b.fill(NEW_BUY_LEG, 95 * ONE, ONE));
        assertEquals(82L, b.r.first(CoreEngineEvent.SettleRejected.class).detail());
    }

    @Test
    public void b7_aNewLegTradeAboveTheLoweredQuantityIsRefused() {
        final Book b = new Book(2_000 * ONE, 100 * ONE, 10 * ONE, 90 * ONE, 10 * ONE);
        b.r.amend(1, b.buy, 0, 5 * ONE);
        b.r.mark();
        assertFalse(b.fill(NEW_BUY_LEG, 100 * ONE, 8 * ONE));
        assertEquals(72L, b.r.first(CoreEngineEvent.SettleRejected.class).detail());
    }

    // ---------------------------------------------------------------- a sell

    @Test
    public void aSellHoldsTheLargerLegAndKeepsItsRemainingQuantityHeld() {
        for (final long newQty : new long[] {8 * ONE, 12 * ONE}) {
            final V3Rig r = V3Rig.open();
            r.deposit(1, USD, 10_000 * ONE);
            r.deposit(2, BTC, 100 * ONE);
            final long sell = r.create(r.limit(2, SELL, 100 * ONE, 10 * ONE));
            final long buy = r.create(r.limit(1, BUY, 100 * ONE, 20 * ONE));
            r.ack(sell, 0, SELL_LEG);
            r.ack(buy, 0, OLD_BUY_LEG);
            r.amend(2, sell, 0, newQty);
            assertEquals("max(R, L)", Math.max(10 * ONE, newQty), r.engine.account(2).holdRemaining(sell));
            r.mark();
            assertTrue(r.trade(1, buy, OLD_BUY_LEG, 1, sell, SELL_LEG, 2, 100 * ONE, 3 * ONE, true));
            assertTrue(r.outcome(sell, 1, KIND_AMEND, APPLIED, NEW_BUY_LEG, 0, false));
            assertEquals("the remaining " + (newQty / ONE - 3), newQty - 3 * ONE, r.engine.account(2).holdRemaining(sell));
            assertTrue(r.trade(2, buy, OLD_BUY_LEG, 1, sell, NEW_BUY_LEG, 2, 100 * ONE, newQty - 3 * ONE, true));
            assertEquals(0, r.count(CoreEngineEvent.SettleRejected.class));
            assertNull(r.order(sell));
            assertEquals(0L, r.locked(2, BTC));
            assertEquals(100 * ONE - newQty, r.total(2, BTC));
        }
    }

    // ---------------------------------------------------------------- property

    /**
     * Random buys amended at random price and quantity (quantity up with price down included), random old-leg fills inside
     * the window at prices within the old limit, a withdrawal of all free balance at a random point in the window, the
     * replace resolved by the outcome or by a new-leg trade (or the old leg cancelled when the window took the whole new
     * leg), then the new leg filled at prices within the new limit: no trade is ever refused, the resolve never moves money
     * out of available, right after the resolve the hold is {@code floor(newPrice * remaining)}, and the buyer pays exactly
     * the sum of its fills. The rig's market has tick 1 and lot 1 raw unit, so tick*lot is not a whole raw unit and the
     * floors bite.
     */
    @Test
    public void noWindowEverNeedsMoreThanTheAcceptHeld() {
        final Random rnd = new Random(0x5EED_10_1L);
        for (int i = 0; i < 3_000; i++) {
            final boolean raw = rnd.nextBoolean(); // raw-unit quantities: floors lose a unit on most products
            final long op = price(rnd);
            final long np = rnd.nextInt(3) == 0 ? op - rnd.nextInt(1_000_000) : price(rnd);
            final long oldQty = raw ? 2 + rnd.nextInt(3_000) : qty(rnd);
            final long newQty = raw ? 1 + rnd.nextInt(3_000) : qty(rnd);
            run("case " + i, rnd, op, Math.max(1L, np), oldQty, newQty, -1L);
        }
    }

    /** The three windows where two separate floors at w = min(R, L) are one raw unit short of an interior w. */
    @Test
    public void theInteriorWindowsTwoFloorsMissAreCovered() {
        final long[][] cases = {
                {14_159_433_414L, 14_138_929_913L, 136, 318, 133},
                {25_369_265_289L, 25_369_124_728L, 267, 1_895, 91},
                {437_652_812L, 434_174_657L, 1_094, 1_967, 1_089}};
        for (final long[] c : cases) {
            final long m = Math.min(c[2], c[3]);
            final long twoFloors = Math.max(Math.max(FixedPoint.multiply(c[0], c[2]), FixedPoint.multiply(c[1], c[3])),
                    FixedPoint.multiply(c[0], m) + FixedPoint.multiply(c[1], c[3] - m));
            assertEquals("the window at w = " + c[4] + " needs one unit more than two floors at the endpoint", twoFloors + 1,
                    FixedPoint.multiply(c[0], c[4]) + FixedPoint.multiply(c[1], c[3] - c[4]));
            run("fixed " + c[4], new Random(c[4]), c[0], c[1], c[2], c[3], c[4]);
        }
    }

    /**
     * One window: the accept holds exactly {@link #worst}, which covers what enumeration finds and over-holds by at most
     * one raw unit; {@code fixedWindow >= 0} fills that much of the old leg at {@code op} in one trade and then the whole
     * new leg at {@code np} in one trade (the costliest sequence), otherwise the window and the new leg are random.
     */
    private static void run(final String at, final Random rnd, final long op, final long np, final long oldQty,
                            final long newQty, final long fixedWindow) {
        if (FixedPoint.multiply(op, oldQty) <= 0 || FixedPoint.multiply(np, newQty) <= 0) {
            return; // a notional of zero is not an order
        }
        final long w0 = worst(op, np, oldQty, newQty);
        if (Math.min(oldQty, newQty) <= 5_000) {
            final long need = needed(op, np, oldQty, newQty);
            assertTrue(at + ": the bound " + w0 + " covers the enumerated need " + need, w0 >= need);
            assertTrue(at + ": over-hold at most one raw unit (" + w0 + " vs " + need + ")", w0 - need <= 1);
        }
        final long deposit = w0 + rnd.nextInt(1_000);
        final Book b = new Book(deposit, op, oldQty, 1L, 1_000 * ONE);
        b.r.amend(1, b.buy, np, newQty);
        assertTrue(at + ": admitted " + b.r.renders(), b.r.order(b.buy).has(CoreOrder.F_REPLACE_PENDING));
        assertEquals(at + ": the accept holds the worst case", w0, b.hold());
        long paid = 0;
        long filled = 0;
        long withdrawn = 0;
        if (fixedWindow >= 0) {
            withdrawn += b.withdrawAll();
            assertTrue(at, b.fill(OLD_BUY_LEG, op, fixedWindow));
            paid += FixedPoint.multiply(op, fixedWindow);
            filled = fixedWindow;
        } else {
            final int withdrawAt = rnd.nextInt(4);
            int step = 0;
            for (int k = rnd.nextInt(4); k > 0 && filled < oldQty - 1; k--) {
                if (step++ == withdrawAt) {
                    withdrawn += b.withdrawAll();
                }
                final long q = 1 + (long) (rnd.nextDouble() * (oldQty - 1 - filled));
                final long px = rnd.nextBoolean() ? op : 1 + (long) (rnd.nextDouble() * op);
                if (FixedPoint.multiply(px, q) <= 0) {
                    continue;
                }
                assertTrue(at + " old-leg fill", b.fill(OLD_BUY_LEG, px, q));
                paid += FixedPoint.multiply(px, q);
                filled += q;
            }
            if (step <= withdrawAt) {
                withdrawn += b.withdrawAll();
            }
        }
        final long freeBefore = b.available();
        if (filled >= newQty) {
            // the window took the whole new leg: the ME cancels the old leg and places nothing; everything comes back
            assertTrue(at, b.r.outcome(b.buy, 1, KIND_AMEND, ReleaseTestSupport.REJECTED, 0L, 15, true));
            assertNull(at, b.r.order(b.buy));
            assertEquals(at + " nothing locked", 0L, b.r.locked(1, USD));
            assertEquals(at + " paid exactly the window", deposit - withdrawn - paid, b.r.total(1, USD));
            return;
        }
        final boolean byOutcome = rnd.nextBoolean();
        boolean resolved = byOutcome;
        if (byOutcome) {
            assertTrue(at, b.resolve());
            assertEquals(at + " hold after the outcome", FixedPoint.multiply(np, newQty - filled), b.hold());
            assertTrue(at + " the resolve took nothing from available", b.available() >= freeBefore);
        }
        int pieces = fixedWindow >= 0 || rnd.nextBoolean() ? 1 : 1 + rnd.nextInt(3);
        while (filled < newQty) {
            final long left = newQty - filled;
            final long q = --pieces <= 0 ? left : 1 + (long) (rnd.nextDouble() * left);
            final long px = fixedWindow >= 0 || rnd.nextBoolean() ? np : Math.max(1L, np - (long) (rnd.nextDouble() * np / 4));
            if (FixedPoint.multiply(px, q) <= 0) {
                break; // a notional of zero is not a trade
            }
            final long freeAtTrade = b.available();
            assertTrue(at + " new-leg fill " + q + " @ " + px + ": " + b.r.renders(), b.fill(NEW_BUY_LEG, px, q));
            paid += FixedPoint.multiply(px, q);
            filled += q;
            if (!resolved) {
                assertTrue(at + " the resolving trade took nothing from available", b.available() >= freeAtTrade);
                if (b.r.order(b.buy) != null) {
                    assertEquals(at + " hold after the resolving trade", FixedPoint.multiply(np, newQty - filled), b.hold());
                }
            }
            resolved = true;
        }
        assertNoRefusal(b.r);
        assertEquals(at + " paid exactly its fills", deposit - withdrawn - paid, b.r.total(1, USD));
        if (b.r.order(b.buy) == null) {
            assertEquals(at + " nothing left locked", 0L, b.r.locked(1, USD));
        }
    }

    /** A price between 0.01 and 200 with eight decimals. */
    private static long price(final Random rnd) {
        return ONE / 100 + (long) (rnd.nextDouble() * 200 * ONE);
    }

    /** A quantity between 0.5 and 20 with eight decimals. */
    private static long qty(final Random rnd) {
        return ONE / 2 + (long) (rnd.nextDouble() * 20 * ONE);
    }
}
