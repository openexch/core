// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.feed;

import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.FixedPoint;
import org.junit.Test;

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
 * When a replace resolves (the AMEND APPLIED outcome, or a trade on the new leg first) the order's hold is exactly the new
 * leg's cost: a buy keeps {@code floor(newPrice * remaining)} of the quote, a sell the remaining quantity. It is computed
 * from the hold actually there, so fills on the old leg inside the window, at any price within the old limit, never leave
 * the new leg short: the surplus goes back to available, a shortfall is taken from available as far as available covers
 * it. A refused amend gives back exactly what its accept took.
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
    public void theSameWindowResolvedByANewLegTradePaysItsTrueCost() {
        final Book b = new Book(2_000 * ONE, 100 * ONE, 10 * ONE, 90 * ONE, 10 * ONE);
        b.r.amend(1, b.buy, 90 * ONE, 0);
        b.r.mark();
        assertTrue(b.fill(OLD_BUY_LEG, 100 * ONE, 4 * ONE));
        assertTrue("2 on the new leg before the outcome resolves the replace", b.fill(NEW_BUY_LEG, 90 * ONE, 2 * ONE));
        assertEquals("the hold is the cost of the 4 left, 4 x 90", 360 * ONE, b.hold());
        assertTrue(b.fill(NEW_BUY_LEG, 90 * ONE, 4 * ONE));
        assertNoRefusal(b.r);
        assertNull(b.r.order(b.buy));
        assertEquals((2_000 - 940) * ONE, b.r.total(1, USD));
        assertEquals(0L, b.r.locked(1, USD));
    }

    // ---------------------------------------------------------------- a shortfall

    @Test
    public void aShortfallIsToppedUpFromAvailable() {
        // 10 @ 100 amended to 20 @ 60: the accept tops 1000 up to 1200; 9 of the old leg fill at 100 in the window, the
        // ME places the 11 left at 60, which costs 660 and finds 300 held
        final Book b = new Book(2_000 * ONE, 100 * ONE, 10 * ONE, 60 * ONE, 20 * ONE);
        b.r.amend(1, b.buy, 60 * ONE, 20 * ONE);
        assertEquals(1_200 * ONE, b.hold());
        b.r.mark();
        assertTrue(b.fill(OLD_BUY_LEG, 100 * ONE, 9 * ONE));
        assertEquals(300 * ONE, b.hold());
        assertTrue(b.resolve());
        assertEquals("topped up to 11 x 60", 660 * ONE, b.hold());
        assertEquals((2_000 - 900 - 660) * ONE, b.r.engine.account(1).available(USD));
        assertTrue(b.fill(NEW_BUY_LEG, 60 * ONE, 11 * ONE));
        assertNoRefusal(b.r);
        assertEquals((2_000 - 1_560) * ONE, b.r.total(1, USD));
        assertEquals(0L, b.r.locked(1, USD));
    }

    @Test
    public void aShortfallIsToppedUpOnlyAsFarAsAvailableCoversIt() {
        // the same window with 100 free after the accept: the resolve takes the 100, no more; 6 x 60 settle, the next
        // fill is not covered and is refused (B9, the buyer is the maker)
        final Book b = new Book(1_300 * ONE, 100 * ONE, 10 * ONE, 60 * ONE, 20 * ONE);
        b.r.amend(1, b.buy, 60 * ONE, 20 * ONE);
        assertTrue(b.fill(OLD_BUY_LEG, 100 * ONE, 9 * ONE));
        assertTrue(b.resolve());
        assertEquals("300 held + the 100 available", 400 * ONE, b.hold());
        assertEquals(0L, b.r.engine.account(1).available(USD));
        b.r.mark();
        assertTrue(b.fill(NEW_BUY_LEG, 60 * ONE, 6 * ONE));
        assertNoRefusal(b.r);
        b.r.mark();
        assertFalse(b.fill(NEW_BUY_LEG, 60 * ONE, ONE));
        assertEquals(92L, b.r.first(CoreEngineEvent.SettleRejected.class).detail());
        assertEquals("40 left held, nothing taken beyond the 1300", 40 * ONE, b.r.total(1, USD));
        assertEquals(40 * ONE, b.hold());
    }

    @Test
    public void aNewLegTradeIsCoveredByTheTopUpItsResolveTakes() {
        final Book b = new Book(2_000 * ONE, 100 * ONE, 10 * ONE, 60 * ONE, 20 * ONE);
        b.r.amend(1, b.buy, 60 * ONE, 20 * ONE);
        assertTrue(b.fill(OLD_BUY_LEG, 100 * ONE, 9 * ONE));
        b.r.mark();
        assertTrue("11 x 60 against 300 held: the resolve tops up first", b.fill(NEW_BUY_LEG, 60 * ONE, 11 * ONE));
        assertNoRefusal(b.r);
        assertNull(b.r.order(b.buy));
        assertEquals((2_000 - 1_560) * ONE, b.r.total(1, USD));
        assertEquals(0L, b.r.locked(1, USD));
    }

    // ---------------------------------------------------------------- abort

    @Test
    public void aRefusedAmendGivesBackExactlyItsTopUp() {
        final Book b = new Book(2_000 * ONE, 100 * ONE, 10 * ONE, 100 * ONE, 10 * ONE);
        b.r.amend(1, b.buy, 110 * ONE, 0);
        assertEquals("topped up by 100", 1_100 * ONE, b.hold());
        assertTrue(b.fill(OLD_BUY_LEG, 100 * ONE, 4 * ONE));
        assertTrue(b.r.outcome(b.buy, 1, KIND_AMEND, V3Rig.ME_REJECTED, 0L, 0, false));
        final CoreOrder o = b.r.order(b.buy);
        assertFalse("the window is closed", o.has(CoreOrder.F_REPLACE_PENDING));
        assertEquals("the old leg's 6 x 100", 600 * ONE, b.hold());
        assertEquals((2_000 - 400 - 600) * ONE, b.r.engine.account(1).available(USD));
    }

    // ---------------------------------------------------------------- a sell

    @Test
    public void aSellKeepsItsRemainingQuantityHeld() {
        for (final long newQty : new long[] {8 * ONE, 12 * ONE}) {
            final V3Rig r = V3Rig.open();
            r.deposit(1, USD, 10_000 * ONE);
            r.deposit(2, BTC, 100 * ONE);
            final long sell = r.create(r.limit(2, SELL, 100 * ONE, 10 * ONE));
            final long buy = r.create(r.limit(1, BUY, 100 * ONE, 20 * ONE));
            r.ack(sell, 0, SELL_LEG);
            r.ack(buy, 0, OLD_BUY_LEG);
            r.amend(2, sell, 0, newQty);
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
     * Random buys amended at random price and quantity, random old-leg fills inside the window at prices within the old
     * limit, the replace resolved by the outcome or by a new-leg trade, then the new leg filled at prices within the new
     * limit: no trade is refused, right after the resolve (outcome or trade) the hold is {@code floor(newPrice * remaining)}, and the buyer pays
     * exactly the sum of its fills.
     */
    @Test
    public void everyResolvedBuyHoldsItsNewLegsCostAndPaysOnlyWhatItFilled() {
        final Random rnd = new Random(0x5EED_9_1L);
        for (int i = 0; i < 2_000; i++) {
            final String at = "case " + i;
            final long oldPx = price(rnd);
            final long newPx = price(rnd);
            final long oldQty = qty(rnd);
            final long newQty = qty(rnd);
            final long deposit = 1_000_000 * ONE;
            final Book b = new Book(deposit, oldPx, oldQty, 1L, 1_000 * ONE);
            b.r.amend(1, b.buy, newPx, newQty);
            if (!b.r.order(b.buy).has(CoreOrder.F_REPLACE_PENDING)) {
                continue; // refused at admission (a notional floored to zero): not a replace
            }
            long paid = 0;
            long filled = 0;
            // old-leg fills inside the window, short of the old leg (a filled leg ends the order) and of the new quantity
            // (the ME places the rest)
            final long windowMax = Math.min(oldQty, newQty) - 1;
            for (int k = rnd.nextInt(4); k > 0 && filled < windowMax; k--) {
                final long q = 1 + (long) (rnd.nextDouble() * (windowMax - filled));
                final long px = 1 + (long) (rnd.nextDouble() * oldPx);
                if (FixedPoint.multiply(px, q) <= 0) {
                    continue;
                }
                assertTrue(at + " old-leg fill", b.fill(OLD_BUY_LEG, px, q));
                paid += FixedPoint.multiply(px, q);
                filled += q;
            }
            final boolean byOutcome = rnd.nextBoolean();
            boolean resolved = byOutcome;
            if (byOutcome) {
                assertTrue(at, b.resolve());
                assertEquals(at + " hold after the outcome", FixedPoint.multiply(newPx, newQty - filled), b.hold());
            }
            // the new leg, in up to three pieces at prices within the new limit (the last one takes what is left)
            int pieces = 1 + rnd.nextInt(3);
            while (filled < newQty) {
                final long left = newQty - filled;
                final long q = --pieces <= 0 ? left : 1 + (long) (rnd.nextDouble() * left);
                final long px = Math.max(1L, newPx - (long) (rnd.nextDouble() * newPx / 4));
                if (FixedPoint.multiply(px, q) <= 0) {
                    break; // a notional of zero is not a trade
                }
                assertTrue(at + " new-leg fill " + q + " @ " + px + ": " + b.r.renders(), b.fill(NEW_BUY_LEG, px, q));
                paid += FixedPoint.multiply(px, q);
                filled += q;
                if (!resolved && b.r.order(b.buy) != null) {
                    assertEquals(at + " hold after the resolving trade", FixedPoint.multiply(newPx, newQty - filled), b.hold());
                }
                resolved = true;
            }
            assertNoRefusal(b.r);
            assertEquals(at + " paid exactly its fills", deposit - paid, b.r.total(1, USD));
            if (b.r.order(b.buy) == null) {
                assertEquals(at + " nothing left locked", 0L, b.r.locked(1, USD));
            }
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
