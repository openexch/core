// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.feed;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.application.engine.order.ReleaseTestSupport;
import com.openexchange.core.application.engine.order.RequestTable;
import com.openexchange.core.application.engine.time.DeadlineIndex;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.V3Genesis;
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
import static org.junit.Assert.assertArrayEquals;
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
    /** The ME's reject reason for an amend whose old leg it no longer holds. */
    private static final int ORDER_NOT_FOUND = 10;

    /** A rig with the buyer's deposit, a seller of {@code sellQty} at {@code sellPx}; the trade ids run from 1. */
    private static final class Book {
        final V3Rig r;
        long buy;
        long sell;
        long tradeId;

        Book(final long usd, final long buyPx, final long buyQty, final long sellPx, final long sellQty) {
            this(V3Rig.open(), usd, buyPx, buyQty, sellPx, sellQty);
        }

        Book(final V3Rig rig, final long usd, final long buyPx, final long buyQty, final long sellPx, final long sellQty) {
            r = rig;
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
        // what the ME journals for an amend whose old leg is gone: REJECTED with ORDER_NOT_FOUND (its cancel of the
        // old leg finds nothing); an UNKNOWN_LEG answer is checked the same way
        for (final int[] answer : new int[][] {{ReleaseTestSupport.REJECTED, ORDER_NOT_FOUND}, {ReleaseTestSupport.UNKNOWN_LEG, 0}}) {
            b.r.mark();
            b.r.outcome(b.buy, 1, KIND_AMEND, answer[0], 0L, answer[1], false);
            assertEquals("no second release", 0, b.r.count(CoreEngineEvent.Balance.class));
            assertEquals(0L, b.r.locked(1, USD));
            assertEquals((2_000 - 1_000) * ONE, b.r.total(1, USD));
        }
    }

    @Test
    public void aResolveByATerminalOnTheNewLegBringsTheHoldToTheTargetThenReleasesEverythingOnce() {
        final Book b = new Book(2_000 * ONE, 100 * ONE, 10 * ONE, 90 * ONE, 10 * ONE);
        b.r.amend(1, b.buy, 90 * ONE, 0);
        assertTrue(b.fill(OLD_BUY_LEG, 100 * ONE, 4 * ONE));
        assertEquals(600 * ONE, b.hold());
        b.r.mark();
        assertTrue("the ME cancels the new leg before the outcome", b.r.terminal(b.buy, NEW_BUY_LEG, 1, V3Rig.ME_CANCELLED, 0));
        final List<CoreEngineEvent.Balance> lines = b.r.all(CoreEngineEvent.Balance.class);
        assertEquals("the resolve's release then the terminal's: " + b.r.renders(), 2, lines.size());
        assertEquals("the resolve leaves the new leg's cost, 6 x 90", 540 * ONE, lines.get(0).locked());
        assertEquals("the terminal releases the rest", 0L, lines.get(1).locked());
        assertNull(b.r.order(b.buy));
        assertEquals(0L, b.r.locked(1, USD));
        assertEquals((2_000 - 400) * ONE, b.r.total(1, USD));
    }

    @Test
    public void anAmendAfterAFillBelowTheLimitKeepsTheSurplusAndTakesOnlyWhatTheWorstCaseLacks() {
        // BUY 10 @ 100 (1000 held), 4 filled at 90: 640 held, of which 40 is surplus over the 6 x 100 the leg can still cost
        final Book b = new Book(2_000 * ONE, 100 * ONE, 10 * ONE, 90 * ONE, 20 * ONE);
        assertTrue(b.fill(OLD_BUY_LEG, 90 * ONE, 4 * ONE));
        assertEquals(640 * ONE, b.hold());
        // to 12 @ 100: R = 6, L = 8, worst = max(600, 800, 600 + 200) = 800; 640 held, the accept takes 160
        final long free = b.available();
        b.r.amend(1, b.buy, 0, 12 * ONE);
        assertEquals(800 * ONE, b.hold());
        assertEquals(160 * ONE, free - b.available());
        // a second book: to 10 @ 95: R = L = 6, worst = max(600, 570, 600) = 600 < 640 held: the accept takes nothing
        final Book c = new Book(2_000 * ONE, 100 * ONE, 10 * ONE, 90 * ONE, 20 * ONE);
        assertTrue(c.fill(OLD_BUY_LEG, 90 * ONE, 4 * ONE));
        final long freeC = c.available();
        c.r.amend(1, c.buy, 95 * ONE, 0);
        assertEquals("the surplus stays held", 640 * ONE, c.hold());
        assertEquals(freeC, c.available());
        assertTrue(c.resolve());
        assertEquals("the resolve releases down to 6 x 95", 570 * ONE, c.hold());
    }

    @Test
    public void anAmendWhoseBoundDoesNotFitIsRefusedAsTooLargeAndChangesNothing() {
        // at the top of the rig's price band: op = 10^15 raw for R = 1000, np = 10^14 raw for L = 90000;
        // floor(op*R) = 10^18 and floor(np*L) = 9 x 10^18 fit, floor(op*R + np*(L-R)) = 9.9 x 10^18 does not
        final long op = 1_000_000_000_000_000L;
        final long np = 100_000_000_000_000L;
        final Book b = new Book(2_000_000_000_000_000_000L, op, 1_000 * ONE, V3Genesis.TICK, ONE);
        final byte[] before = image(b.r);
        final RequestTable requests = b.r.engine.orders().requests();
        final long seq = requests.nextRequestSeq();
        final long held = b.hold();
        final long free = b.available();
        b.r.mark();
        b.r.amend(1, b.buy, np, 90_000 * ONE);
        final CoreEngineEvent.OrderReject rej = b.r.first(CoreEngineEvent.OrderReject.class);
        assertEquals(b.r.renders().toString(), CoreRejectReason.NOTIONAL_TOO_LARGE, rej.reason());
        assertEquals("no money moved", 0, b.r.count(CoreEngineEvent.Balance.class));
        assertFalse(b.r.order(b.buy).has(CoreOrder.F_REPLACE_PENDING));
        assertEquals(held, b.hold());
        assertEquals(free, b.available());
        // the refusal is remembered for the request's retry and counted toward the rate; a twin book given only those
        // has the identical image
        final RequestTable.Entry[] amendRow = new RequestTable.Entry[1];
        requests.forEachOrdered(row -> {
            if (row.kind == RequestTable.KIND_AMEND) {
                amendRow[0] = row;
            }
        });
        final RequestTable.Entry e = amendRow[0];
        assertEquals("one remembered row", seq + 1, requests.nextRequestSeq());
        final Book twin = new Book(2_000_000_000_000_000_000L, op, 1_000 * ONE, V3Genesis.TICK, ONE);
        twin.r.engine.orders().requests().put(e.userId, e.high, e.low, e.fingerprint, e.expiresAtUs, e.kind, e.orderId, e.reason);
        twin.r.engine.deadlines().add(e.expiresAtUs, e.requestSeq, DeadlineIndex.KIND_REQUEST_TTL);
        // an amend past the rate check counts toward the user's rate whatever its outcome
        twin.r.engine.orders().user(1).secCount = b.r.engine.orders().user(1).secCount;
        twin.r.engine.orders().user(1).minCount = b.r.engine.orders().user(1).minCount;
        assertEquals(CoreRejectReason.NOTIONAL_TOO_LARGE.code(), e.reason);
        assertFalse("the row is part of the image", java.util.Arrays.equals(before, image(twin.r)));
        assertArrayEquals("the image is the twin's: nothing but the remembered row and the rate count changed", image(twin.r),
                image(b.r));
    }

    private static byte[] image(final V3Rig r) {
        final org.agrona.ExpandableArrayBuffer buf = new org.agrona.ExpandableArrayBuffer();
        final int len = com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec.serialize(r.engine, buf, 0);
        final byte[] out = new byte[len];
        buf.getBytes(0, out);
        return out;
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

    @Test
    public void aRefusedSellAmendGivesBackExactlyItsTopUp() {
        final V3Rig r = V3Rig.open();
        r.deposit(1, USD, 10_000 * ONE);
        r.deposit(2, BTC, 100 * ONE);
        final long sell = r.create(r.limit(2, SELL, 100 * ONE, 10 * ONE));
        final long buy = r.create(r.limit(1, BUY, 100 * ONE, 20 * ONE));
        r.ack(sell, 0, SELL_LEG);
        r.ack(buy, 0, OLD_BUY_LEG);
        r.amend(2, sell, 0, 14 * ONE);
        assertEquals("topped up by 4", 14 * ONE, r.engine.account(2).holdRemaining(sell));
        assertTrue(r.trade(1, buy, OLD_BUY_LEG, 1, sell, SELL_LEG, 2, 100 * ONE, 3 * ONE, true));
        assertTrue(r.outcome(sell, 1, KIND_AMEND, ReleaseTestSupport.REJECTED, 0L, 0, false));
        assertFalse(r.order(sell).has(CoreOrder.F_REPLACE_PENDING));
        assertEquals("the old leg's 7 left", 7 * ONE, r.engine.account(2).holdRemaining(sell));
        assertEquals(90 * ONE, r.engine.account(2).available(BTC));
    }

    /**
     * Random sells amended at random quantity (some partly filled before), old-leg fills inside the window, a withdrawal
     * of all free base at a random point, the replace resolved by the outcome or by a new-leg trade (or the old leg
     * cancelled when the window took the whole new leg): the accept holds max(R, L), no trade is refused, the resolve
     * never lowers available, right after it the hold is the remaining quantity, and the seller gives exactly what it sold.
     */
    @Test
    public void aSellWindowNeverNeedsMoreThanTheAcceptHeld() {
        final Random rnd = new Random(0x5EED_5E11L);
        for (int i = 0; i < 2_000; i++) {
            final String at = "sell case " + i;
            final boolean raw = rnd.nextBoolean();
            final long oldQty = raw ? 3 + rnd.nextInt(3_000) : qty(rnd);
            final long newQty = raw ? 3 + rnd.nextInt(3_000) : qty(rnd);
            final long px = price(rnd);
            final long newPx = rnd.nextBoolean() ? 0L : price(rnd);
            final V3Rig r = V3Rig.openFineTick();
            final long deposit = 2 * oldQty + 2 * newQty + rnd.nextInt(1_000);
            r.deposit(1, USD, Long.MAX_VALUE / 4);
            r.deposit(2, BTC, deposit);
            final long sell = r.create(r.limit(2, SELL, px, oldQty));
            final long buy = r.create(r.limit(1, BUY, V3Genesis.FINE_MAX, 100 * ONE));
            r.ack(sell, 0, SELL_LEG);
            r.ack(buy, 0, OLD_BUY_LEG);
            long tradeId = 0;
            long sold = 0;
            final long room = Math.min(oldQty, newQty) - 2;
            if (room > 0 && rnd.nextInt(3) == 0) {
                final long pre = 1 + (long) (rnd.nextDouble() * room);
                if (FixedPoint.multiply(px, pre) > 0) {
                    assertTrue(at, r.trade(++tradeId, buy, OLD_BUY_LEG, 1, sell, SELL_LEG, 2, px, pre, true));
                    sold = pre;
                }
            }
            final long held = r.engine.account(2).holdRemaining(sell);
            assertEquals(at, oldQty - sold, held);
            final long amendPx = newPx == 0 || sold == 0 ? newPx : px + (long) (rnd.nextDouble() * px / 50);
            final long free = r.engine.account(2).available(BTC);
            r.amend(2, sell, amendPx, newQty);
            assertTrue(at + " admitted " + r.renders(), r.order(sell).has(CoreOrder.F_REPLACE_PENDING));
            final long worst = Math.max(oldQty - sold, newQty - sold);
            assertEquals(at + " the accept holds max(R, L)", worst, r.engine.account(2).holdRemaining(sell));
            assertEquals(at + " the accept takes max(0, worst - held)", Math.max(0L, worst - held),
                    free - r.engine.account(2).available(BTC));
            long withdrawn = 0;
            final int withdrawAt = rnd.nextInt(3);
            for (int k = 0; k < 3 && sold < oldQty - 1; k++) {
                if (k == withdrawAt) {
                    withdrawn += withdrawAllBase(r);
                }
                if (rnd.nextBoolean()) {
                    continue;
                }
                final long q = 1 + (long) (rnd.nextDouble() * (oldQty - 1 - sold));
                if (FixedPoint.multiply(px, q) <= 0) {
                    continue;
                }
                assertTrue(at + " old-leg fill", r.trade(++tradeId, buy, OLD_BUY_LEG, 1, sell, SELL_LEG, 2, px, q, true));
                sold += q;
            }
            if (withdrawn == 0) {
                withdrawn += withdrawAllBase(r);
            }
            final long freeBefore = r.engine.account(2).available(BTC);
            if (sold >= newQty) {
                assertTrue(at, r.outcome(sell, 1, KIND_AMEND, ReleaseTestSupport.REJECTED, 0L, 15, true));
                assertNull(at, r.order(sell));
                assertEquals(at + " nothing locked", 0L, r.locked(2, BTC));
                assertEquals(at + " gave exactly what it sold", deposit - withdrawn - sold, r.total(2, BTC));
                continue;
            }
            final long legPx = amendPx == 0 ? px : amendPx;
            if (rnd.nextBoolean()) {
                assertTrue(at, r.outcome(sell, 1, KIND_AMEND, APPLIED, NEW_BUY_LEG, 0, false));
                assertEquals(at + " the remaining after the outcome", newQty - sold, r.engine.account(2).holdRemaining(sell));
                assertTrue(at + " the resolve took nothing", r.engine.account(2).available(BTC) >= freeBefore);
            }
            boolean first = true;
            while (sold < newQty) {
                final long left = newQty - sold;
                final long q = rnd.nextBoolean() ? left : 1 + (long) (rnd.nextDouble() * left);
                if (FixedPoint.multiply(legPx, q) <= 0) {
                    break;
                }
                final long freeAt = r.engine.account(2).available(BTC);
                assertTrue(at + " new-leg fill " + r.renders(),
                        r.trade(++tradeId, buy, OLD_BUY_LEG, 1, sell, NEW_BUY_LEG, 2, legPx, q, true));
                sold += q;
                if (first) {
                    assertTrue(at + " the resolving trade took nothing", r.engine.account(2).available(BTC) >= freeAt);
                    if (r.order(sell) != null) {
                        assertEquals(at + " the remaining after the resolve", newQty - sold,
                                r.engine.account(2).holdRemaining(sell));
                    }
                }
                first = false;
            }
            assertEquals(at + " no refusal " + r.renders(), 0, r.count(CoreEngineEvent.SettleRejected.class));
            assertEquals(at + " gave exactly what it sold", deposit - withdrawn - sold, r.total(2, BTC));
            if (r.order(sell) == null) {
                assertEquals(at + " nothing locked", 0L, r.locked(2, BTC));
            }
        }
    }

    /** The seller withdraws all of its free base; returns the amount. */
    private static long withdrawAllBase(final V3Rig r) {
        final long free = r.engine.account(2).available(BTC);
        if (free > 0) {
            final WithdrawCommand w = new WithdrawCommand();
            w.reset();
            w.setCorrelationId(0);
            w.setUserId(2);
            w.setAssetId(BTC);
            w.setAmount(free);
            r.engine.applyCommand(CoreEngine.CMD_WITHDRAW, w, r.now);
            assertEquals("the withdrawal of " + free + " applied", 0L, r.engine.account(2).available(BTC));
        }
        return free;
    }

    // ---------------------------------------------------------------- property

    /**
     * Random buys amended at random price and quantity (quantity up with price down included), random old-leg fills inside
     * the window at prices within the old limit, a withdrawal of all free balance at a random point in the window, the
     * replace resolved by the outcome or by a new-leg trade (or the old leg cancelled when the window took the whole new
     * leg), then the new leg filled at prices within the new limit: no trade is ever refused, the resolve never moves money
     * out of available, right after the resolve the hold is {@code floor(newPrice * remaining)}, and the buyer pays exactly
     * the sum of its fills. The market has tick 1 and lot 1 raw unit ({@link V3Rig#openFineTick}),
     * so tick*lot is not a whole raw unit and the floors bite.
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
            // a third of the orders are partly filled before the amend, below their limit (a surplus stays in the hold)
            final long room = Math.min(oldQty, newQty) - 2;
            final long pre = room > 0 && rnd.nextInt(3) == 0 ? 1 + (long) (rnd.nextDouble() * room) : 0L;
            // with a fill before the amend the new price stays inside the collar around it: np within 2% below op,
            // so the fill at or below op still leaves a surplus
            final long npAt = pre > 0 ? op - (long) (rnd.nextDouble() * op / 50) : np;
            run("case " + i, rnd, op, Math.max(1L, npAt), oldQty, newQty, -1L, pre);
        }
    }

    /** The three windows where two separate floors at w = min(R, L) are one raw unit short of an interior w. */
    @Test
    public void theInteriorWindowsTwoFloorsMissAreCovered() {
        final long[][] cases = {
                {1_462_147_818L, 1_461_590_268L, 925, 1_641, 795},
                {151_013_383L, 150_761_029L, 235, 1_178, 51},
                {437_652_812L, 434_174_657L, 1_094, 1_967, 1_089}};
        for (final long[] c : cases) {
            final long m = Math.min(c[2], c[3]);
            final long twoFloors = Math.max(Math.max(FixedPoint.multiply(c[0], c[2]), FixedPoint.multiply(c[1], c[3])),
                    FixedPoint.multiply(c[0], m) + FixedPoint.multiply(c[1], c[3] - m));
            assertEquals("the window at w = " + c[4] + " needs one unit more than two floors at the endpoint", twoFloors + 1,
                    FixedPoint.multiply(c[0], c[4]) + FixedPoint.multiply(c[1], c[3] - c[4]));
            run("fixed " + c[4], new Random(c[4]), c[0], c[1], c[2], c[3], c[4], 0L);
        }
    }

    /**
     * One window: the accept holds exactly {@link #worst} (R and L counted after {@code pre} filled before the amend at a
     * price at or below the limit; the accept takes {@code max(0, worst - hold there)}, so a surplus already held is kept),
     * which covers what enumeration finds and over-holds by at most one raw unit; {@code fixedWindow >= 0} fills that much
     * of the old leg at {@code op} in one trade and then the whole new leg at {@code np} in one trade (the costliest
     * sequence), otherwise the window and the new leg are random, half the window fills exactly at {@code op}.
     */
    private static void run(final String at, final Random rnd, final long op, final long np, final long oldQty,
                            final long newQty, final long fixedWindow, final long pre) {
        if (FixedPoint.multiply(op, oldQty) <= 0 || FixedPoint.multiply(np, newQty - pre) <= 0) {
            return; // a notional of zero is not an order
        }
        final long w0 = worst(op, np, oldQty - pre, newQty - pre);
        if (Math.min(oldQty, newQty) - pre <= 5_000) {
            final long need = needed(op, np, oldQty - pre, newQty - pre);
            assertTrue(at + ": the bound " + w0 + " covers the enumerated need " + need, w0 >= need);
            assertTrue(at + ": over-hold at most one raw unit (" + w0 + " vs " + need + ")", w0 - need <= 1);
        }
        final long deposit = FixedPoint.multiply(op, oldQty) + w0 + rnd.nextInt(1_000);
        // a fill before the amend sets the market's reference price: its price is np less up to 2%, inside the collar
        final Book b = new Book(V3Rig.openFineTick(), deposit, op, oldQty, 1L, 1_000 * ONE);
        long paid = 0;
        long filled = 0;
        if (pre > 0) {
            final long prePx = Math.min(op, Math.max(1L, np - (long) (rnd.nextDouble() * np / 50)));
            if (FixedPoint.multiply(prePx, pre) <= 0) {
                return;
            }
            assertTrue(at + " fill before the amend", b.fill(OLD_BUY_LEG, prePx, pre));
            paid += FixedPoint.multiply(prePx, pre);
            filled = pre;
        }
        final long heldBefore = b.hold();
        final long freeBeforeAccept = b.available();
        b.r.amend(1, b.buy, np, newQty);
        assertTrue(at + ": admitted " + b.r.renders(), b.r.order(b.buy).has(CoreOrder.F_REPLACE_PENDING));
        assertEquals(at + ": the accept takes max(0, worst - hold there)", Math.max(0L, w0 - heldBefore),
                freeBeforeAccept - b.available());
        assertEquals(at + ": the hold is the worst case, or the larger hold already there", Math.max(w0, heldBefore), b.hold());
        long withdrawn = 0;
        if (fixedWindow >= 0) {
            withdrawn += b.withdrawAll();
            assertTrue(at, b.fill(OLD_BUY_LEG, op, fixedWindow));
            paid += FixedPoint.multiply(op, fixedWindow);
            filled += fixedWindow;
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

    /** A price between 0.01 and 20 with eight decimals: inside the band of {@link V3Rig#openFineTick}. */
    private static long price(final Random rnd) {
        return ONE / 100 + (long) (rnd.nextDouble() * 20 * ONE);
    }

    /** A quantity between 0.5 and 20 with eight decimals. */
    private static long qty(final Random rnd) {
        return ONE / 2 + (long) (rnd.nextDouble() * 20 * ONE);
    }
}
