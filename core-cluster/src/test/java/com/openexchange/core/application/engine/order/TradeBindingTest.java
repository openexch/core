// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.OrderStatus;
import org.junit.Test;

import java.util.List;

import static com.openexchange.core.application.engine.order.FeedRig.LEG1;
import static com.openexchange.core.application.engine.order.FeedRig.LEG2;
import static com.openexchange.core.application.engine.order.FeedRig.LEG3;
import static com.openexchange.core.application.engine.order.FeedRig.MKT;
import static com.openexchange.core.application.engine.order.OrderRig.BTC;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * A trade is bound to its two orders before anything moves: every row of the binding (B1 the order exists, B2 the user,
 * B3 the market, B4 the side, B5 two different orders, B6 an accepted leg, B7 the quantity the leg can fill, B8 the limit,
 * B9 the hold, B10 a non-zero notional), for the taker and the maker, refuses the trade with exactly one SettleRejected
 * (reason {@link OrderEngine#TRADE_NOT_BOUND}, detail {@code row * 10 + side}, 1 = taker, 2 = maker) and leaves the
 * snapshot image byte for byte as it was. The in-contract trades next to each row still settle as before.
 */
public class TradeBindingTest {

    private static final int ETH = 2;
    private static final int ETH_MKT = 2;
    private static final int BUY = 0;
    private static final int SELL = 1;

    // ---------------------------------------------------------------- fixtures

    /** User 1 BUY 100 x 5 (order 1, LEG1), user 2 SELL 100 x 5 (order 2, LEG2). Order 2 is the taker of {@link #hit}. */
    private static FeedRig book() {
        return FeedRig.pair(1_000 * ONE, 10 * ONE, 100 * ONE, 5 * ONE, 100 * ONE, 5 * ONE);
    }

    /** The seller (order 2) takes from the buyer (order 1): the in-contract trade the rows below bend one field of. */
    private static void hit(final FeedRig f, final long px, final long qty) {
        f.trade(1, 2, LEG2, 2, 1, LEG1, 1, px, qty, false);
    }

    /** Create a LIMIT and learn its leg; returns the orderId. */
    private static long rest(final FeedRig f, final long user, final int market, final int side, final long px, final long qty,
                             final long leg) {
        f.r.create(f.r.limit(user, market, side, px, qty));
        final long id = f.r.engine.getNextOrderId() - 1;
        f.ack(id, user, leg);
        return id;
    }

    /** Run {@code trade} on {@code f} and assert it was refused unbound with {@code detail}, nothing else happened. */
    private static void assertRefused(final String what, final FeedRig f, final long detail, final Runnable trade) {
        final OrderRig r = f.r;
        final byte[] before = f.image();
        final long row = detail / 10;
        final long counted = r.orders.tradeUnboundCount((int) row);
        final long applied = r.engine.getLastAppliedTradeId();
        r.markNow();
        trade.run();
        assertEquals(what + ": one event, got " + r.events(), 1, r.events().size());
        final CoreEngineEvent.SettleRejected rej = r.first(CoreEngineEvent.SettleRejected.class);
        assertEquals(what + ": reason", OrderEngine.TRADE_NOT_BOUND, rej.reason());
        assertEquals(what + ": detail", detail, rej.detail());
        assertArrayEquals(what + ": the state image is unchanged", before, f.image());
        assertEquals(what + ": the trade is not applied", applied, r.engine.getLastAppliedTradeId());
        assertEquals(what + ": counted on row B" + row, counted + 1, r.orders.tradeUnboundCount((int) row));
    }

    // ---------------------------------------------------------------- T1: every row, taker and maker

    @Test
    public void b1_anOrderTheCoreDoesNotHoldIsRefused() {
        final FeedRig f = book();
        assertRefused("B1 taker", f, 11, () -> f.trade(1, 99, LEG2, 2, 1, LEG1, 1, 100 * ONE, ONE, false));
        assertRefused("B1 maker", f, 12, () -> f.trade(1, 2, LEG2, 2, 99, LEG1, 1, 100 * ONE, ONE, false));
    }

    @Test
    public void b2_aUserThatIsNotTheOrdersIsRefused() {
        final FeedRig f = book();
        f.r.deposit(3, USD, 1_000 * ONE);
        assertRefused("B2 taker", f, 21, () -> f.trade(1, 2, LEG2, 3, 1, LEG1, 1, 100 * ONE, ONE, false));
        assertRefused("B2 maker", f, 22, () -> f.trade(1, 2, LEG2, 2, 1, LEG1, 3, 100 * ONE, ONE, false));
    }

    @Test
    public void b3_anOrderOfAnotherMarketIsRefused() {
        final FeedRig f = book();
        f.r.deposit(2, ETH, 10 * ONE);
        final long ethSell = rest(f, 2, ETH_MKT, SELL, 100 * ONE, ONE, LEG3);
        final long ethBuy = rest(f, 1, ETH_MKT, BUY, 100 * ONE, ONE, 404L);
        assertRefused("B3 taker", f, 31, () -> f.trade(1, ethSell, LEG3, 2, 1, LEG1, 1, 100 * ONE, ONE, false));
        assertRefused("B3 maker", f, 32, () -> f.trade(1, 2, LEG2, 2, ethBuy, 404L, 1, 100 * ONE, ONE, false));
    }

    @Test
    public void b4_anOrderOnTheWrongSideIsRefused() {
        final FeedRig f = book();
        f.r.deposit(3, BTC, 10 * ONE);
        final long otherSell = rest(f, 3, MKT, SELL, 100 * ONE, ONE, LEG3);
        // the taker (a SELL) named as the buying side
        assertRefused("B4 taker", f, 41, () -> f.trade(1, 2, LEG2, 2, otherSell, LEG3, 3, 100 * ONE, ONE, true));
        // the taker is the SELL it says, the maker is a SELL too
        assertRefused("B4 maker", f, 42, () -> f.trade(1, 2, LEG2, 2, otherSell, LEG3, 3, 100 * ONE, ONE, false));
    }

    @Test
    public void b5_oneOrderOnBothSidesIsRefused() {
        final FeedRig f = book();
        assertRefused("B5", f, 50, () -> f.trade(1, 2, LEG2, 2, 2, LEG2, 2, 100 * ONE, ONE, false));
    }

    @Test
    public void b6_aLegTheOrderDoesNotHaveIsRefused() {
        final FeedRig f = book();
        assertRefused("B6 taker", f, 61, () -> f.trade(1, 2, 999L, 2, 1, LEG1, 1, 100 * ONE, ONE, false));
        assertRefused("B6 maker", f, 62, () -> f.trade(1, 2, LEG2, 2, 1, 999L, 1, 100 * ONE, ONE, false));
        assertRefused("B6 leg 0", f, 62, () -> f.trade(1, 2, LEG2, 2, 1, 0L, 1, 100 * ONE, ONE, false));
    }

    @Test
    public void b7_moreThanTheLegCanFillIsRefused() {
        final FeedRig t = FeedRig.pair(1_000 * ONE, 10 * ONE, 100 * ONE, 5 * ONE, 100 * ONE, 2 * ONE);
        assertRefused("B7 taker", t, 71, () -> hit(t, 100 * ONE, 3 * ONE));
        final FeedRig m = FeedRig.pair(1_000 * ONE, 10 * ONE, 100 * ONE, 2 * ONE, 100 * ONE, 5 * ONE);
        assertRefused("B7 maker", m, 72, () -> hit(m, 100 * ONE, 3 * ONE));
    }

    @Test
    public void b8_aPriceOutsideTheLimitIsRefused() {
        final FeedRig f = book();
        assertRefused("B8 taker: a SELL at 100 filled at 99", f, 81, () -> hit(f, 99 * ONE, ONE));
        assertRefused("B8 maker: a BUY at 100 filled at 101", f, 82, () -> hit(f, 101 * ONE, ONE));
    }

    @Test
    public void b9_aHoldThatDoesNotCoverTheDebitIsRefused() {
        final FeedRig f = book();
        f.r.deposit(3, USD, 1_000 * ONE);
        f.r.tick(MKT, 99 * ONE, 100 * ONE, 1);
        f.r.create(f.r.market(3, MKT, BUY, ONE, 50 * ONE)); // MARKET BUY 1 with a 50 USD budget, worst price 105 (B8 holds)
        final long mkt = f.r.engine.getNextOrderId() - 1;
        assertTrue("precondition: the MARKET BUY is live", f.r.orders.orders().get(mkt) != null);
        f.ack(mkt, 3, LEG3);
        assertEquals("precondition: the hold is the budget", 50 * ONE, f.r.engine.account(3).holdRemaining(mkt));
        assertRefused("B9 taker: 100 x 1 against a 50 budget", f, 91,
                () -> f.trade(1, mkt, LEG3, 3, 2, LEG2, 2, 100 * ONE, ONE, true));
        assertRefused("B9 maker", f, 92, () -> f.trade(1, 2, LEG2, 2, mkt, LEG3, 3, 100 * ONE, ONE, false));
    }

    @Test
    public void b9_aSellWhoseHoldDoesNotCoverTheQuantityIsRefused() {
        // A sell's hold is its remaining base; take 4 of the seller's 5 out of the hold (a breach no command reaches) so
        // the remaining quantity is still 5 (B7 holds) and only the hold row can refuse
        final FeedRig f = book();
        assertEquals(4 * ONE, f.r.engine.account(2).release(2, 4 * ONE));
        assertRefused("B9 taker: a SELL of 2 against a 1 BTC hold", f, 91, () -> hit(f, 100 * ONE, 2 * ONE));
        assertRefused("B9 maker", f, 92, () -> f.trade(1, 1, LEG1, 1, 2, LEG2, 2, 100 * ONE, 2 * ONE, true));
    }

    @Test
    public void aRefusedTradeWithALaterTimestampMovesOnlyTheLogTime() {
        // The one field a refusal moves: lastLogTime (the judging step observes the entry's timestamp before it judges).
        // Everything else in the image is byte for byte the same.
        final FeedRig f = book();
        final byte[] before = f.image();
        final long t0 = f.r.engine.getLastLogTime();
        f.r.now += 5_000;
        f.r.markNow();
        hit(f, 100 * ONE, 6 * ONE); // B7 taker: 6 against a remaining 5
        assertEquals(71L, f.r.first(CoreEngineEvent.SettleRejected.class).detail());
        assertEquals("the log time moved to the entry's timestamp", f.r.now, f.r.engine.getLastLogTime());
        assertTrue("the log time moved forward", f.r.engine.getLastLogTime() > t0);
        final byte[] after = f.image();
        assertEquals(before.length, after.length);
        final int at = 32; // [layoutTag, lastAppliedTradeId, consumePosition, journalSeq, lastLogTime, ...]
        assertEquals(f.r.now, java.nio.ByteBuffer.wrap(after, at, 8).order(java.nio.ByteOrder.LITTLE_ENDIAN).getLong());
        for (int i = 0; i < before.length; i++) {
            if (i < at || i >= at + 8) {
                assertEquals("byte " + i + " outside lastLogTime", before[i], after[i]);
            }
        }
    }

    @Test
    public void b10_aTradeWhoseNotionalFloorsToZeroIsRefused() {
        final FeedRig f = FeedRig.pair(1_000 * ONE, 10 * ONE, 100 * ONE, 5 * ONE, V3Genesis.TICK, 5 * ONE); // a SELL at 0.005
        assertRefused("B10: 0.005 x 1e-8 is no money", f, 100, () -> hit(f, V3Genesis.TICK, 1L));
        assertRefused("B10: 0.005 x 199e-8 is still no money", f, 100, () -> hit(f, V3Genesis.TICK, 199L));
        f.r.markNow();
        hit(f, V3Genesis.TICK, 200L); // the first quantity that is worth one raw unit
        assertEquals("one raw unit settles: " + f.r.events(), 1, f.r.count(CoreEngineEvent.Settled.class));
    }

    // ---------------------------------------------------------------- T2: the three accepted legs keep their events

    @Test
    public void theCurrentLegTheImplicitAckAndTheNewLegOfAReplaceStillSettle() {
        // the current leg: FILL on both
        final FeedRig c = book();
        c.r.markNow();
        hit(c, 100 * ONE, ONE);
        assertEquals(1, c.r.count(CoreEngineEvent.Settled.class));
        assertEquals(EventKind.FILL, c.orderEvents(1).get(0).kind());
        assertEquals(EventKind.FILL, c.orderEvents(2).get(0).kind());

        // the implicit ack: a trade on a create whose outcome has not arrived learns the leg, ACK_NEW then FILL
        final FeedRig i = FeedRig.open();
        i.r.deposit(1, USD, 1_000 * ONE);
        i.r.deposit(2, BTC, 10 * ONE);
        i.r.create(i.r.limit(1, MKT, BUY, 100 * ONE, 2 * ONE));
        i.r.create(i.r.limit(2, MKT, SELL, 100 * ONE, 2 * ONE));
        i.ack(2, 2, LEG2);
        i.r.markNow();
        hit(i, 100 * ONE, ONE);
        final List<CoreEngineEvent.OrderEvent> ev = i.orderEvents(1);
        assertEquals("ACK_NEW then FILL, got " + ev, 2, ev.size());
        assertEquals(EventKind.ACK_NEW, ev.get(0).kind());
        assertEquals(EventKind.FILL, ev.get(1).kind());
        assertEquals("the leg is learned", LEG1, i.r.orders.orders().get(1).currentLegId);
    }

    // ---------------------------------------------------------------- T3: in-contract fills the hold bounds

    @Test
    public void aBuyFilledBelowItsLimitReleasesTheResidual() {
        final FeedRig f = FeedRig.pair(1_000 * ONE, 10 * ONE, 100 * ONE, ONE, 90 * ONE, ONE);
        f.r.markNow();
        hit(f, 90 * ONE, ONE);
        assertEquals(1, f.r.count(CoreEngineEvent.Settled.class));
        assertNull("filled to zero", f.r.orders.orders().get(1));
        assertEquals("nothing locked", 0L, f.r.engine.account(1).locked(USD));
        assertEquals("paid 90, the 10 above it released", 910 * ONE, f.r.engine.account(1).available(USD));
        assertEquals(ONE, f.r.engine.account(1).available(BTC));
    }

    @Test
    public void aMarketBuyWithinItsBudgetSettlesAndReleasesTheRest() {
        final FeedRig f = FeedRig.open();
        f.r.deposit(1, USD, 1_000 * ONE);
        f.r.deposit(2, BTC, 10 * ONE);
        f.r.create(f.r.limit(2, MKT, SELL, 100 * ONE, ONE));
        f.ack(1, 2, LEG2);
        f.r.tick(MKT, 99 * ONE, 100 * ONE, 1);
        f.r.create(f.r.market(1, MKT, BUY, ONE, 150 * ONE));
        f.ack(2, 1, LEG1);
        f.r.markNow();
        f.trade(1, 2, LEG1, 1, 1, LEG2, 2, 100 * ONE, ONE, true);
        assertEquals("settled, got " + f.r.events(), 1, f.r.count(CoreEngineEvent.Settled.class));
        assertEquals(OrderStatus.FILLED, f.orderEvents(2).get(f.orderEvents(2).size() - 1).status());
        assertEquals("nothing locked", 0L, f.r.engine.account(1).locked(USD));
        assertEquals("paid 100 of the 150 budget", 900 * ONE, f.r.engine.account(1).available(USD));
    }

    // ---------------------------------------------------------------- T4: a trade cannot take a third party's money

    @Test
    public void aVictimWithNoOrderKeepsEveryBalance() {
        final FeedRig f = book();
        f.r.deposit(3, USD, 1_000 * ONE);
        f.r.deposit(3, BTC, 10 * ONE);
        // names an order the core does not hold, the victim as its user
        assertRefused("victim named on a missing maker", f, 12, () -> f.trade(1, 2, LEG2, 2, 77, 777L, 3, 100 * ONE, ONE, false));
        // names the buyer's real order with the victim as its user
        assertRefused("victim named on another user's order", f, 22, () -> f.trade(1, 2, LEG2, 2, 1, LEG1, 3, 100 * ONE, ONE, false));
        assertEquals(1_000 * ONE, f.r.engine.account(3).available(USD));
        assertEquals(10 * ONE, f.r.engine.account(3).available(BTC));
        assertEquals(0L, f.r.engine.account(3).locked(USD));
    }

    @Test
    public void aVictimsRealOrderOnTheWrongSideKeepsEveryBalance() {
        final FeedRig f = book();
        f.r.deposit(3, USD, 1_000 * ONE);
        f.r.deposit(3, BTC, 10 * ONE);
        final long victimBuy = rest(f, 3, MKT, BUY, 100 * ONE, ONE, LEG3);
        // a taker BUY (order 1) against the victim's BUY named as the selling maker: the victim would pay BTC it never offered
        assertRefused("the victim's BUY named as the seller", f, 42,
                () -> f.trade(1, 1, LEG1, 1, victimBuy, LEG3, 3, 100 * ONE, ONE, true));
        assertEquals(900 * ONE, f.r.engine.account(3).available(USD));
        assertEquals(100 * ONE, f.r.engine.account(3).locked(USD));
        assertEquals(10 * ONE, f.r.engine.account(3).available(BTC));
        assertEquals(0L, f.r.engine.account(3).locked(BTC));
    }

    @Test
    public void aRefusedTradeCreatesNoAccount() {
        final FeedRig f = book();
        assertNull("precondition: user 9 has no account", f.r.engine.account(9));
        assertRefused("unknown user on a real order", f, 22, () -> f.trade(1, 2, LEG2, 2, 1, LEG1, 9, 100 * ONE, ONE, false));
        assertNull("no account for the refused trade's user", f.r.engine.account(9));
    }
}
