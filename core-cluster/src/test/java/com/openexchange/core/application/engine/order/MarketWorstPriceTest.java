// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.RiskConfigSetCommand;
import org.junit.Test;

import static com.openexchange.core.application.engine.order.FeedRig.LEG1;
import static com.openexchange.core.application.engine.order.FeedRig.LEG2;
import static com.openexchange.core.application.engine.order.FeedRig.MKT;
import static com.openexchange.core.application.engine.order.OrderRig.BTC;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * Every MARKET create carries the worst price it may trade at: the quote on the side it takes, {@code marketBuySlippageBps}
 * against the order, rounded back to the tick. It is stored, replayed as it was and binds the trades that come back.
 */
public class MarketWorstPriceTest {

    private static final int BUY = 0;
    private static final int SELL = 1;
    private static final long CENT = ONE / 100;
    /** The ME's reason for a market order that stopped at its worst price. */
    private static final int ME_PROTECTION_PRICE = 18;

    /** User 1 has 10 000 USD, user 2 has 100 BTC, market 1 quotes 100 / 101 and the default width is 500 bps. */
    private static FeedRig quoted() {
        final FeedRig f = FeedRig.open();
        f.r.deposit(1, USD, 10_000 * ONE);
        f.r.deposit(2, BTC, 100 * ONE);
        f.r.tick(MKT, 100 * ONE, 101 * ONE, 1);
        f.r.markNow();
        return f;
    }

    private static CoreEngineEvent.MeDispatch create(final FeedRig f, final CreateOrderCommand c) {
        f.r.markNow();
        f.r.create(c);
        return f.r.first(CoreEngineEvent.MeDispatch.class);
    }

    // ---------------------------------------------------------------- what goes out, and how the order ends

    @Test
    public void aSellGoesOutWithItsWorstPriceAndItsRemainderIsReleased() {
        final FeedRig f = quoted();
        f.r.create(f.r.limit(1, MKT, BUY, 100 * ONE, ONE)); // order 1: the only bid inside the worst price
        f.ack(1, 1, LEG1);
        final CoreEngineEvent.MeDispatch d = create(f, f.r.market(2, MKT, SELL, 3 * ONE, 0L));
        assertEquals("100 less 5 %", 95 * ONE, d.price());
        assertEquals("stored", 95 * ONE, f.r.orders.orders().get(2).protectionPrice);
        assertEquals("the client's order has no price", 0L, f.r.orders.orders().get(2).price);
        for (final CoreEngineEvent.OrderEvent e : f.orderEvents(2)) {
            assertEquals("nor do its events", 0L, e.price());
        }
        assertEquals("a sell holds its quantity", 3 * ONE, f.r.engine.account(2).locked(BTC));
        f.ack(2, 2, LEG2);
        f.trade(1, 2, LEG2, 2, 1, LEG1, 1, 100 * ONE, ONE, false);
        f.r.markNow();
        f.r.orders.applyTerminal(77, LEG2, 2, MKT, FeedRig.ME_CANCELLED, f.r.now, 2, 0L, f.r.now, ME_PROTECTION_PRICE);
        final CoreEngineEvent.OrderEvent end = OutcomeFeed.event(f.r, 2, EventKind.CANCELLED);
        assertEquals("the reason of the ME, verbatim", ME_PROTECTION_PRICE, end.meReason());
        assertEquals(ONE, end.filledQty());
        assertNull("ended", f.r.orders.orders().get(2));
        assertEquals("the hold of the remainder is released", 0L, f.r.engine.account(2).locked(BTC));
        assertEquals(99 * ONE, f.r.engine.account(2).available(BTC));
        f.assertLockedEqualsHolds(1);
        f.assertLockedEqualsHolds(2);
    }

    @Test
    public void aBuyGoesOutWithItsWorstPriceHoweverLargeItsBudget() {
        final FeedRig f = quoted();
        f.r.create(f.r.limit(2, MKT, SELL, 101 * ONE, ONE));
        f.ack(1, 2, LEG2);
        final CoreEngineEvent.MeDispatch d = create(f, f.r.market(1, MKT, BUY, 3 * ONE, 9_000 * ONE));
        assertEquals("101 plus 5 %", 10_605 * CENT, d.price());
        assertEquals("the budget is the client's", 9_000 * ONE, d.budget());
        f.ack(2, 1, LEG1);
        f.trade(1, 2, LEG1, 1, 1, LEG2, 2, 101 * ONE, ONE, true);
        f.r.orders.applyTerminal(77, LEG1, 1, MKT, FeedRig.ME_CANCELLED, f.r.now, 2, 0L, f.r.now, ME_PROTECTION_PRICE);
        assertNull("ended", f.r.orders.orders().get(2));
        assertEquals("the unspent budget is released", 0L, f.r.engine.account(1).locked(USD));
        assertEquals(9_899 * ONE, f.r.engine.account(1).available(USD));
        f.assertLockedEqualsHolds(1);
        f.assertLockedEqualsHolds(2);
    }

    @Test
    public void withoutAQuoteOnTheSideItTakesAMarketOrderIsRefusedAndHoldsNothing() {
        final long[][] quotes = {{0L, 0L}, {100 * ONE, 0L}, {0L, 101 * ONE}};
        for (final long[] q : quotes) {
            final FeedRig f = FeedRig.open();
            f.r.deposit(1, USD, 10_000 * ONE);
            f.r.deposit(2, BTC, 100 * ONE);
            if (q[0] + q[1] > 0) {
                f.r.tick(MKT, q[0], q[1], 1);
            }
            for (final CreateOrderCommand c : new CreateOrderCommand[] {f.r.market(1, MKT, BUY, ONE, 0L),
                    f.r.market(1, MKT, BUY, ONE, 500 * ONE), f.r.market(2, MKT, SELL, ONE, 0L)}) {
                f.r.markNow();
                f.r.create(c);
                if ((c.side == BUY ? q[1] : q[0]) > 0) {
                    assertEquals("the side it takes has a quote", 1L, f.r.count(CoreEngineEvent.OrderAck.class));
                    continue;
                }
                assertEquals("side " + c.side + " budget " + c.budget, CoreRejectReason.NO_REFERENCE_PRICE, f.r.reject().reason());
                assertEquals("nothing held", 0L, f.r.engine.account(c.userId).locked(c.side == BUY ? USD : BTC));
            }
        }
    }

    // ---------------------------------------------------------------- the arithmetic

    @Test
    public void theBuyBoundIsRoundedDownAndNeverAboveTheRange() {
        final long max = 1_000 * ONE;
        assertEquals("width 0 is the ask", 101 * ONE, OrderEngine.protectionBuy(101 * ONE, 0, CENT, max));
        assertEquals("width 10 000 is twice the ask", 202 * ONE, OrderEngine.protectionBuy(101 * ONE, 10_000, CENT, max));
        assertEquals("100.01 + 5 % = 105.0105", 10_501 * CENT, OrderEngine.protectionBuy(10_001 * CENT, 500, CENT, max));
        assertEquals("a tick wider than the width: the ask", 100 * ONE, OrderEngine.protectionBuy(100 * ONE, 50, ONE, max));
        assertEquals("clamped to the range", max, OrderEngine.protectionBuy(990 * ONE, 500, CENT, max));
        assertEquals("at the top of the range", max, OrderEngine.protectionBuy(max, 0, CENT, max));
        assertEquals("an overflow is the top of the range", max, OrderEngine.protectionBuy(Long.MAX_VALUE - 1, 500, CENT, max));
        assertEquals("the smallest price", 1L, OrderEngine.protectionBuy(1L, 0, 1L, max));
    }

    @Test
    public void theSellBoundIsRoundedUpAndNeverBelowTheRangeOrOneTick() {
        final long max = 1_000 * ONE;
        assertEquals("width 0 is the bid", 100 * ONE, OrderEngine.protectionSell(100 * ONE, 0, CENT, CENT, max));
        assertEquals("width 10 000: one tick, never 0", CENT, OrderEngine.protectionSell(100 * ONE, 10_000, CENT, 0L, max));
        assertEquals("99.99 - 5 % = 94.9905", 9_500 * CENT, OrderEngine.protectionSell(9_999 * CENT, 500, CENT, CENT, max));
        assertEquals("a tick wider than the width: the bid", 100 * ONE, OrderEngine.protectionSell(100 * ONE, 50, ONE, ONE, max));
        assertEquals("clamped to the range", 98 * ONE, OrderEngine.protectionSell(100 * ONE, 500, CENT, 98 * ONE, max));
        assertEquals("at the bottom of the range", 98 * ONE, OrderEngine.protectionSell(98 * ONE, 0, CENT, 98 * ONE, max));
        assertEquals("a round-up that overflows", max, OrderEngine.protectionSell(Long.MAX_VALUE, 0, 10L, CENT, max));
    }

    /** The width is the market's own recorded setting, for both sides. */
    @Test
    public void theWidthIsTheMarketsSetting() {
        final FeedRig f = quoted();
        final RiskConfigSetCommand rc = f.r.riskConfig(MKT, 1);
        rc.marketBuySlippageBps = 0;
        f.r.setRisk(rc);
        assertEquals(100 * ONE, create(f, f.r.market(2, MKT, SELL, ONE, 0L)).price());
        assertEquals(101 * ONE, create(f, f.r.market(1, MKT, BUY, ONE, 0L)).price());
        rc.configVersion = 2;
        rc.marketBuySlippageBps = 1_000;
        f.r.setRisk(rc);
        assertEquals(90 * ONE, create(f, f.r.market(2, MKT, SELL, ONE, 0L)).price());
        assertEquals(1_111 * ONE / 10, create(f, f.r.market(1, MKT, BUY, ONE, 0L)).price());
    }

    // ---------------------------------------------------------------- the replay

    @Test
    public void theReplayCarriesTheStoredPriceAfterTheQuoteMovedAndAcrossASnapshot() {
        final FeedRig f = quoted();
        final CreateOrderCommand stop = f.r.limit(2, MKT, SELL, 0L, ONE);
        stop.orderType = OrderEngine.TYPE_STOP_LOSS;
        stop.stopPrice = 99 * ONE;
        f.r.create(stop); // order 1
        final CoreEngineEvent.MeDispatch market = create(f, f.r.market(2, MKT, SELL, ONE, 0L)); // order 2
        f.r.markNow();
        f.r.tick(MKT, 98 * ONE, 101 * ONE, 2);
        final CoreEngineEvent.MeDispatch child = f.r.first(CoreEngineEvent.MeDispatch.class);
        assertEquals(1L, child.omsOrderId());
        assertEquals("a stop is bounded from the quote that fires it: 98 less 5 %", 9_310 * CENT, child.price());
        f.r.tick(MKT, 40 * ONE, 41 * ONE, 3); // far below both
        f.r.markNow();
        f.r.orders.applyRequestPendingDispatch(9L, 0L, 16);
        final CoreEngine back = SyntheticSnapshotTest.restore(f.image());
        back.orders().applyRequestPendingDispatch(9L, 0L, 16);
        assertReplies(f.r.sink.events().subList(f.r.sink.events().size() - f.r.events().size(), f.r.sink.events().size()), market, child);
        assertReplies(((RecordingCoreSink) back.eventSink()).events(), market, child);
    }

    private static void assertReplies(final java.util.List<CoreEngineEvent> events, final CoreEngineEvent.MeDispatch... sent) {
        final java.util.List<String> replies = events.stream().filter(CoreEngineEvent.MeDispatchReply.class::isInstance)
                .map(CoreEngineEvent::render).toList();
        final java.util.List<String> want = java.util.Arrays.stream(sent)
                .map(d -> d.render().replace("MEDISPATCH", "DISPATCHREPLY")).toList();
        assertEquals("the replies are the dispatches", want, replies);
    }

    // ---------------------------------------------------------------- the binding of the trade that comes back

    @Test
    public void aTradeOneTickBeyondTheWorstPriceIsRefusedAndOneAtItSettles() {
        final FeedRig sell = quoted();
        sell.r.create(sell.r.limit(1, MKT, BUY, 90 * ONE, ONE));
        sell.ack(1, 1, LEG1);
        sell.r.create(sell.r.limit(1, MKT, BUY, 95 * ONE, ONE));
        sell.ack(2, 1, 111L);
        sell.r.create(sell.r.market(2, MKT, SELL, 2 * ONE, 0L)); // worst price 95
        sell.ack(3, 2, LEG2);
        refused(sell, 81L, () -> sell.trade(1, 3, LEG2, 2, 1, LEG1, 1, 95 * ONE - CENT, ONE, false));
        settled(sell, () -> sell.trade(1, 3, LEG2, 2, 2, 111L, 1, 95 * ONE, ONE, false));

        final FeedRig buy = quoted();
        buy.r.create(buy.r.limit(2, MKT, SELL, 101 * ONE, 2 * ONE));
        buy.ack(1, 2, LEG2);
        buy.r.create(buy.r.market(1, MKT, BUY, 2 * ONE, 1_000 * ONE)); // worst price 106.05
        buy.ack(2, 1, LEG1);
        refused(buy, 82L, () -> buy.trade(1, 1, LEG2, 2, 2, LEG1, 1, 10_606 * CENT, ONE, false));
        settled(buy, () -> buy.trade(1, 2, LEG1, 1, 1, LEG2, 2, 10_605 * CENT, ONE, true));
    }

    private static void refused(final FeedRig f, final long detail, final Runnable trade) {
        final byte[] before = f.image();
        f.r.markNow();
        trade.run();
        assertEquals("row and side", detail, f.r.only(CoreEngineEvent.SettleRejected.class).detail());
        org.junit.Assert.assertArrayEquals("nothing moved", before, f.image());
    }

    private static void settled(final FeedRig f, final Runnable trade) {
        f.r.markNow();
        trade.run();
        assertEquals("settled, got " + f.r.events(), 1L, f.r.count(CoreEngineEvent.Settled.class));
    }

    // ---------------------------------------------------------------- the size limits of a sell without a price

    @Test
    public void aMarketSellIsValuedAtTheBidForBothNotionalLimits() {
        final FeedRig f = quoted();
        final RiskConfigSetCommand rc = f.r.riskConfig(MKT, 1);
        rc.minNotional = 50 * ONE;
        rc.maxNotional = 200 * ONE;
        f.r.setRisk(rc);
        create(f, f.r.market(2, MKT, SELL, ONE / 2, 0L)); // exactly the minimum, without the width
        create(f, f.r.market(2, MKT, SELL, 2 * ONE, 0L)); // exactly the maximum
        f.r.markNow();
        f.r.create(f.r.market(2, MKT, SELL, 49 * CENT, 0L));
        assertEquals(CoreRejectReason.NOTIONAL_TOO_SMALL, f.r.reject().reason());
        assertEquals("0.49 x 100", 49 * ONE, f.r.reject().detail());
        f.r.markNow();
        f.r.create(f.r.market(2, MKT, SELL, 201 * CENT, 0L));
        assertEquals(CoreRejectReason.NOTIONAL_TOO_LARGE, f.r.reject().reason());
        assertEquals("the holds are quantities", 250 * CENT, f.r.engine.account(2).locked(BTC));
    }

    // ---------------------------------------------------------------- the restore checks

    @Test
    public void anImageWhoseWorstPriceDoesNotFitItsOrderIsRefused() {
        final FeedRig f = quoted();
        f.r.create(f.r.market(2, MKT, SELL, ONE, 0L)); // order 1
        f.r.create(f.r.limit(2, MKT, SELL, 100 * ONE, ONE)); // order 2
        SyntheticSnapshotTest.restore(f.image());
        f.r.orders.orders().get(1).protectionPrice = 0L;
        assertBreach(f, "worst price 0");
        f.r.orders.orders().get(1).protectionPrice = -5L;
        assertBreach(f, "worst price -5");
        f.r.orders.orders().get(1).protectionPrice = 95 * ONE;
        f.r.orders.orders().get(2).protectionPrice = 1L;
        assertBreach(f, "worst price 1");
    }

    static void assertBreach(final FeedRig f, final String text) {
        final byte[] image = f.image();
        final RuntimeException e = assertThrows(RuntimeException.class, () -> SyntheticSnapshotTest.restore(image));
        assertTrue(e.getMessage(), e.getMessage().contains(text));
    }
}
