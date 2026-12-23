// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.commands.CancelOrderCommand;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static com.openexchange.core.application.engine.order.OrderRig.BTC;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * A market whose breaker is tripped or whose gate (its own or GLOBAL) is closed sends nothing to the ME. Its stops and
 * iceberg refills wait: a refill goes out when the market reopens, a stop is judged again from the first trade after that,
 * at the quote of then.
 */
public class MarketHaltTest {

    private static final int MKT = 1;
    private static final int BUY = 0;
    private static final int SELL = 1;

    /** What closes a market. */
    private enum Closer { BREAKER, MARKET_GATE, GLOBAL_GATE }

    private final OrderRig r = OrderRig.open();
    private final FeedRig f = new FeedRig(r);
    private long version;
    private long corr = 100;

    public MarketHaltTest() {
        r.deposit(1, USD, 10_000 * ONE);
        r.deposit(2, BTC, 100 * ONE);
        tick(100, 101, 0);
    }

    private void set(final Closer c, final boolean closed) {
        if (c == Closer.BREAKER) {
            r.orders.applyCircuitBreaker(corr++, MKT, closed, r.now);
        } else {
            r.engine.applyOrderEntryGate(corr++, c == Closer.GLOBAL_GATE ? 0 : MKT, closed ? GateState.SUSPENDED : GateState.OPEN,
                    GateReason.ADMIN, r.now);
        }
    }

    /** The next tick of market 1 in whole units; {@code tradeId} 0 carries no trade. */
    private void tick(final long bid, final long ask, final long tradeId) {
        tick(r.orders, ++version, bid, ask, tradeId, r.now);
    }

    private static void tick(final OrderEngine oe, final long version, final long bid, final long ask, final long tradeId, final long now) {
        oe.applyMarketTick(MKT, version, bid * ONE, ask * ONE, tradeId == 0 ? 0L : bid * ONE, tradeId,
                com.openexchange.core.determinism.V3Genesis.GENESIS_ID, now);
    }

    private long create(final CreateOrderCommand c) {
        r.markNow();
        r.create(c);
        return r.lastAcceptedOrderId();
    }

    private long sellStop(final long stopPrice) {
        final CreateOrderCommand c = r.limit(2, MKT, SELL, 0L, ONE);
        c.orderType = OrderEngine.TYPE_STOP_LOSS;
        c.stopPrice = stopPrice * ONE;
        return create(c);
    }

    private long sellTrailing(final long delta) {
        final CreateOrderCommand c = r.limit(2, MKT, SELL, 0L, ONE);
        c.orderType = OrderEngine.TYPE_TRAILING_STOP;
        c.trailingDelta = delta * ONE;
        return create(c);
    }

    private CoreOrder order(final long id) {
        return r.orders.orders().get(id);
    }

    /** The orders whose CREATE went out since the mark, in dispatch order. */
    private List<Long> sent() {
        return sent(r.events());
    }

    private static List<Long> sent(final List<CoreEngineEvent> events) {
        final List<Long> out = new ArrayList<>();
        for (final CoreEngineEvent e : events) {
            if (e instanceof CoreEngineEvent.MeDispatch d && d.kind() == DispatchKind.CREATE) {
                out.add(d.omsOrderId());
            }
        }
        return out;
    }

    // ---------------------------------------------------------------- stops

    @Test
    public void stopsWaitForTheFirstTradeAfterTheReopeningWhateverClosedTheMarket() {
        long trade = 10;
        for (final Closer c : Closer.values()) {
            tick(100, 101, ++trade); // ends the wait of the round before
            final long stop = sellStop(95);
            final long trailing = sellTrailing(3);
            final CreateOrderCommand limit = r.limit(2, MKT, SELL, 94 * ONE, ONE);
            limit.orderType = OrderEngine.TYPE_STOP_LIMIT;
            limit.stopPrice = 96 * ONE;
            final long stopLimit = create(limit);
            final long reopened = r.orders.reopenedCount();

            r.markNow();
            set(c, true);
            tick(90, 91, 0);
            tick(92, 93, ++trade); // a trade inside the halt opens nothing
            assertEquals(c + ": nothing goes out of a closed market", List.of(), sent());
            assertEquals("the quote is kept", 92 * ONE, r.orders.market(MKT).bestBid);
            assertEquals("the trailing extreme stays where it was", 100 * ONE, order(trailing).trailingArmPrice);

            set(c, false);
            assertEquals(c + ": the reopening itself fires nothing", List.of(), sent());
            assertEquals("GLOBAL reopens every market", reopened + (c == Closer.GLOBAL_GATE ? OrderEngine.MARKETS : 1),
                    r.orders.reopenedCount());
            assertTrue(r.orders.market(MKT).stopsWait);
            tick(89, 90, 0);
            tick(88, 89, trade); // the last trade of the halt again
            assertEquals(c + ": a quote without a trade fires nothing", List.of(), sent());

            tick(80, 81, ++trade);
            assertEquals(c + ": the first trade fires what the quote crosses now", List.of(stop, trailing, stopLimit), sent());
            final CoreEngineEvent.MeDispatch d = r.first(CoreEngineEvent.MeDispatch.class);
            assertEquals("bounded from that quote: 80 less 5 %", 76 * ONE, d.price());
            assertFalse(r.orders.market(MKT).stopsWait);
        }
    }

    @Test
    public void twoReasonsNeedBothReleased() {
        for (final Closer[] pair : new Closer[][] {{Closer.BREAKER, Closer.MARKET_GATE}, {Closer.GLOBAL_GATE, Closer.BREAKER},
                {Closer.MARKET_GATE, Closer.GLOBAL_GATE}}) {
            final long before = r.orders.market(MKT).lastTradeId;
            tick(100, 101, before + 1);
            final long stop = sellStop(95);
            r.markNow();
            set(pair[0], true);
            set(pair[1], true);
            set(pair[0], false);
            assertFalse("still closed by " + pair[1], r.orders.working(MKT));
            assertFalse(r.orders.market(MKT).stopsWait);
            tick(90, 91, before + 2);
            assertEquals(List.of(), sent());
            assertFalse("no reopening yet", r.orders.market(MKT).stopsWait);
            set(pair[1], false);
            assertTrue("both released", r.orders.market(MKT).stopsWait);
            tick(90, 91, 0);
            assertEquals(List.of(), sent());
            tick(90, 91, before + 3);
            assertEquals(List.of(stop), sent());
        }
    }

    @Test
    public void closingAgainWhileStopsWaitKeepsThemWaitingForATradeAfterTheLastReopening() {
        tick(100, 101, 5);
        final long stop = sellStop(95);
        set(Closer.BREAKER, true);
        set(Closer.BREAKER, false);
        assertEquals(5L, r.orders.market(MKT).stopsWaitTradeId);
        r.markNow();
        set(Closer.MARKET_GATE, true);
        assertTrue("still waiting", r.orders.market(MKT).stopsWait);
        tick(90, 91, 6);
        set(Closer.MARKET_GATE, false);
        assertEquals("the new reopening's last trade", 6L, r.orders.market(MKT).stopsWaitTradeId);
        tick(89, 91, 6);
        assertEquals(List.of(), sent());
        tick(89, 91, 7);
        assertEquals(List.of(stop), sent());
    }

    @Test
    public void aStopCrossedOnlyInsideTheHaltDoesNotFire() {
        tick(100, 101, 1);
        final long stop = sellStop(95);
        final long trailing = sellTrailing(3);
        set(Closer.BREAKER, true);
        r.markNow();
        tick(60, 61, 2);
        tick(150, 151, 3); // neither the fall nor the rise is seen
        set(Closer.BREAKER, false);
        tick(100, 101, 4);
        tick(99, 100, 5);
        assertEquals(List.of(), sent());
        assertEquals("still armed", 7, order(stop).status);
        assertEquals("the extreme is the one from before the halt", 100 * ONE, order(trailing).trailingArmPrice);
        tick(97, 98, 0); // the wait is over: a quote is enough again
        assertEquals(List.of(trailing), sent());
    }

    /** A stop created while others wait, waits with them. */
    @Test
    public void aStopCreatedDuringTheWaitWaitsToo() {
        set(Closer.GLOBAL_GATE, true);
        set(Closer.GLOBAL_GATE, false);
        final long stop = sellStop(95);
        r.markNow();
        tick(94, 95, 0);
        assertEquals(List.of(), sent());
        tick(94, 95, 1);
        assertEquals(List.of(stop), sent());
    }

    @Test
    public void theFirstOpeningAfterAGenesisIsNoReopening() {
        final OrderRig fresh = new OrderRig();
        for (int m = 1; m <= OrderEngine.MARKETS; m++) {
            assertEquals(MarketRisk.NEVER_WORKED, fresh.orders.market(m).stopsWaitTradeId);
        }
        // a market closed by its breaker over the opening has its own first opening later
        fresh.orders.applyCircuitBreaker(1, 2, true, fresh.now);
        fresh.engine.applyOrderEntryGate(2, 0, GateState.OPEN, GateReason.ADMIN, fresh.now);
        assertEquals(0L, fresh.orders.market(1).stopsWaitTradeId);
        assertEquals(MarketRisk.NEVER_WORKED, fresh.orders.market(2).stopsWaitTradeId);
        fresh.orders.applyCircuitBreaker(3, 2, false, fresh.now);
        assertEquals("no reopening in either market", 0L, fresh.orders.reopenedCount());
        for (int m = 1; m <= OrderEngine.MARKETS; m++) {
            assertFalse(fresh.orders.market(m).stopsWait);
            assertEquals(0L, fresh.orders.market(m).stopsWaitTradeId);
        }
    }

    @Test
    public void aGlobalReopeningReopensEveryMarketAndAMarketsOwnOnlyThatOne() {
        r.engine.applyOrderEntryGate(corr++, 3, GateState.SUSPENDED, GateReason.ADMIN, r.now);
        r.engine.applyOrderEntryGate(corr++, 3, GateState.OPEN, GateReason.ADMIN, r.now);
        for (int m = 1; m <= OrderEngine.MARKETS; m++) {
            assertEquals("market " + m, m == 3, r.orders.market(m).stopsWait);
        }
        set(Closer.GLOBAL_GATE, true);
        r.orders.applyCircuitBreaker(corr++, 4, true, r.now);
        set(Closer.GLOBAL_GATE, false);
        for (int m = 1; m <= OrderEngine.MARKETS; m++) {
            assertEquals("market " + m + " (4 is held by its breaker)", m != 4, r.orders.market(m).stopsWait);
        }
    }

    @Test
    public void cancelsDepositsWithdrawalsAndExpiriesWorkInAHalt() {
        final long stop = sellStop(95);
        final CreateOrderCommand c = r.limit(2, MKT, SELL, 120 * ONE, ONE);
        final long resting = create(c);
        f.ack(resting, 2, 202);
        set(Closer.BREAKER, true);
        r.markNow();
        r.cancel(2, stop);
        assertNull(order(stop));
        r.cancel(2, resting);
        assertEquals("the cancel reaches the ME", 1L, r.events().stream()
                .filter(e -> e instanceof CoreEngineEvent.MeDispatch d && d.kind() == DispatchKind.CANCEL).count());
        r.deposit(1, USD, ONE);
        assertEquals(10_001 * ONE, r.engine.account(1).available(USD));
    }

    // ---------------------------------------------------------------- icebergs

    /**
     * User 1's BUY ICEBERG of 3 at 100, display 1, acked at leg 101; user 2's SELL of 5 at 100, acked at leg 202; the market
     * closes, and the trade the ME made before it uses the slice up. Returns the iceberg's id.
     */
    private long exhaustedInAHalt(final Closer c, final long expiresIn) {
        final CreateOrderCommand i = r.limit(1, MKT, BUY, 100 * ONE, 3 * ONE);
        i.orderType = OrderEngine.TYPE_ICEBERG;
        i.displayQty = ONE;
        if (expiresIn > 0) {
            i.timeInForce = OrderEngine.TIF_GTD;
            i.expiresAtUs = r.now + expiresIn;
        }
        final long ice = create(i);
        f.ack(ice, 1, 101);
        final long sell = create(r.limit(2, MKT, SELL, 100 * ONE, 5 * ONE));
        f.ack(sell, 2, 202);
        set(c, true);
        r.markNow();
        f.trade(1, sell, 202, 2, ice, 101, 1, 100 * ONE, ONE, false);
        assertEquals("the trade settles", 1L, r.count(CoreEngineEvent.Settled.class));
        assertEquals("no slice goes out", List.of(), sent());
        final CoreOrder o = order(ice);
        assertEquals(0L, o.sliceRemainingQty);
        assertEquals("the hidden quantity is whole", 2 * ONE, o.hiddenQty);
        assertEquals(0L, o.currentLegId);
        assertFalse(o.has(CoreOrder.F_DISPATCH_PENDING));
        assertEquals("the hold of the rest stays", 200 * ONE, r.engine.account(1).locked(USD));
        assertEquals(1, r.orders.waitingIcebergCount());
        return ice;
    }

    /** Nothing of the iceberg is left: 100 of the 10 000 were spent, the rest is available. */
    private void assertEnded(final long ice, final EventKind kind) {
        assertNull("ended in this apply", order(ice));
        OutcomeFeed.event(r, ice, kind);
        assertEquals("nothing for the ME to do", 0L, OutcomeFeed.trading(r));
        assertEquals("the hold is released", 0L, r.engine.account(1).locked(USD));
        assertEquals(9_900 * ONE, r.engine.account(1).available(USD));
        assertEquals(0, r.orders.waitingIcebergCount());
        f.assertLockedEqualsHolds(1);
        SyntheticSnapshotTest.restore(f.image());
    }

    @Test
    public void theReopeningSendsTheNextSlice() {
        for (final Closer c : Closer.values()) {
            final MarketHaltTest t = new MarketHaltTest();
            final long ice = t.exhaustedInAHalt(c, 0);
            t.r.markNow();
            t.set(c, false);
            assertEquals(c + ": the refill goes out in the reopening's own apply", List.of(ice), t.sent());
            final CoreOrder o = t.order(ice);
            assertEquals(ONE, o.sliceRemainingQty);
            assertEquals(ONE, o.hiddenQty);
            assertEquals(1, o.attempt);
            assertEquals("the used-up leg is the old one", 101L, o.oldLegId);
            assertTrue(o.has(CoreOrder.F_DISPATCH_PENDING));
            assertEquals("the hold did not move", 200 * ONE, t.r.engine.account(1).locked(USD));
            assertEquals(0, t.r.orders.waitingIcebergCount());
            t.f.assertLockedEqualsHolds(1);
        }
    }

    @Test
    public void aCancelEndsAWaitingIceberg() {
        final long ice = exhaustedInAHalt(Closer.BREAKER, 0);
        r.markNow();
        r.cancel(1, ice);
        assertEquals("the answer keeps its fill", ONE, r.first(CoreEngineEvent.OrderAck.class).filledQty());
        assertEquals(100 * ONE, r.first(CoreEngineEvent.OrderAck.class).cumQuoteQty());
        assertEquals("and nothing remains", 0L, r.first(CoreEngineEvent.OrderAck.class).remainingQty());
        assertEnded(ice, EventKind.CANCELLED);
        r.markNow();
        set(Closer.BREAKER, false);
        assertEquals("the reopening finds nothing", List.of(), sent());
    }

    @Test
    public void itsDeadlineEndsAWaitingIceberg() {
        final long ice = exhaustedInAHalt(Closer.GLOBAL_GATE, 5_000);
        r.advance(5_000);
        r.markNow();
        r.sweep();
        assertEnded(ice, EventKind.EXPIRED);
    }

    @Test
    public void aQuarantineExitEndsAWaitingIceberg() {
        final long ice = exhaustedInAHalt(Closer.MARKET_GATE, 0);
        r.orders.applyQuarantine(corr++, ice, r.now);
        assertEquals("a quarantined order gets no slice", 0, r.orders.waitingIcebergCount());
        r.markNow();
        set(Closer.MARKET_GATE, false);
        assertEquals(List.of(), sent());
        assertNotNull(order(ice));
        final CancelOrderCommand c = new CancelOrderCommand();
        c.reset();
        c.userId = 1;
        c.orderId = ice;
        c.requestIdHigh = 0xE1;
        c.requestIdLow = 1;
        r.markNow();
        assertEquals(OrderEngine.ExitResult.ENDED, r.orders.applyQuarantineExit(c, r.now).result());
        assertEnded(ice, EventKind.CANCELLED);
    }

    /** Four icebergs of market 2, 1, 2, 1 whose slices were used up while GLOBAL was closed; ascending ids. */
    private long[] fourWaitInTwoMarkets() {
        r.deposit(2, 2, 100 * ONE); // market 2's base
        final long[] ids = new long[4];
        final long[] sells = new long[4];
        for (int i = 0; i < 4; i++) {
            final int market = i % 2 == 0 ? 2 : 1;
            final CreateOrderCommand c = r.limit(1, market, BUY, 100 * ONE, 2 * ONE);
            c.orderType = OrderEngine.TYPE_ICEBERG;
            c.displayQty = ONE;
            ids[i] = create(c);
            OutcomeFeed.ack(r, ids[i], 1_000 + ids[i]);
            sells[i] = create(r.limit(2, market, SELL, 100 * ONE, ONE));
            OutcomeFeed.ack(r, sells[i], 1_000 + sells[i]);
        }
        set(Closer.GLOBAL_GATE, true);
        long trade = 0;
        for (final int i : new int[] {3, 0, 2, 1}) { // used up in another order than created
            OutcomeFeed.trade(r, ++trade, i % 2 == 0 ? 2 : 1, sells[i], 1_000 + sells[i], 2, ids[i], 1_000 + ids[i], 1, 100 * ONE, ONE, false);
        }
        assertEquals(4, r.orders.waitingIcebergCount());
        return ids;
    }

    @Test
    public void waitingIcebergsOfTwoMarketsAreRefilledInAscendingOrderId() {
        final long[] ids = fourWaitInTwoMarkets();
        r.markNow();
        set(Closer.GLOBAL_GATE, false);
        assertEquals(List.of(ids[0], ids[1], ids[2], ids[3]), sent());
    }

    @Test
    public void aReopeningRefillsOnlyTheMarketsItOpened() {
        final long[] ids = fourWaitInTwoMarkets();
        r.orders.applyCircuitBreaker(corr++, 2, true, r.now);
        r.markNow();
        set(Closer.GLOBAL_GATE, false);
        assertEquals("market 2 is still held by its breaker", List.of(ids[1], ids[3]), sent());
        assertEquals(2, r.orders.waitingIcebergCount());
        r.markNow();
        r.orders.applyCircuitBreaker(corr++, 2, false, r.now);
        assertEquals(List.of(ids[0], ids[2]), sent());
        assertEquals(0, r.orders.waitingIcebergCount());
    }

    // ---------------------------------------------------------------- snapshots

    @Test
    public void aSnapshotInsideTheHaltAndInsideTheWaitGivesTheSameResult() {
        final long ice = exhaustedInAHalt(Closer.BREAKER, 0);
        set(Closer.BREAKER, false);
        f.r.orders.applyOutcome(900, ice, 1L << 2, 1, ice, 0L, 0L, 0L, 0L, MKT, 0, 0, 102, 0, r.now, 0L, r.now);
        tick(100, 101, 2);
        final long stop = sellStop(95);
        final long trailing = sellTrailing(3);
        set(Closer.BREAKER, true);
        f.trade(2, 2, 202, 2, ice, 102, 1, 100 * ONE, ONE, false);
        tick(90, 91, 0);
        final byte[] inTheHalt = f.image();
        final CoreEngine halted = SyntheticSnapshotTest.restore(inTheHalt);
        assertArrayEquals(inTheHalt, SyntheticSnapshotTest.bytes(halted));
        assertEquals(1, halted.orders().waitingIcebergCount());

        final long v = version;
        r.markNow();
        r.orders.applyCircuitBreaker(77, MKT, false, r.now);
        final CoreEngine waiting = SyntheticSnapshotTest.restore(f.image());
        assertTrue(waiting.orders().market(MKT).stopsWait);
        afterTheReopening(r.orders, v, r.now);
        halted.orders().applyCircuitBreaker(77, MKT, false, r.now);
        afterTheReopening(halted.orders(), v, r.now);
        afterTheReopening(waiting.orders(), v, r.now);

        assertEquals("refill, then the stops at the first trade", List.of(ice, stop, trailing), sent());
        final List<String> expected = r.events().stream().map(CoreEngineEvent::render).toList();
        final List<String> fromTheHalt = ((RecordingCoreSink) halted.eventSink()).events().stream().map(CoreEngineEvent::render).toList();
        assertEquals("restored inside the halt", expected, fromTheHalt);
        assertEquals("restored inside the wait", List.of(stop, trailing), sent(((RecordingCoreSink) waiting.eventSink()).events()));
        assertArrayEquals(f.image(), SyntheticSnapshotTest.bytes(halted));
        assertArrayEquals(f.image(), SyntheticSnapshotTest.bytes(waiting));
    }

    private static void afterTheReopening(final OrderEngine oe, final long version, final long now) {
        tick(oe, version + 1, 90, 91, 0, now);
        tick(oe, version + 2, 89, 90, 3, now);
    }

    @Test
    public void anImageThatContradictsTheHaltRulesIsRefused() {
        final long ice = exhaustedInAHalt(Closer.BREAKER, 0);
        final MarketRisk m = r.orders.market(MKT);
        m.haltedBy = com.openexchange.core.domain.HaltedBy.NONE;
        MarketWorstPriceTest.assertBreach(f, "waits for its next slice");
        m.haltedBy = com.openexchange.core.domain.HaltedBy.OPERATOR;
        order(ice).currentLegId = 101;
        MarketWorstPriceTest.assertBreach(f, "waits for its next slice with leg 101");
        order(ice).currentLegId = 0;
        m.stopsWait = true;
        m.stopsWaitTradeId = m.lastTradeId + 1;
        MarketWorstPriceTest.assertBreach(f, "stopsWait true");
        m.stopsWaitTradeId = MarketRisk.NEVER_WORKED;
        MarketWorstPriceTest.assertBreach(f, "stopsWait true");
        m.stopsWait = false;
        m.stopsWaitTradeId = 7;
        MarketWorstPriceTest.assertBreach(f, "stopsWait false");
        m.stopsWaitTradeId = 0;
        r.orders.market(2).stopsWaitTradeId = MarketRisk.NEVER_WORKED;
        MarketWorstPriceTest.assertBreach(f, "market 2 works but says it never did");
        r.orders.market(2).stopsWaitTradeId = 0;
        SyntheticSnapshotTest.restore(f.image());
    }
}
