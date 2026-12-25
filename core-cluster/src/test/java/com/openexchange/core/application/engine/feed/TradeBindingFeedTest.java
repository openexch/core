// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.feed;

import com.openexchange.core.application.engine.order.OrderEngine;
import com.openexchange.core.application.engine.order.ReleaseTestSupport;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.FeedHaltReason;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import org.agrona.ExpandableArrayBuffer;
import org.junit.Test;

import java.util.List;

import static com.openexchange.core.application.engine.feed.V3Rig.BTC;
import static com.openexchange.core.application.engine.feed.V3Rig.EPOCH;
import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static com.openexchange.core.application.engine.feed.V3Rig.USD;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The refusal path of a trade that is not bound to its orders, through the feed: the entry latches SETTLE_REFUSED on
 * its own journalSeq, the GLOBAL gate holds BRIDGE_HALT, a 62 batch stops at the unbound entry, a redelivery of the
 * latched entry changes nothing, and the exit is a FeedLatchClear for that entry followed by the operator's gate open.
 */
public class TradeBindingFeedTest {

    /** The twoParty book: buyer order 1 (leg 101) and seller order 2 (leg 202), 2 BTC each at 100; cursor 3. */
    private static V3Rig book() {
        return AutoReopenScenarios.book();
    }

    private static byte[] image(final V3Rig r) {
        final ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
        final int len = com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec.serialize(r.engine, buf, 0);
        final byte[] out = new byte[len];
        buf.getBytes(0, out);
        return out;
    }

    private static void assertUnbound(final V3Rig r, final long detail) {
        final CoreEngineEvent.SettleRejected rej = r.first(CoreEngineEvent.SettleRejected.class);
        assertEquals(OrderEngine.TRADE_NOT_BOUND, rej.reason());
        assertEquals(detail, rej.detail());
    }

    @Test
    public void anUnboundTradeLatchesSettleRefusedOnItsEntryAndHaltsTheGate() {
        final V3Rig r = book();
        final long buyerUsd = r.total(1, USD), sellerBtc = r.total(2, BTC);
        r.mark();
        // the seller names leg 201 of its own order, older than its leg 202: B6 taker (a newer one proves an older core)
        assertFalse(r.tradeAt(4, EPOCH, r.egress + 1, 1, 2, 201L, 2, 1, 101L, 1, 100 * ONE, ONE, false));
        assertUnbound(r, 61);
        r.assertLatch("unbound", FeedHaltReason.SETTLE_REFUSED, 4, 4, 4, 1L);
        r.assertGloballyHalted("unbound");
        assertEquals("nothing settled", 0, r.count(CoreEngineEvent.Settled.class));
        assertEquals(buyerUsd, r.total(1, USD));
        assertEquals(sellerBtc, r.total(2, BTC));
        assertEquals(0L, r.engine.getLastAppliedTradeId());
    }

    @Test
    public void aBatchStopsAtItsUnboundEntry() {
        final V3Rig r = book();
        r.mark();
        // [applies, applies, more than either order has left (B7 taker), never looked at]
        r.dispatchTrusted(r.tradeBatch(List.of(
                new V3Rig.BatchEntry(4, EPOCH, 10, 1, 0, ONE / 2),
                new V3Rig.BatchEntry(5, EPOCH, 11, 2, 0, ONE / 2),
                new V3Rig.BatchEntry(6, EPOCH, 12, 3, 0, 2 * ONE),
                new V3Rig.BatchEntry(7, EPOCH, 13, 4, 0, ONE / 4))));
        assertEquals("entries 1 and 2 applied", 2, r.count(CoreEngineEvent.Settled.class));
        assertEquals(2L, r.engine.getLastAppliedTradeId());
        assertEquals("the cursor stops before the unbound entry", 5L, r.cursor());
        assertEquals("one refusal (the batch stopped)", 1, r.count(CoreEngineEvent.SettleRejected.class));
        assertUnbound(r, 71);
        r.assertLatch("batch", FeedHaltReason.SETTLE_REFUSED, 6, 6, 6, 3L);
        assertEquals("each order has 1 BTC left", ONE, r.order(1).remainingQty);
        assertEquals(ONE, r.order(2).remainingQty);
    }

    @Test
    public void aRedeliveryChangesNothingAndClearThenOpenLetsTheNextEntryApply() {
        final V3Rig r = book();
        assertFalse(r.tradeAt(4, EPOCH, 10, 1, 2, 202L, 2, 1, 101L, 1, 100 * ONE, 3 * ONE, false)); // B7 taker
        r.assertLatch("first delivery", FeedHaltReason.SETTLE_REFUSED, 4, 4, 4, 1L);
        final byte[] latched = image(r);
        r.mark();
        assertFalse("the redelivery is refused", r.tradeAt(4, EPOCH, 10, 1, 2, 202L, 2, 1, 101L, 1, 100 * ONE, 3 * ONE, false));
        assertEquals("nothing settled", 0, r.count(CoreEngineEvent.Settled.class));
        r.assertLatch("redelivery merges", FeedHaltReason.SETTLE_REFUSED, 4, 4, 4, 1L);
        assertArrayEquals("the redelivery changes no state", latched, image(r));

        r.mark();
        r.clear(FeedHaltReason.SETTLE_REFUSED, 4);
        r.assertNotLatched("cleared");
        assertEquals("the skip consumes the refused tradeId", 1L, r.engine.getLastAppliedTradeId());
        assertEquals("the operator opens the gate", AdminResult.ACCEPTED,
                AutoReopenScenarios.admin(r, GateState.OPEN, GateReason.BRIDGE_HALT).result());
        assertEquals(GateState.OPEN, AutoReopenScenarios.state(r));
        r.mark();
        assertTrue("the next entry applies", r.tradeAt(5, EPOCH, 11, 2, 2, 202L, 2, 1, 101L, 1, 100 * ONE, ONE, false));
        assertEquals(1, r.count(CoreEngineEvent.Settled.class));
        assertEquals(ONE, r.order(1).remainingQty);
    }

    @Test
    public void aSnapshotTakenWhileLatchedRestoresTheSameState() {
        final V3Rig r = book();
        assertFalse(r.tradeAt(4, EPOCH, 10, 1, 2, 202L, 2, 1, 101L, 1, 101 * ONE, ONE, false)); // B8 maker: above the BUY's 100
        assertUnbound(r, 82);
        final V3Rig f = r.fork();
        assertArrayEquals("the restored image is the latched image", image(r), image(f));
        assertEquals(FeedHaltReason.SETTLE_REFUSED, f.feed().latchReason());
        assertEquals(4L, f.feed().latchSkipSeq());
        // both leave the latch the same way and apply the same next entry
        for (final V3Rig x : new V3Rig[] {r, f}) {
            x.clear(FeedHaltReason.SETTLE_REFUSED, 4);
            assertTrue(x.tradeAt(5, EPOCH, 11, 2, 2, 202L, 2, 1, 101L, 1, 100 * ONE, ONE, false));
        }
        assertArrayEquals("the same state after the same exit", image(r), image(f));
    }

    @Test
    public void aTradeOnALegTheMeStillRestsForAnEndedOrderMovesNoMoney() {
        // The ME answered INVALID to the create, the core ended the order and released its hold; the leg it rested anyway
        // then trades. The trade names an order the core does not hold: refused, the user's balance stays available.
        final V3Rig r = book();
        r.deposit(3, USD, 500 * ONE);
        final long h = r.create(r.limit(3, 0, 100 * ONE, ONE));
        assertTrue(r.outcome(h, 0, V3Rig.KIND_CREATE, ReleaseTestSupport.INVALID, 0L, 0, false));
        assertNull("precondition: the core ended the order", r.order(h));
        assertEquals("precondition: the hold is released", 500 * ONE, r.engine.account(3).available(USD));
        r.mark();
        assertFalse(r.trade(1, 2, 202L, 2, h, 909L, 3, 100 * ONE, ONE, false));
        assertUnbound(r, 12);
        assertEquals(FeedHaltReason.SETTLE_REFUSED, r.feed().latchReason());
        assertEquals("the user's balance is not drawn", 500 * ONE, r.engine.account(3).available(USD));
        assertEquals(0L, r.engine.account(3).available(BTC));
    }

    @Test
    public void aTerminalJournaledBeforeTheLegsLastTradeIsRefusedAndLatches() {
        // Out of contract: the ME journals the taker leg's FILLED terminal while one more trade of that leg follows. The
        // core ends the order on the terminal and releases its hold; the late trade names an order it no longer holds.
        final V3Rig r = book();
        assertTrue(r.sellHits(1, ONE));
        r.terminal(2, 202L, 2, V3Rig.ME_FILLED, 0);
        assertNull("precondition: the core ended the seller's order", r.order(2));
        final long sellerBtc = r.total(2, BTC), buyerUsd = r.total(1, USD);
        r.mark();
        final long js = r.nextJseq();
        assertFalse(r.tradeAt(js, EPOCH, r.egress + 1, 2, 2, 202L, 2, 1, 101L, 1, 100 * ONE, ONE, false));
        assertUnbound(r, 11);
        r.assertLatch("terminal before the last trade", FeedHaltReason.SETTLE_REFUSED, js, js, js, 2L);
        assertEquals("the seller keeps its base", sellerBtc, r.total(2, BTC));
        assertEquals("the buyer keeps its quote", buyerUsd, r.total(1, USD));
    }

    @Test
    public void aFillOnTheOldLegInsideAReplaceWindowSettlesAndKeepsTheWindow() {
        final V3Rig r = V3Rig.open();
        r.deposit(1, USD, 1_000 * ONE);
        r.deposit(2, BTC, 10 * ONE);
        final long buy = r.create(r.limit(1, 0, 100 * ONE, 2 * ONE));
        final long sell = r.create(r.limit(2, 1, 100 * ONE, ONE));
        r.ack(buy, 0, 505);
        r.ack(sell, 0, 606);
        r.amend(1, buy, 101 * ONE, 0);
        assertTrue("precondition: the window is open",
                r.order(buy).has(com.openexchange.core.application.engine.order.CoreOrder.F_REPLACE_PENDING));
        r.mark();
        assertTrue("a fill on the old leg at its limit", r.trade(1, sell, 606, 2, buy, 505, 1, 100 * ONE, ONE, false));
        assertEquals(1, r.count(CoreEngineEvent.Settled.class));
        final List<CoreEngineEvent.OrderEvent> ev = r.all(CoreEngineEvent.OrderEvent.class).stream()
                .filter(e -> e.orderId() == buy).toList();
        assertEquals("one FILL on the buy, got " + ev, 1, ev.size());
        assertEquals(com.openexchange.core.domain.EventKind.FILL, ev.get(0).kind());
        assertTrue("the window stays open",
                r.order(buy).has(com.openexchange.core.application.engine.order.CoreOrder.F_REPLACE_PENDING));
        assertEquals("still on the old leg", 505L, r.order(buy).currentLegId);
        assertEquals(ONE, r.order(buy).remainingQty);
    }

    @Test
    public void anAmendTopUpThenAFillOnTheNewLegSettles() {
        final V3Rig r = V3Rig.open();
        r.deposit(1, USD, 1_000 * ONE);
        r.deposit(2, BTC, 10 * ONE);
        final long buy = r.create(r.limit(1, 0, 100 * ONE, ONE));
        final long sell = r.create(r.limit(2, 1, 105 * ONE, ONE));
        r.ack(buy, 0, 505);
        r.ack(sell, 0, 606);
        r.amend(1, buy, 105 * ONE, 0);
        assertEquals("the hold is topped up at accept", 105 * ONE, r.engine.account(1).holdRemaining(buy));
        r.mark();
        assertTrue("a fill on the new leg at the new limit", r.trade(1, sell, 606, 2, buy, 707, 1, 105 * ONE, ONE, false));
        assertEquals(1, r.count(CoreEngineEvent.Settled.class));
        assertNull("filled to zero", r.order(buy));
        assertEquals("paid 105", 895 * ONE, r.engine.account(1).available(USD));
        assertEquals(0L, r.engine.account(1).locked(USD));
    }
}
