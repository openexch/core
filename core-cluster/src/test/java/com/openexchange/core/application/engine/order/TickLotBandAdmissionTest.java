// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.OrderStatus;
import com.openexchange.core.domain.commands.AmendOrderCommand;
import com.openexchange.core.domain.commands.CoreConfigCommand;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;


import static com.openexchange.core.application.engine.order.TickLotBandSupport.LOT;
import static com.openexchange.core.application.engine.order.TickLotBandSupport.MAX;
import static com.openexchange.core.application.engine.order.TickLotBandSupport.MIN;
import static com.openexchange.core.application.engine.order.TickLotBandSupport.PX_ABOVE_MAX;
import static com.openexchange.core.application.engine.order.TickLotBandSupport.PX_BELOW_MIN;
import static com.openexchange.core.application.engine.order.TickLotBandSupport.PX_OFF_TICK;
import static com.openexchange.core.application.engine.order.TickLotBandSupport.PX_ON_TICK;
import static com.openexchange.core.application.engine.order.TickLotBandSupport.QTY_OFF_LOT;
import static com.openexchange.core.application.engine.order.TickLotBandSupport.QTY_ON_LOT;
import static com.openexchange.core.application.engine.order.TickLotBandSupport.admit;
import static com.openexchange.core.application.engine.order.TickLotBandSupport.funded;
import static com.openexchange.core.application.engine.order.TickLotBandSupport.open;
import static com.openexchange.core.application.engine.order.TickLotBandSupport.refuseStructurally;
import static com.openexchange.core.application.engine.order.TickLotBandSupport.withRequestId;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * The admission shape at genesis behaviour 5: CreateOrder and AmendOrder are refused structurally with PRICE_OFF_TICK (38),
 * PRICE_OUT_OF_BAND (37) and QTY_OFF_LOT (39) against the genesis CoreConfig; stop prices follow the tick rule; MARKET
 * orders skip the price rules but keep the lot rule; lot 0 disables the lot rule; the snapshot keeps the recorded config
 * and a restored engine applies the same rules. Every market carries tick 0.5, band [10, 1000], lot 0.1 (8 dp).
 */
public class TickLotBandAdmissionTest {

    // ---------------------------------------------------------------- the switch at a log position

    // ---------------------------------------------------------------- CreateOrder refusals

    @Test
    public void offTickCreateIsPriceOffTickAndStructural() {
        final OrderRig r = funded();
        admit(r, r.limit(1, 1, 0, 100 * ONE, ONE), "precondition: an on-tick order (user risk exists)");
        final CreateOrderCommand off = r.limit(1, 1, 0, PX_OFF_TICK, ONE);
        refuseStructurally(r, off, CoreRejectReason.PRICE_OFF_TICK, "price 100.3 is not a multiple of 0.5");
        // not stored: the same requestId with a fixed payload is a fresh decision, not a mismatch or a stored reject
        admit(r, withRequestId(r.limit(1, 1, 0, PX_ON_TICK, ONE), off.requestIdLow),
                "the refused requestId resent with an on-tick price");
    }

    @Test
    public void offTickCreateIsRefusedOnEveryMarket() {
        final OrderRig r = funded();
        refuseStructurally(r, r.limit(1, 2, 0, PX_OFF_TICK, ONE), CoreRejectReason.PRICE_OFF_TICK,
                "market 2 carries the same tick 0.5");
    }

    @Test
    public void priceBelowMinIsPriceOutOfBand() {
        final OrderRig r = funded();
        refuseStructurally(r, r.limit(1, 1, 0, PX_BELOW_MIN, ONE), CoreRejectReason.PRICE_OUT_OF_BAND,
                "price 5 is below minPrice 10 (and on tick)");
    }

    @Test
    public void priceAboveMaxIsPriceOutOfBand() {
        final OrderRig r = funded();
        refuseStructurally(r, r.limit(1, 1, 0, PX_ABOVE_MAX, ONE), CoreRejectReason.PRICE_OUT_OF_BAND,
                "price 1000.5 is above maxPrice 1000 (and on tick)");
    }

    @Test
    public void offLotQuantityIsQtyOffLot() {
        final OrderRig r = funded();
        final CreateOrderCommand off = r.limit(2, 1, 1, 100 * ONE, QTY_OFF_LOT);
        refuseStructurally(r, off, CoreRejectReason.QTY_OFF_LOT, "quantity 0.15 is not a multiple of lot 0.1");
        admit(r, withRequestId(r.limit(2, 1, 1, 100 * ONE, QTY_ON_LOT), off.requestIdLow),
                "the refused requestId resent with an on-lot quantity");
    }

    @Test
    public void onTickInBandOnLotOrdersAreAdmitted() {
        final OrderRig r = funded();
        final long id = admit(r, r.limit(1, 1, 0, PX_ON_TICK, QTY_ON_LOT), "100.5 x 0.3");
        assertEquals("the admitted BUY holds price x quantity", 3_015_000_000L, r.engine.account(1).holdRemaining(id));
        assertEquals("one create consumed one rate slot", 1, r.orders.user(1).secCount);
        admit(r, r.limit(1, 1, 0, MIN, LOT), "price == minPrice is in band (inclusive)");
        admit(r, r.limit(1, 1, 0, MAX, ONE), "price == maxPrice is in band (inclusive)");
        admit(r, r.limit(2, 1, 1, 100 * ONE, 7 * ONE), "a whole quantity is on lot");
    }

    @Test
    public void lotOneAdmitsEveryQuantityAndAGenesisWithLotZeroIsRefused() {
        final OrderRig r = funded(1L);
        admit(r, r.limit(2, 1, 1, 100 * ONE, QTY_OFF_LOT), "lot 1: quantity 0.15 has no lot to miss");
        admit(r, r.limit(2, 1, 1, 100 * ONE, 1L), "lot 1: one unit of the 8th decimal");
        refuseStructurally(r, r.limit(1, 1, 0, PX_OFF_TICK, ONE), CoreRejectReason.PRICE_OFF_TICK,
                "lot 1: the tick rule still applies");
        assertEquals("market 1 requires a positive lot", com.openexchange.core.application.engine.config
                .CoreConfigStateMachine.catalogError(TickLotBandSupport.genesis(0L)));
    }

    @Test
    public void marketOrderSkipsThePriceRulesButKeepsTheLotRule() {
        final OrderRig r = funded();
        r.tick(1, 100 * ONE, 101 * ONE, 1);
        admit(r, r.market(2, 1, 1, QTY_ON_LOT, 0L), "MARKET SELL 0.3 (price 0 is neither ticked nor banded)");
        refuseStructurally(r, r.market(2, 1, 1, QTY_OFF_LOT, 0L), CoreRejectReason.QTY_OFF_LOT,
                "MARKET SELL 0.15 keeps the lot rule");
    }

    // ---------------------------------------------------------------- stop prices follow the tick rule

    @Test
    public void stopLimitChecksBothItsPriceAndItsStopPrice() {
        final OrderRig r = funded();
        final TriggerRig t = new TriggerRig(r);
        refuseStructurally(r, t.stopLimit(1, OrderEngine.SIDE_BUY, PX_OFF_TICK, 101 * ONE, ONE), CoreRejectReason.PRICE_OFF_TICK,
                "STOP_LIMIT with stopPrice 100.3 off tick (price 101 on tick)");
        refuseStructurally(r, t.stopLimit(1, OrderEngine.SIDE_BUY, PX_ON_TICK, 101 * ONE + 30_000_000L, ONE),
                CoreRejectReason.PRICE_OFF_TICK, "STOP_LIMIT with price 101.3 off tick (stopPrice 100.5 on tick)");
        final long id = t.admit(t.stopLimit(1, OrderEngine.SIDE_BUY, PX_ON_TICK, 101 * ONE, ONE));
        assertEquals("an on-tick STOP_LIMIT arms", OrderStatus.PENDING_TRIGGER.code(), t.order(id).status);
    }

    @Test
    public void stopLossChecksItsStopPrice() {
        final OrderRig r = funded();
        final TriggerRig t = new TriggerRig(r);
        refuseStructurally(r, t.stopLoss(2, OrderEngine.SIDE_SELL, 99 * ONE + 30_000_000L, ONE), CoreRejectReason.PRICE_OFF_TICK,
                "STOP_LOSS with stopPrice 99.3 off tick");
        refuseStructurally(r, t.stopLoss(2, OrderEngine.SIDE_SELL, 99 * ONE + ONE / 2, QTY_OFF_LOT), CoreRejectReason.QTY_OFF_LOT,
                "a price-less STOP_LOSS keeps the lot rule on its quantity");
        final long id = t.admit(t.stopLoss(2, OrderEngine.SIDE_SELL, 99 * ONE + ONE / 2, ONE));
        assertEquals("an on-tick STOP_LOSS arms", OrderStatus.PENDING_TRIGGER.code(), t.order(id).status);
    }

    // ---------------------------------------------------------------- AmendOrder

    @Test
    public void amendWithAnOffTickNewPriceIsPriceOffTickAndNothingChanges() {
        final AmendSupport s = new AmendSupport(open(LOT)).buyBase(true); // BUY 100 x 1, order 1, leg 77, 100 USD held
        final OrderRig r = s.r;
        final CoreOrder o = s.order(1);
        final long price = o.price;
        final long qty = o.quantity;
        final long hold = o.holdAmount;
        final byte status = o.status;
        final long held = s.acct(1).holdRemaining(1);
        final long locked = s.acct(1).locked(USD);
        final int sec = r.orders.user(1).secCount;
        final int requests = r.orders.requests().countFor(1);
        final long dispatchSeq = r.engine.getDispatchSeq();

        r.markNow();
        final AmendOrderCommand c = s.amend(1, 1, PX_OFF_TICK, 0);
        assertEquals("contract 5: an off-tick amend price is PRICE_OFF_TICK",
                CoreRejectReason.PRICE_OFF_TICK, s.rejectOnly("amend to 100.3"));
        assertEquals("nothing changes: price", price, o.price);
        assertEquals("nothing changes: quantity", qty, o.quantity);
        assertEquals("nothing changes: holdAmount", hold, o.holdAmount);
        assertEquals("nothing changes: status", status, o.status);
        assertEquals("nothing changes: leg", AmendSupport.LEG, o.currentLegId);
        assertFalse("nothing changes: no replace window", o.has(CoreOrder.F_REPLACE_PENDING));
        assertEquals("nothing changes: no replace deadline", 0, s.replaceDeadlines());
        assertEquals("nothing changes: the hold", held, s.acct(1).holdRemaining(1));
        assertEquals("nothing changes: USD locked", locked, s.acct(1).locked(USD));
        assertEquals("structural: no rate budget consumed", sec, r.orders.user(1).secCount);
        assertEquals("structural: the request is not stored", requests, r.orders.requests().countFor(1));
        assertTrue("structural: no stored entry for the amend requestId",
                r.orders.requests().get(1, c.requestIdHigh, c.requestIdLow) == null);
        assertEquals("nothing changes: no dispatch", dispatchSeq, r.engine.getDispatchSeq());

        r.markNow();
        s.amend(1, 1, PX_ON_TICK, 0);
        for (final CoreEngineEvent e : r.events()) {
            assertFalse("an on-tick amend passes the tick rule; got " + r.events(), e instanceof CoreEngineEvent.OrderReject);
        }
        assertTrue("the on-tick amend opens the replace window", o.has(CoreOrder.F_REPLACE_PENDING));
    }

    @Test
    public void amendOutOfBandAndOffLotAreRefused() {
        final AmendSupport s = new AmendSupport(open(LOT)).buyBase(true);
        final OrderRig r = s.r;
        final int sec = r.orders.user(1).secCount;
        r.markNow();
        s.amend(1, 1, PX_ABOVE_MAX, 0);
        assertEquals("contract 5: an amend above maxPrice is PRICE_OUT_OF_BAND",
                CoreRejectReason.PRICE_OUT_OF_BAND, s.rejectOnly("amend to 1000.5"));
        r.markNow();
        s.amend(1, 1, PX_BELOW_MIN, 0);
        assertEquals("contract 5: an amend below minPrice is PRICE_OUT_OF_BAND",
                CoreRejectReason.PRICE_OUT_OF_BAND, s.rejectOnly("amend to 5"));
        r.markNow();
        s.amend(1, 1, 0, ONE + QTY_OFF_LOT);
        assertEquals("contract 5: an off-lot amend quantity is QTY_OFF_LOT",
                CoreRejectReason.QTY_OFF_LOT, s.rejectOnly("amend to quantity 1.15"));
        assertEquals("structural: three refusals consumed no rate budget", sec, r.orders.user(1).secCount);
        assertEquals("nothing changes: price", 100 * ONE, s.order(1).price);
        assertEquals("nothing changes: quantity", ONE, s.order(1).quantity);
    }

    // ---------------------------------------------------------------- snapshot

    private static byte[] bytes(final CoreEngine e) {
        final ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
        final int len = BalanceSnapshotCodec.serialize(e, buf);
        final byte[] out = new byte[len];
        buf.getBytes(0, out);
        return out;
    }

    @Test
    public void snapshotRoundTripKeepsTheRecordedConfigAndItsRules() {
        final OrderRig r = funded();
        admit(r, r.limit(1, 1, 0, PX_ON_TICK, ONE), "on-tick");
        final byte[] image = bytes(r.engine);
        final CoreEngine b = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        final RecordingCoreSink sink = new RecordingCoreSink();
        b.setEventSink(sink);
        final BalanceSnapshotCodec.Decoded d = BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image), 0, image.length, b);
        assertEquals(image.length, d.bytesConsumed);
        b.verifyRestoredInvariants();

        assertEquals("the restored engine runs behaviour 5", 5L, b.coreConfig().behaviorVersion());
        final CoreConfigCommand rec = b.coreConfig().recorded();
        assertNotNull("contract 2: section 8 restores the recorded config", rec);
        final CoreConfigCommand src = r.engine.coreConfig().recorded();
        assertEquals("section 8: configVersion", src.configVersion, rec.configVersion);
        assertEquals("section 8: behaviorVersion", 5L, rec.behaviorVersion);
        assertArrayEquals("section 8: markets field-equal, ascending marketId", src.markets, rec.markets);
        assertArrayEquals("section 8: assets field-equal, ascending assetId", src.assets, rec.assets);
        assertEquals("section 8: tick 0.5 survives", TickLotBandSupport.TICK, rec.markets[0].tickSize());
        assertEquals("section 8: lot 0.1 survives", LOT, rec.markets[0].lotSize());
        assertArrayEquals("bytes are a function of state", image, bytes(b));

        final CreateOrderCommand off = r.limit(1, 1, 0, PX_OFF_TICK, ONE);
        final int before = sink.events().size();
        b.orders().applyCreate(off, r.now);
        assertEquals("the restored engine checks the tick: one event", before + 1, sink.events().size());
        final CoreEngineEvent e = sink.events().get(before);
        assertTrue("the restored engine refuses off-tick with PRICE_OFF_TICK; got " + e,
                e instanceof CoreEngineEvent.OrderReject rej && rej.reason() == CoreRejectReason.PRICE_OFF_TICK);
    }
}
