// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.core.auth.CoreSessionClasses;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.infrastructure.generated.SessionClass;
import org.junit.Test;

import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static org.junit.Assert.assertEquals;

/**
 * A forwarder's registration lowers each market's stored book version and last trade id to what the feed applied: a
 * market whose marks ran ahead takes quotes again, and a quote the feed already passed stays refused.
 */
public class ForwarderRegistrationTickTest {

    private static final int MKT = 1;
    private static final long SESSION = 77L;

    private static AdminResult register(final OrderRig r, final long session, final SessionClass held,
                                        final SessionClass asserted) {
        if (r.engine.sessions().get(session) == null) {
            r.engine.sessions().open(session, ClusterPrincipal.anyUser(CoreSessionClasses.toKit(held), 8).encode());
        }
        return r.engine.applyRegisterSession(session, 1L, asserted, 0, true, 0, 2L, 0L, r.now).result();
    }

    private static void tick(final OrderRig r, final long version, final long price, final long tradeId) {
        r.orders.applyMarketTick(MKT, version, price - ONE, price + ONE, price, tradeId, V3Genesis.GENESIS_ID, r.now);
    }

    @Test
    public void anOldQuoteAfterARegistrationStaysRefusedAndFiresNoStop() {
        final TriggerRig t = TriggerRig.funded();
        t.r.tick(MKT, 94 * ONE, 96 * ONE, 90);
        t.r.tick(MKT, 99 * ONE, 100 * ONE, 100);
        t.admit(t.stopLoss(2, TriggerRig.SELL, 95 * ONE, ONE));
        t.r.engine.setConsumePosition(95);
        t.r.markNow();

        assertEquals(AdminResult.ACCEPTED, register(t.r, SESSION, SessionClass.FORWARDER, SessionClass.FORWARDER));
        final long stale = t.r.orders.staleTicks();
        t.r.tick(MKT, 94 * ONE, 96 * ONE, 90);

        assertEquals("the stop at 95 does not fire on the old bid", 0, t.dispatches().size());
        assertEquals(stale + 1, t.r.orders.staleTicks());
        assertEquals(99 * ONE, t.r.orders.market(MKT).bestBid);
        assertEquals("lowered to the applied position, not to zero", 95L, t.r.orders.market(MKT).bookVersion);
    }

    @Test
    public void aMarketWhoseVersionRanAheadRecoversAtItsNextBookChange() {
        final FeedRig f = FeedRig.pair(10_000 * ONE, 10 * ONE, 100 * ONE, 2 * ONE, 100 * ONE, 2 * ONE);
        final OrderRig r = f.r;
        final MarketRisk m = r.orders.market(MKT);
        tick(r, Long.MAX_VALUE, 110 * ONE, Long.MAX_VALUE);
        r.engine.setConsumePosition(1_000);
        r.engine.setLastAppliedTradeId(4);
        tick(r, 1_001, 100 * ONE, 0);
        assertEquals("before a registration every quote is stale", 109 * ONE, m.bestBid);

        register(r, SESSION, SessionClass.FORWARDER, SessionClass.FORWARDER);
        assertEquals(1_000L, m.bookVersion);
        assertEquals(4L, m.lastTradeId);
        assertEquals("the quote stays until a newer one", 109 * ONE, m.bestBid);
        assertEquals(110 * ONE, m.lastTradePrice);

        tick(r, 1_000, 90 * ONE, 0);
        assertEquals("a quote at the applied position is stale", 109 * ONE, m.bestBid);
        tick(r, 1_001, 100 * ONE, 0);
        assertEquals("the next book change moves the market", 99 * ONE, m.bestBid);
        f.sellHits(5, 100 * ONE, ONE);
        assertEquals("the next settled trade is the price reference", 100 * ONE, m.lastTradePrice);
        assertEquals(5L, m.lastTradeId);
    }

    @Test
    public void aRepeatedRegistrationLowersToo() {
        final OrderRig r = OrderRig.open();
        register(r, SESSION, SessionClass.FORWARDER, SessionClass.FORWARDER);
        tick(r, 5_000, 100 * ONE, 0);
        r.engine.setConsumePosition(1_000);
        assertEquals(AdminResult.DUPLICATE, register(r, SESSION, SessionClass.FORWARDER, SessionClass.FORWARDER));
        assertEquals(1_000L, r.orders.market(MKT).bookVersion);
    }

    @Test
    public void aRegistrationWithNothingAheadLowersNothing() {
        final OrderRig r = OrderRig.open();
        tick(r, 800, 100 * ONE, 3);
        r.engine.setConsumePosition(1_000);
        r.engine.setLastAppliedTradeId(4);
        register(r, SESSION, SessionClass.FORWARDER, SessionClass.FORWARDER);
        assertEquals(800L, r.orders.market(MKT).bookVersion);
        assertEquals(3L, r.orders.market(MKT).lastTradeId);
        assertEquals("a market without a tick stays untouched", 0L, r.orders.market(2).bookVersion);
    }

    @Test
    public void onlyAnAcceptedForwarderRegistrationLowers() {
        final OrderRig r = OrderRig.open();
        tick(r, 5_000, 100 * ONE, 9);
        r.engine.setConsumePosition(1_000);
        assertEquals(AdminResult.ACCEPTED, register(r, SESSION, SessionClass.GATEWAY, SessionClass.GATEWAY));
        assertEquals(AdminResult.REJECTED, register(r, SESSION + 1, SessionClass.FORWARDER, SessionClass.GATEWAY));
        assertEquals(5_000L, r.orders.market(MKT).bookVersion);
        assertEquals(9L, r.orders.market(MKT).lastTradeId);
    }
}
