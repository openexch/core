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
 * Two forwarders feed the same markets and both register again after a core leader change. The registrations leave the
 * stored quotes alone: an older quote of the one that lags stays refused.
 */
public class ForwarderRegistrationTickTest {

    private static final int MKT = 1;
    private static final long FORWARDER_A = 77L;
    private static final long FORWARDER_B = 78L;

    private static void register(final OrderRig r, final long session, final AdminResult expected) {
        assertEquals(expected, r.engine.applyRegisterSession(session, 1L, SessionClass.FORWARDER, 0, true, 0, session, 0L,
                r.now).result());
    }

    private static void tick(final OrderRig r, final long version, final long bid, final long tradeId) {
        r.orders.applyMarketTick(MKT, version, bid, bid + ONE, bid, tradeId, V3Genesis.GENESIS_ID, r.now);
    }

    @Test
    public void anOlderQuoteAfterBothForwardersRegisterAgainStaysRefusedAndFiresNoStop() {
        final TriggerRig t = TriggerRig.funded();
        final OrderRig r = t.r;
        final MarketRisk m = r.orders.market(MKT);
        for (final long session : new long[] {FORWARDER_A, FORWARDER_B}) {
            r.engine.sessions().open(session, ClusterPrincipal.anyUser(CoreSessionClasses.toKit(SessionClass.FORWARDER),
                    (int)session).encode());
            register(r, session, AdminResult.ACCEPTED);
        }
        tick(r, 100, 99 * ONE, 50);
        t.admit(t.stopLoss(2, TriggerRig.SELL, 95 * ONE, ONE));
        r.engine.setConsumePosition(80);
        r.engine.setLastAppliedTradeId(0);
        r.markNow();
        final long stale = r.orders.staleTicks();

        register(r, FORWARDER_A, AdminResult.DUPLICATE);
        tick(r, 100, 99 * ONE, 50);
        register(r, FORWARDER_B, AdminResult.DUPLICATE);
        tick(r, 90, 94 * ONE, 1);

        assertEquals("the stop at 95 does not fire on the older bid", 0, t.dispatches().size());
        assertEquals("both offers are at or below the stored version", stale + 2, r.orders.staleTicks());
        assertEquals(100L, m.bookVersion);
        assertEquals(99 * ONE, m.bestBid);
        assertEquals("the price reference stays at trade 50", 50L, m.lastTradeId);
        assertEquals(99 * ONE, m.lastTradePrice);
    }
}
