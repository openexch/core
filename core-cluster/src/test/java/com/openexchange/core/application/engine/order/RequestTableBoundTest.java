// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.application.engine.config.CoreLimits;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.commands.AmendOrderCommand;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.RiskConfigSetCommand;
import org.junit.Test;

import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** What the rate limit does for {@link RequestTable}: its refusals stored nowhere, one cancel per order. */
public class RequestTableBoundTest {

    private static final long MINUTE_US = 60_000_000L;
    /** The highest per-minute limit of any market here (market 1); market 2 has a lower one. */
    private static final int PER_MIN = 60;
    private static final int BEFORE = 20;

    private static OrderRig rig() {
        final OrderRig r = OrderRig.open();
        r.deposit(1, USD, 1_000_000 * ONE);
        for (int market = 1; market <= 2; market++) {
            final RiskConfigSetCommand c = r.riskConfig(market, 1);
            c.maxOrdersPerMin = market == 1 ? PER_MIN : PER_MIN / 2;
            c.maxOrdersPerSec = c.maxOrdersPerMin; // the fixed minute is the limit that acts
            c.minNotional = ONE;
            r.setRisk(c);
            assertEquals("taken", c.maxOrdersPerMin, r.orders.market(market).maxOrdersPerMin);
        }
        return r;
    }

    private static CoreRejectReason create(final OrderRig r, final CreateOrderCommand c) {
        r.markNow();
        r.create(c);
        return r.count(CoreEngineEvent.OrderReject.class) == 0 ? CoreRejectReason.NONE
                : r.first(CoreEngineEvent.OrderReject.class).reason();
    }

    /** Use the whole budget of the current minute: accepted creates and ones refused after the rate check, in both markets. */
    private static void fillTheMinute(final OrderRig r) {
        for (int i = 0; i < PER_MIN; i++) {
            final boolean accepted = i % 2 == 0;
            final int market = i < PER_MIN / 2 ? 2 : 1;
            assertEquals(accepted ? CoreRejectReason.NONE : CoreRejectReason.NOTIONAL_TOO_SMALL,
                    create(r, r.limit(1, market, 0, accepted ? ONE : ONE / 2, ONE)));
        }
        assertEquals("the budget is used up", CoreRejectReason.RATE_LIMIT, create(r, r.limit(1, 1, 0, ONE, ONE)));
    }

    /**
     * The worst minute: orders already open, one budget used at the end of a fixed minute, the next one at the start of the
     * following minute, then every open order cancelled.
     */
    private static OrderRig worstMinute(final long orderTtlMs, final int minutes) {
        final OrderRig r = rig();
        r.engine.applyCoreLimitsSet(1L, 1L, orderTtlMs, CoreLimits.DEFAULT_MONEY_REQUEST_TTL_MS, 16, V3Genesis.REMEMBERED, V3Genesis.USERS, V3Genesis.OPEN_ORDERS, r.now);
        r.now = r.now - r.now % MINUTE_US + 10 * MINUTE_US;
        for (int i = 0; i < BEFORE; i++) {
            assertEquals(CoreRejectReason.NONE, create(r, r.limit(1, 1, 0, ONE, ONE)));
        }
        r.advance(orderTtlMs * 1_000L);
        r.sweep();
        assertEquals("orders open, nothing remembered", 0, r.orders.requests().size());
        r.now = r.now - r.now % MINUTE_US + 2 * MINUTE_US - 1; // the last microsecond of a minute
        for (int i = 0; i < minutes; i++) {
            fillTheMinute(r);
            r.now += i == 0 ? 1 : MINUTE_US;
        }
        r.now -= minutes == 1 ? 1 : MINUTE_US;
        for (long id = 1; id < r.engine.getNextOrderId(); id++) {
            r.cancel(1, id);
            r.cancel(1, id); // on its way already: acknowledged, not remembered
        }
        r.sweep();
        return r;
    }

    @Test
    public void theWorstMinuteHoldsTwoBudgetsAndOneCancelPerOrder() {
        final OrderRig r = worstMinute(CoreLimits.DEFAULT_ORDER_REQUEST_TTL_MS, 2);
        final long open = BEFORE + 2 * (PER_MIN / 2);
        assertEquals(open, r.orders.orders().openCount(1));
        final long cancels = r.orders.requests().all().stream().filter(e -> e.kind == RequestTable.KIND_CANCEL).count();
        assertEquals("one cancel per order", open, cancels);
        assertEquals("exactly the bound", 2 * PER_MIN + open, r.orders.requests().size());
        // a third budget only enters once the first one has left
        r.now = r.now - r.now % MINUTE_US + MINUTE_US;
        r.sweep();
        assertEquals("the first budget left before the next minute began", 0,
                r.orders.requests().all().stream().filter(e -> e.expiresAtUs <= r.now).count());
        fillTheMinute(r);
        assertTrue(r.orders.requests().all().stream().filter(e -> e.kind == RequestTable.KIND_CREATE).count() <= 2 * PER_MIN);
        r.advance(MINUTE_US);
        r.sweep();
        assertEquals("a minute later nothing is left", 0, r.orders.requests().size());
        assertTrue(r.engine.deadlines().isEmpty());
    }

    /** The control: remembered for two minutes, three budgets fit. */
    @Test
    public void controlALongerTimeHoldsMoreThanTwoBudgets() {
        final OrderRig r = worstMinute(2 * CoreLimits.DEFAULT_ORDER_REQUEST_TTL_MS, 3);
        assertEquals(3 * PER_MIN, r.orders.requests().all().stream().filter(e -> e.kind == RequestTable.KIND_CREATE).count());
    }

    @Test
    public void aFloodOfRateRefusalsStoresNothingAndTheIdWorksInTheNextWindow() {
        final OrderRig r = rig();
        r.now = r.now - r.now % MINUTE_US + MINUTE_US;
        assertEquals(CoreRejectReason.NONE, create(r, r.limit(1, 1, 0, 2 * ONE, ONE)));
        final long order = r.lastAcceptedOrderId();
        OutcomeFeed.ack(r, order, 9_001L);
        while (r.orders.user(1).minCount < PER_MIN) {
            create(r, r.limit(1, 1, 0, ONE / 2, ONE));
        }
        final int rows = r.orders.requests().size();
        final int deadlines = r.engine.deadlines().size();
        final byte[] before = RecordedCatalogTest.image(r.engine);
        final CreateOrderCommand create = r.limit(1, 1, 0, ONE, ONE);
        final AmendOrderCommand amend = new AmendOrderCommand();
        amend.reset();
        amend.userId = 1;
        amend.orderId = order;
        amend.requestIdHigh = 0xA3E7DL;
        amend.newPrice = ONE;
        for (int i = 0; i < 5_000; i++) {
            assertEquals(CoreRejectReason.RATE_LIMIT, create(r, i == 0 ? create : r.limit(1, 1, 0, ONE, ONE)));
            amend.requestIdLow = 1 + i;
            r.markNow();
            r.orders.applyAmend(amend, r.now);
            assertEquals(CoreRejectReason.RATE_LIMIT, r.reject().reason());
        }
        assertEquals(rows, r.orders.requests().size());
        assertEquals(deadlines, r.engine.deadlines().size());
        org.junit.Assert.assertArrayEquals("ten thousand refusals leave the image as it was", before,
                RecordedCatalogTest.image(r.engine));
        assertNull(r.orders.requests().get(1, create.requestIdHigh, create.requestIdLow));
        r.advance(MINUTE_US);
        assertEquals("the same id in the next window", CoreRejectReason.NONE, create(r, create));
        assertFalse(r.first(CoreEngineEvent.OrderAck.class).duplicate());
        r.markNow();
        r.orders.applyAmend(amend, r.now);
        assertFalse(r.first(CoreEngineEvent.OrderAck.class).duplicate());
        assertEquals(CoreRejectReason.NONE, create(r, create));
        assertTrue("and from then on it is remembered", r.first(CoreEngineEvent.OrderAck.class).duplicate());
    }
}
