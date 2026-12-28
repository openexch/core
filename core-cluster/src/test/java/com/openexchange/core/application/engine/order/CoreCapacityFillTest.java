// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.TestClusterTime;
import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.CoreCapacity;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.commands.AmendOrderCommand;
import com.openexchange.core.domain.commands.CancelOrderCommand;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.domain.commands.RiskConfigSetCommand;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.ExpandableArrayBuffer;
import org.junit.Test;

import static com.openexchange.core.application.engine.order.OrderRig.BTC;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * An engine filled to the three bounds with the most expensive users, orders and requests, measured against
 * {@link CoreCapacity}: what the members really use stays below what the formula says, without its allowance for the rest.
 */
public class CoreCapacityFillTest {

    /** Users, open orders, remembered requests: some of each, and mostly orders, one more than fit before a hash table grows. */
    private static final int[][] BOUNDS = {{10_000, 20_000, 40_000}, {500, 42_600, 1_000}};
    private static final long PX = 100 * ONE;

    /** Resting orders with an end, two client ids and an amend on its way. */
    @Test
    public void amendedOrdersFitTheFormula() {
        for (final int[] b : BOUNDS) {
            fits(false, b[0], b[1], b[2]);
        }
    }

    /** Armed stops with an end and a price of their own; then all of them end and the matching engine answers no release. */
    @Test
    public void stopsAndTheirWaitingReleasesFitTheFormula() {
        for (final int[] b : BOUNDS) {
            fits(true, b[0], b[1], b[2]);
        }
    }

    private static void fits(final boolean stops, final int users, final int openOrders, final int remembered) {
        final long base = live();
        final OrderRig r = OrderRig.openWithCapacity((1L << 31) - 1);
        r.engine.setEventSink(new PendingDispatchIndexTest.CountingSink());
        for (int m = 1; m <= 2; m++) {
            final RiskConfigSetCommand c = r.riskConfig(m, 1);
            c.maxOrdersPerSec = Integer.MAX_VALUE;
            c.maxOrdersPerMin = Integer.MAX_VALUE;
            r.setRisk(c);
        }
        r.engine.applyCoreLimitsSet(1, 1, 60_000L, 900_000L, 0, remembered, users, openOrders, r.now);
        for (int u = 1; u <= users; u++) {
            r.deposit(u, USD, 1_000_000 * ONE);
            r.deposit(u, BTC, 1_000 * ONE);
            twentyOrdersThatEnd(r, u);
            forget(r, u % 25 == 0);
        }
        for (int i = 0; i < openOrders; i++) {
            open(r, 1 + i % users, i, stops);
            forget(r, i % 500 == 499);
        }
        assertEquals(openOrders, r.orders.orders().size());
        long request = 0;
        while (!r.orders.noRoomFor(true)) {
            request(r, ++request, users);
        }
        assertEquals(remembered * 5 / 4, r.orders.requests().size());
        measure(stops ? "stops" : "amended", r, base);
        if (stops) {
            final long first = r.engine.getNextOrderId() - openOrders;
            for (int i = 0; i < openOrders; i++) {
                cancel(r, 1 + i % users, first + i);
            }
            assertEquals(0, r.orders.orders().size());
            assertEquals(openOrders, r.orders.openOrderPlaces());
            measure("their releases", r, base);
        }
    }

    private static void measure(final String what, final OrderRig r, final long base) {
        final var bounds = r.engine.limits();
        final long one = live() - base;
        final ExpandableArrayBuffer image = new ExpandableArrayBuffer();
        final int length = BalanceSnapshotCodec.serialize(r.engine, image, 0);
        final long buffer = image.capacity();
        final long before = live();
        final CoreEngine second = new CoreEngine(TestClusterTime.US);
        BalanceSnapshotCodec.deserialize(image, 0, length, second);
        final long two = one + live() - before;
        assertEquals(r.orders.openOrderPlaces(), second.orders().openOrderPlaces());
        final CoreCapacity.Result formula = CoreCapacity.check(bounds.maxUsers(), bounds.maxOpenOrders(),
                bounds.maxRememberedRequests(), 0, second.coreConfig().assetCount(), second.coreConfig().marketSlots() - 1, 1L << 40, 1L << 40);
        final long state = formula.heapNeeded() - CoreCapacity.HEAP_REST;
        System.out.printf("[capacity] %d users, %d orders, %s: one state %d, two %d, image %d (buffer %d), formula %d and %d: %d %%%n",
                bounds.maxUsers(), bounds.maxOpenOrders(), what, one, two, length, buffer, state, formula.imageNeeded(),
                (two + length) * 100 / state);
        assertTrue(what + ": two states and an image take " + (two + length) + " of " + state, two + length <= state);
        assertTrue(what + ": one state and a growing image take " + (one + 2 * buffer) + " of " + state, one + 2 * buffer <= state);
        assertTrue(length <= formula.imageNeeded());
    }

    /** The requests so far reach the end of their time. */
    private static void forget(final OrderRig r, final boolean now) {
        if (now) {
            r.advanceMs(61_000);
            r.sweep();
            while (r.engine.sweepIsBehind()) {
                r.sweep();
            }
            assertEquals(0, r.orders.requests().size());
        }
    }

    /** The user keeps the largest map of holds that is kept for good. */
    private static void twentyOrdersThatEnd(final OrderRig r, final int user) {
        final long first = Math.max(1, r.engine.getNextOrderId());
        for (int i = 0; i < 20; i++) {
            r.create(r.limit(user, 1, 0, PX, ONE));
        }
        for (long id = first; id < first + 20; id++) {
            r.orders.applyOutcome(id, id, 0, user, id, 0, 0, 0, 0, 1, 0, 0, 10_000 + id, 0, r.now, 0, r.now);
            cancel(r, user, id);
            OutcomeFeed.terminal(r, id, 10_000 + id, 2);
            final ReleaseBacklog.Entry e = r.orders.backlog().get(id);
            final MeReleaseView v = new MeReleaseView();
            v.ledgerCapacity = r.engine.feed().meLedgerCapacity();
            r.orders.applyReleaseV3(v.add(id, e.floor, e.scope, 0, 1), r.now);
        }
        assertEquals(0, r.orders.openOrderPlaces());
    }

    private static void open(final OrderRig r, final int user, final int i, final boolean stop) {
        final long id = r.engine.getNextOrderId();
        final CreateOrderCommand c = r.limit(user, 1 + i % 2, 0, PX, ONE);
        c.clientOrderIdHigh = 7;
        c.clientOrderIdLow = i + 1;
        c.timeInForce = OrderEngine.TIF_GTD;
        c.expiresAtUs = r.now + 86_400_000_000L + i * 1_000L;
        if (stop) {
            c.orderType = OrderEngine.TYPE_STOP_LIMIT;
            c.stopPrice = PX + (i + 1) * V3Genesis.TICK;
            c.price = PX;
        }
        r.create(c);
        assertTrue("order " + i, r.orders.orders().get(id) != null);
        if (!stop) {
            r.orders.applyOutcome(id, id, 0, user, id, 0, 0, 0, 0, 1, 0, 0, 10_000 + id, 0, r.now, 0, r.now);
            final AmendOrderCommand a = new AmendOrderCommand();
            a.reset();
            a.userId = user;
            a.orderId = id;
            a.requestIdHigh = 6;
            a.requestIdLow = i + 1;
            a.newPrice = 99 * ONE;
            a.newQuantity = 2 * ONE;
            a.newClientOrderIdHigh = 8;
            a.newClientOrderIdLow = i + 1;
            r.orders.applyAmend(a, r.now);
            assertTrue("amend " + i, r.orders.orders().get(id).has(CoreOrder.F_REPLACE_PENDING));
        }
    }

    private static void cancel(final OrderRig r, final int user, final long id) {
        final CancelOrderCommand c = new CancelOrderCommand();
        c.reset();
        c.userId = user;
        c.orderId = id;
        r.orders.applyCancel(c, r.now);
    }

    private static void request(final OrderRig r, final long id, final int users) {
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setUserId(1 + id % users);
        d.setAssetId(USD);
        d.setAmount(1);
        d.setRequestIdHigh(5);
        d.setRequestIdLow(id);
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, r.now);
    }

    private static long live() {
        for (int i = 0; i < 4; i++) {
            System.gc();
        }
        return Runtime.getRuntime().totalMemory() - Runtime.getRuntime().freeMemory();
    }
}
