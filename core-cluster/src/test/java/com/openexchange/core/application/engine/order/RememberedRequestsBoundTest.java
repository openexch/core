// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.CoreLimits;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.domain.commands.AmendOrderCommand;
import com.openexchange.core.domain.commands.CancelOrderCommand;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.domain.commands.WithdrawCommand;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.BiConsumer;

import static com.openexchange.core.application.engine.order.OrderRig.BTC;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The bound on remembered requests: one count for the whole engine. At it new creates are refused and change nothing;
 * cancels, reducing amends, quarantine exits, deposits and withdrawals go on into the reserve, and then wait too.
 */
public class RememberedRequestsBoundTest {

    private static final int BOUND = 40;
    private static final int RESERVE = BOUND / CoreLimits.RESERVE_PART;
    private static final long PX = 100 * ONE;
    private static final long MINUTE_US = 60_000_000L;

    private long request;

    private OrderRig full(final int orders) {
        return full(orders, BOUND);
    }

    /** {@code orders} acknowledged buys of two each by users 1 and 2, then deposits up to the bound. */
    private OrderRig full(final int orders, final int bound) {
        final OrderRig r = OrderRig.open();
        for (long u = 1; u <= 2; u++) {
            r.deposit(u, USD, 1_000_000 * ONE);
            r.deposit(u, BTC, 1_000 * ONE);
        }
        for (int i = 0; i < orders; i++) {
            assertEquals(CoreRejectReason.NONE, create(r, r.limit(1 + i % 2, 1, 0, PX, 2 * ONE)));
            OutcomeFeed.ack(r, r.lastAcceptedOrderId(), 9_000L + i);
        }
        if (bound < CoreLimits.MIN_REMEMBERED_REQUESTS) {
            V3Genesis.boundRequests(r.engine, bound);
        } else {
            r.engine.applyCoreLimitsSet(1L, 1L, 60_000L, 900_000L, 100, bound, V3Genesis.USERS, V3Genesis.OPEN_ORDERS, r.now);
        }
        while (r.orders.requests().size() < bound) {
            assertEquals("taken", deposit(r, ++request));
        }
        return r;
    }

    private static CoreRejectReason create(final OrderRig r, final CreateOrderCommand c) {
        r.markNow();
        r.create(c);
        return refusal(r);
    }

    private static CoreRejectReason refusal(final OrderRig r) {
        return r.count(CoreEngineEvent.OrderReject.class) == 0 ? CoreRejectReason.NONE : r.reject().reason();
    }

    private String deposit(final OrderRig r, final long id) {
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setUserId(1);
        d.setAssetId(USD);
        d.setAmount(5);
        d.setRequestIdHigh(id == 0 ? 0 : 0xD0);
        d.setRequestIdLow(id);
        r.markNow();
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, r.now);
        if (r.count(CoreEngineEvent.DepositReject.class) > 0) {
            return r.first(CoreEngineEvent.DepositReject.class).reason().toString();
        }
        return r.first(CoreEngineEvent.DepositAck.class).duplicate() ? "duplicate" : "taken";
    }

    private String withdraw(final OrderRig r, final long id) {
        final WithdrawCommand w = new WithdrawCommand();
        w.reset();
        w.setUserId(1);
        w.setAssetId(USD);
        w.setAmount(3);
        w.setRequestIdHigh(0xD1);
        w.setRequestIdLow(id);
        r.markNow();
        r.engine.applyCommand(CoreEngine.CMD_WITHDRAW, w, r.now);
        if (r.count(CoreEngineEvent.WithdrawReject.class) > 0) {
            return r.first(CoreEngineEvent.WithdrawReject.class).reason().toString();
        }
        return r.first(CoreEngineEvent.WithdrawAck.class).duplicate() ? "duplicate" : "taken";
    }

    private CoreRejectReason cancel(final OrderRig r, final long orderId, final long id) {
        final CancelOrderCommand c = new CancelOrderCommand();
        c.reset();
        c.userId = r.orders.orders().get(orderId).userId;
        c.orderId = orderId;
        c.requestIdHigh = id == 0 ? 0 : 0xC0;
        c.requestIdLow = id;
        r.markNow();
        r.orders.applyCancel(c, r.now);
        return refusal(r);
    }

    private CoreRejectReason amend(final OrderRig r, final long orderId, final long price, final long quantity, final long id) {
        final AmendOrderCommand c = new AmendOrderCommand();
        c.reset();
        c.userId = r.orders.orders().get(orderId).userId;
        c.orderId = orderId;
        c.requestIdHigh = 0xA0;
        c.requestIdLow = id;
        c.newPrice = price;
        c.newQuantity = quantity;
        r.markNow();
        r.orders.applyAmend(c, r.now);
        return refusal(r);
    }

    private static byte[] image(final OrderRig r) {
        return RecordedCatalogTest.image(r.engine);
    }

    @Test
    public void aCreateAtTheBoundChangesNothingAndItsIdWorksLater() {
        final OrderRig r = full(4);
        final byte[] before = image(r);
        final CreateOrderCommand c = r.limit(2, 1, 0, PX, ONE);
        final CreateOrderCommand newUser = r.limit(77, 1, 0, PX, ONE);
        for (int i = 0; i < 1_000; i++) {
            assertEquals(CoreRejectReason.TOO_MANY_PENDING_REQUESTS, create(r, c));
            assertEquals("a refusal and nothing else", 1, r.events().size());
            assertEquals(CoreRejectReason.TOO_MANY_PENDING_REQUESTS, create(r, newUser));
        }
        assertArrayEquals("not even a rate window", before, image(r));
        assertNull(r.orders.requests().get(2, c.requestIdHigh, c.requestIdLow));

        r.advance(MINUTE_US); // the order requests leave; the deposits stay
        r.sweep();
        assertEquals(BOUND - 4, r.orders.requests().size());
        assertEquals("the same id, once there is room", CoreRejectReason.NONE, create(r, c));
        assertFalse(r.first(CoreEngineEvent.OrderAck.class).duplicate());
        assertEquals(CoreRejectReason.NONE, create(r, c));
        assertTrue(r.first(CoreEngineEvent.OrderAck.class).duplicate());
    }

    /** One under the bound a create is taken, and it is the one that fills it: the count is exact. */
    @Test
    public void theBoundIsExact() {
        final OrderRig r = full(0);
        V3Genesis.boundRequests(r.engine, BOUND + 1);
        assertEquals(CoreRejectReason.NONE, create(r, r.limit(1, 1, 0, PX, ONE)));
        assertEquals(BOUND + 1, r.orders.requests().size());
        assertEquals(CoreRejectReason.TOO_MANY_PENDING_REQUESTS, create(r, r.limit(1, 1, 0, PX, ONE)));
    }

    @Test
    public void onlyAnAmendThatReducesPassesAtTheBound() {
        final OrderRig r = full(6);
        final byte[] before = image(r);
        long id = 0;
        for (final long[] v : new long[][] {{0, 3 * ONE}, {PX, 3 * ONE}, {PX - ONE, 0}, {PX - ONE, 2 * ONE}, {PX + ONE, ONE},
            {PX + ONE, 0}, {0, 0}, {-1, ONE}, {0, -ONE}}) {
            assertEquals(v[0] + " x " + v[1], CoreRejectReason.TOO_MANY_PENDING_REQUESTS, amend(r, 1, v[0], v[1], ++id));
        }
        assertArrayEquals(before, image(r));
        assertEquals(CoreRejectReason.NONE, amend(r, 1, 0, ONE, ++id));
        assertEquals("a smaller quantity at a lower price", CoreRejectReason.NONE, amend(r, 2, PX - ONE, ONE, ++id));
        assertEquals("no new hold", 0L, r.orders.orders().get(1).pendingHoldDelta + r.orders.orders().get(2).pendingHoldDelta);
        assertEquals(BOUND + 2, r.orders.requests().size());
    }

    /** A sell holds the base asset, so its price needs no more of it: a smaller quantity at any price reduces. */
    @Test
    public void aSellReducesAtAnyPrice() {
        final OrderRig r = full(0);
        V3Genesis.boundRequests(r.engine, BOUND + 1);
        assertEquals(CoreRejectReason.NONE, create(r, r.limit(1, 1, 1, PX, 2 * ONE)));
        final long order = r.lastAcceptedOrderId();
        OutcomeFeed.ack(r, order, 9_100L);
        assertEquals(CoreRejectReason.TOO_MANY_PENDING_REQUESTS, amend(r, order, PX + ONE, 2 * ONE, 1));
        assertEquals(CoreRejectReason.NONE, amend(r, order, PX + ONE, ONE, 2));
    }

    @Test
    public void theReserveServesCancelsAmendsAndMoneyAndThenTheyWaitToo() {
        final OrderRig r = full(12);
        final CreateOrderCommand known = r.limit(1, 1, 0, PX, 2 * ONE);
        assertEquals(CoreRejectReason.NONE, cancel(r, 1, 1));
        assertEquals(CoreRejectReason.NONE, cancel(r, 2, 2));
        assertEquals(CoreRejectReason.NONE, amend(r, 3, 0, ONE, 3));
        assertEquals("taken", withdraw(r, 4));
        r.orders.applyQuarantine(1L, 12, r.now);
        final CancelOrderCommand exit = new CancelOrderCommand();
        exit.reset();
        exit.userId = 2;
        exit.orderId = 12;
        exit.requestIdHigh = 0xE0;
        exit.requestIdLow = 1;
        assertEquals(CoreRejectReason.NONE, r.orders.applyQuarantineExit(exit, r.now).reason());
        while (r.orders.requests().size() < BOUND + RESERVE) {
            assertEquals("taken", deposit(r, ++request));
        }

        r.orders.applyQuarantine(2L, 11, r.now);
        final byte[] before = image(r);
        final long usd = r.engine.account(1).available(USD);
        r.engine.limitRefusals().countFrom(r.now);
        assertEquals(CoreRejectReason.TOO_MANY_PENDING_REQUESTS, create(r, known));
        assertEquals(CoreRejectReason.TOO_MANY_PENDING_REQUESTS, cancel(r, 4, 11));
        assertEquals(CoreRejectReason.TOO_MANY_PENDING_REQUESTS, amend(r, 5, 0, ONE, 12));
        assertEquals(RejectReason.TOO_MANY_PENDING_REQUESTS.toString(), deposit(r, 13_000));
        assertEquals("nothing else is sent", 1, r.events().size());
        assertEquals(RejectReason.TOO_MANY_PENDING_REQUESTS.toString(), withdraw(r, 14));
        assertEquals("nothing else is sent", 1, r.events().size());
        exit.userId = 1;
        exit.orderId = 11;
        exit.requestIdLow = 2;
        assertEquals(CoreRejectReason.TOO_MANY_PENDING_REQUESTS, r.orders.applyQuarantineExit(exit, r.now).reason());
        assertEquals("each of the six kinds is counted once", 6, r.engine.limitRefusals().rememberedRequests());
        assertEquals(usd, r.engine.account(1).available(USD));
        assertArrayEquals("nothing moved and nothing was stored", before, image(r));

        // what is remembered is still answered
        assertEquals("duplicate", deposit(r, 1));
        assertEquals("duplicate", withdraw(r, 4));
        assertEquals(CoreRejectReason.NONE, cancel(r, 1, 1));
        assertTrue(r.first(CoreEngineEvent.OrderAck.class).duplicate());
        assertEquals(CoreRejectReason.NONE, amend(r, 3, 0, ONE, 3));
        assertTrue(r.first(CoreEngineEvent.OrderAck.class).duplicate());
        assertArrayEquals(before, image(r));

        // a request without an id needs no room
        assertEquals("taken", deposit(r, 0));
        assertEquals(CoreRejectReason.NONE, cancel(r, 4, 0));
        assertEquals(BOUND + RESERVE, r.orders.requests().size());

        // the refused ids work once the order requests have left
        r.advance(MINUTE_US);
        r.sweep();
        assertEquals("taken", deposit(r, 13_000));
        assertEquals("taken", withdraw(r, 14));
        assertEquals(CoreRejectReason.NONE, amend(r, 5, 0, ONE, 12));
        assertEquals(CoreRejectReason.NONE, r.orders.applyQuarantineExit(exit, r.now).reason());
    }

    /** A lower bound acts at once and forgets nothing; a higher one lets creates in again. */
    @Test
    public void aNewBoundActsAtOnce() {
        final OrderRig r = full(4);
        V3Genesis.boundRequests(r.engine, BOUND / 2);
        assertEquals(BOUND, r.orders.requests().size());
        assertEquals(CoreRejectReason.TOO_MANY_PENDING_REQUESTS, create(r, r.limit(1, 1, 0, PX, ONE)));
        assertEquals("past the reserve of the new one", CoreRejectReason.TOO_MANY_PENDING_REQUESTS, cancel(r, 1, 1));
        assertEquals("duplicate", deposit(r, 1));
        r.engine.applyCoreLimitsSet(1L, 1L, 60_000L, 900_000L, 100, CoreLimits.MIN_REMEMBERED_REQUESTS, V3Genesis.USERS, V3Genesis.OPEN_ORDERS, r.now);
        assertEquals(CoreRejectReason.NONE, create(r, r.limit(1, 1, 0, PX, ONE)));
        assertEquals(CoreRejectReason.NONE, cancel(r, 1, 1));
    }

    /** An engine restored at the bound decides like the one it came from, command by command. */
    @Test
    public void aRestoredEngineDecidesTheSame() {
        final int bound = CoreLimits.MIN_REMEMBERED_REQUESTS;
        final OrderRig r = full(8, bound);
        final CoreEngine twin = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        final byte[] image = image(r);
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image), 0, image.length, twin);
        twin.verifyRestoredInvariants();
        assertEquals(bound, twin.limits().maxRememberedRequests());
        final RecordingCoreSink sink = new RecordingCoreSink();
        twin.setEventSink(sink);
        final List<BiConsumer<CoreEngine, Long>> steps = new ArrayList<>();
        for (int i = 0; i < 2 * bound / CoreLimits.RESERVE_PART; i++) {
            final CreateOrderCommand c = r.limit(1, 1, 0, PX, ONE);
            steps.add((e, now) -> e.orders().applyCreate(c, now));
            final CancelOrderCommand x = new CancelOrderCommand();
            x.reset();
            x.orderId = 1 + i % 8;
            x.userId = 1 + i % 2;
            x.requestIdHigh = 5;
            x.requestIdLow = 1 + i;
            steps.add((e, now) -> e.orders().applyCancel(x, now));
            final DepositCommand d = new DepositCommand();
            d.reset();
            d.setUserId(1);
            d.setAssetId(USD);
            d.setAmount(7);
            d.setRequestIdHigh(6);
            d.setRequestIdLow(1 + i);
            steps.add((e, now) -> e.applyCommand(CoreEngine.CMD_DEPOSIT, d, now));
        }
        for (int round = 0; round < 2; round++) {
            for (final BiConsumer<CoreEngine, Long> step : steps) {
                r.markNow();
                final int mark = sink.events().size();
                step.accept(r.engine, r.now);
                step.accept(twin, r.now);
                assertEquals(r.events(), sink.events().subList(mark, sink.events().size()));
            }
            assertTrue("full in both rounds: the deposits stay", r.orders.noRoomFor(true));
            assertArrayEquals(image(r), RecordedCatalogTest.image(twin));
            r.advance(MINUTE_US);
            r.sweep();
            twin.sweep(r.now);
        }
    }

    /** Without a bound the global gate stays shut: there is no default to fall back on. */
    @Test
    public void theGateDoesNotOpenBeforeARecordNamesTheBound() {
        final OrderRig r = OrderRig.open();
        r.engine.applyOrderEntryGate(1L, OrderEntryGate.GLOBAL, GateState.SUSPENDED, GateReason.ADMIN, r.now);
        V3Genesis.boundRequests(r.engine, 0);
        r.markNow();
        r.engine.applyOrderEntryGate(2L, OrderEntryGate.GLOBAL, GateState.OPEN, GateReason.ADMIN, r.now);
        assertEquals(List.of(new CoreEngineEvent.AdminAck(2L, 73, AdminResult.REJECTED, CoreRejectReason.LIMITS_MISSING.code(), 0L)),
                r.events());
        assertFalse(r.engine.gate().admits(1));
        assertEquals("nor is a deposit taken", "LIMITS_MISSING", deposit(r, 1));
        final byte[] image = image(r);
        final CoreEngine restored = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image), 0, image.length, restored);
        assertEquals("a missing bound stays missing", 0, restored.limits().maxRememberedRequests());
        r.engine.applyCoreLimitsSet(3L, 1L, 60_000L, 900_000L, 100, 0, V3Genesis.USERS, V3Genesis.OPEN_ORDERS, r.now);
        assertFalse(r.engine.gate().admits(1));
        r.engine.applyCoreLimitsSet(4L, 1L, 60_000L, 900_000L, 100, 1_000, V3Genesis.USERS, V3Genesis.OPEN_ORDERS, r.now);
        r.markNow();
        r.engine.applyOrderEntryGate(5L, OrderEntryGate.GLOBAL, GateState.OPEN, GateReason.ADMIN, r.now);
        assertEquals(AdminResult.ACCEPTED, r.first(CoreEngineEvent.AdminAck.class).result());
        assertTrue(r.engine.gate().admits(1));
    }

    /** The arithmetic of the largest bound: its rows, the reserve included, fit one array and leave 0.9 GB. */
    @Test
    public void theLargestBoundFitsOneImage() {
        final CoreLimits l = new CoreLimits();
        l.set(1, 60_000L, 900_000L, 0, CoreLimits.MAX_REMEMBERED_REQUESTS, 1, 1);
        assertEquals(20_000_000, l.roomForRequests(true));
        assertEquals(58, RequestTable.ENTRY_BYTES);
        assertTrue((long) l.roomForRequests(true) * RequestTable.ENTRY_BYTES < Integer.MAX_VALUE - 900_000_000L);
    }
}
