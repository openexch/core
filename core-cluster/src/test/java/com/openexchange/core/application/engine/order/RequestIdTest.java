// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import org.junit.Test;

import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * (lifecycle B6/ /R-dep, critic D5): the replicated requestId table. A replay with the
 * same payload returns the stored decision (no second mutation); a different payload is a mismatch; the
 * table is bounded per user and swept by TTL on the single deadline index.
 */
public class RequestIdTest {

    @Test
    public void redC1b_sameRequestSamePayloadReplaysTheDecision() {
        final OrderRig r = OrderRig.open();
        r.deposit(1, USD, 1_000 * ONE);
        final CreateOrderCommand c = r.limit(1, 1, 0, 100 * ONE, ONE);
        c.clientOrderIdLow = 1;
        r.markNow();
        r.create(c);
        final CoreEngineEvent.OrderAck first = r.first(CoreEngineEvent.OrderAck.class);
        assertEquals(4, r.events().size()); // balance (the hold), dispatch, ack, event
        r.markNow();
        r.create(c); // byte-equal retry (same requestId, same payload)
        final CoreEngineEvent.OrderAck second = r.only(CoreEngineEvent.OrderAck.class);
        assertTrue(second.duplicate());
        assertEquals(first.orderId(), second.orderId());
        assertEquals("one record, one hold, one dispatch", 1, r.orders.orders().size());
        assertEquals(100 * ONE, r.engine.account(1).locked(USD));
        assertEquals(1, r.engine.getDispatchSeq());
        assertEquals("a replay consumes no rate budget", 1, r.orders.user(1).secCount);
    }

    @Test
    public void redC1c_sameRequestDifferentPayloadIsAMismatch() {
        final OrderRig r = OrderRig.open();
        r.deposit(1, USD, 1_000 * ONE);
        final CreateOrderCommand c = r.limit(1, 1, 0, 100 * ONE, ONE);
        r.create(c);
        c.quantity = 2 * ONE; // same requestId, different payload
        r.markNow();
        r.create(c);
        assertEquals(CoreRejectReason.REQUEST_ID_PAYLOAD_MISMATCH, r.reject().reason());
        assertEquals(1, r.orders.orders().size());
        assertEquals(100 * ONE, r.engine.account(1).locked(USD));
    }

    @Test
    public void aRejectedDecisionIsReplayedToo() {
        final OrderRig r = OrderRig.open();
        r.deposit(1, USD, 50 * ONE);
        final CreateOrderCommand c = r.limit(1, 1, 0, 100 * ONE, ONE);
        r.markNow();
        r.create(c);
        assertEquals(CoreRejectReason.INSUFFICIENT_FUNDS, r.reject().reason());
        r.deposit(1, USD, 1_000 * ONE); // now it would pass...
        r.markNow();
        r.create(c);
        assertEquals("...but the stored decision stands for this requestId", CoreRejectReason.INSUFFICIENT_FUNDS, r.reject().reason());
        assertEquals(0, r.orders.orders().size());
    }

    @Test
    public void perUserCapAndTtlSweep() {
        final OrderRig r = OrderRig.open();
        r.deposit(1, USD, 1_000_000 * ONE);
        for (int i = 0; i < RequestTable.DEFAULT_PER_USER_CAP; i++) {
            final CreateOrderCommand c = r.limit(1, 1, 0, ONE, ONE);
            c.requestIdLow = 10_000 + i;
            c.clientOrderIdLow = 10_000 + i;
            r.create(c);
            r.advanceMs(1_000); // stay under the rate limit
        }
        assertEquals(RequestTable.DEFAULT_PER_USER_CAP, r.orders.requests().countFor(1));
        r.markNow();
        final CreateOrderCommand over = r.limit(1, 1, 0, ONE, ONE);
        over.requestIdLow = 99_999;
        r.create(over);
        assertEquals(CoreRejectReason.TOO_MANY_PENDING_REQUESTS, r.reject().reason());
        assertEquals(RequestTable.DEFAULT_PER_USER_CAP, r.orders.requests().countFor(1));
        // every entry sits on the deadline index; the sweep at TTL drops them in order
        assertTrue(r.engine.deadlines().size() >= RequestTable.DEFAULT_PER_USER_CAP);
        r.advanceMs(RequestTable.DEFAULT_TTL_MS);
        r.sweep();
        assertEquals(0, r.orders.requests().countFor(1));
        assertNull(r.orders.requests().get(1, 0xABCDL, 10_000));
        r.markNow();
        r.create(over);
        assertEquals("after the TTL the request is new again", 1, r.count(CoreEngineEvent.OrderAck.class));
    }

    @Test
    public void redDep_depositWithARequestIdIsCreditedOnce() {
        final OrderRig r = OrderRig.open();
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setCorrelationId(1);
        d.setUserId(3);
        d.setAssetId(USD);
        d.setAmount(10 * ONE);
        d.setRequestIdHigh(1);
        d.setRequestIdLow(1);
        r.markNow();
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, r.now);
        assertFalse(r.first(CoreEngineEvent.DepositAck.class).duplicate());
        r.markNow();
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, r.now);
        assertTrue("replayed ack", r.only(CoreEngineEvent.DepositAck.class).duplicate());
        assertEquals(10 * ONE, r.engine.account(3).available(USD));
        d.setAmount(20 * ONE);
        r.markNow();
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, r.now);
        assertEquals(RejectReason.REQUEST_ID_MISMATCH, r.only(CoreEngineEvent.DepositReject.class).reason());
        assertEquals(10 * ONE, r.engine.account(3).available(USD));
    }

    @Test
    public void aRejectedDepositEmitsATypedReject() {
        final OrderRig r = OrderRig.open();
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setCorrelationId(2);
        d.setUserId(4);
        d.setAssetId(USD);
        d.setAmount(0);
        r.markNow();
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, r.now);
        assertEquals(RejectReason.INVALID_AMOUNT, r.only(CoreEngineEvent.DepositReject.class).reason());
        assertNull("still no account on a reject", r.engine.account(4));
    }

    private static DepositCommand deposit(final long user, final long amount, final long requestLow) {
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setCorrelationId(requestLow);
        d.setUserId(user);
        d.setAssetId(USD);
        d.setAmount(amount);
        d.setRequestIdHigh(1);
        d.setRequestIdLow(requestLow);
        return d;
    }

    /** Deposits and withdrawals are remembered for the TTL, but only orders use up the per-user order cap. */
    @Test
    public void moneyRequestsTakeNothingFromTheOrderCap() {
        final OrderRig r = OrderRig.open();
        final int cap = RequestTable.DEFAULT_PER_USER_CAP;
        for (int i = 1; i <= cap; i++) {
            r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(1, 10 * ONE, i), r.now);
        }
        final var w = new com.openexchange.core.domain.commands.WithdrawCommand();
        w.reset();
        w.setUserId(1);
        w.setAssetId(USD);
        w.setAmount(ONE);
        w.setRequestIdHigh(1);
        w.setRequestIdLow(cap + 1);
        r.engine.applyCommand(CoreEngine.CMD_WITHDRAW, w, r.now);
        assertEquals("every money decision is remembered", cap + 1, r.orders.requests().size());
        r.markNow();
        r.create(r.limit(1, 1, 0, ONE, ONE));
        assertEquals("the order is accepted: " + r.events(), 1, r.count(CoreEngineEvent.OrderAck.class));
        assertEquals("one order request counted", 1, r.orders.requests().countFor(1));
        // the count is derived from the rows, so a restored engine counts the same
        assertEquals(1, RecordedCatalogTest.restore(RecordedCatalogTest.image(r.engine)).orders().requests().countFor(1));
        // a money request is still replayed, not applied twice
        final long before = r.engine.account(1).available(USD);
        r.markNow();
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(1, 10 * ONE, 1), r.now);
        assertTrue(r.only(CoreEngineEvent.DepositAck.class).duplicate());
        assertEquals(before, r.engine.account(1).available(USD));
        // the TTL drops both kinds and the count ends at zero
        r.advanceMs(RequestTable.DEFAULT_TTL_MS);
        r.sweep();
        assertEquals(0, r.orders.requests().size());
        assertEquals(0, r.orders.requests().countFor(1));
    }

    /** Users are positive: a deposit to any other id is answered and leaves the whole state as it was. */
    @Test
    public void aDepositToAUserIdThatIsNotPositiveChangesNothing() {
        final OrderRig r = OrderRig.open();
        r.deposit(1, USD, ONE);
        final byte[] before = RecordedCatalogTest.image(r.engine);
        for (final long user : new long[] {0L, -1L, Long.MIN_VALUE}) {
            r.markNow();
            r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(user, 10 * ONE, 77), r.now);
            final CoreEngineEvent.OrderReject reject = r.only(CoreEngineEvent.OrderReject.class);
            assertEquals("the refusal is the only event", 1, r.events().size());
            assertEquals(CoreRejectReason.INVALID, reject.reason());
            assertEquals("it names the Deposit template", 1, reject.refTemplateId());
            assertEquals(77L, reject.correlationId());
            assertNull("no account for user " + user, r.engine.account(user));
            org.junit.Assert.assertArrayEquals("no state for user " + user, before, RecordedCatalogTest.image(r.engine));
        }
        assertEquals("each refusal is counted", 3L, r.engine.getUnauthorisedCount());
    }
}
