// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.CoreLimits;
import com.openexchange.core.application.engine.time.DeadlineIndex;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import org.junit.Test;

import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * (lifecycle B6/ /R-dep, critic D5): the replicated requestId table. A replay with the
 * same payload returns the stored decision (no second mutation); a different payload is a mismatch. A
 * decision is over at its time exactly, one minute for an order request and fifteen for a money request, and the rows leave
 * on the single deadline index. {@link RequestTableBoundTest} has what bounds the table.
 */
public class RequestIdTest {

    private static final long ORDER_TTL_US = CoreLimits.DEFAULT_ORDER_REQUEST_TTL_MS * 1_000L;
    private static final long MONEY_TTL_US = CoreLimits.DEFAULT_MONEY_REQUEST_TTL_MS * 1_000L;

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

    /** Whether this create is answered as a repeat; any other answer but a new acceptance fails. */
    private static boolean repeats(final OrderRig r, final CreateOrderCommand c) {
        r.markNow();
        r.create(c);
        return r.first(CoreEngineEvent.OrderAck.class).duplicate();
    }

    /** Restored members of the same image have to give the same answers and end in the same bytes. */
    private static byte[] image(final CoreEngine engine) {
        return RecordedCatalogTest.image(engine);
    }

    @Test
    public void anOrderRequestIsNewAgainExactlyAMinuteLaterSweptOrNot() {
        for (final boolean swept : new boolean[] {false, true}) {
            final OrderRig r = OrderRig.open();
            r.deposit(1, USD, 1_000 * ONE);
            final CreateOrderCommand c = r.limit(1, 1, 0, ONE, ONE);
            final long start = r.now;
            assertFalse(repeats(r, c));
            r.now = start + ORDER_TTL_US - 1;
            if (swept) {
                r.sweep();
            }
            assertTrue("one microsecond before", repeats(r, c));
            r.now = start + ORDER_TTL_US;
            if (swept) {
                r.sweep();
            }
            assertFalse("at the minute", repeats(r, c));
            assertEquals("the old row is gone, the new one counts from its own time", 1, r.orders.requests().size());
            assertEquals(1, r.engine.deadlines().size());
            assertEquals(start + 2 * ORDER_TTL_US, r.engine.deadlines().firstDeadline());
            r.now = start + 2 * ORDER_TTL_US - 1;
            r.sweep();
            assertTrue(repeats(r, c));
        }
    }

    /** After an outage every row is due and one sweep takes only a part: the answers do not depend on how far it got. */
    @Test
    public void aBacklogOfDueRowsNeverShowsInAnAnswer() {
        final OrderRig r = OrderRig.open();
        final int n = DeadlineIndex.MOST_REQUESTS + 10;
        for (int i = 0; i < n; i++) {
            depositWithId(r, i);
        }
        r.advance(MONEY_TTL_US - 1);
        assertTrue("a money request is remembered for all of its fifteen minutes", depositWithId(r, 0));
        assertTrue(depositWithId(r, n - 1));
        r.advance(1);
        r.sweep();
        assertTrue("rows are left", r.engine.sweepIsBehind());
        assertEquals(10, r.orders.requests().size());
        assertFalse("swept", depositWithId(r, 0));
        assertFalse("due and still in the table", depositWithId(r, n - 1));
        final CoreEngine restored = RecordedCatalogTest.restore(image(r.engine));
        r.sweep();
        restored.sweep(r.now);
        assertFalse(r.engine.sweepIsBehind());
        assertEquals("the two new ones", 2, r.orders.requests().size());
        assertArrayEquals("a member restored in the backlog", image(r.engine), image(restored));
        assertTrue("the sweep of the old rows did not take the new one", depositWithId(r, n - 1));
    }

    /** One key space for all kinds: whichever came first holds the id for the time of its own kind. */
    @Test
    public void anOrderAndADepositUnderOneIdNeverPassForEachOther() {
        final OrderRig r = OrderRig.open();
        r.deposit(1, USD, 1_000 * ONE);
        final CreateOrderCommand c = r.limit(1, 1, 0, ONE, ONE);
        c.requestIdHigh = 1;
        c.requestIdLow = 77;
        assertFalse(repeats(r, c));
        final long before = r.engine.account(1).available(USD);
        r.advance(ORDER_TTL_US - 1);
        r.markNow();
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(1, ONE, 77), r.now);
        assertEquals(RejectReason.REQUEST_ID_MISMATCH, r.only(CoreEngineEvent.DepositReject.class).reason());
        assertEquals("nothing credited", before, r.engine.account(1).available(USD));
        r.advance(1);
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(1, ONE, 77), r.now);
        assertEquals("credited once the order's minute is over", before + ONE, r.engine.account(1).available(USD));
        r.advance(MONEY_TTL_US - 1);
        r.markNow();
        r.create(c);
        assertEquals("the deposit holds the id for fifteen minutes", CoreRejectReason.REQUEST_ID_PAYLOAD_MISMATCH, r.reject().reason());
        r.markNow();
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(1, ONE, 77), r.now);
        assertTrue(r.only(CoreEngineEvent.DepositAck.class).duplicate());
        r.advance(1);
        assertFalse(repeats(r, c));
    }

    /** @return whether the answer was a duplicate's */
    private static boolean depositWithId(final OrderRig r, final int id) {
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setUserId(1);
        d.setAssetId(USD);
        d.setAmount(1_000 * ONE);
        d.setRequestIdHigh(5);
        d.setRequestIdLow(1 + id);
        r.markNow();
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, r.now);
        return r.first(CoreEngineEvent.DepositAck.class).duplicate();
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

    /** Money requests outlive the order requests around them, and orders and money never crowd each other out. */
    @Test
    public void moneyIsRememberedForItsOwnTime() {
        final OrderRig r = OrderRig.open();
        for (int i = 1; i <= 300; i++) {
            r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(1, 10 * ONE, i), r.now);
        }
        final var w = new com.openexchange.core.domain.commands.WithdrawCommand();
        w.reset();
        w.setUserId(1);
        w.setAssetId(USD);
        w.setAmount(ONE);
        w.setRequestIdHigh(1);
        w.setRequestIdLow(301);
        r.engine.applyCommand(CoreEngine.CMD_WITHDRAW, w, r.now);
        assertFalse(repeats(r, r.limit(1, 1, 0, ONE, ONE)));
        assertEquals(302, r.orders.requests().size());
        r.advance(ORDER_TTL_US);
        r.sweep();
        assertEquals("the order's row is gone", 301, r.orders.requests().size());
        r.advance(MONEY_TTL_US - ORDER_TTL_US - 1);
        r.sweep();
        final long before = r.engine.account(1).available(USD);
        r.markNow();
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(1, 10 * ONE, 1), r.now);
        assertTrue(r.only(CoreEngineEvent.DepositAck.class).duplicate());
        r.markNow();
        r.engine.applyCommand(CoreEngine.CMD_WITHDRAW, w, r.now);
        assertTrue(r.only(CoreEngineEvent.WithdrawAck.class).duplicate());
        assertEquals("replayed, not applied twice", before, r.engine.account(1).available(USD));
        r.advance(1);
        r.sweep();
        assertEquals(0, r.orders.requests().size());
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
