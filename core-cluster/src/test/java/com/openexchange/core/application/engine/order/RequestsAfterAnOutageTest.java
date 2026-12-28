// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.CoreLimits;
import com.openexchange.core.application.engine.config.TestBuilds;
import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.domain.commands.WithdrawCommand;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static com.openexchange.core.application.engine.feed.V3Rig.USD;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.image;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The time in which the cluster did not run does not count for the remembered requests: a command repeated after an outage
 * or a restore gets its old answer, and nothing is booked twice.
 */
public class RequestsAfterAnOutageTest {

    private static final long SECOND = 1_000_000L, MINUTE = 60 * SECOND, HOUR = 60 * MINUTE;

    /** Order and money requests have the same time, the longest an order request can have. */
    private static V3Rig funded() {
        final V3Rig r = ReleaseTestSupport.funded();
        final var l = r.engine.limits();
        r.engine.restoreLimits(l.version(), CoreLimits.MAX_ORDER_REQUEST_TTL_MS, CoreLimits.MAX_ORDER_REQUEST_TTL_MS,
                l.orderEventRingCapacity(), l.maxRememberedRequests(), l.maxUsers(), l.maxOpenOrders());
        return r;
    }

    private static DepositCommand deposit() {
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setCorrelationId(11);
        d.setUserId(1);
        d.setAssetId(USD);
        d.setAmount(5 * ONE);
        d.setRequestIdHigh(0x55);
        d.setRequestIdLow(1);
        return d;
    }

    private static WithdrawCommand withdraw() {
        final WithdrawCommand w = new WithdrawCommand();
        w.reset();
        w.setCorrelationId(12);
        w.setUserId(1);
        w.setAssetId(USD);
        w.setAmount(3 * ONE);
        w.setRequestIdHigh(0x56);
        w.setRequestIdLow(1);
        return w;
    }

    /** One of each kind. The create is answered, so that a second one would be seen as a second order. */
    private static CreateOrderCommand send(final V3Rig r) {
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(), r.now);
        r.engine.applyCommand(CoreEngine.CMD_WITHDRAW, withdraw(), r.now);
        final CreateOrderCommand c = r.limit(1, 0, 100 * ONE, ONE);
        r.create(c);
        return c;
    }

    private static void term(final V3Rig r, final long term) {
        assertTrue(r.engine.onLeadershipTerm(term, 1_000 + 64 * term, r.now, TestBuilds.appVersion(0)));
    }

    private static void repeatedIsAnsweredFromMemory(final String what, final V3Rig r, final CreateOrderCommand c) {
        final long money = r.total(1, USD), orders = r.engine.getNextOrderId();
        r.mark();
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(), r.now);
        r.engine.applyCommand(CoreEngine.CMD_WITHDRAW, withdraw(), r.now);
        r.engine.orders().applyCreate(c, r.now);
        assertEquals(what + ": the money moved once", money, r.total(1, USD));
        assertEquals(what + ": no second order", orders, r.engine.getNextOrderId());
        assertTrue(what, r.first(CoreEngineEvent.DepositAck.class).duplicate());
        assertTrue(what, r.first(CoreEngineEvent.WithdrawAck.class).duplicate());
        assertTrue(what, r.first(CoreEngineEvent.OrderAck.class).duplicate());
    }

    private static RequestTable.Entry remembered(final V3Rig r) {
        return r.engine.orders().requests().get(1, 0x55, 1);
    }

    private static List<String> deadlines(final V3Rig r) {
        final List<String> out = new ArrayList<>();
        r.engine.deadlines().forEach((d, id, k) -> out.add(d + ":" + id + ":" + k));
        return out;
    }

    private static void same(final String what, final V3Rig a, final V3Rig b) {
        assertArrayEquals(what, image(a.engine), image(b.engine));
        assertEquals(what, deadlines(a), deadlines(b));
        assertEquals(what, a.engine.deadlines().firstDeadline(), b.engine.deadlines().firstDeadline());
    }

    @Test
    public void aRepeatedCommandIsKnownAfterAnOutageAndAfterARestore() {
        final V3Rig live = funded();
        final CreateOrderCommand c = send(live);
        final V3Rig restored = live.fork();
        for (final V3Rig r : new V3Rig[] {live, restored}) {
            r.now += 30 * 24 * HOUR;
            term(r, 1);
            r.engine.sweep(r.now);
            repeatedIsAnsweredFromMemory(r == live ? "outage" : "restore", r, c);
        }
        same("the member that was restored", live, restored);
    }

    @Test
    public void whatIsLeftOfTheTimeIsTheSameAfterTwoOutagesWithASnapshotBetween() {
        final V3Rig live = funded();
        final CreateOrderCommand c = send(live);
        final long ttl = live.engine.limits().moneyRequestTtlMs() * 1_000L;
        final long ends = live.now + ttl;
        live.now += 2 * MINUTE;
        live.engine.sweep(live.now);
        live.now += 5 * HOUR;
        term(live, 1);
        assertEquals(ends + 5 * HOUR, remembered(live).expiresAtUs);
        live.now += 2 * MINUTE;
        live.engine.sweep(live.now);

        final V3Rig restored = live.fork();
        same("restored between the two", live, restored);
        for (final V3Rig r : new V3Rig[] {live, restored}) {
            r.now += 7 * HOUR;
            term(r, 2);
            r.engine.sweep(r.now);
            assertEquals(ends + 12 * HOUR, remembered(r).expiresAtUs);
            repeatedIsAnsweredFromMemory("the second outage", r, c);
            // a request of now has the ordinary time, beside the older ones
            final DepositCommand later = deposit();
            later.setRequestIdLow(2);
            r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, later, r.now);
        }
        same("after both", live, restored);
        same("and restored again", live, live.fork());

        // it ran for four minutes; the rest of the time is still there, and then it is over
        for (final V3Rig r : new V3Rig[] {live, restored}) {
            r.now += ttl - 4 * MINUTE - 1;
            r.engine.sweep(r.now);
            assertNotNull("one tick before its end", remembered(r));
            r.now += 1;
            assertEquals("the three of then, not the one of after the outage", 3, r.engine.sweep(r.now));
            assertNull(remembered(r));
        }
        same("at the end", live, restored);
    }

    /** A request with ten seconds left lives through an outage of any length and has ten seconds left after it. */
    @Test
    public void everyGapBeforeATermIsGivenBack() {
        for (final long gap : new long[] {1, 2 * SECOND, 59 * SECOND, MINUTE, 61 * SECOND}) {
            final V3Rig r = funded();
            final CreateOrderCommand c = send(r);
            final long ends = remembered(r).expiresAtUs;
            r.now = ends - 10 * SECOND;
            r.engine.sweep(r.now);
            r.now += gap;
            term(r, 1);
            assertEquals("gap " + gap, ends + gap, remembered(r).expiresAtUs);
            r.now += 10 * SECOND - 1;
            assertEquals("gap " + gap, 0, r.engine.sweep(r.now));
            repeatedIsAnsweredFromMemory("gap " + gap, r, c);
            same("gap " + gap, r, r.fork());
            r.now += 1;
            assertEquals("gap " + gap, 3, r.engine.sweep(r.now));
        }
    }

    @Test
    public void threeElectionsInARowGiveBackEachGapOnce() {
        final V3Rig r = funded();
        final CreateOrderCommand c = send(r);
        final long start = r.now, ends = remembered(r).expiresAtUs;
        for (int i = 1; i <= 3; i++) {
            r.now += i * SECOND;
            term(r, i);
            assertEquals("term " + i, ends + r.now - start, remembered(r).expiresAtUs);
        }
        assertEquals(ends + 6 * SECOND, remembered(r).expiresAtUs);
        assertFalse("the image has it already", r.engine.onLeadershipTerm(3, 1_000 + 64 * 3, r.now + HOUR, TestBuilds.appVersion(0)));
        assertEquals("a term handed over twice counts once", ends + 6 * SECOND, remembered(r).expiresAtUs);
        repeatedIsAnsweredFromMemory("three elections", r, c);
        same("restored", r, r.fork());
    }

    /** The clock of the new leader is behind: the log time stands still, and no time is given or taken. */
    @Test
    public void aTermBeforeTheLastLogTimeChangesNoDeadline() {
        final V3Rig r = funded();
        send(r);
        final long ends = remembered(r).expiresAtUs, last = r.now;
        for (int i = 1; i <= 2; i++) {
            r.now = last - (2 - i) * 5 * SECOND; // five seconds behind, then level
            term(r, i);
            assertEquals(ends, remembered(r).expiresAtUs);
            assertEquals(last, r.engine.getLastLogTime());
        }
        r.now = last + SECOND;
        term(r, 3);
        assertEquals("from the last log time, not from the term before", ends + SECOND, remembered(r).expiresAtUs);
        same("restored", r, r.fork());
    }

    @Test
    public void aGoodTillDateOrderEndsInTheFirstSweepAfterTheOutage() {
        final V3Rig r = funded();
        final CreateOrderCommand c = r.limit(1, 0, 100 * ONE, ONE);
        c.timeInForce = OrderEngine.TIF_GTD;
        c.expiresAtUs = r.now + 10 * MINUTE;
        final long h = r.create(c);
        r.ack(h, 0, 101);
        r.now += HOUR;
        term(r, 1);
        assertEquals(c.expiresAtUs, r.engine.deadlines().firstDeadline());
        assertEquals("the order alone", 1, r.engine.sweep(r.now));
        assertTrue(r.order(h).has(CoreOrder.F_EXPIRY_REQUESTED));
    }

    /** The lift gives back the whole time of the hold, an outage in it included. */
    @Test
    public void anOutageWhileHeldCountsOnce() {
        for (final long outage : new long[] {2 * SECOND, 59 * SECOND, 3 * HOUR}) {
            final V3Rig r = funded();
            final CreateOrderCommand c = send(r);
            final long ends = remembered(r).expiresAtUs;
            r.engine.applyExchangeHold(1, false, "restore-0001", r.now);
            final long heldAt = r.now;
            r.now += outage;
            term(r, 1);
            assertEquals("not yet", ends, remembered(r).expiresAtUs);
            r.now += HOUR;
            r.engine.applyExchangeHold(2, true, "restore-0001", r.now);
            assertEquals(ends + outage + HOUR, remembered(r).expiresAtUs);
            assertEquals(ends + r.now - heldAt, remembered(r).expiresAtUs);
            repeatedIsAnsweredFromMemory("after the lift", r, c);
            same("restored", r, r.fork());
            r.now += SECOND;
            term(r, 2);
            assertEquals("after the lift a term gives its own gap", ends + outage + HOUR + SECOND, remembered(r).expiresAtUs);
        }
    }

    @Test
    public void aTimeWithoutAnEndStaysOne() {
        final V3Rig r = funded();
        final RequestTable.Entry never = new RequestTable.Entry();
        never.userId = 9;
        never.high = 9;
        never.low = 9;
        never.requestSeq = r.engine.orders().requests().nextRequestSeq();
        never.expiresAtUs = Long.MAX_VALUE;
        never.kind = RequestTable.KIND_DEPOSIT;
        r.engine.orders().requests().setNextRequestSeq(never.requestSeq + 1);
        r.engine.orders().restoreRequest(never);
        r.now += HOUR;
        term(r, 1);
        assertEquals(Long.MAX_VALUE, r.engine.orders().requests().get(9, 9, 9).expiresAtUs);
        assertEquals(Long.MAX_VALUE, r.engine.deadlines().firstDeadline());
        assertEquals(0, r.engine.sweep(r.now));
        same("restored", r, r.fork());
    }
}
