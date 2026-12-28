// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.core.application.engine.config.TestBuilds;
import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.application.engine.order.OrderEngine;
import com.openexchange.core.application.engine.order.ReleaseTestSupport;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.OrderStatus;
import com.openexchange.core.domain.ReleaseScope;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.auth.CoreSessionClasses;
import com.openexchange.core.infrastructure.generated.ExchangeHoldAction;
import com.openexchange.core.infrastructure.generated.ExchangeHoldEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static com.openexchange.core.application.engine.feed.V3Rig.USD;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.R_APPLIED;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.UP_TO;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.checkInvariants;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.funded;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.oneRelease;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.restingBuy;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.roundTrip;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * AdminCancelOrder (90) as frames: it is the owner's cancel while the exchange only cancels, it is refused at every other
 * time, and it can never do the work of a quarantine exit, nor the exit its work.
 */
public class AdminCancelTest {

    private static final int GLOBAL = OrderEntryGate.GLOBAL;
    private static final long CORR = 90_001, ADMIN = 500;
    private static final String PENDING = "PENDING_CANCEL", AGAIN = "PENDING_CANCEL again";

    private final CoreFrameEncoders enc = new CoreFrameEncoders();

    private static void send(final V3Rig r, final byte[] frame) {
        r.mark();
        r.demuxer.dispatchTrusted(new UnsafeBuffer(frame), 0, frame.length, r.now);
    }

    private static void sendAs(final V3Rig r, final SessionClass cls, final byte[] frame) {
        r.openSession(ADMIN, cls);
        r.mark();
        r.demuxer.dispatch(ADMIN, new UnsafeBuffer(frame), 0, frame.length, r.now);
    }

    private static void gate(final V3Rig r, final GateState state, final GateReason reason) {
        r.mark();
        r.adminGate(GLOBAL, state, reason);
        assertEquals(AdminResult.ACCEPTED, r.onlyAck().result());
    }

    /** A core that came from its disk and only cancels; the match engine has answered the start check. */
    private static void cancelsOnly(final V3Rig r) {
        assertTrue(r.engine.onLeadershipTerm(1, 1_064, r.now, TestBuilds.appVersion(0)));
        gate(r, GateState.SUSPENDED, GateReason.CANCELS_ONLY);
        r.engine.startCheckEntry(0, 1, r.engine.startCheck().checkTimeUs(0), r.jseq);
        r.engine.applyStartCheckReport(true, 1, r.now);
        r.operatorPasses();
        assertEquals(0, r.engine.startCheck().openChecks());
    }

    private static void hold(final V3Rig r, final ExchangeHoldAction action) {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[128]);
        new ExchangeHoldEncoder().wrapAndApplyHeader(b, 0, new MessageHeaderEncoder()).correlationId(CORR)
                .action(action).restoreId("restore-0001");
        send(r, Arrays.copyOf(b.byteArray(), MessageHeaderEncoder.ENCODED_LENGTH + ExchangeHoldEncoder.BLOCK_LENGTH));
        assertEquals(AdminResult.ACCEPTED, r.onlyAck().result());
    }

    private static String answer(final V3Rig r, final int template) {
        for (final CoreEngineEvent e : r.events()) {
            if (e instanceof CoreEngineEvent.OrderAck a) {
                assertEquals(CORR, a.correlationId());
                assertEquals(OrderStatus.PENDING_CANCEL, a.status());
                return a.duplicate() ? AGAIN : PENDING;
            }
            if (e instanceof CoreEngineEvent.OrderReject j) {
                assertEquals(CORR, j.correlationId());
                assertEquals(template, j.refTemplateId());
                return j.reason().name();
            }
        }
        throw new AssertionError("no answer: " + r.events());
    }

    private String cancel(final V3Rig r, final long request, final long user, final long order) {
        send(r, enc.adminCancel(CORR, user, order, 9, request));
        return answer(r, 90);
    }

    /** Refused with {@code reason}, one answer, and nothing in the state is another. */
    private void refused(final V3Rig r, final String reason, final long request, final long user, final long order) {
        final byte[] before = ReleaseTestSupport.image(r.engine);
        assertEquals(reason, cancel(r, request, user, order));
        assertEquals("only the answer", 1, r.events().size());
        assertArrayEquals(reason, before, ReleaseTestSupport.image(r.engine));
    }

    private static CoreEngineEvent.OrderEvent last(final V3Rig r, final EventKind kind) {
        CoreEngineEvent.OrderEvent found = null;
        for (final CoreEngineEvent.OrderEvent e : r.all(CoreEngineEvent.OrderEvent.class)) {
            found = e.kind() == kind ? e : found;
        }
        assertNotNull(kind + " in " + r.events(), found);
        return found;
    }

    private static int cancels(final V3Rig r) {
        return ReleaseTestSupport.dispatches(r, DispatchKind.CANCEL).size();
    }

    @Test
    public void outsideCancelsOnlyItIsRefused() {
        final V3Rig r = funded();
        final long h = restingBuy(r, 101);
        refused(r, "NOT_CANCELS_ONLY", 1, 1, h);
        final V3Rig suspended = r.fork();
        gate(suspended, GateState.SUSPENDED, GateReason.ADMIN);
        refused(suspended, "NOT_CANCELS_ONLY", 1, 1, h);
        cancelsOnly(r);
        gate(r, GateState.OPEN, GateReason.ADMIN);
        refused(r, "NOT_CANCELS_ONLY", 1, 1, h);
        assertFalse(r.order(h).has(CoreOrder.F_CANCEL_PENDING));
    }

    @Test
    public void aRestingOrderIsCancelledAndItsEventSaysByWhom() {
        final V3Rig r = funded();
        final long h = restingBuy(r, 101), other = restingBuy(r, 102);
        cancelsOnly(r);
        assertEquals(PENDING, cancel(r, 1, 1, h));
        assertEquals("the match engine is asked", 1, cancels(r));
        assertEquals("the holds stay", 200 * ONE, r.locked(1, USD));
        assertEquals(AGAIN, cancel(r, 1, 1, h));
        assertEquals(AGAIN, cancel(r, 2, 1, h));
        assertEquals("never asked twice", 0, cancels(r));
        roundTrip(r.engine, "while it waits");
        final V3Rig f = r.fork(), g = r.fork();
        for (final V3Rig x : new V3Rig[] {r, f, g}) {
            x.mark();
            x.terminal(h, 101, 1, V3Rig.ME_CANCELLED, 0);
            assertEquals(CoreRejectReason.CANCELLED_BY_ADMIN, last(x, EventKind.CANCELLED).reason());
            assertEquals(OrderStatus.CANCELLED, last(x, EventKind.CANCELLED).status());
            assertNull(x.order(h));
            assertNotNull(x.order(other));
            assertEquals(100 * ONE, x.locked(1, USD));
            checkInvariants(x, "ended");
        }
        assertArrayEquals("two restored cores", ReleaseTestSupport.image(f.engine), ReleaseTestSupport.image(g.engine));
        gate(r, GateState.OPEN, GateReason.ADMIN);
        assertEquals("a repeat keeps its answer after the opening", AGAIN, cancel(r, 1, 1, h));
        refused(r, "NOT_CANCELS_ONLY", 3, 1, other);
    }

    @Test
    public void aCreateWithoutAnAnswerIsForgottenFirst() {
        final V3Rig r = funded();
        final long h = r.create(r.limit(1, 0, 100 * ONE, ONE));
        cancelsOnly(r);
        assertEquals(PENDING, cancel(r, 1, 1, h));
        oneRelease(r, "the cancel", h, 0L, ReleaseScope.UP_TO);
        assertNotNull(r.order(h));
        assertEquals(100 * ONE, r.locked(1, USD));
        r.mark();
        assertTrue(r.releaseEntry(h, 0L, UP_TO, R_APPLIED));
        assertEquals(CoreRejectReason.CANCELLED_BY_ADMIN, last(r, EventKind.CANCELLED).reason());
        assertNull(r.order(h));
        assertEquals(0L, r.locked(1, USD));
        checkInvariants(r, "ended");
    }

    @Test
    public void aStopThatNeverFiredEndsAtOnce() {
        final V3Rig r = funded();
        final CreateOrderCommand c = r.limit(1, 0, 111 * ONE, ONE);
        c.orderType = OrderEngine.TYPE_STOP_LIMIT;
        c.stopPrice = 110 * ONE;
        final long h = r.create(c);
        cancelsOnly(r);
        assertEquals(PENDING, cancel(r, 1, 1, h));
        assertEquals(CoreRejectReason.CANCELLED_BY_ADMIN, last(r, EventKind.CANCELLED).reason());
        assertNull(r.order(h));
        assertEquals(0L, r.locked(1, USD));
        assertEquals(0, cancels(r));
        refused(r, "UNKNOWN_ORDER", 2, 1, h);
    }

    @Test
    public void whoeverCancelledFirstIsNamed() {
        final V3Rig r = funded();
        final long h = restingBuy(r, 101);
        cancelsOnly(r);
        send(r, enc.cancel(CORR, 1, h, 9, 1));
        assertEquals(PENDING, answer(r, 51));
        assertEquals("the owner's request id is not an ADMIN's", "REQUEST_ID_PAYLOAD_MISMATCH", cancel(r, 1, 1, h));
        assertEquals(AGAIN, cancel(r, 2, 1, h));
        r.mark();
        r.terminal(h, 101, 1, V3Rig.ME_CANCELLED, 0);
        assertEquals("the owner's own cancel", CoreRejectReason.NONE, last(r, EventKind.CANCELLED).reason());
    }

    @Test
    public void anOrderTheMatchEngineFilledFirstEndsFilled() {
        final V3Rig r = funded();
        r.twoParty();
        final long buy = 1;
        cancelsOnly(r);
        assertEquals(PENDING, cancel(r, 1, 1, buy));
        final long quantity = r.order(buy).remainingQty;
        r.mark();
        r.sellHits(1, quantity);
        final CoreEngineEvent.OrderEvent e = last(r, EventKind.FILL);
        assertEquals(CoreRejectReason.NONE, e.reason());
        assertTrue(r.all(CoreEngineEvent.OrderEvent.class).stream().noneMatch(x -> x.kind() == EventKind.CANCELLED));
        checkInvariants(r, "filled");
    }

    @Test
    public void whatItRefuses() {
        final V3Rig r = funded();
        final long h = restingBuy(r, 101);
        cancelsOnly(r);
        refused(r, "UNKNOWN_ORDER", 1, 1, h + 100);
        refused(r, "NOT_OWNER", 1, 2, h);
        refused(r, "INVALID", 1, 0, h);
        refused(r, "INVALID", 1, 1, 0);
        final byte[] before = ReleaseTestSupport.image(r.engine);
        send(r, enc.adminCancel(CORR, 1, h, 0, 0));
        assertEquals("MISSING_REQUEST_ID", answer(r, 90));
        assertArrayEquals(before, ReleaseTestSupport.image(r.engine));
        assertEquals(PENDING, cancel(r, 1, 1, h));
        final long next = r.fork().order(h).orderId;
        assertEquals("the same id for another order", "REQUEST_ID_PAYLOAD_MISMATCH", cancel(r, 1, 1, next + 1));
    }

    /** The two commands of an ADMIN: each refuses the order that is the other's, while the exchange only cancels too. */
    @Test
    public void neitherCommandDoesTheOthersWork() {
        final V3Rig r = funded();
        final long healthy = restingBuy(r, 101), stuck = restingBuy(r, 102);
        send(r, enc.quarantine(CORR, stuck));
        assertTrue(r.order(stuck).has(CoreOrder.F_QUARANTINED));
        cancelsOnly(r);
        refused(r, "NOT_OPEN", 1, 1, stuck);
        r.openSession(ADMIN, SessionClass.ADMIN);
        final byte[] before = ReleaseTestSupport.image(r.engine);
        final byte[] exit = enc.cancel(CORR, 1, healthy, 9, 2);
        r.mark();
        r.demuxer.dispatch(ADMIN, new UnsafeBuffer(exit), 0, exit.length, r.now);
        assertEquals("a wrong order id at the exit", "NOT_OPEN", answer(r, 51));
        assertArrayEquals(before, ReleaseTestSupport.image(r.engine));
        assertFalse(r.order(healthy).has(CoreOrder.F_CANCEL_PENDING));
        assertEquals(PENDING, cancel(r, 3, 1, healthy));
    }

    /** The commands share one pooled object: what one sets, the next one does not find. */
    @Test
    public void theOwnersCancelAfterItIsTheOwners() {
        final V3Rig r = funded();
        final long first = restingBuy(r, 101), second = restingBuy(r, 102);
        cancelsOnly(r);
        assertEquals(PENDING, cancel(r, 1, 1, first));
        send(r, enc.cancel(CORR, 1, second, 9, 2));
        assertEquals(PENDING, answer(r, 51));
        assertTrue(r.order(first).has(CoreOrder.F_ADMIN_CANCEL));
        assertFalse(r.order(second).has(CoreOrder.F_ADMIN_CANCEL));
    }

    @Test
    public void aHeldExchangeRefusesItAlsoWhenItOnlyCancels() {
        final V3Rig r = funded();
        final long h = restingBuy(r, 101), decided = restingBuy(r, 102);
        cancelsOnly(r);
        assertEquals(PENDING, cancel(r, 1, 1, decided));
        hold(r, ExchangeHoldAction.HOLD);
        refused(r, "EXCHANGE_HELD", 2, 1, h);
        assertEquals("a decided one keeps its answer", AGAIN, cancel(r, 1, 1, decided));
        hold(r, ExchangeHoldAction.LIFT);
        assertTrue(r.globalHas(GateReason.CANCELS_ONLY));
        assertEquals("the refusal was not remembered", PENDING, cancel(r, 2, 1, h));
    }

    /** The answers to a deposit or a withdrawal, in order. */
    private static List<String> money(final V3Rig r) {
        final List<String> found = new ArrayList<>();
        for (final CoreEngineEvent e : r.events()) {
            if (e instanceof CoreEngineEvent.DepositAck) {
                found.add("DEPOSITED");
            } else if (e instanceof CoreEngineEvent.WithdrawAck) {
                found.add("WITHDRAWN");
            } else if (e instanceof CoreEngineEvent.WithdrawReject w) {
                found.add(w.reason().name());
            } else if (e instanceof CoreEngineEvent.OrderReject o) {
                found.add(o.reason().name());
            }
        }
        return found;
    }

    /**
     * In this order: the hold is lifted, the exchange only cancels, orders are cancelled, customers' money is booked
     * with a TREASURY key, accounts are locked. TREASURY is taken before the lock and held to it after.
     */
    @Test
    public void aTreasuryKeyBooksWhileTheExchangeOnlyCancelsAndIsHeldToTheLock() {
        final V3Rig r = funded();
        final long h = restingBuy(r, 101);
        final long free = r.engine.account(1).available(USD);
        assertTrue(r.engine.onLeadershipTerm(1, 1_064, r.now, TestBuilds.appVersion(0)));
        gate(r, GateState.SUSPENDED, GateReason.CANCELS_ONLY);
        sendAs(r, SessionClass.TREASURY, enc.withdraw(CORR, 1, USD, ONE, 8, 1));
        assertEquals("not before the match engine has answered the start check", List.of("START_CHECK"), money(r));
        r.engine.startCheckEntry(0, 1, r.engine.startCheck().checkTimeUs(0), r.jseq);
        r.engine.applyStartCheckReport(true, 1, r.now);
        r.operatorPasses();
        hold(r, ExchangeHoldAction.HOLD);
        sendAs(r, SessionClass.TREASURY, enc.withdraw(CORR, 1, USD, ONE, 8, 1));
        assertEquals("not while it is held", List.of("EXCHANGE_HELD"), money(r));
        hold(r, ExchangeHoldAction.LIFT);
        assertTrue(r.globalHas(GateReason.CANCELS_ONLY));
        assertEquals(PENDING, cancel(r, 1, 1, h));

        sendAs(r, SessionClass.TREASURY, enc.deposit(CORR, 1, USD, 3 * ONE, 8, 2));
        assertEquals(List.of("DEPOSITED"), money(r));
        sendAs(r, SessionClass.TREASURY, enc.withdraw(CORR, 1, USD, ONE, 8, 1));
        assertEquals("the refused request id is taken now", List.of("WITHDRAWN"), money(r));
        assertEquals(free + 2 * ONE, r.engine.account(1).available(USD));

        send(r, enc.accountLock(CORR, 8, 3, 1, 0, 1, 1, 1));
        assertEquals(AdminResult.ACCEPTED, r.onlyAck().result());
        sendAs(r, SessionClass.TREASURY, enc.withdraw(CORR, 1, USD, ONE, 8, 4));
        assertEquals(List.of("ACCOUNT_LOCKED"), money(r));
        sendAs(r, SessionClass.TREASURY, enc.deposit(CORR, 1, USD, ONE, 8, 5));
        assertEquals("the lock refuses no deposit", List.of("DEPOSITED"), money(r));
        assertEquals(free + 3 * ONE, r.engine.account(1).available(USD));
        assertTrue("still only cancels", r.globalHas(GateReason.CANCELS_ONLY));
    }

    @Test
    public void onlyAnAdminMaySendIt() {
        for (final SessionClass cls : new SessionClass[] {SessionClass.GATEWAY, SessionClass.TREASURY, SessionClass.TOOL,
            SessionClass.BRIDGE, SessionClass.FORWARDER, SessionClass.ADMIN}) {
            final V3Rig r = funded();
            final long h = restingBuy(r, 101);
            cancelsOnly(r);
            sendAs(r, cls, enc.adminCancel(CORR, 1, h, 9, 1));
            assertEquals(cls.name(), cls == SessionClass.ADMIN, r.order(h).has(CoreOrder.F_CANCEL_PENDING));
            assertNotNull("the answer names its request", answer(r, 90));
        }
    }

    /** An ADMIN key can be limited to users: it cancels their orders and nobody else's. */
    @Test
    public void anAdminOfOtherUsersMayNotSendIt() {
        final V3Rig r = funded();
        final long h = restingBuy(r, 101);
        cancelsOnly(r);
        r.engine.sessions().open(ADMIN, ClusterPrincipal.forUsers(CoreSessionClasses.toKit(SessionClass.ADMIN), 4, 2, 9).encode());
        r.engine.sessions().open(ADMIN + 1, ClusterPrincipal.forUsers(CoreSessionClasses.toKit(SessionClass.ADMIN), 5, 1).encode());
        final byte[] before = ReleaseTestSupport.image(r.engine), frame = enc.adminCancel(CORR, 1, h, 9, 1);
        r.mark();
        r.demuxer.dispatch(ADMIN, new UnsafeBuffer(frame), 0, frame.length, r.now);
        assertEquals("NOT_OWNER", answer(r, 90));
        assertArrayEquals(before, ReleaseTestSupport.image(r.engine));
        r.mark();
        r.demuxer.dispatch(ADMIN + 1, new UnsafeBuffer(frame), 0, frame.length, r.now);
        assertEquals("the key of this user", PENDING, answer(r, 90));
    }

    /** It is remembered as a cancel is: into the reserve on top of the bound, and refused above it without a trace. */
    @Test
    public void atTheBoundOfRememberedRequestsItIsRefused() {
        final V3Rig r = funded();
        final long[] h = new long[8];
        for (int i = 0; i < h.length; i++) {
            h[i] = restingBuy(r, 101 + i);
        }
        cancelsOnly(r);
        final int bound = r.engine.orders().requests().size();
        V3Genesis.boundRequests(r.engine, bound);
        final int reserve = bound / 4;
        assertTrue("a reserve of " + reserve, reserve >= 1 && reserve < h.length);
        for (int i = 0; i < reserve; i++) {
            assertEquals("request " + i, PENDING, cancel(r, 100 + i, 1, h[i]));
        }
        refused(r, "TOO_MANY_PENDING_REQUESTS", 200, 1, h[reserve]);
        assertEquals("a remembered one has its answer", AGAIN, cancel(r, 100, 1, h[0]));
        V3Genesis.boundRequests(r.engine, bound + 1);
        assertEquals("the same request id", PENDING, cancel(r, 200, 1, h[reserve]));
    }

    /** A stop does not end while a start check is open. When it ends afterwards, it still says who cancelled it. */
    @Test
    public void aStopCancelledDuringAStartCheckEndsAfterItByTheAdmin() {
        final V3Rig r = funded();
        final CreateOrderCommand c = r.limit(1, 0, 111 * ONE, ONE);
        c.orderType = OrderEngine.TYPE_STOP_LIMIT;
        c.stopPrice = 110 * ONE;
        final long h = r.create(c);
        assertTrue(r.engine.onLeadershipTerm(1, 1_064, r.now, TestBuilds.appVersion(0)));
        gate(r, GateState.SUSPENDED, GateReason.CANCELS_ONLY);
        assertEquals(PENDING, cancel(r, 1, 1, h));
        assertNotNull("it waits", r.order(h));
        assertEquals("its hold too", true, r.locked(1, USD) > 0);
        for (final V3Rig x : new V3Rig[] {r, r.fork()}) {
            x.mark();
            x.engine.startCheckEntry(0, 1, x.engine.startCheck().checkTimeUs(0), x.jseq);
            x.engine.applyStartCheckReport(true, 1, x.now);
            x.operatorPasses();
            x.now += 10;
            x.engine.sweep(x.now);
            assertEquals(CoreRejectReason.CANCELLED_BY_ADMIN, last(x, EventKind.CANCELLED).reason());
            assertNull(x.order(h));
            assertEquals(0L, x.locked(1, USD));
            checkInvariants(x, "after the check");
        }
    }

    /** The order's own time comes while the cancel is on its way: it expired, and nobody is named. */
    @Test
    public void anOrderWhoseTimeCameFirstEndsExpiredWithoutAReason() {
        final V3Rig r = funded();
        final CreateOrderCommand c = r.limit(1, 0, 100 * ONE, ONE);
        c.timeInForce = OrderEngine.TIF_GTD;
        c.expiresAtUs = r.now + 1_000;
        final long h = r.create(c);
        r.ack(h, 0, 101);
        cancelsOnly(r);
        assertEquals(PENDING, cancel(r, 1, 1, h));
        r.now += 2_000;
        r.mark();
        r.engine.sweep(r.now);
        r.terminal(h, 101, 1, V3Rig.ME_CANCELLED, 0);
        assertEquals(CoreRejectReason.NONE, last(r, EventKind.EXPIRED).reason());
        assertTrue(r.all(CoreEngineEvent.OrderEvent.class).stream().noneMatch(e -> e.kind() == EventKind.CANCELLED));
        assertEquals(0L, r.locked(1, USD));
    }

    @Test
    public void aRequestIsNotRememberedWhenACancelWasOnItsWay() {
        final V3Rig r = funded();
        final long h = restingBuy(r, 101);
        cancelsOnly(r);
        assertEquals(PENDING, cancel(r, 1, 1, h));
        assertEquals(AGAIN, cancel(r, 2, 1, h));
        gate(r, GateState.OPEN, GateReason.ADMIN);
        assertEquals(AGAIN, cancel(r, 1, 1, h));
        assertEquals("NOT_CANCELS_ONLY", cancel(r, 2, 1, h));
    }

    /**
     * An accepted cancel that the match engine refused, of an order it still has: no later cancel sends anything. The way out is
     * the quarantine and its exit, for the owner's cancel and for an ADMIN's.
     */
    @Test
    public void aRefusedCancelIsLeftByTheQuarantineExit() {
        for (final boolean admin : new boolean[] {false, true}) {
            for (final int result : new int[] {1, 4, 5, 6, 7, 8}) {
                final String what = (admin ? "ADMIN" : "owner") + ", result " + result;
                final V3Rig r = funded();
                final long h = restingBuy(r, 101);
                if (admin) {
                    cancelsOnly(r);
                }
                send(r, admin ? enc.adminCancel(CORR, 1, h, 9, 1) : enc.cancel(CORR, 1, h, 9, 1));
                assertEquals(PENDING, answer(r, admin ? 90 : 51));
                assertTrue(r.outcome(h, r.order(h).attempt, V3Rig.KIND_CANCEL, result, 0, 0, false));
                assertTrue(what, r.order(h).has(CoreOrder.F_CANCEL_PENDING));
                assertFalse(what, r.order(h).has(CoreOrder.F_DISPATCH_PENDING));
                send(r, enc.cancel(CORR, 1, h, 9, 2));
                assertEquals(what, AGAIN, answer(r, 51));
                assertEquals(what + ": nothing is sent", 0, cancels(r));
                assertEquals(100 * ONE, r.locked(1, USD));
                send(r, enc.quarantine(CORR, h));
                sendAs(r, SessionClass.ADMIN, enc.cancel(CORR, 1, h, 9, 3));
                assertEquals(what, PENDING, answer(r, 51));
                assertEquals(what + ": a new cancel", 1, cancels(r));
                assertEquals("still locked", 100 * ONE, r.locked(1, USD));
                r.mark();
                r.terminal(h, 101, 1, V3Rig.ME_CANCELLED, 0);
                assertEquals(what, admin ? CoreRejectReason.CANCELLED_BY_ADMIN : CoreRejectReason.NONE, last(r, EventKind.CANCELLED).reason());
                assertNull(what, r.order(h));
                assertEquals(what, 0L, r.locked(1, USD));
                checkInvariants(r, what);
            }
        }
    }

    @Test
    public void anImageWithTheMarkAndNoCancelIsRefused() {
        final V3Rig r = funded();
        r.order(restingBuy(r, 101)).set(CoreOrder.F_ADMIN_CANCEL);
        final byte[] image = ReleaseTestSupport.image(r.engine);
        final IllegalStateException e = assertThrows(IllegalStateException.class, () -> ReleaseTestSupport.restore(image));
        assertTrue(e.getMessage(), e.getMessage().contains("without the cancel request"));
        assertEquals(List.of(1 << 10), List.of(CoreOrder.F_ADMIN_CANCEL));
    }
}
