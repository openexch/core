// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.config.CoreLimits;
import com.openexchange.core.application.engine.order.OrderEngine.ExitAnswer;
import com.openexchange.core.application.engine.order.OrderEngine.ExitResult;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.OrderStatus;
import com.openexchange.core.domain.commands.AmendOrderCommand;
import com.openexchange.core.domain.commands.CancelOrderCommand;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import org.junit.Test;

import static com.openexchange.core.application.engine.order.OrderRig.BTC;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;
import static com.openexchange.core.application.engine.order.OutcomeFeed.APPLIED;
import static com.openexchange.core.application.engine.order.OutcomeFeed.CAPACITY;
import static com.openexchange.core.application.engine.order.OutcomeFeed.CONFLICT;
import static com.openexchange.core.application.engine.order.OutcomeFeed.KIND_AMEND;
import static com.openexchange.core.application.engine.order.OutcomeFeed.KIND_CANCEL;
import static com.openexchange.core.application.engine.order.OutcomeFeed.KIND_CREATE;
import static com.openexchange.core.application.engine.order.OutcomeFeed.ME_CANCELLED;
import static com.openexchange.core.application.engine.order.OutcomeFeed.ME_FILLED;
import static com.openexchange.core.application.engine.order.OutcomeFeed.NOT_OWNER;
import static com.openexchange.core.application.engine.order.OutcomeFeed.REJECTED;
import static com.openexchange.core.application.engine.order.OutcomeFeed.UNKNOWN_LEG;
import static com.openexchange.core.application.engine.order.OutcomeFeed.UNKNOWN_MARKET;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The operator's exit from a quarantine: every refusal leaves the state image as it was, every way the order can end
 * while the exit is at work frees exactly the rest of its hold, and every refusal of the matching engine leaves the order
 * quarantined and open to a second exit. The hold is never released by the exit itself.
 *
 * <p>User 1 holds 1000 USD and buys on order 1, user 2 holds 10 BTC and sells. {@link #at()} moves the log time between two
 * inputs, so an answer of the engine never lands in the apply that asked for it.</p>
 */
public class QuarantineExitTest {

    private static final int RELEASED = 7;
    private static final int INVALID = 8;
    private static final long BUYER = 1;
    private static final long SELLER = 2;
    private static final long ORDER = 1;
    private static final long LEG = 77;
    private static final long NEW_LEG = 78;
    private static final long SELL_LEG = 88;
    private static final long PX = 100 * ONE;
    private static final long FUNDS = 1_000 * ONE;

    private OrderRig r = funded();
    private long tradeId = 1;
    private long egress = 1_000_000;

    private static OrderRig funded() {
        final OrderRig r = OrderRig.open();
        r.deposit(BUYER, USD, FUNDS);
        r.deposit(SELLER, BTC, 10 * ONE);
        return r;
    }

    // ---------------------------------------------------------------- inputs

    /** The next input is a later log entry; the money invariants hold in between. */
    private void at() {
        LifecycleInvariants.check(r, new long[] {FUNDS, 10 * ONE});
        r.advance(1);
        r.markNow();
    }

    private void restart() {
        r = funded();
        tradeId = 1;
    }

    /** Order 1: BUY 100 x {@code qty}; the leg is learned unless {@code acked} is false. */
    private void buy(final long qty, final boolean acked) {
        r.create(r.limit(BUYER, 1, 0, PX, qty));
        at();
        if (acked) {
            OutcomeFeed.ack(r, ORDER, LEG);
            at();
        }
    }

    private void quarantine() {
        r.orders.applyQuarantine(0x74, ORDER, r.now);
        assertEquals(AdminResult.ACCEPTED, r.first(CoreEngineEvent.AdminAck.class).result());
        at();
    }

    private static CancelOrderCommand exitCommand(final long user, final long order, final long high, final long low) {
        final CancelOrderCommand c = new CancelOrderCommand();
        c.reset();
        c.correlationId = 0xE0 + low;
        c.userId = user;
        c.orderId = order;
        c.requestIdHigh = high;
        c.requestIdLow = low;
        return c;
    }

    private ExitAnswer exit(final long request) {
        return r.orders.applyQuarantineExit(exitCommand(BUYER, ORDER, 0xE1L, request), r.now);
    }

    /** An exit that must be {@code result}; the hold and the quarantine are as before it. */
    private void exits(final long request, final ExitResult result) {
        final long locked = locked();
        final long available = available();
        final ExitAnswer a = exit(request);
        assertEquals("" + r.events(), new ExitAnswer(result, CoreRejectReason.NONE), a);
        assertEquals("the exit releases nothing", locked, locked());
        assertEquals("the exit releases nothing", available, available());
        final CoreEngineEvent.OrderAck ack = r.first(CoreEngineEvent.OrderAck.class);
        assertEquals(OrderStatus.PENDING_CANCEL, ack.status());
        assertEquals(result == ExitResult.DUPLICATE, ack.duplicate());
        assertEquals(result == ExitResult.SENT ? 1 : 0, OutcomeFeed.trading(r));
        assertTrue("the order stays quarantined until it ends", order().has(CoreOrder.F_QUARANTINED));
        assertEquals(1, r.orders.quarantinedLive());
        at();
    }

    /**
     * An exit that must be refused with {@code reason}, with the whole state image as before it. The log time is taken
     * first: it moves with every command, a refused one included.
     */
    private void refused(final CancelOrderCommand c, final CoreRejectReason reason) {
        r.engine.observeLogTime(r.now);
        final byte[] before = new FeedRig(r).image();
        r.markNow();
        final ExitAnswer a = r.orders.applyQuarantineExit(c, r.now);
        assertEquals(new ExitAnswer(ExitResult.REFUSED, reason), a);
        final CoreEngineEvent.OrderReject rej = r.only(CoreEngineEvent.OrderReject.class);
        assertEquals(reason, rej.reason());
        assertEquals(51, rej.refTemplateId());
        assertEquals(c.correlationId, rej.correlationId());
        assertArrayEquals("a refused exit changes nothing (" + reason + ")", before, new FeedRig(r).image());
    }

    private void cancelOutcome(final int result) {
        final CoreOrder o = order();
        OutcomeFeed.outcome(r, ORDER, BUYER, 1, o.attempt, KIND_CANCEL, result, 0L, o.currentLegId, 0);
    }

    /** User 2 sells {@code qty} at {@code px} into leg {@code leg} of order 1. */
    private void sold(final long leg, final long px, final long qty) {
        r.create(r.limit(SELLER, 1, 1, px, qty));
        final long id = r.engine.getNextOrderId() - 1;
        OutcomeFeed.ack(r, id, SELL_LEG + id);
        r.markNow();
        OutcomeFeed.trade(r, tradeId++, 1, id, SELL_LEG + id, SELLER, ORDER, leg, BUYER, px, qty, false);
        assertEquals("the trade settled: " + r.events(), 0, r.count(CoreEngineEvent.SettleRejected.class));
    }

    private void amend(final long price, final long clientId) {
        final AmendOrderCommand c = new AmendOrderCommand();
        c.reset();
        c.correlationId = 0xA0;
        c.userId = BUYER;
        c.orderId = ORDER;
        c.requestIdHigh = 0xA1L;
        c.requestIdLow = 1;
        c.newPrice = price;
        c.newClientOrderIdLow = clientId;
        r.orders.applyAmend(c, r.now);
        assertEquals("the amend went out: " + r.events(), DispatchKind.AMEND, OutcomeFeed.firstTrading(r).kind());
        at();
    }

    private void amendOutcome(final int result, final boolean oldCancelled) {
        final CoreOrder o = order();
        r.orders.applyOutcome(++egress, ORDER, ((long) o.attempt << 2) | KIND_AMEND, BUYER, ORDER, LEG, 0L, 0L, 0L, 1,
                KIND_AMEND, result, result == APPLIED ? NEW_LEG : 0L, 0, r.now, 0L, r.now, oldCancelled);
    }

    // ---------------------------------------------------------------- reads

    private CoreOrder order() {
        return OutcomeFeed.live(r, ORDER);
    }

    private long locked() {
        return r.engine.account(BUYER).locked(USD);
    }

    private long available() {
        return r.engine.account(BUYER).available(USD);
    }

    /** The one cancel sent since the mark, for {@code leg}. */
    private void sentCancel(final long leg) {
        assertEquals("one command to the engine: " + r.events(), 1, OutcomeFeed.trading(r));
        final CoreEngineEvent.MeDispatch d = OutcomeFeed.firstTrading(r);
        assertEquals(DispatchKind.CANCEL, d.kind());
        assertEquals("the cancel names the resting leg", leg, d.oldOrderId());
        assertEquals(((long) order().attempt << 2) | KIND_CANCEL, d.commandIdLow());
        assertFalse("sent, so nothing waits any more", order().has(CoreOrder.F_EXIT_WAITING));
        assertEquals(1, OutcomeFeed.kindCount(r, ORDER, EventKind.DISPATCHED));
    }

    /** Order 1 ended since the mark by {@code kind}: one terminal event, no hold, {@code spent} USD gone for good. */
    private void ended(final EventKind kind, final long spent) {
        assertNull("the order left the book: " + r.events(), r.orders.orders().get(ORDER));
        assertEquals("one terminal event: " + r.events(), 1, OutcomeFeed.kindCount(r, ORDER, kind));
        assertEquals("nothing of the order stays locked", 0L, locked());
        assertEquals("the rest is available again", FUNDS - spent, available());
        assertEquals("the gauge falls with the order", 0, r.orders.quarantinedLive());
        at();
    }

    // ---------------------------------------------------------------- the judgement, row by row

    @Test
    public void everyRefusalLeavesTheStateAsItWas() {
        buy(2 * ONE, true);
        refused(exitCommand(BUYER, ORDER, 0, 0), CoreRejectReason.MISSING_REQUEST_ID);
        refused(exitCommand(0, ORDER, 1, 1), CoreRejectReason.INVALID);
        refused(exitCommand(-1, ORDER, 1, 1), CoreRejectReason.INVALID);
        refused(exitCommand(BUYER, 0, 1, 1), CoreRejectReason.INVALID);
        refused(exitCommand(BUYER, -1, 1, 1), CoreRejectReason.INVALID);
        final CancelOrderCommand byClientId = exitCommand(BUYER, ORDER, 1, 1);
        byClientId.origClientOrderIdLow = 5;
        refused(byClientId, CoreRejectReason.INVALID);
        refused(exitCommand(BUYER, 99, 1, 1), CoreRejectReason.UNKNOWN_ORDER);
        refused(exitCommand(BUYER, ORDER, 1, 1), CoreRejectReason.NOT_OPEN);
        quarantine();
        refused(exitCommand(SELLER, ORDER, 1, 1), CoreRejectReason.NOT_OWNER);
        assertEquals(9, r.orders.quarantineExits(ExitResult.REFUSED));
        assertEquals("a refused request id is free", 0, r.orders.requests().all().stream().filter(e -> e.userId == SELLER).count());
        exits(1, ExitResult.SENT);
    }

    @Test
    public void anExitBeforeTheGenesisConfigIsRefused() {
        final com.openexchange.core.application.engine.CoreEngine fresh =
                new com.openexchange.core.application.engine.CoreEngine(com.openexchange.core.TestClusterTime.US);
        assertEquals(new ExitAnswer(ExitResult.REFUSED, CoreRejectReason.GATE_CLOSED),
                fresh.orders().applyQuarantineExit(exitCommand(BUYER, ORDER, 1, 1), 1L));
    }

    @Test
    public void anOrderWithNoLegToCancelIsRefusedAndStaysQuarantined() {
        // CONFLICT on the create: the core knows no leg, and nothing is pending
        buy(2 * ONE, false);
        OutcomeFeed.outcome(r, ORDER, 0, KIND_CREATE, CONFLICT, 0L, 0L);
        at();
        refused(exitCommand(BUYER, ORDER, 1, 1), CoreRejectReason.ME_UNKNOWN_LEG);
        assertTrue(order().has(CoreOrder.F_QUARANTINED));
        assertEquals(200 * ONE, locked());
    }

    @Test
    public void theRequestIdAnswersARepeatAndRefusesAnotherUse() {
        buy(2 * ONE, true);
        quarantine();
        final long sentAt = r.now;
        exits(1, ExitResult.SENT);
        assertEquals("an exit is an order request: remembered for their time",
                sentAt + CoreLimits.DEFAULT_ORDER_REQUEST_TTL_MS * 1_000L, r.orders.requests().get(BUYER, 0xE1L, 1).expiresAtUs);
        exits(1, ExitResult.DUPLICATE);
        exits(2, ExitResult.DUPLICATE);  // another id while the cancel is at work: nothing to send
        refused(exitCommand(BUYER, 2, 0xE1L, 1), CoreRejectReason.REQUEST_ID_PAYLOAD_MISMATCH);
        cancelOutcome(APPLIED);
        ended(EventKind.CANCELLED, 0L);
        assertEquals("the stored answer outlives the order", new ExitAnswer(ExitResult.DUPLICATE, CoreRejectReason.NONE), exit(1));
        final CoreEngineEvent.OrderAck ack = r.only(CoreEngineEvent.OrderAck.class);
        assertTrue(ack.duplicate());
        assertEquals(ORDER, ack.orderId());
        r.markNow();
        assertEquals("a duplicate answer was not remembered", CoreRejectReason.UNKNOWN_ORDER, exit(2).reason());
    }

    @Test
    public void theOwnersCancelAndTheExitNeverShareARequestId() {
        buy(2 * ONE, true);
        quarantine();
        exits(1, ExitResult.SENT);
        // the owner's cancel with the same id and the same payload is not the operator's exit
        r.orders.applyCancel(exitCommand(BUYER, ORDER, 0xE1L, 1), r.now);
        assertEquals(CoreRejectReason.REQUEST_ID_PAYLOAD_MISMATCH, r.only(CoreEngineEvent.OrderReject.class).reason());
        cancelOutcome(APPLIED);
        r.create(r.limit(BUYER, 1, 0, PX, ONE));
        OutcomeFeed.ack(r, 2, NEW_LEG);
        r.orders.applyCancel(exitCommand(BUYER, 2, 0xE1L, 9), r.now);
        r.markNow();
        final ExitAnswer a = r.orders.applyQuarantineExit(exitCommand(BUYER, 2, 0xE1L, 9), r.now);
        assertEquals(CoreRejectReason.REQUEST_ID_PAYLOAD_MISMATCH, a.reason());
    }

    @Test
    public void closedOrderEntryDoesNotStopAnExit() {
        buy(2 * ONE, true);
        quarantine();
        r.engine.applyOrderEntryGate(0x73, 0, com.openexchange.core.domain.GateState.SUSPENDED,
                com.openexchange.core.domain.GateReason.ADMIN, r.now);
        r.orders.applyCircuitBreaker(0x72, 1, true, r.now);
        r.markNow();
        exits(1, ExitResult.SENT);
    }

    // ---------------------------------------------------------------- a resting leg

    @Test
    public void aRestingOrderEndsByTheEnginesTerminal() {
        buy(2 * ONE, true);
        quarantine();
        exit(1);
        sentCancel(LEG);
        assertEquals("still locked while the cancel travels", 200 * ONE, locked());
        at();
        OutcomeFeed.terminal(r, ORDER, LEG, ME_CANCELLED);
        ended(EventKind.CANCELLED, 0L);
        OutcomeFeed.outcome(r, ORDER, BUYER, 1, 1, KIND_CANCEL, APPLIED, 0L, LEG, 0); // the 64 after it matches nothing
        assertEquals("" + r.events(), 0, r.count(CoreEngineEvent.OrderEvent.class));
        assertEquals(FUNDS, available());
        assertEquals(1, r.orders.quarantineExits(ExitResult.SENT));
    }

    @Test
    public void aRestingOrderEndsByTheEnginesOutcome() {
        buy(2 * ONE, true);
        quarantine();
        exits(1, ExitResult.SENT);
        cancelOutcome(APPLIED);
        ended(EventKind.CANCELLED, 0L);
    }

    @Test
    public void aFillBeforeTheExitIsKept() {
        buy(2 * ONE, true);
        quarantine();
        sold(LEG, PX, ONE);
        at();
        exits(1, ExitResult.SENT);
        cancelOutcome(APPLIED);
        assertEquals(ONE, OutcomeFeed.event(r, ORDER, EventKind.CANCELLED).filledQty());
        ended(EventKind.CANCELLED, 100 * ONE);
        assertEquals(ONE, r.engine.account(BUYER).available(BTC));
    }

    @Test
    public void aFullFillBeforeTheExitLeavesNothingToExit() {
        buy(2 * ONE, true);
        quarantine();
        sold(LEG, PX, 2 * ONE);
        ended(EventKind.FILL, 200 * ONE);
        refused(exitCommand(BUYER, ORDER, 1, 1), CoreRejectReason.UNKNOWN_ORDER);
    }

    @Test
    public void aPartialFillWhileTheCancelTravelsSettles() {
        buy(2 * ONE, true);
        quarantine();
        exits(1, ExitResult.SENT);
        sold(LEG, 90 * ONE, ONE);
        at();
        OutcomeFeed.terminal(r, ORDER, LEG, ME_CANCELLED);
        ended(EventKind.CANCELLED, 90 * ONE);
    }

    @Test
    public void aFullFillWhileTheCancelTravelsWins() {
        buy(2 * ONE, true);
        quarantine();
        exits(1, ExitResult.SENT);
        sold(LEG, 90 * ONE, 2 * ONE);
        ended(EventKind.FILL, 180 * ONE);
        OutcomeFeed.outcome(r, ORDER, BUYER, 1, 1, KIND_CANCEL, UNKNOWN_LEG, 0L, LEG, 0);
        assertEquals("the late refusal matches nothing: " + r.events(), 0, r.count(CoreEngineEvent.OrderEvent.class));
        assertEquals(820 * ONE, available());
    }

    // ---------------------------------------------------------------- a command in flight

    @Test
    public void aPendingCreateIsCancelledAtItsAck() {
        buy(2 * ONE, false);
        quarantine();
        exits(1, ExitResult.WAITING);
        exits(1, ExitResult.DUPLICATE);
        exits(2, ExitResult.DUPLICATE);
        OutcomeFeed.ack(r, ORDER, LEG);
        sentCancel(LEG);
        assertEquals("the ACK frees nothing", 200 * ONE, locked());
        at();
        exits(3, ExitResult.DUPLICATE);
        cancelOutcome(APPLIED);
        ended(EventKind.CANCELLED, 0L);
        assertEquals(1, r.orders.quarantineExits(ExitResult.WAITING));
        assertEquals(3, r.orders.quarantineExits(ExitResult.DUPLICATE));
    }

    @Test
    public void aPendingCreateWithoutAnExitSendsNoCancel() {
        buy(2 * ONE, false);
        r.cancel(BUYER, ORDER);                         // the owner asked first: it waits for the ACK
        at();
        quarantine();
        OutcomeFeed.ack(r, ORDER, LEG);
        assertEquals("the quarantine holds the owner's cancel back", 0, OutcomeFeed.trading(r));
        at();
        exits(1, ExitResult.SENT);
        cancelOutcome(APPLIED);
        ended(EventKind.CANCELLED, 0L);
    }

    @Test
    public void aTradeAsTheFirstNewsOfTheLegSendsTheCancel() {
        buy(2 * ONE, false);
        quarantine();
        exits(1, ExitResult.WAITING);
        sold(LEG, PX, ONE);
        sentCancel(LEG);
        at();
        OutcomeFeed.terminal(r, ORDER, LEG, ME_CANCELLED);
        ended(EventKind.CANCELLED, 100 * ONE);
    }

    @Test
    public void aCreateTheEngineRefusesEndsTheOrder() {
        for (final int result : new int[] {REJECTED, RELEASED, INVALID, UNKNOWN_MARKET}) {
            restart();
            buy(2 * ONE, false);
            quarantine();
            exits(1, ExitResult.WAITING);
            OutcomeFeed.outcome(r, ORDER, 0, KIND_CREATE, result, 0L, 0L);
            assertEquals("no cancel: result " + result, 0, OutcomeFeed.trading(r));
            ended(EventKind.REJECTED, 0L);
        }
    }

    @Test
    public void anOrderTheEngineEndsInItsCreateGetsNoCancel() {
        for (int shape = 0; shape < 3; shape++) {
            for (final boolean ackFirst : new boolean[] {true, false}) {
                restart();
                final CreateOrderCommand c = shape == 0 ? r.market(BUYER, 1, 0, 2 * ONE, 200 * ONE) : r.limit(BUYER, 1, 0, PX, 2 * ONE);
                c.timeInForce = shape; // MARKET, LIMIT IOC (1), LIMIT FOK (2)
                r.tick(1, 99 * ONE, PX, 1);
                r.create(c);
                at();
                quarantine();
                exits(1, ExitResult.WAITING);
                if (ackFirst) {
                    OutcomeFeed.ack(r, ORDER, LEG);
                    assertEquals("shape " + shape + ": " + r.events(), 0, OutcomeFeed.trading(r));
                    at();
                }
                OutcomeFeed.terminal(r, ORDER, LEG, ME_CANCELLED);
                assertEquals(0, OutcomeFeed.trading(r));
                ended(shape == 0 ? EventKind.CANCELLED : EventKind.EXPIRED, 0L);
            }
        }
    }

    @Test
    public void anAppliedAmendSendsTheCancelForTheNewLeg() {
        buy(2 * ONE, true);
        amend(110 * ONE, 0);
        quarantine();
        assertEquals("the window holds the top-up", 220 * ONE, locked());
        exits(1, ExitResult.WAITING);
        amendOutcome(APPLIED, false);
        sentCancel(NEW_LEG);
        assertEquals(220 * ONE, locked());
        at();
        OutcomeFeed.terminal(r, ORDER, NEW_LEG, ME_CANCELLED);
        ended(EventKind.CANCELLED, 0L);
    }

    @Test
    public void aTradeOnTheNewLegSendsTheCancelForIt() {
        buy(2 * ONE, true);
        amend(110 * ONE, 0);
        quarantine();
        exits(1, ExitResult.WAITING);
        sold(NEW_LEG, 110 * ONE, ONE);
        sentCancel(NEW_LEG);
        at();
        cancelOutcome(APPLIED);
        ended(EventKind.CANCELLED, 110 * ONE);
    }

    @Test
    public void aRefusedAmendSendsTheCancelForTheOldLeg() {
        for (final int result : new int[] {REJECTED, RELEASED, INVALID, UNKNOWN_LEG, NOT_OWNER, UNKNOWN_MARKET}) {
            restart();
            buy(2 * ONE, true);
            amend(110 * ONE, 0);
            quarantine();
            exits(1, ExitResult.WAITING);
            amendOutcome(result, false);
            sentCancel(LEG);
            assertEquals("the top-up is back, the rest is locked: result " + result, 200 * ONE, locked());
            at();
            cancelOutcome(APPLIED);
            ended(EventKind.CANCELLED, 0L);
        }
    }

    @Test
    public void anAmendThatLostTheOldLegEndsTheOrder() {
        buy(2 * ONE, true);
        amend(110 * ONE, 0);
        quarantine();
        exits(1, ExitResult.WAITING);
        amendOutcome(REJECTED, true);
        assertEquals(0, OutcomeFeed.trading(r));
        ended(EventKind.REJECTED, 0L);
    }

    @Test
    public void aWindowLeftOpenByAConflictEndsWithTheOldLeg() {
        buy(2 * ONE, true);
        amend(110 * ONE, 42);
        amendOutcome(CONFLICT, false);
        at();
        assertTrue(order().has(CoreOrder.F_REPLACE_PENDING) && order().has(CoreOrder.F_QUARANTINED));
        exit(1);
        sentCancel(LEG);
        at();
        OutcomeFeed.terminal(r, ORDER, LEG, ME_CANCELLED);
        assertTrue("inside the window the old leg's terminal is bookkeeping", r.events().isEmpty());
        assertEquals(220 * ONE, locked());
        cancelOutcome(APPLIED);
        ended(EventKind.CANCELLED, 0L);
        final CreateOrderCommand again = r.limit(BUYER, 1, 0, PX, ONE);
        again.clientOrderIdLow = 42;
        r.create(again);
        assertEquals("the reserved client id is free: " + r.events(), 0, r.count(CoreEngineEvent.OrderReject.class));
    }

    @Test
    public void aConflictOnTheAwaitedCommandAsksForANewExit() {
        buy(2 * ONE, true);
        amend(110 * ONE, 0);
        quarantine();
        exits(1, ExitResult.WAITING);
        amendOutcome(CONFLICT, false);
        assertFalse("nothing is awaited any more", order().has(CoreOrder.F_EXIT_WAITING));
        assertEquals(0, OutcomeFeed.trading(r));
        at();
        exits(2, ExitResult.SENT);
        cancelOutcome(APPLIED);
        ended(EventKind.CANCELLED, 0L);
    }

    // ---------------------------------------------------------------- cancels and expiries around it

    @Test
    public void theOwnersCancelAlreadyInFlightIsTheOnlyOne() {
        buy(2 * ONE, true);
        r.cancel(BUYER, ORDER);
        at();
        quarantine();
        exits(1, ExitResult.DUPLICATE);
        cancelOutcome(APPLIED);
        ended(EventKind.CANCELLED, 0L);
    }

    private void buyUntil(final long expiresAt) {
        final CreateOrderCommand c = r.limit(BUYER, 1, 0, PX, 2 * ONE);
        c.timeInForce = OrderEngine.TIF_GTD;
        c.expiresAtUs = expiresAt;
        r.create(c);
        at();
        OutcomeFeed.ack(r, ORDER, LEG);
        at();
    }

    @Test
    public void anExpiryDuringTheQuarantineEndsExpired() {
        buyUntil(r.now + 1_000);
        quarantine();
        r.advance(2_000);
        r.sweep();
        assertEquals("the quarantine holds the expiry's cancel back", 0, OutcomeFeed.trading(r));
        assertTrue(order().has(CoreOrder.F_EXPIRY_REQUESTED));
        at();
        exits(1, ExitResult.SENT);
        cancelOutcome(APPLIED);
        ended(EventKind.EXPIRED, 0L);
    }

    @Test
    public void anExpiryAfterTheExitSendsNoSecondCancel() {
        buyUntil(r.now + 1_000);
        quarantine();
        exits(1, ExitResult.SENT);
        r.advance(2_000);
        r.sweep();
        assertEquals(0, OutcomeFeed.trading(r));
        at();
        OutcomeFeed.terminal(r, ORDER, LEG, ME_CANCELLED);
        ended(EventKind.EXPIRED, 0L);
    }

    @Test
    public void quarantiningAgainDoesNotStopTheCancel() {
        for (final boolean acked : new boolean[] {true, false}) {
            restart();
            buy(2 * ONE, acked);
            quarantine();
            exits(1, acked ? ExitResult.SENT : ExitResult.WAITING);
            r.orders.applyQuarantine(0x75, ORDER, r.now);
            assertEquals(AdminResult.DUPLICATE, r.only(CoreEngineEvent.AdminAck.class).result());
            at();
            if (!acked) {
                OutcomeFeed.ack(r, ORDER, LEG);
                sentCancel(LEG);
                at();
            }
            cancelOutcome(APPLIED);
            ended(EventKind.CANCELLED, 0L);
        }
    }

    // ---------------------------------------------------------------- iceberg

    /** Order 1: BUY ICEBERG 100 x 3, display 1, its first slice resting. */
    private void iceberg() {
        final CreateOrderCommand c = r.limit(BUYER, 1, 0, PX, 3 * ONE);
        c.orderType = OrderEngine.TYPE_ICEBERG;
        c.displayQty = ONE;
        r.create(c);
        at();
        OutcomeFeed.ack(r, ORDER, LEG);
        at();
    }

    @Test
    public void aSliceFilledWhileTheCancelTravelsEndsTheIceberg() {
        iceberg();
        quarantine();
        exits(1, ExitResult.SENT);
        sold(LEG, PX, ONE);
        assertEquals("no next slice: " + r.events(), 0, OutcomeFeed.trading(r));
        ended(EventKind.CANCELLED, 100 * ONE);
        OutcomeFeed.outcome(r, ORDER, BUYER, 1, 1, KIND_CANCEL, UNKNOWN_LEG, 0L, LEG, 0);
        assertEquals(900 * ONE, available());
    }

    @Test
    public void aPendingNextSliceIsCancelledAtItsAck() {
        iceberg();
        sold(LEG, PX, ONE);
        at();
        quarantine();
        exits(1, ExitResult.WAITING);
        OutcomeFeed.outcome(r, ORDER, 1, KIND_CREATE, APPLIED, LEG + 200, 0L);
        sentCancel(LEG + 200);
        at();
        cancelOutcome(APPLIED);
        ended(EventKind.CANCELLED, 100 * ONE);
    }

    // ---------------------------------------------------------------- orders that cannot trade, and their neighbours

    /** An exit that ends order 1 in its own apply: no command to the engine, {@code spent} USD gone for good. */
    private void endsNow(final EventKind kind, final long spent) {
        final long held = order().holdAmount;
        final ExitAnswer a = exit(1);
        assertEquals("" + r.events(), new ExitAnswer(ExitResult.ENDED, CoreRejectReason.NONE), a);
        final CoreEngineEvent.OrderAck ack = r.first(CoreEngineEvent.OrderAck.class);
        assertEquals(OrderStatus.PENDING_CANCEL, ack.status());
        assertFalse(ack.duplicate());
        assertEquals(held, ack.holdAmount());
        assertEquals("the quantities after the apply: the record is gone", 0L, ack.remainingQty() + ack.filledQty() + ack.cumQuoteQty());
        assertEquals("nothing for the engine to cancel: " + r.events(), 0, OutcomeFeed.trading(r));
        ended(kind, spent);
        assertEquals("the stored answer outlives the order", ExitResult.DUPLICATE, exit(1).result());
        at();
    }

    /** Order 1: a BUY stop of {@code type} at 110 (or trailing by 5) for 1, good until {@code expiresAt} when set. */
    private void stop(final int type, final long expiresAt) {
        r.tick(1, 90 * ONE, 91 * ONE, 1);
        final CreateOrderCommand c = r.limit(BUYER, 1, 0, type == OrderEngine.TYPE_STOP_LIMIT ? 120 * ONE : 0L, ONE);
        c.orderType = type;
        if (type == OrderEngine.TYPE_TRAILING_STOP) {
            c.trailingDelta = 5 * ONE;
        } else {
            c.stopPrice = 110 * ONE;
        }
        if (type != OrderEngine.TYPE_STOP_LIMIT) {
            c.budget = 120 * ONE;
        }
        if (expiresAt > 0) {
            c.timeInForce = OrderEngine.TIF_GTD;
            c.expiresAtUs = expiresAt;
        }
        r.create(c);
        at();
        assertEquals(OrderStatus.PENDING_TRIGGER.code(), order().status);
        assertEquals(120 * ONE, locked());
    }

    @Test
    public void anArmedStopEndsInTheExit() {
        for (final int type : new int[] {OrderEngine.TYPE_STOP_LOSS, OrderEngine.TYPE_STOP_LIMIT, OrderEngine.TYPE_TRAILING_STOP}) {
            restart();
            stop(type, 0L);
            quarantine();
            endsNow(EventKind.CANCELLED, 0L);
            r.tick(1, 114 * ONE, 115 * ONE, 2);
            assertEquals("it never fires: type " + type, 0, OutcomeFeed.trading(r));
        }
    }

    @Test
    public void anArmedStopThatExpiredInTheQuarantineEndsExpired() {
        stop(OrderEngine.TYPE_STOP_LIMIT, r.now + 1_000);
        quarantine();
        r.advance(2_000);
        r.sweep();
        at();
        assertTrue("the quarantine keeps it", order().has(CoreOrder.F_EXPIRY_REQUESTED));
        endsNow(EventKind.EXPIRED, 0L);
    }

    @Test
    public void aStopThatJustTriggeredIsCancelledAtTheEngine() {
        stop(OrderEngine.TYPE_STOP_LIMIT, 0L);
        r.tick(1, 109 * ONE, 110 * ONE, 2);
        assertEquals(DispatchKind.CREATE, OutcomeFeed.firstTrading(r).kind());
        at();
        quarantine();
        exits(1, ExitResult.WAITING);
        OutcomeFeed.outcome(r, ORDER, 1, KIND_CREATE, APPLIED, LEG, 0L);
        sentCancel(LEG);
        assertEquals(120 * ONE, locked());
        at();
        cancelOutcome(APPLIED);
        ended(EventKind.CANCELLED, 0L);
    }

    @Test
    public void aStopThatTriggeredAsAMarketOrderEndsByItsCreate() {
        stop(OrderEngine.TYPE_STOP_LOSS, 0L);
        r.tick(1, 109 * ONE, 110 * ONE, 2);
        at();
        quarantine();
        exits(1, ExitResult.WAITING);
        OutcomeFeed.terminal(r, ORDER, LEG, ME_CANCELLED);
        assertEquals(0, OutcomeFeed.trading(r));
        ended(EventKind.CANCELLED, 0L);
    }

    @Test
    public void aTriggeredStopWithAConflictOnItsCreateIsRefused() {
        stop(OrderEngine.TYPE_STOP_LIMIT, 0L);
        r.tick(1, 109 * ONE, 110 * ONE, 2);
        at();
        OutcomeFeed.outcome(r, ORDER, 1, KIND_CREATE, CONFLICT, 0L, 0L);
        at();
        refused(exitCommand(BUYER, ORDER, 1, 1), CoreRejectReason.ME_UNKNOWN_LEG);
        assertEquals(120 * ONE, locked());
    }

    @Test
    public void aUsedUpSliceEndsTheIcebergInTheExit() {
        for (final boolean byTerminal : new boolean[] {false, true}) {
            restart();
            iceberg();
            quarantine();
            sold(LEG, PX, byTerminal ? ONE / 2 : ONE);
            at();
            if (byTerminal) { // the engine says FILLED for a slice core saw only half of: the rest goes back to hidden
                OutcomeFeed.terminal(r, ORDER, LEG, ME_FILLED);
                at();
            }
            assertEquals(0L, order().sliceRemainingQty);
            assertEquals("the used-up leg is still the current one", LEG, order().currentLegId);
            endsNow(EventKind.CANCELLED, byTerminal ? 50 * ONE : 100 * ONE);
        }
    }

    @Test
    public void aSliceWithSomethingLeftIsCancelledAtTheEngine() {
        iceberg();
        quarantine();
        sold(LEG, PX, ONE / 2);
        at();
        exits(1, ExitResult.SENT);
        cancelOutcome(APPLIED);
        ended(EventKind.CANCELLED, 50 * ONE);
    }

    @Test
    public void aNextSliceWithAConflictIsRefused() {
        iceberg();
        sold(LEG, PX, ONE);
        at();
        OutcomeFeed.outcome(r, ORDER, 1, KIND_CREATE, CONFLICT, 0L, 0L);
        at();
        refused(exitCommand(BUYER, ORDER, 1, 1), CoreRejectReason.ME_UNKNOWN_LEG);
        assertEquals(200 * ONE, locked());
    }

    // ---------------------------------------------------------------- refusals of the matching engine

    @Test
    public void aCancelTheEngineRefusesLeavesTheOrderQuarantinedForASecondExit() {
        for (final int result : new int[] {REJECTED, CONFLICT, UNKNOWN_LEG, NOT_OWNER, UNKNOWN_MARKET, RELEASED, INVALID}) {
            for (final boolean waited : new boolean[] {false, true}) {
                restart();
                buy(2 * ONE, !waited);
                quarantine();
                exits(1, waited ? ExitResult.WAITING : ExitResult.SENT);
                if (waited) {
                    OutcomeFeed.ack(r, ORDER, LEG);
                    at();
                }
                final int first = order().attempt;
                cancelOutcome(result);
                final String what = "result " + result + ", waited " + waited;
                assertTrue(what + ": still quarantined", order().has(CoreOrder.F_QUARANTINED));
                assertFalse(what + ": nothing in flight", order().has(CoreOrder.F_DISPATCH_PENDING));
                assertEquals(what + ": the hold stays locked", 200 * ONE, locked());
                at();
                exits(1, ExitResult.DUPLICATE);          // the answered request never acts twice
                exits(2, ExitResult.SENT);
                assertEquals(what + ": a new command", first + 1, order().attempt);
                cancelOutcome(APPLIED);
                ended(EventKind.CANCELLED, 0L);
            }
        }
    }

    @Test
    public void aFullEngineLedgerKeepsTheCancelPending() {
        buy(2 * ONE, true);
        quarantine();
        exits(1, ExitResult.SENT);
        final int attempt = order().attempt;
        cancelOutcome(CAPACITY);
        assertTrue(order().has(CoreOrder.F_DISPATCH_PENDING));
        assertEquals(200 * ONE, locked());
        at();
        exits(2, ExitResult.DUPLICATE);
        assertEquals("the same command is repeated", attempt, order().attempt);
        cancelOutcome(APPLIED);
        ended(EventKind.CANCELLED, 0L);
    }

    @Test
    public void aFilledTerminalEndsTheOrderFilled() {
        buy(2 * ONE, true);
        quarantine();
        exits(1, ExitResult.SENT);
        sold(LEG, PX, 2 * ONE);
        ended(EventKind.FILL, 200 * ONE);
        r.orders.applyTerminal(++egress, LEG, BUYER, 1, ME_FILLED, r.now, ORDER, 0L, r.now);
        assertEquals(800 * ONE, available());
    }

    // ---------------------------------------------------------------- the owner

    @Test
    public void theOwnerStillCannotCancelOrAmend() {
        buy(2 * ONE, true);
        quarantine();
        exits(1, ExitResult.SENT);
        r.cancel(BUYER, ORDER);
        assertEquals(CoreRejectReason.NOT_OPEN, r.only(CoreEngineEvent.OrderReject.class).reason());
        r.markNow();
        final AmendOrderCommand c = new AmendOrderCommand();
        c.reset();
        c.userId = BUYER;
        c.orderId = ORDER;
        c.requestIdHigh = 5;
        c.requestIdLow = 5;
        c.newPrice = 90 * ONE;
        r.orders.applyAmend(c, r.now);
        assertEquals(CoreRejectReason.NOT_OPEN, r.only(CoreEngineEvent.OrderReject.class).reason());
    }
}
