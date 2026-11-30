// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.commands.AmendOrderCommand;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.Parameterized;
import org.junit.runners.Parameterized.Parameters;

import java.util.Collection;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The reservation of a replace's new clientOrderId (AmendOrder v11 newClientOrderId) through every way a replace window
 * ends, on behaviour 1 (the v1 outcome rules) and behaviour 3 (the v3 outcome tables): resolve by the AMEND outcome,
 * resolve by a trade or a terminal on the new leg, abort by the outcome (and under v3 by RELEASED and INVALID), fills on
 * the old leg inside the window, an order with no id that adopts one, and a snapshot taken inside the window followed by
 * an abort, a terminal or a resolve. After each step the index (which order each of the two ids names, as a reservation
 * and as an accepted id) is asserted and the engine's image survives a restore byte for byte.
 */
@RunWith(Parameterized.class)
public class ReplaceClientIdLifecycleTest {

    private static final long ONE = V3Rig.ONE;
    private static final int MKT = V3Rig.MKT;
    private static final long HI = 0xC1D0L;
    private static final long A = 1;          // the order's id at create
    private static final long B = 2;          // the id the replace names
    private static final long OLD_LEG = 101;
    private static final long NEW_LEG = 303;
    private static final long SELL_LEG = 202;
    private static final int KIND_CREATE = 0;
    private static final int KIND_AMEND = 2;
    private static final int APPLIED = 0;
    private static final int REJECTED = 1;
    private static final int RELEASED = 7;
    private static final int INVALID = 8;
    private static final int ME_CANCELLED = 3;

    @Parameters(name = "behaviour {0}")
    public static Collection<Object[]> behaviours() {
        return List.of(new Object[] {1}, new Object[] {3});
    }

    private final int behaviour;

    public ReplaceClientIdLifecycleTest(final int behaviour) {
        this.behaviour = behaviour;
    }

    private boolean v3() {
        return behaviour == 3;
    }

    // ------------------------------------------------------------------------------------------ the driver

    /** One engine and its feed counters; every ME record goes through the CoreEngine entry points, as in production. */
    private final class D {
        CoreEngine e;
        RecordingCoreSink sink;
        long now;
        long jseq;
        long egress;
        long request = 100;
        long tradeId = 1;
        long buy;
        long sell;

        D(final CoreEngine e, final RecordingCoreSink sink, final long now, final long jseq, final long egress) {
            this.e = e;
            this.sink = sink;
            this.now = now;
            this.jseq = jseq;
            this.egress = egress;
        }

        long js() {
            return v3() ? ++jseq : 0L;
        }

        long epoch() {
            return v3() ? V3Rig.EPOCH : 0L;
        }

        long create(final long user, final int side, final long px, final long qty, final long cidLow) {
            final CreateOrderCommand c = new CreateOrderCommand();
            c.reset();
            c.correlationId = 7_000 + request;
            c.userId = user;
            c.marketId = MKT;
            c.side = side;
            c.price = px;
            c.quantity = qty;
            c.clientOrderIdHigh = cidLow == 0 ? 0 : HI;
            c.clientOrderIdLow = cidLow;
            c.requestIdHigh = 0xABCDL;
            c.requestIdLow = request++;
            final long id = e.getNextOrderId() <= 0 ? 1L : e.getNextOrderId();
            e.orders().applyCreate(c, now);
            assertNotNull("order " + id + " admitted", e.orders().orders().get(id));
            return id;
        }

        void outcome(final long orderId, final int attempt, final int kind, final int result, final long leg,
                     final long oldLeg) {
            final CoreOrder o = e.orders().orders().get(orderId);
            assertTrue("outcome applied", e.onMeOutcome(++egress, js(), orderId, ((long) attempt << 2) | kind,
                    o == null ? 1L : o.userId, orderId, v3() ? 0L : oldLeg, 0L, 0L, 0L, MKT, kind, result, leg, 0, false,
                    now, epoch(), now));
        }

        void trade(final long takerOrder, final long takerLeg, final long takerUser, final long makerOrder,
                   final long makerLeg, final long makerUser, final long qty, final boolean takerIsBuy) {
            assertTrue("trade applied", e.onMeTrade(++egress, js(), tradeId++, MKT, takerLeg, takerUser, makerLeg, makerUser,
                    100 * ONE, qty, takerIsBuy, now, takerOrder, makerOrder, epoch(), now));
        }

        void terminal(final long orderId, final long leg, final long user, final int status) {
            assertTrue("terminal applied", e.onMeTerminal(++egress, js(), leg, user, MKT, status, 0, now, orderId, epoch(), now));
        }

        void amend(final long orderId, final long newPrice, final long cidLow) {
            final AmendOrderCommand c = new AmendOrderCommand();
            c.reset();
            c.correlationId = 5_200 + request;
            c.userId = 1;
            c.orderId = orderId;
            c.requestIdHigh = 0xABCDL;
            c.requestIdLow = request++;
            c.newPrice = newPrice;
            c.newClientOrderIdHigh = HI;
            c.newClientOrderIdLow = cidLow;
            e.orders().applyAmend(c, now);
        }

        /** A restored copy with the same counters, so the same next steps apply to both. */
        D fork() {
            final CoreEngine restored = ReleaseTestSupport.restore(ReleaseTestSupport.image(e));
            final RecordingCoreSink s = new RecordingCoreSink();
            restored.setEventSink(s);
            final D f = new D(restored, s, now, jseq, egress);
            f.request = request;
            f.tradeId = tradeId;
            f.buy = buy;
            f.sell = sell;
            return f;
        }

        // ---- the ME results of the AMEND of the buy (attempt 1)

        void resolve() {
            outcome(buy, 1, KIND_AMEND, APPLIED, NEW_LEG, OLD_LEG);
        }

        void abort() {
            outcome(buy, 1, KIND_AMEND, REJECTED, v3() ? OLD_LEG : 0L, OLD_LEG);
        }

        /** The sell (user 2, leg 202) takes {@code qty} from the buy resting on {@code buyLeg}. */
        void sellHits(final long buyLeg, final long qty) {
            trade(sell, SELL_LEG, 2, buy, buyLeg, 1, qty, false);
        }
    }

    /** User 1 BUY 100 x 2 (cid A, or none) on leg 101; user 2 SELL 100 x 4 on leg 202; the buy amended to 99 naming B. */
    private D window(final boolean buyHasId) {
        final D d;
        if (v3()) {
            final V3Rig r = ReleaseTestSupport.funded();
            d = new D(r.engine, r.sink, r.now, r.jseq, r.egress);
        } else {
            final OrderRig r = OrderRig.open();
            r.deposit(1, OrderRig.USD, 1_000_000 * ONE);
            r.deposit(2, OrderRig.BTC, 1_000 * ONE);
            d = new D(r.engine, r.sink, r.now, 0L, 0L);
        }
        assertEquals("behaviour", behaviour, d.e.coreConfig().behaviorVersion());
        d.buy = d.create(1, 0, 100 * ONE, 2 * ONE, buyHasId ? A : 0);
        d.sell = d.create(2, 1, 100 * ONE, 4 * ONE, 0);
        d.outcome(d.buy, 0, KIND_CREATE, APPLIED, OLD_LEG, 0L);
        d.outcome(d.sell, 0, KIND_CREATE, APPLIED, SELL_LEG, 0L);
        d.amend(d.buy, 99 * ONE, B);
        final CoreOrder o = d.e.orders().orders().get(d.buy);
        assertTrue("the window is open", o.has(CoreOrder.F_REPLACE_PENDING));
        assertEquals("B is pending", B, o.pendingClientOrderIdLow);
        state(d, "window open", buyHasId ? d.buy : 0L, d.buy, buyHasId ? A : 0L, buyHasId ? d.buy : 0L, 0L);
        return d;
    }

    /**
     * The index after a step: which order A and B name as reservations ({@code activeByClientId}) and as accepted ids
     * ({@code acceptedByClientId}), the live record's id, and the image round trip.
     */
    private static void state(final D d, final String what, final long aHolder, final long bHolder, final long cidLow,
                              final long aAccepted, final long bAccepted) {
        final OrderStore s = d.e.orders().orders();
        assertEquals(what + ": A names", aHolder, s.activeByClientId(1, HI, A));
        assertEquals(what + ": B names", bHolder, s.activeByClientId(1, HI, B));
        assertEquals(what + ": A accepted by", aAccepted, s.acceptedByClientId(1, HI, A));
        assertEquals(what + ": B accepted by", bAccepted, s.acceptedByClientId(1, HI, B));
        final CoreOrder o = s.get(d.buy);
        if (o != null) {
            assertEquals(what + ": the order's id", cidLow, o.clientOrderIdLow);
            if (!o.has(CoreOrder.F_REPLACE_PENDING)) {
                assertEquals(what + ": no pending id outside the window", 0L,
                        o.pendingClientOrderIdHigh | o.pendingClientOrderIdLow);
            }
        }
        ReleaseTestSupport.roundTrip(d.e, what);
    }

    private static CoreEngineEvent.OrderEvent lastOf(final D d, final EventKind kind) {
        CoreEngineEvent.OrderEvent last = null;
        for (final CoreEngineEvent e : d.sink.events()) {
            if (e instanceof CoreEngineEvent.OrderEvent oe && oe.orderId() == d.buy && oe.kind() == kind) {
                last = oe;
            }
        }
        assertNotNull("a " + kind + " event of the buy", last);
        return last;
    }

    private static void assertOther(final String what, final CoreEngineEvent.OrderEvent e, final long low) {
        assertEquals(what, low == 0 ? 0L : HI, e.replaceClientOrderIdHigh());
        assertEquals(what, low, e.replaceClientOrderIdLow());
    }

    // ------------------------------------------------------------------------------------------ resolve

    @Test
    public void resolvedByTheAmendOutcome() {
        final D d = window(true);
        d.resolve();
        assertEquals(NEW_LEG, d.e.orders().orders().get(d.buy).currentLegId);
        assertOther("REPLACED carries A", lastOf(d, EventKind.REPLACED), A);
        state(d, "resolved", 0L, d.buy, B, 0L, d.buy);
    }

    @Test
    public void resolvedByATradeOnTheNewLeg() {
        final D d = window(true);
        d.sellHits(NEW_LEG, ONE / 2);
        final CoreOrder o = d.e.orders().orders().get(d.buy);
        assertEquals("the trade resolved the window", NEW_LEG, o.currentLegId);
        assertFalse(o.has(CoreOrder.F_REPLACE_PENDING));
        assertOther("REPLACED carries A", lastOf(d, EventKind.REPLACED), A);
        assertOther("the FILL after it carries 0/0", lastOf(d, EventKind.FILL), 0L);
        state(d, "resolved by a trade", 0L, d.buy, B, 0L, d.buy);
    }

    @Test
    public void resolvedByATerminalOnTheNewLeg() {
        final D d = window(true);
        d.terminal(d.buy, NEW_LEG, 1, ME_CANCELLED);
        assertNull("the order ended", d.e.orders().orders().get(d.buy));
        assertOther("REPLACED carries A", lastOf(d, EventKind.REPLACED), A);
        assertOther("the terminal after it carries 0/0", lastOf(d, EventKind.CANCELLED), 0L);
        state(d, "resolved then cancelled", 0L, 0L, 0L, 0L, 0L);
    }

    // ------------------------------------------------------------------------------------------ abort

    @Test
    public void abortedByTheAmendOutcome() {
        final D d = window(true);
        d.abort();
        final CoreEngineEvent.OrderEvent replaced = lastOf(d, EventKind.REPLACED);
        assertTrue("an abort", replaced.reason() != CoreRejectReason.NONE);
        assertOther("REPLACED carries the refused B", replaced, B);
        state(d, "aborted", d.buy, 0L, A, d.buy, 0L);
    }

    /** The v3 outcome table's RELEASED and INVALID rows (run by {@link ReplaceClientIdV3RowsTest}). */
    void abortedByReleasedOrInvalid() {
        assertTrue("the RELEASED and INVALID rows are the v3 outcome table's", v3());
        for (final int result : new int[] {RELEASED, INVALID}) {
            final D d = window(true);
            d.outcome(d.buy, 1, KIND_AMEND, result, 0L, OLD_LEG);
            final CoreEngineEvent.OrderEvent replaced = lastOf(d, EventKind.REPLACED);
            assertEquals(result == RELEASED ? CoreRejectReason.ME_RELEASED : CoreRejectReason.ME_INVALID, replaced.reason());
            assertOther("REPLACED carries the refused B", replaced, B);
            state(d, "aborted by " + result, d.buy, 0L, A, d.buy, 0L);
        }
    }

    // ------------------------------------------------------------------------------------------ fills on the old leg

    @Test
    public void aPartialFillOnTheOldLegKeepsTheWindowAndBothIds() {
        final D d = window(true);
        d.sellHits(OLD_LEG, ONE / 2);
        final CoreOrder o = d.e.orders().orders().get(d.buy);
        assertTrue("the window is still open", o.has(CoreOrder.F_REPLACE_PENDING));
        assertOther("the FILL inside the window carries B", lastOf(d, EventKind.FILL), B);
        state(d, "partial fill inside the window", d.buy, d.buy, A, d.buy, 0L);
        d.resolve();
        state(d, "then resolved", 0L, d.buy, B, 0L, d.buy);
    }

    @Test
    public void aFullFillOnTheOldLegEndsTheOrderAndFreesBothIds() {
        final D d = window(true);
        d.sellHits(OLD_LEG, 2 * ONE);
        assertNull("filled", d.e.orders().orders().get(d.buy));
        assertOther("the terminal FILL carries the abandoned B", lastOf(d, EventKind.FILL), B);
        state(d, "filled inside the window", 0L, 0L, 0L, 0L, 0L);
    }

    // ------------------------------------------------------------------------------------------ no id, then one

    @Test
    public void anOrderWithNoIdAdoptsOne() {
        final D d = window(false);
        assertOther("DISPATCHED carries B", lastOf(d, EventKind.DISPATCHED), B);
        d.resolve();
        final CoreOrder o = d.e.orders().orders().get(d.buy);
        assertEquals(HI, o.clientOrderIdHigh);
        assertEquals(B, o.clientOrderIdLow);
        assertOther("REPLACED: the order had none, 0/0", lastOf(d, EventKind.REPLACED), 0L);
        state(d, "adopted", 0L, d.buy, B, 0L, d.buy);
    }

    @Test
    public void anOrderWithNoIdThatAbortsKeepsNone() {
        final D d = window(false);
        d.abort();
        assertOther("REPLACED carries the refused B", lastOf(d, EventKind.REPLACED), B);
        state(d, "aborted, no id", 0L, 0L, 0L, 0L, 0L);
    }

    // ------------------------------------------------------------------------------------------ snapshot inside the window

    /** The step applied to the live engine and to one restored inside the window gives the same events and image. */
    private void afterASnapshot(final String what, final java.util.function.Consumer<D> step, final long aHolder,
                                final long bHolder, final long cidLow, final long aAccepted, final long bAccepted) {
        final D live = window(true);
        final D restored = live.fork();
        state(restored, what + ": restored inside the window", live.buy, live.buy, A, live.buy, 0L);
        final int liveMark = live.sink.events().size();
        step.accept(live);
        step.accept(restored);
        assertEquals(what + ": the same events", live.sink.events().subList(liveMark, live.sink.events().size()),
                restored.sink.events());
        assertArrayEquals(what + ": the same image", ReleaseTestSupport.image(live.e), ReleaseTestSupport.image(restored.e));
        state(live, what + " (live)", aHolder, bHolder, cidLow, aAccepted, bAccepted);
        state(restored, what + " (restored)", aHolder, bHolder, cidLow, aAccepted, bAccepted);
    }

    @Test
    public void aSnapshotInsideTheWindowThenAnAbort() {
        afterASnapshot("abort", D::abort, 1L, 0L, A, 1L, 0L);
    }

    @Test
    public void aSnapshotInsideTheWindowThenATerminal() {
        afterASnapshot("terminal", d -> d.terminal(d.buy, NEW_LEG, 1, ME_CANCELLED), 0L, 0L, 0L, 0L, 0L);
    }

    @Test
    public void aSnapshotInsideTheWindowThenAResolve() {
        afterASnapshot("resolve", D::resolve, 0L, 1L, B, 0L, 1L);
    }

    @Test
    public void aSnapshotInsideTheWindowThenAFullFillOnTheOldLeg() {
        afterASnapshot("filled", d -> d.sellHits(OLD_LEG, 2 * ONE), 0L, 0L, 0L, 0L, 0L);
    }
}
