// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.TestBuilds;
import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.OrderStatus;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.infrastructure.generated.SessionClass;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static com.openexchange.core.application.engine.feed.V3Rig.BTC;
import static com.openexchange.core.application.engine.feed.V3Rig.MKT;
import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static com.openexchange.core.application.engine.feed.V3Rig.USD;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.AMEND;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.APPLIED;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.CANCEL;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.CAPACITY;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.CREATE;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.ORDER;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.RELEASED;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.R_APPLIED;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.R_NOOP;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.UP_TO;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.cancel;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.checkInvariants;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.entry;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.funded;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.noRelease;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.oneRelease;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.restingBuy;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.restore;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.roundTrip;
import static com.openexchange.core.determinism.V3Genesis.BRIDGE_SESSION;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * An exchange that only cancels (gate reason CANCELS_ONLY): the match engine is given no create and no amend, and a cancel
 * of an order whose create or amend has no answer ends it only when the match engine confirmed that it forgot the command.
 */
public class CancelsOnlyTest {

    private static final int GLOBAL = OrderEntryGate.GLOBAL;

    private static long id(final int attempt, final int kind) {
        return ((long) attempt << 2) | kind;
    }

    private static void check(final V3Rig r) {
        assertTrue(r.engine.onLeadershipTerm(1, 1_064, r.now, TestBuilds.appVersion(0)));
        assertTrue(r.globalHas(GateReason.START_CHECK));
    }

    private static CoreEngineEvent.AdminAck mark(final V3Rig r) {
        r.mark();
        r.adminGate(GLOBAL, GateState.SUSPENDED, GateReason.CANCELS_ONLY);
        return r.onlyAck();
    }

    /** A start check and the marker. */
    private static void begin(final V3Rig r) {
        check(r);
        assertEquals(AdminResult.ACCEPTED, mark(r).result());
    }

    private static void matchAnswers(final V3Rig r) {
        r.engine.startCheckEntry(0, 1, r.engine.startCheck().checkTimeUs(0), r.jseq);
        r.engine.applyStartCheckReport(true, 1, r.now);
        r.operatorPasses();
        assertEquals(0, r.engine.startCheck().openChecks());
    }

    private static void open(final V3Rig r) {
        r.mark();
        r.adminGate(GLOBAL, GateState.OPEN, GateReason.ADMIN);
        assertEquals(AdminResult.ACCEPTED, r.onlyAck().result());
        assertEquals(0, r.globalReasons());
    }

    /** What a forwarder that asks from 0 gets, as "kind order/id". */
    private static List<String> given(final V3Rig r) {
        r.mark();
        r.engine.orders().applyRequestPendingDispatch(9, 0L, 100);
        final List<String> out = new ArrayList<>();
        for (final CoreEngineEvent.MeDispatchReply d : r.all(CoreEngineEvent.MeDispatchReply.class)) {
            out.add(d.kind() + " " + d.commandIdHigh() + "/" + d.commandIdLow());
        }
        return out;
    }

    private static CoreEngineEvent.OrderEvent last(final V3Rig r, final EventKind kind) {
        CoreEngineEvent.OrderEvent found = null;
        for (final CoreEngineEvent.OrderEvent e : r.all(CoreEngineEvent.OrderEvent.class)) {
            if (e.kind() == kind) {
                found = e;
            }
        }
        assertNotNull(kind + " in " + r.events(), found);
        return found;
    }

    private static CreateOrderCommand gtd(final V3Rig r, final long inUs) {
        final CreateOrderCommand c = r.limit(1, 0, 100 * ONE, ONE);
        c.timeInForce = OrderEngine.TIF_GTD;
        c.expiresAtUs = r.now + inUs;
        return c;
    }

    // ---------------------------------------------------------------- the marker

    @Test
    public void theMarkerIsTakenOnlyWhileAStartCheckWaitsForTheMatchEngine() {
        final V3Rig r = funded();
        final long h = r.create(r.limit(1, 0, 100 * ONE, ONE));
        assertEquals("no check", CoreRejectReason.INVALID.code(), mark(r).reason());
        check(r);
        r.mark();
        r.adminGate(MKT, GateState.SUSPENDED, GateReason.CANCELS_ONLY);
        assertEquals("a market gate", CoreRejectReason.INVALID.code(), r.onlyAck().reason());
        final V3Rig answered = r.fork();
        assertEquals(AdminResult.ACCEPTED, mark(r).result());
        assertEquals(1, r.engine.orders().dispatchWithheld());
        final byte[] image = ReleaseTestSupport.image(r.engine);
        assertEquals(AdminResult.DUPLICATE, mark(r).result());
        org.junit.Assert.assertArrayEquals(image, ReleaseTestSupport.image(r.engine));
        matchAnswers(r);
        assertEquals("a repeat after the check too", AdminResult.DUPLICATE, mark(r).result());
        assertTrue("the end of the check leaves it", r.globalHas(GateReason.CANCELS_ONLY));

        answered.engine.applyStartCheckReport(true, 1, answered.now);
        answered.engine.startCheckEntry(0, 1, answered.engine.startCheck().checkTimeUs(0), answered.jseq + 1);
        answered.engine.applyStartCheckReport(true, 1, answered.now);
        assertEquals("still open", 1, answered.engine.startCheck().openChecks());
        assertEquals("a forwarder has asked", CoreRejectReason.INVALID.code(), mark(answered).reason());
        assertEquals(List.of("CREATE " + h + "/0"), given(answered));
    }

    @Test
    public void itStaysOverTheNextTermAndEndsWithAnOrdinaryOpen() {
        final V3Rig r = funded();
        begin(r);
        r.now++;
        assertTrue(r.engine.onLeadershipTerm(2, 1_128, r.now, TestBuilds.appVersion(0)));
        final V3Rig f = r.fork();
        assertTrue(f.globalHas(GateReason.CANCELS_ONLY));
        f.engine.startCheckEntry(0, 2, f.engine.startCheck().checkTimeUs(f.engine.startCheck().openChecks() - 1), f.jseq);
        f.engine.applyStartCheckReport(true, 1, f.now);
        f.operatorPasses();
        f.mark();
        f.adminGate(GLOBAL, GateState.SUSPENDED, GateReason.ADMIN);
        f.engine.orders().applyCreate(f.limit(1, 0, 100 * ONE, ONE), f.now);
        assertEquals(CoreRejectReason.GATE_CLOSED, f.first(CoreEngineEvent.OrderReject.class).reason());
        open(f);
        assertEquals(0, f.engine.orders().dispatchWithheld());
        f.create(f.limit(1, 0, 100 * ONE, ONE));
    }

    // ---------------------------------------------------------------- what the forwarder is given

    @Test
    public void noCreateAndNoAmendIsGivenUntilTheOpening() {
        final V3Rig r = funded();
        final long resting = restingBuy(r, 101), amended = restingBuy(r, 102);
        assertEquals(List.of("RELEASE_ID " + resting + "/0", "RELEASE_ID " + amended + "/0"), given(r));
        r.releaseEntry(resting, 0L, UP_TO, R_APPLIED);
        r.releaseEntry(amended, 0L, UP_TO, R_APPLIED);
        final long ioc = r.create(ReleaseTestSupport.tif(r.limit(1, 0, 100 * ONE, ONE), OrderEngine.TIF_IOC));
        final long slice = r.create(r.iceberg(2, 1, 100 * ONE, 4 * ONE, ONE));
        r.amend(1, amended, 101 * ONE, 0L);
        cancel(r, 1, resting);
        final List<String> all = List.of("CREATE " + ioc + "/0", "CREATE " + slice + "/0", "AMEND " + amended + "/" + id(1, AMEND),
                "CANCEL " + resting + "/" + id(1, CANCEL));
        assertEquals(all, given(r));
        r.mark();
        r.engine.orders().applyRequestPendingDispatch(9, 0L, 100);
        final List<CoreEngineEvent.MeDispatchReply> frames = r.all(CoreEngineEvent.MeDispatchReply.class);

        begin(r);
        assertEquals(List.of(all.get(3)), given(r));
        assertEquals("the end says how many were given", 1, r.first(CoreEngineEvent.PendingDispatchEnd.class).count());
        assertEquals(3, r.engine.orders().dispatchWithheld());
        final V3Rig f = r.fork();
        assertEquals(List.of(all.get(3)), given(f));
        assertEquals("counted again after a restore", 3, f.engine.orders().dispatchWithheld());

        matchAnswers(f);
        assertEquals("the end of the check gives nothing", List.of(all.get(3)), given(f));
        open(f);
        assertEquals(all, given(f));
        f.mark();
        f.engine.orders().applyRequestPendingDispatch(9, 0L, 100);
        assertEquals("exactly as minted", frames.toString(), f.all(CoreEngineEvent.MeDispatchReply.class).toString());
        checkInvariants(f, "opened");
    }

    @Test
    public void aPageGoesOnBehindTheOnesKeptBack() {
        final V3Rig r = funded();
        final List<Long> resting = new ArrayList<>();
        for (int i = 0; i < 3; i++) {
            final long h = restingBuy(r, 101 + i);
            r.releaseEntry(h, 0L, UP_TO, R_APPLIED);
            r.create(r.limit(1, 0, 100 * ONE, ONE));
            resting.add(h);
        }
        begin(r);
        for (final long h : resting) {
            cancel(r, 1, h);
        }
        r.mark();
        r.engine.orders().applyRequestPendingDispatch(9, 0L, 2);
        assertEquals("a full page is full of what is given", 2, r.all(CoreEngineEvent.MeDispatchReply.class).size());
        final long at = r.all(CoreEngineEvent.MeDispatchReply.class).get(1).dispatchSeq();
        r.mark();
        r.engine.orders().applyRequestPendingDispatch(9, at, 2);
        assertEquals(1, r.first(CoreEngineEvent.PendingDispatchEnd.class).count());
    }

    // ---------------------------------------------------------------- the end of an order whose command was not answered

    @Test
    public void aCancelledCreateEndsWhenTheMatchEngineForgotIt() {
        for (final int result : new int[] {R_APPLIED, R_NOOP}) {
            final V3Rig r = funded();
            final long money = r.total(1, USD);
            final long h = r.create(r.limit(1, 0, 100 * ONE, ONE));
            begin(r);
            r.mark();
            cancel(r, 1, h);
            assertEquals(OrderStatus.PENDING_CANCEL, r.first(CoreEngineEvent.OrderAck.class).status());
            oneRelease(r, "the cancel", h, 0L, com.openexchange.core.domain.ReleaseScope.UP_TO);
            assertEquals("the hold stays", 100 * ONE, r.locked(1, USD));
            assertEquals(List.of("RELEASE_ID " + h + "/0"), given(r));
            r.mark();
            cancel(r, 1, h);
            noRelease(r, "a second cancel");
            roundTrip(r.engine, "between the cancel and the confirmation");

            final V3Rig f = r.fork();
            f.mark();
            assertTrue(f.releaseEntry(h, 0L, UP_TO, result));
            assertNull(f.order(h));
            assertEquals(CoreRejectReason.NONE, last(f, EventKind.CANCELLED).reason());
            assertEquals(0L, f.locked(1, USD));
            assertEquals(money, f.total(1, USD));
            oneRelease(f, "the end", h, 3L, com.openexchange.core.domain.ReleaseScope.ORDER);
            checkInvariants(f, "ended");
            assertEquals("nobody asked for its create again", 0, f.engine.orders().meReleaseEarlyCount());
            f.releaseEntry(h, 3L, ORDER, R_APPLIED);
            assertTrue(given(f).isEmpty());
        }
    }

    @Test
    public void anExpiredCreateEndsExpired() {
        final V3Rig r = funded();
        final long h = r.create(gtd(r, 1_000));
        begin(r);
        r.now += 2_000;
        r.mark();
        r.engine.sweep(r.now);
        oneRelease(r, "the expiry", h, 0L, com.openexchange.core.domain.ReleaseScope.UP_TO);
        assertNotNull(r.order(h));
        r.mark();
        r.releaseEntry(h, 0L, UP_TO, R_APPLIED);
        assertEquals(OrderStatus.EXPIRED, last(r, EventKind.EXPIRED).status());
        assertEquals(0L, r.locked(1, USD));
    }

    @Test
    public void whatWasCancelledBeforeTheMarkerIsForgottenAtTheMarker() {
        final V3Rig r = funded();
        final long resting = restingBuy(r, 101);
        r.releaseEntry(resting, 0L, UP_TO, R_APPLIED);
        final List<Long> expired = new ArrayList<>();
        for (int i = 0; i < 70; i++) {
            expired.add(r.create(gtd(r, 1_000)));
        }
        final long untouched = r.create(r.limit(1, 0, 100 * ONE, ONE));
        final long cancelled = r.create(r.limit(1, 0, 100 * ONE, ONE));
        cancel(r, 1, resting);
        check(r);
        r.now += 2_000;
        r.mark();
        r.engine.sweep(r.now);
        cancel(r, 1, cancelled);
        noRelease(r, "before the marker");
        expired.add(cancelled);

        mark(r);
        final List<Long> forgotten = new ArrayList<>();
        for (final CoreEngineEvent.MeDispatch d : ReleaseTestSupport.releases(r)) {
            forgotten.add(d.commandIdHigh());
        }
        assertEquals("each in the order of its command; not the one nobody cancelled, not the cancel", expired, forgotten);
        roundTrip(r.engine, "after the marker");
        for (final long h : expired) {
            r.releaseEntry(h, 0L, UP_TO, R_APPLIED);
            assertNull(r.order(h));
        }
        assertNotNull(r.order(untouched));
        assertEquals("the two that are left", 200 * ONE, r.locked(1, USD));
    }

    @Test
    public void aCancelledAmendEndsAsRefusedAndThenTheOrderIsCancelled() {
        final V3Rig r = funded();
        final long h = restingBuy(r, 101);
        r.releaseEntry(h, 0L, UP_TO, R_APPLIED);
        r.amend(1, h, 150 * ONE, 0L);
        assertEquals("the top-up of the amend", 150 * ONE, r.locked(1, USD));
        begin(r);
        r.mark();
        cancel(r, 1, h);
        oneRelease(r, "the cancel", h, id(1, AMEND), com.openexchange.core.domain.ReleaseScope.UP_TO);
        r.mark();
        r.releaseEntry(h, id(1, AMEND), UP_TO, R_APPLIED);
        assertEquals(CoreRejectReason.ME_RELEASED, last(r, EventKind.REPLACED).reason());
        assertEquals("the hold of the resting order", 100 * ONE, r.locked(1, USD));
        assertEquals("its cancel goes out, and is given", List.of("CANCEL " + h + "/" + id(2, CANCEL)), given(r));
        r.terminal(h, 101, 1, V3Rig.ME_CANCELLED, 0);
        assertNull(r.order(h));
        assertEquals(0L, r.locked(1, USD));
        checkInvariants(r, "ended");
    }

    @Test
    public void aPartFilledIcebergKeepsItsFillsWhenItsNextSliceIsForgotten() {
        final V3Rig r = funded();
        final long ice = r.create(r.iceberg(1, 0, 100 * ONE, 3 * ONE, ONE));
        final long sell = r.create(r.limit(2, 1, 100 * ONE, ONE));
        r.ack(ice, 0, 101);
        r.releaseEntry(ice, 0L, UP_TO, R_APPLIED);
        r.trade(1, sell, 201, 2, ice, 101, 1, 100 * ONE, ONE, false);
        final CoreOrder o = r.order(ice);
        assertEquals("the next slice is on its way", CoreOrder.PK_CREATE, o.pendingKind);
        final long slice = id(o.attempt, CREATE);
        assertTrue(slice > 0);
        begin(r);
        cancel(r, 1, ice);
        r.mark();
        r.releaseEntry(ice, slice, UP_TO, R_APPLIED);
        final CoreEngineEvent.OrderEvent e = last(r, EventKind.CANCELLED);
        assertEquals(ONE, e.filledQty());
        assertEquals(0L, r.locked(1, USD));
        assertEquals(1_000_000 * ONE - 100 * ONE, r.total(1, USD));
        assertEquals(ONE, r.total(1, BTC));
    }

    // ---------------------------------------------------------------- the race

    /** The match engine executed the create just before the release: its trade and its outcome come first. */
    @Test
    public void aCommandThatWasExecutedAfterAllIsBookedAndThenCancelled() {
        for (final boolean traded : new boolean[] {true, false}) {
            final V3Rig r = funded();
            final long buy = r.create(r.limit(1, 0, 100 * ONE, 2 * ONE));
            final long sell = r.create(r.limit(2, 1, 100 * ONE, ONE));
            r.ack(sell, 0, 201);
            begin(r);
            cancel(r, 1, buy);
            if (traded) {
                assertTrue(r.trade(1, buy, 102, 1, sell, 201, 2, 100 * ONE, ONE, true));
            }
            r.ack(buy, 0, 102);
            final long left = (traded ? 100 : 200) * ONE;
            assertEquals("cancelled the ordinary way", "CANCEL " + buy + "/" + id(1, CANCEL), given(r).stream()
                    .filter(s -> s.startsWith("CANCEL")).findFirst().orElse("none in " + given(r)));
            r.mark();
            r.releaseEntry(buy, 0L, UP_TO, R_APPLIED);
            assertNotNull("the confirmation ends nothing: the command was answered", r.order(buy));
            assertEquals(left, r.locked(1, USD));
            r.terminal(buy, 102, 1, V3Rig.ME_CANCELLED, 0);
            assertNull(r.order(buy));
            assertEquals(0L, r.locked(1, USD));
            assertEquals(1_000_000 * ONE - (traded ? 100 * ONE : 0), r.total(1, USD));
            checkInvariants(r, "ended");
        }
    }

    @Test
    public void anAnswerThatDecidesNothingLeavesItToTheConfirmation() {
        final V3Rig r = funded();
        final long h = r.create(r.limit(1, 0, 100 * ONE, ONE));
        begin(r);
        cancel(r, 1, h);
        r.outcome(h, 0, CREATE, CAPACITY, 0, 0, false);
        assertEquals("not given again", List.of("RELEASE_ID " + h + "/0"), given(r));
        r.releaseEntry(h, 0L, UP_TO, R_APPLIED);
        assertNull(r.order(h));
        r.outcome(h, 0, CREATE, RELEASED, 0, 0, false);
        assertEquals("a late copy of the create", 1, r.engine.orders().releasedLateCount());
        assertEquals(0L, r.locked(1, USD));
        checkInvariants(r, "ended");
    }

    // ---------------------------------------------------------------- the opening while a confirmation is on its way

    @Test
    public void aForgottenCommandIsNeverGivenAgain() {
        final V3Rig r = funded();
        final long h = r.create(r.limit(1, 0, 100 * ONE, ONE));
        final long other = r.create(r.limit(1, 0, 100 * ONE, ONE));
        begin(r);
        cancel(r, 1, h);
        matchAnswers(r);
        open(r);
        assertEquals(List.of("CREATE " + other + "/0", "RELEASE_ID " + h + "/0"), given(r));
        final V3Rig f = r.fork();
        assertEquals(List.of("CREATE " + other + "/0", "RELEASE_ID " + h + "/0"), given(f));
        f.releaseEntry(h, 0L, UP_TO, R_APPLIED);
        assertNull(f.order(h));
        cancel(f, 1, other);
        noReleaseOf(f, other);
        f.ack(other, 0, 102);
        assertTrue("as ever after the opening", given(f).contains("CANCEL " + other + "/" + id(1, CANCEL)));
    }

    /** The opening comes before the sweep: the one whose time is over goes the way of the exchange that only cancels. */
    @Test
    public void whatExpiredBeforeTheOpeningIsNotGivenByIt() {
        final V3Rig r = funded();
        final long h = r.create(gtd(r, 1_000_000));
        final long other = r.create(r.limit(1, 0, 100 * ONE, ONE));
        begin(r);
        matchAnswers(r);
        r.now += 1_000_000;
        open(r);
        assertEquals(List.of("CREATE " + other + "/0", "RELEASE_ID " + h + "/0"), given(r));
        r.releaseEntry(h, 0L, UP_TO, R_APPLIED);
        assertNull(r.order(h));
        checkInvariants(r, "ended");
    }

    /** The opening runs the sweep, and that can be what closes the gate for a missing bridge: then it is refused, not opened. */
    @Test
    public void anOpeningThatFindsTheBridgeGoneTooLongIsRefused() {
        final V3Rig r = funded();
        begin(r);
        matchAnswers(r);
        r.engine.onSessionClose(BRIDGE_SESSION, r.now);
        r.now += CoreEngine.NO_MATCHING_AFTER_SECONDS * 1_000_000L;
        r.mark();
        r.adminGate(GLOBAL, GateState.OPEN, GateReason.ADMIN);
        assertEquals(AdminResult.REJECTED, r.onlyAck().result());
        assertEquals(CoreRejectReason.NO_MATCHING.code(), r.onlyAck().reason());
        assertTrue(r.globalHas(GateReason.CANCELS_ONLY) && r.globalHas(GateReason.NO_MATCHING));
        r.openSession(51, SessionClass.BRIDGE);
        assertEquals(AdminResult.ACCEPTED,
                r.engine.applyRegisterSession(51, 8_000, SessionClass.BRIDGE, 0, true, 0, 51, 0L, r.now).result());
        assertFalse(r.globalHas(GateReason.NO_MATCHING));
        open(r);
    }

    private static void noReleaseOf(final V3Rig r, final long h) {
        assertNull("after the opening a cancel waits for the answer of the create", entry(r, h));
    }

    // ---------------------------------------------------------------- what does not change

    @Test
    public void ordersThatRestOrWaitAreCancelledAsEver() {
        final V3Rig r = funded();
        final long resting = restingBuy(r, 101);
        r.releaseEntry(resting, 0L, UP_TO, R_APPLIED);
        final CreateOrderCommand c = r.limit(1, 0, 0L, ONE);
        c.orderType = OrderEngine.TYPE_STOP_LIMIT;
        c.stopPrice = 110 * ONE;
        c.price = 111 * ONE;
        final long stop = r.create(c);
        begin(r);
        matchAnswers(r);
        r.tick(1, 120 * ONE, 121 * ONE, V3Rig.EPOCH);
        assertEquals("no stop fires", OrderStatus.PENDING_TRIGGER.code(), r.order(stop).status);
        r.mark();
        cancel(r, 1, stop);
        assertNull(r.order(stop));
        cancel(r, 1, resting);
        assertEquals(1, ReleaseTestSupport.dispatches(r, DispatchKind.CANCEL).size());
        r.deposit(1, USD, ONE);
        assertEquals("money is not touched", 1_000_001 * ONE, r.total(1, USD));
    }

    /** Its floor at the match engine is unknown, so a release might stay without an answer: the path of every other time. */
    @Test
    public void anOrderWithABrokenLinkWaitsForTheOpening() {
        final V3Rig r = funded();
        final long h = restingBuy(r, 101);
        r.amend(1, h, 101 * ONE, 0L);
        r.outcome(h, 1, AMEND, RELEASED, 0, 0, false);
        r.adminGate(MKT, GateState.OPEN, GateReason.ADMIN);
        r.amend(1, h, 102 * ONE, 0L);
        begin(r);
        r.mark();
        cancel(r, 1, h);
        noRelease(r, "a broken link");
        assertTrue(given(r).isEmpty());
        final V3Rig f = r.fork();
        matchAnswers(f);
        open(f);
        assertEquals(List.of("AMEND " + h + "/" + id(2, AMEND)), given(f));
    }

    // ---------------------------------------------------------------- a lost part of the log, and the restore

    /** A release of a command without an answer that this core did not send: the cancel it stood for is lost. */
    @Test
    public void aReleaseThisCoreDidNotSendProvesALostPart() {
        for (final int scope : new int[] {UP_TO, ORDER}) {
            final V3Rig r = funded();
            final long h = r.create(r.limit(1, 0, 100 * ONE, ONE));
            begin(r);
            final V3Rig lost = r.fork();
            lost.releaseEntry(h, scope == ORDER ? 3L : 0L, scope, R_APPLIED);
            assertTrue(lost.engine.startCheck().behind());
            assertNotNull("nothing moved", lost.order(h));
            assertEquals(100 * ONE, lost.locked(1, USD));
        }
        final V3Rig known = funded();
        final long h = restingBuy(known, 101);
        known.releaseEntry(h, 0L, UP_TO, R_APPLIED);
        known.amend(1, h, 101 * ONE, 0L);
        known.releaseEntry(h, 0L, UP_TO, R_APPLIED);
        assertFalse("one below the pending command proves nothing", known.engine.startCheck().behind());
    }

    @Test
    public void anImageWithACancelledCommandAndNoReleaseIsRefused() {
        final V3Rig r = funded();
        final long h = r.create(r.limit(1, 0, 100 * ONE, ONE));
        begin(r);
        r.order(h).set(CoreOrder.F_CANCEL_PENDING);
        final byte[] image = ReleaseTestSupport.image(r.engine);
        final IllegalStateException e = assertThrows(IllegalStateException.class, () -> restore(image));
        assertTrue(e.getMessage(), e.getMessage().contains("no release of its pending command"));
    }

    @Test
    public void aMarketGateCannotHaveIt() {
        final V3Rig r = funded();
        r.engine.gate().addReason(MKT, GateReason.CANCELS_ONLY);
        assertThrows(IllegalStateException.class, () -> restore(ReleaseTestSupport.image(r.engine)));
    }

    /** APPLIED is 0 in both codes; named here so that a change of either is seen. */
    @Test
    public void theCodesOfThisTest() {
        assertEquals(APPLIED, R_APPLIED);
        assertEquals(16, GateReason.CANCELS_ONLY.code());
    }
}
