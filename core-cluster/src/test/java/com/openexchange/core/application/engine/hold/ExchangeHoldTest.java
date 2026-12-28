// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.hold;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.TestBuilds;
import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.application.engine.order.OrderEngine;
import com.openexchange.core.application.engine.order.ReleaseTestSupport;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.CoreEngineEvent.AdminAck;
import com.openexchange.core.determinism.CoreEngineEvent.MeDispatch;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.ExchangeHoldView;
import com.openexchange.core.domain.ExchangeState;
import com.openexchange.core.domain.FeedHaltReason;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.OrderStatus;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.domain.commands.SetMoneyJournalCommand;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;

import static com.openexchange.core.application.engine.feed.V3Rig.BTC;
import static com.openexchange.core.application.engine.feed.V3Rig.KIND_AMEND;
import static com.openexchange.core.application.engine.feed.V3Rig.KIND_CANCEL;
import static com.openexchange.core.application.engine.feed.V3Rig.KIND_CREATE;
import static com.openexchange.core.application.engine.feed.V3Rig.MKT;
import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static com.openexchange.core.application.engine.feed.V3Rig.USD;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** The states of a held and a sealed exchange, what a seal waits for, the clock, the snapshot and the replay. */
public class ExchangeHoldTest {

    private static final String R1 = "restore-0001", R2 = "restore-0002", BRANCH = "successor-0001";
    private static final int GLOBAL = com.openexchange.core.application.engine.gate.OrderEntryGate.GLOBAL;
    private static final long DAY = 86_400_000_000L;

    // ---------------------------------------------------------------- the commands

    private static AdminAck hold(final V3Rig r, final String id) {
        return holdOrLift(r, id, false);
    }

    private static AdminAck lift(final V3Rig r, final String id) {
        return holdOrLift(r, id, true);
    }

    private static AdminAck holdOrLift(final V3Rig r, final String id, final boolean lift) {
        r.mark();
        r.engine.applyExchangeHold(8_700, lift, id, r.now);
        final AdminAck a = r.onlyAck();
        assertEquals(87, a.refTemplateId());
        assertEquals(8_700, a.correlationId());
        return a;
    }

    private static AdminAck seal(final V3Rig r, final String id, final String branch, final long money, final int missing) {
        r.mark();
        r.engine.applyExchangeSeal(8_800, id, branch, money, missing, r.now);
        final AdminAck a = r.onlyAck();
        assertEquals(88, a.refTemplateId());
        assertEquals(8_800, a.correlationId());
        return a;
    }

    private static AdminAck seal(final V3Rig r) {
        return seal(r, R1, BRANCH, r.engine.getJournalSeq(), 0);
    }

    private static void is(final AdminAck a, final AdminResult result, final CoreRejectReason reason) {
        assertEquals(a.toString(), result, a.result());
        assertEquals(a.toString(), reason.code(), a.reason());
    }

    private static void accepted(final AdminAck a) {
        is(a, AdminResult.ACCEPTED, CoreRejectReason.NONE);
    }

    private static int missing(final V3Rig r) {
        return r.engine.holdView().missing();
    }

    private static ExchangeState state(final V3Rig r) {
        return r.engine.hold().state();
    }

    private static byte[] image(final V3Rig r) {
        return ReleaseTestSupport.image(r.engine);
    }

    private static V3Rig rig() {
        final V3Rig r = ReleaseTestSupport.funded();
        journal(r, true);
        return r;
    }

    private static void journal(final V3Rig r, final boolean on) {
        final SetMoneyJournalCommand c = new SetMoneyJournalCommand();
        c.reset();
        c.setEnabled(on);
        r.engine.applyCommand(CoreEngine.CMD_SET_MONEY_JOURNAL, c, r.now);
    }

    private static DepositCommand deposit(final long request) {
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setCorrelationId(11);
        d.setUserId(1);
        d.setAssetId(USD);
        d.setAmount(5 * ONE);
        d.setRequestIdHigh(0x55);
        d.setRequestIdLow(request);
        return d;
    }

    // ---------------------------------------------------------------- the state machine

    @Test
    public void nothingIsHeldBeforeACoreConfig() {
        final V3Rig r = V3Rig.preGenesis();
        r.engine.applyExchangeHold(1, false, R1, r.now);
        r.engine.applyExchangeHold(1, true, R1, r.now);
        r.engine.applyExchangeSeal(1, R1, BRANCH, 0, 0, r.now);
        assertEquals(ExchangeState.OPEN, state(r));
        assertTrue(r.sink.holds().isEmpty());
        r.engine.requestExchangeHold(5);
        assertEquals("the query answers there too", 1, r.sink.holds().size());
        assertNull(r.engine.virginBreach());
    }

    @Test
    public void everyCellOfTheStateTable() {
        final V3Rig r = rig();
        // OPEN
        byte[] before = image(r);
        is(lift(r, R1), AdminResult.REJECTED, CoreRejectReason.HOLD_MISMATCH);
        is(seal(r), AdminResult.REJECTED, CoreRejectReason.HOLD_MISMATCH);
        assertArrayEquals(before, image(r));
        r.engine.setLogPosition(640);
        accepted(hold(r, R1));
        final long heldAt = r.now;
        // HELD
        before = image(r);
        final String shown = r.sink.holds().get(r.sink.holds().size() - 1);
        is(hold(r, R1), AdminResult.DUPLICATE, CoreRejectReason.NONE);
        is(hold(r, R2), AdminResult.REJECTED, CoreRejectReason.EXCHANGE_HELD);
        is(lift(r, R2), AdminResult.REJECTED, CoreRejectReason.HOLD_MISMATCH);
        is(seal(r, R2, BRANCH, r.engine.getJournalSeq(), 0), AdminResult.REJECTED, CoreRejectReason.HOLD_MISMATCH);
        assertArrayEquals("a repeat and a refusal change nothing", before, image(r));
        assertEquals("nor tell anybody", shown, r.sink.holds().get(r.sink.holds().size() - 1));
        assertEquals(heldAt, r.engine.hold().heldAt());
        assertEquals(640, r.engine.hold().heldLogPosition());
        // back to OPEN
        accepted(lift(r, R1));
        assertEquals(ExchangeState.OPEN, state(r));
        assertEquals("only an operator opens order entry", 1 << GateReason.ADMIN.code(), r.globalReasons());
        before = image(r);
        is(lift(r, R1), AdminResult.DUPLICATE, CoreRejectReason.NONE);
        is(hold(r, R1), AdminResult.REJECTED, CoreRejectReason.HOLD_MISMATCH); // a late repeat closes nothing
        is(lift(r, R2), AdminResult.REJECTED, CoreRejectReason.HOLD_MISMATCH);
        assertArrayEquals(before, image(r));
        accepted(hold(r, R2));
        is(hold(r, R1), AdminResult.REJECTED, CoreRejectReason.EXCHANGE_HELD);
        // SEALED
        final long money = r.engine.getJournalSeq();
        accepted(seal(r, R2, BRANCH, money, 0));
        before = image(r);
        is(seal(r, R2, BRANCH, money, 0), AdminResult.DUPLICATE, CoreRejectReason.NONE);
        is(seal(r, R1, BRANCH, money, 0), AdminResult.REJECTED, CoreRejectReason.EXCHANGE_SEALED);
        is(seal(r, R2, "successor-0002", money, 0), AdminResult.REJECTED, CoreRejectReason.EXCHANGE_SEALED);
        is(seal(r, R2, BRANCH, money + 1, 0), AdminResult.REJECTED, CoreRejectReason.EXCHANGE_SEALED);
        is(seal(r, R2, BRANCH, money, 1), AdminResult.REJECTED, CoreRejectReason.EXCHANGE_SEALED);
        is(hold(r, R2), AdminResult.REJECTED, CoreRejectReason.EXCHANGE_SEALED);
        is(hold(r, "restore-0003"), AdminResult.REJECTED, CoreRejectReason.EXCHANGE_SEALED);
        is(lift(r, R2), AdminResult.REJECTED, CoreRejectReason.EXCHANGE_SEALED);
        assertArrayEquals(before, image(r));
        assertTrue(r.globalHas(GateReason.EXCHANGE_SEALED));
        assertFalse(r.globalHas(GateReason.EXCHANGE_HELD));
    }

    @Test
    public void anIdThatIsNoneIsInvalidInEveryState() {
        final String[] bad = {"", "short-1", "-restore-1", "Restore-0001", "restore_0001", "restore 0001", "x".repeat(65)};
        final V3Rig r = rig();
        for (final String id : bad) {
            is(hold(r, id), AdminResult.REJECTED, CoreRejectReason.INVALID);
            is(lift(r, id), AdminResult.REJECTED, CoreRejectReason.INVALID);
        }
        accepted(hold(r, "x".repeat(64)));
        accepted(lift(r, "x".repeat(64)));
        accepted(hold(r, "01234567"));
        for (final String id : bad) {
            is(hold(r, id), AdminResult.REJECTED, CoreRejectReason.INVALID);
            is(seal(r, "01234567", id, r.engine.getJournalSeq(), 0), AdminResult.REJECTED, CoreRejectReason.INVALID);
        }
        accepted(seal(r, "01234567", BRANCH, r.engine.getJournalSeq(), 0));
        for (final String id : bad) {
            is(hold(r, id), AdminResult.REJECTED, CoreRejectReason.INVALID);
        }
    }

    /** Each check alone, and the first that fails answers when all of them would. */
    @Test
    public void theChecksOfASealInTheirOrder() {
        final V3Rig r = rig();
        r.create(r.limit(1, 0, 100 * ONE, ONE));
        accepted(hold(r, R1));
        final long money = r.engine.getJournalSeq();
        is(seal(r, R2, "bad", money + 1, 0), AdminResult.REJECTED, CoreRejectReason.HOLD_MISMATCH);
        is(seal(r, R1, "bad", money + 1, 0), AdminResult.REJECTED, CoreRejectReason.INVALID);
        is(seal(r, R1, BRANCH, money + 1, 0), AdminResult.REJECTED, CoreRejectReason.MONEY_MOVED);
        is(seal(r, R1, BRANCH, money - 1, 0), AdminResult.REJECTED, CoreRejectReason.MONEY_MOVED);
        final AdminAck a = seal(r, R1, BRANCH, money, 0);
        is(a, AdminResult.REJECTED, CoreRejectReason.SEAL_NOT_READY);
        assertEquals("the answer names what is missing", ExchangeHoldView.MISSING_COMMANDS, a.configVersion());
        is(seal(r, R1, BRANCH, money, 3), AdminResult.REJECTED, CoreRejectReason.SEAL_NOT_READY); // too much is no yes either
        is(seal(r, R1, BRANCH, money, 1 << 9), AdminResult.REJECTED, CoreRejectReason.SEAL_NOT_READY);
        accepted(seal(r, R1, BRANCH, money, ExchangeHoldView.MISSING_COMMANDS));
        assertEquals(ExchangeHoldView.MISSING_COMMANDS, r.engine.hold().acceptedMissing());
    }

    @Test
    public void eachMissingBitAlone() {
        final V3Rig commands = rig();
        commands.create(commands.limit(1, 0, 100 * ONE, ONE));
        only(commands, ExchangeHoldView.MISSING_COMMANDS);

        final V3Rig check = rig();
        assertTrue(check.engine.onLeadershipTerm(1, 1_064, check.now, TestBuilds.appVersion(0)));
        only(check, ExchangeHoldView.MISSING_START_CHECK);

        final V3Rig halted = rig();
        halted.halt(FeedHaltReason.GAP, V3Rig.EPOCH, 2, 9, 1);
        assertTrue(halted.feed().latched());
        only(halted, ExchangeHoldView.MISSING_FEED_HALTED);

        final V3Rig noJournal = rig();
        journal(noJournal, false);
        only(noJournal, ExchangeHoldView.MISSING_MONEY_JOURNAL_OFF);

        // the release alone is aTakerWithMoreTradesOnTheirWay below; an older core stops its feed too
        final V3Rig older = rig();
        assertTrue(older.engine.onLeadershipTerm(1, 1_064, older.now, TestBuilds.appVersion(0)));
        older.engine.startCheckEntry(0, older.engine.startCheck().checkTerm(0), older.engine.startCheck().checkTimeUs(0),
                older.engine.getJournalSeq() + 5);
        older.engine.applyStartCheckReport(false, 1, older.now);
        assertTrue(older.engine.startCheck().behind());
        assertTrue((missing(older) & ExchangeHoldView.MISSING_CORE_BEHIND) != 0);
        only(older, missing(older));
    }

    /**
     * The match engine reported entries this core has not read, and no start check is open any more. They can hold a trade,
     * so the seal waits for them as for an open check, and is accepted once the feed has brought them.
     */
    @Test
    public void unreadEntriesOfTheMatchJournalKeepASealWaiting() {
        final V3Rig first = rig();
        final long order = ReleaseTestSupport.restingBuy(first, 600);
        confirm(first, order);
        assertEquals(0, missing(first));
        assertTrue(first.engine.onLeadershipTerm(1, 1_064, first.now, TestBuilds.appVersion(0)));
        final long head = first.cursor() + 1;
        first.engine.startCheckEntry(0, first.engine.startCheck().checkTerm(0), first.engine.startCheck().checkTimeUs(0), head);
        first.engine.applyStartCheckReport(true, 1, first.now);
        first.engine.onOwnStartCheckPassed(1, first.now);
        assertEquals("no check is open", 0, first.engine.startCheck().openChecks());
        assertEquals(head, first.engine.startCheck().unreadHead());
        accepted(hold(first, R1));
        for (final V3Rig r : new V3Rig[] {first, first.fork()}) {
            assertEquals(ExchangeHoldView.MISSING_START_CHECK, missing(r));
            is(seal(r), AdminResult.REJECTED, CoreRejectReason.SEAL_NOT_READY);
            final int before = r.engine.heldMissing(), told = r.sink.holds().size();
            r.terminal(order, 600, 1, V3Rig.ME_CANCELLED, 0); // the entry that was not read
            r.engine.announceMissing(before);
            assertEquals("the change is told", told + 1, r.sink.holds().size());
            assertEquals(head, r.cursor());
            assertEquals(0, r.engine.startCheck().unreadHead());
            assertEquals("the check is over; its end is to be confirmed", ExchangeHoldView.MISSING_RELEASES, missing(r));
            confirm(r, order);
            assertEquals(0, missing(r));
            accepted(seal(r));
        }
    }

    /** No sweep fires while held, so the gate closes for a missing bridge in the lift. */
    @Test
    public void aBridgeThatWentWhileHeldClosesTheGateInTheLift() {
        final V3Rig first = rig();
        accepted(hold(first, R1));
        first.engine.onSessionClose(V3Genesis.BRIDGE_SESSION, first.now);
        final long since = first.now;
        assertEquals(since, first.engine.noMatchingSince());
        first.now += DAY;
        assertEquals(0, first.engine.sweep(first.now));
        assertFalse(first.globalHas(GateReason.NO_MATCHING));
        final V3Rig restored = first.fork();
        for (final V3Rig r : new V3Rig[] {first, restored}) {
            assertEquals("a restore of it is no breach", since, r.engine.noMatchingSince());
            accepted(lift(r, R1));
            assertTrue(r.globalHas(GateReason.NO_MATCHING));
            r.mark();
            r.engine.applyOrderEntryGate(1, GLOBAL, GateState.OPEN, GateReason.ADMIN, r.now);
            is(r.onlyAck(), AdminResult.REJECTED, CoreRejectReason.NO_MATCHING);
        }
        assertArrayEquals(image(first), image(restored));
    }

    /** Held, refused without the bits, sealed with exactly them. */
    private static void only(final V3Rig r, final int bits) {
        assertEquals(bits, missing(r));
        accepted(hold(r, R1));
        assertEquals("a hold is taken in every condition", bits, missing(r));
        is(seal(r), AdminResult.REJECTED, CoreRejectReason.SEAL_NOT_READY);
        accepted(seal(r, R1, BRANCH, r.engine.getJournalSeq(), bits));
        final V3Rig f = r.fork();
        assertArrayEquals(image(r), image(f));
    }

    // ---------------------------------------------------------------- the drain

    /**
     * A taker with three trades, held between the first and the second. The core closes the create at its first trade, so no
     * command is pending, and two trades are still to come.
     */
    @Test
    public void aTakerWithMoreTradesOnTheirWay() {
        final V3Rig r = rig();
        final long[] maker = new long[3];
        for (int i = 0; i < 3; i++) {
            maker[i] = r.create(r.limit(2, 1, (100 + i) * ONE, ONE));
            r.ack(maker[i], 0, 200 + i);
        }
        final long taker = r.create(r.limit(1, 0, 102 * ONE, 3 * ONE));
        for (final long m : maker) {
            confirm(r, m);
        }
        assertEquals(0, r.engine.orders().pendingReleases());
        r.trade(1, taker, 300, 1, maker[0], 200, 2, 100 * ONE, ONE, true);
        r.terminal(maker[0], 200, 2, V3Rig.ME_FILLED, 0);
        confirm(r, maker[0]);
        assertEquals("the first trade closes the create and sends its release", 1, r.engine.orders().pendingReleases());
        assertNotNull(ReleaseTestSupport.entry(r, taker));
        final long before = r.engine.getJournalSeq();
        accepted(hold(r, R1));
        assertEquals("no command waits for an answer", 0, r.engine.orders().pendingCommands());
        assertEquals("and two trades are still to come", ExchangeHoldView.MISSING_RELEASES, missing(r));
        is(seal(r), AdminResult.REJECTED, CoreRejectReason.SEAL_NOT_READY);

        r.trade(2, taker, 300, 1, maker[1], 201, 2, 101 * ONE, ONE, true);
        r.terminal(maker[1], 201, 2, V3Rig.ME_FILLED, 0);
        confirm(r, maker[1]);
        r.trade(3, taker, 300, 1, maker[2], 202, 2, 102 * ONE, ONE, true);
        r.terminal(maker[2], 202, 2, V3Rig.ME_FILLED, 0);
        confirm(r, maker[2]);
        assertEquals("both are booked while held", before + 2, r.engine.getJournalSeq());
        is(seal(r, R1, BRANCH, before, 0), AdminResult.REJECTED, CoreRejectReason.MONEY_MOVED);
        r.terminal(taker, 300, 1, V3Rig.ME_FILLED, 0);
        r.ack(taker, 0, 300);
        assertTrue((missing(r) & ExchangeHoldView.MISSING_RELEASES) != 0);
        is(seal(r), AdminResult.REJECTED, CoreRejectReason.SEAL_NOT_READY);
        confirm(r, taker);
        assertEquals(0, missing(r));
        accepted(seal(r));
        assertEquals("the buyer has the three", 3 * ONE, r.total(1, BTC));
        assertEquals(0, r.locked(1, USD));
    }

    /** The match engine confirms whatever release of {@code order} is on its way. */
    private static void confirm(final V3Rig r, final long order) {
        for (int i = 0; i < 4 && ReleaseTestSupport.entry(r, order) != null; i++) {
            final var b = ReleaseTestSupport.entry(r, order);
            r.releaseEntry(order, b.floor, b.scope, ReleaseTestSupport.R_APPLIED);
        }
        assertNull("released", ReleaseTestSupport.entry(r, order));
    }

    /** A cancel that waits for the create's answer, an amend, a create that is refused and one without room, all held. */
    @Test
    public void whatWasAcceptedBeforeTheHoldComesToItsEnd() {
        final V3Rig r = rig();
        final long cancelled = r.create(r.limit(1, 0, 90 * ONE, ONE));
        ReleaseTestSupport.cancel(r, 1, cancelled);
        final long amended = ReleaseTestSupport.restingBuy(r, 400);
        r.amend(1, amended, 0L, 2 * ONE);
        final long refused = r.create(r.limit(1, 0, 91 * ONE, ONE));
        final long noRoom = r.create(r.limit(1, 0, 92 * ONE, ONE));
        accepted(hold(r, R1));
        assertTrue((missing(r) & ExchangeHoldView.MISSING_COMMANDS) != 0);

        r.mark();
        r.ack(cancelled, 0, 500);
        final List<MeDispatch> sent = r.all(MeDispatch.class);
        assertTrue("the accepted cancel goes out while held: " + sent, sent.stream().anyMatch(d -> d.commandIdHigh() == cancelled
                && d.kind() == com.openexchange.core.domain.DispatchKind.CANCEL));
        r.terminal(cancelled, 500, 1, V3Rig.ME_CANCELLED, 0);
        r.outcome(cancelled, 1, KIND_CANCEL, ReleaseTestSupport.APPLIED, 500, 0, false);
        r.outcome(refused, 0, KIND_CREATE, ReleaseTestSupport.REJECTED, 501, 3, false);
        r.apply(r.outcomeView(noRoom, 0, KIND_CREATE, ReleaseTestSupport.CAPACITY, 0, 0));
        assertTrue("without room the command is offered again", r.order(noRoom).has(CoreOrder.F_DISPATCH_PENDING));
        r.outcome(amended, r.order(amended).attempt, KIND_AMEND, ReleaseTestSupport.APPLIED, 401, 0, true);
        assertEquals("the amend is the order now", 2 * ONE, r.order(amended).quantity);
        r.ack(noRoom, 0, 502);
        for (final long o : new long[] {cancelled, refused, amended, noRoom}) {
            if (ReleaseTestSupport.entry(r, o) != null && ReleaseTestSupport.entry(r, o).stage
                    != com.openexchange.core.application.engine.order.ReleaseBacklog.STAGE_PARKED) {
                confirm(r, o);
            }
        }
        assertNull(r.order(cancelled));
        assertNull(r.order(refused));
        assertNotNull(r.order(noRoom));
        assertEquals(0, missing(r));
        ReleaseTestSupport.checkInvariants(r, "after the drain");
        accepted(seal(r));
    }

    /** The slice that was used up while held waits, and gets its successor at the opening after the lift. */
    @Test
    public void anIcebergGetsNoSliceWhileHeld() {
        final V3Rig r = rig();
        final long iceberg = r.create(r.iceberg(2, 1, 100 * ONE, 3 * ONE, ONE));
        r.ack(iceberg, 0, 600);
        final long taker = r.create(r.limit(1, 0, 100 * ONE, ONE));
        accepted(hold(r, R1));
        r.mark();
        r.trade(1, taker, 601, 1, iceberg, 600, 2, 100 * ONE, ONE, true);
        r.terminal(iceberg, 600, 2, V3Rig.ME_FILLED, 0);
        r.terminal(taker, 601, 1, V3Rig.ME_FILLED, 0);
        assertTrue("only releases", r.all(MeDispatch.class).stream()
                .allMatch(d -> d.kind() == com.openexchange.core.domain.DispatchKind.RELEASE_ID));
        assertEquals(0, r.order(iceberg).sliceRemainingQty);
        accepted(lift(r, R1));
        r.mark();
        r.adminGate(GLOBAL, GateState.OPEN, GateReason.ADMIN);
        assertEquals("one slice at the opening", 1, ReleaseTestSupport.dispatches(r,
                com.openexchange.core.domain.DispatchKind.CREATE).size());
    }

    /** Its cancel was accepted, then its last slice traded while held: it has nothing at the match engine, and it waits. */
    @Test
    public void anOrderThatWaitsInTheCoreDoesNotEndWhileHeld() {
        final V3Rig r = rig();
        final long iceberg = r.create(r.iceberg(2, 1, 100 * ONE, 3 * ONE, ONE));
        r.ack(iceberg, 0, 600);
        final long taker = r.create(r.limit(1, 0, 100 * ONE, ONE));
        ReleaseTestSupport.cancel(r, 2, iceberg);
        accepted(hold(r, R1));
        r.trade(1, taker, 601, 1, iceberg, 600, 2, 100 * ONE, ONE, true);
        r.terminal(iceberg, 600, 2, V3Rig.ME_FILLED, 0);
        r.outcome(iceberg, 1, KIND_CANCEL, ReleaseTestSupport.UNKNOWN_LEG, 0, 0, false);
        r.engine.sweep(r.now);
        assertNotNull("it waits", r.order(iceberg));
        assertEquals("and keeps what it holds", 2 * ONE, r.locked(2, BTC));
        final V3Rig f = r.fork();
        for (final V3Rig x : new V3Rig[] {r, f}) {
            accepted(lift(x, R1));
            x.engine.sweep(x.now);
            assertNull("the first sweep after the lift ends it", x.order(iceberg));
            assertEquals(0, x.locked(2, BTC));
        }
        assertArrayEquals(image(r), image(f));
    }

    // ---------------------------------------------------------------- the clock

    @Test
    public void theClockStandsStillAndGoesOnAfterTheLift() {
        final V3Rig r = rig();
        final CreateOrderCommand gtd = r.limit(1, 0, 90 * ONE, ONE);
        gtd.timeInForce = OrderEngine.TIF_GTD;
        gtd.expiresAtUs = r.now + 60_000_000L;
        final long expires = r.create(gtd);
        r.ack(expires, 0, 700);
        r.tick(1, 99 * ONE, 100 * ONE, V3Rig.EPOCH);
        final CreateOrderCommand stop = r.limit(2, 1, 0L, ONE);
        stop.orderType = OrderEngine.TYPE_STOP_LOSS;
        stop.stopPrice = 95 * ONE;
        final long stopId = r.create(stop);
        final CreateOrderCommand trailing = r.limit(2, 1, 0L, ONE);
        trailing.orderType = 5;
        trailing.trailingDelta = 3 * ONE;
        final long trailingId = r.create(trailing);
        final long trail = r.order(trailingId).stopPrice;
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(1), r.now);
        final long money = r.engine.getJournalSeq();
        accepted(hold(r, R1));

        for (int day = 0; day < 5; day++) {
            r.now += DAY;
            r.mark();
            assertEquals("no deadline is due", 0, r.engine.sweep(r.now));
            r.tick(2 + day, (90 - day) * ONE, (91 - day) * ONE, V3Rig.EPOCH);
            assertEquals("day " + day, List.of(), r.renders());
        }
        assertTrue(r.engine.deadlinesStandStill());
        assertEquals(OrderStatus.PENDING_TRIGGER.code(), r.order(stopId).status);
        assertEquals("the trailing price did not move", trail, r.order(trailingId).stopPrice);
        assertNotNull(r.order(expires));

        // across a restore too
        final V3Rig f = r.fork();
        for (final V3Rig x : new V3Rig[] {r, f}) {
            accepted(lift(x, R1));
            assertFalse(x.engine.deadlinesStandStill());
            assertEquals("the expired one goes in the lift: one cancel", 1, x.count(MeDispatch.class));
            x.mark();
            x.engine.sweep(x.now);
            assertEquals("and once", 0, x.count(MeDispatch.class));
            x.mark();
            x.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(1), x.now);
            assertTrue("a deposit repeated after five days is still known", x.first(CoreEngineEvent.DepositAck.class).duplicate());
            assertEquals("and is not booked again", money, x.engine.getJournalSeq());
            // its memory ends after the time it has without a hold
            x.now += x.engine.limits().moneyRequestTtlMs() * 1_000L + 1;
            x.engine.sweep(x.now);
            assertNull(x.engine.orders().requests().get(1, 0x55, 1));
        }
        assertArrayEquals(image(r), image(f));
    }

    /** What a forwarder that asks from 0 gets, as "kind order/id". */
    private static List<String> given(final V3Rig r) {
        r.mark();
        r.engine.orders().applyRequestPendingDispatch(9, 0L, 100);
        assertEquals(1, r.count(CoreEngineEvent.PendingDispatchEnd.class));
        assertEquals("the head", r.engine.getDispatchSeq(), r.first(CoreEngineEvent.PendingDispatchEnd.class).headDispatchSeq());
        final List<String> out = new ArrayList<>();
        for (final CoreEngineEvent.MeDispatchReply d : r.all(CoreEngineEvent.MeDispatchReply.class)) {
            out.add(d.kind() + " " + d.commandIdHigh() + "/" + d.commandIdLow());
        }
        assertEquals(out.size(), r.first(CoreEngineEvent.PendingDispatchEnd.class).count());
        return out;
    }

    /** No sweep ran while held: the lift itself ends what expired, before a forwarder can ask. */
    @Test
    public void aCreateThatExpiredWhileHeldIsNotGivenAfterTheLift() {
        for (final boolean opened : new boolean[] {false, true}) {
            final V3Rig r = rig();
            final CreateOrderCommand gtd = r.limit(1, 0, 100 * ONE, ONE);
            gtd.timeInForce = OrderEngine.TIF_GTD;
            gtd.expiresAtUs = r.now + 1_000_000;
            final long expired = r.create(gtd);
            final long good = r.create(r.limit(1, 0, 100 * ONE, ONE));
            accepted(hold(r, R1));
            r.now += DAY;
            final V3Rig f = r.fork();
            for (final V3Rig x : new V3Rig[] {r, f}) {
                accepted(lift(x, R1));
                if (opened) {
                    x.mark();
                    x.adminGate(GLOBAL, GateState.OPEN, GateReason.ADMIN);
                    accepted(x.onlyAck());
                }
                assertEquals(List.of("CREATE " + good + "/0", "RELEASE_ID " + expired + "/0"), given(x));
                x.releaseEntry(expired, 0L, ReleaseTestSupport.UP_TO, ReleaseTestSupport.R_APPLIED);
                assertNull("it ends when the match engine confirmed that it forgot it", x.order(expired));
                assertEquals("the hold of the other one", 100 * ONE, x.locked(1, USD));
                x.mark();
                x.engine.sweep(x.now);
                assertEquals("nothing is left for the sweep", List.of(), x.renders());
            }
            assertArrayEquals(image(r), image(f));
        }
    }

    /** Its owner cancelled it before the hold, and the match engine never answered the create. */
    @Test
    public void aCreateThatWasCancelledBeforeTheHoldIsNotGivenAfterTheLift() {
        final V3Rig r = rig();
        final long h = r.create(r.limit(1, 0, 100 * ONE, ONE));
        ReleaseTestSupport.cancel(r, 1, h);
        accepted(hold(r, R1));
        assertEquals("held: nothing is minted", List.of("CREATE " + h + "/0"), given(r));
        r.now += DAY;
        accepted(lift(r, R1));
        assertEquals(List.of("RELEASE_ID " + h + "/0"), given(r));
        r.releaseEntry(h, 0L, ReleaseTestSupport.UP_TO, ReleaseTestSupport.R_APPLIED);
        assertNull(r.order(h));
        assertEquals(0L, r.locked(1, USD));
        ReleaseTestSupport.checkInvariants(r, "ended");
    }

    /** The match engine had executed it after all: its trade and its answer come first and count. */
    @Test
    public void aCreateThatExpiredWhileHeldAndWasExecutedIsBooked() {
        final V3Rig r = rig();
        final CreateOrderCommand gtd = r.limit(1, 0, 100 * ONE, 2 * ONE);
        gtd.timeInForce = OrderEngine.TIF_GTD;
        gtd.expiresAtUs = r.now + 1_000_000;
        final long buy = r.create(gtd);
        final long sell = r.create(r.limit(2, 1, 100 * ONE, ONE));
        r.ack(sell, 0, 201);
        accepted(hold(r, R1));
        r.now += DAY;
        accepted(lift(r, R1));
        assertTrue(r.trade(1, buy, 102, 1, sell, 201, 2, 100 * ONE, ONE, true));
        r.ack(buy, 0, 102);
        assertTrue("" + given(r), given(r).stream().anyMatch(s -> s.startsWith("CANCEL " + buy + "/")));
        r.releaseEntry(buy, 0L, ReleaseTestSupport.UP_TO, ReleaseTestSupport.R_APPLIED);
        assertNotNull(r.order(buy));
        r.terminal(buy, 102, 1, V3Rig.ME_CANCELLED, 0);
        assertNull(r.order(buy));
        assertEquals(0L, r.locked(1, USD));
        assertEquals(ONE, r.total(1, BTC));
        ReleaseTestSupport.checkInvariants(r, "ended");
    }

    @Test
    public void aSealedExchangeGivesTheForwarderNothing() {
        final V3Rig r = rig();
        final long h = r.create(r.limit(1, 0, 100 * ONE, ONE));
        accepted(hold(r, R1));
        assertEquals("held: it may be on its way already", List.of("CREATE " + h + "/0"), given(r));
        final int missing = missing(r);
        assertTrue((missing & ExchangeHoldView.MISSING_COMMANDS) != 0);
        accepted(seal(r, R1, BRANCH, r.engine.getJournalSeq(), missing));
        assertEquals(List.of(), given(r));
        assertEquals("restored", List.of(), given(r.fork()));
        r.mark();
        r.engine.orders().applyRequestPendingDispatch(9, 0L, 0);
        assertEquals("the head probe is answered as ever", r.engine.getDispatchSeq(),
                r.first(CoreEngineEvent.PendingDispatchEnd.class).headDispatchSeq());
    }

    // ---------------------------------------------------------------- what everybody is told

    @Test
    public void aChangeOfWhatIsMissingIsToldOnce() {
        final V3Rig r = rig();
        final long id = r.create(r.limit(1, 0, 100 * ONE, ONE));
        accepted(hold(r, R1));
        final int told = r.sink.holds().size();
        assertTrue(r.sink.holds().get(told - 1), r.sink.holds().get(told - 1).startsWith("ALL 0 HELD id=" + R1 + " lifted= branch= held="));
        final int before = r.engine.heldMissing();
        r.ack(id, 0, 100);
        r.engine.announceMissing(before);
        assertEquals(told + 1, r.sink.holds().size());
        assertTrue(r.sink.holds().get(told).contains(" missing=" + missing(r) + " "));
        r.engine.announceMissing(r.engine.heldMissing());
        assertEquals("nothing changed", told + 1, r.sink.holds().size());
        r.engine.requestExchangeHold(42);
        assertTrue(r.sink.holds().get(told + 1).startsWith("ORIGIN 42 HELD"));
    }

    // ---------------------------------------------------------------- the snapshot

    @Test
    public void aDamagedImageIsRefusedByName() {
        final V3Rig r = rig();
        accepted(hold(r, R1));
        final byte[] held = image(r);
        accepted(seal(r));
        final byte[] sealed = image(r);
        final V3Rig open = rig();
        accepted(hold(open, R2));
        accepted(lift(open, R2));
        final byte[] lifted = image(open);
        for (final byte[] good : new byte[][] {held, sealed, lifted}) {
            assertArrayEquals("written, read, written", good, ReleaseTestSupport.image(restore(good)));
        }
        refused(held, 0, 3, "unknown state 3");
        refused(held, 0, -1, "unknown state -1");
        refused(held, 0, 0, "OPEN with");
        refused(lifted, 0, 1, "HELD with");
        refused(held, 0, 2, "SEALED with");
        refused(sealed, 0, 1, "HELD with");
        refused(held, 4, 1, "with the record of a seal");
        refused(lifted, 8, 1, "OPEN with the hold");
        refused(held, 24, 1 << 20, "money sequence");
        refused(sealed, 48, 1 << 20, "sealed at money sequence");
        refused(sealed, 56, 1 << 20, "feed cursor");
        refused(held, 64, 0, "");
        refused(held, 64, 0x2D2D2D2D, "HELD with the restore id '----");
        refused(held, 64 + 60, 0x61616161, "restoreId has bytes after its end");
        refused(sealed, 128, 0x41414141, "sealed for 'AAAA");
        refused(held, 128, 0x61616161, "with the record of a seal");
        refused(lifted, 192, 0x41414141, "the lifted id 'AAAA");
        // the gate and the state say the same or the image is refused
        final V3Rig gate = rig();
        gate.engine.gate().addReason(GLOBAL, GateReason.EXCHANGE_HELD);
        assertRefused(image(gate), "OPEN with the global gate reasons");
    }

    private static int sectionAt(final byte[] image) {
        final UnsafeBuffer b = new UnsafeBuffer(image);
        int p = BalanceSnapshotCodec.UNIT_OFFSET + 1 + 4;
        while (b.getShort(p) != BalanceSnapshotCodec.SECTION_EXCHANGE_HOLD) {
            p += 6 + b.getInt(p + 2);
        }
        assertEquals(ExchangeHold.IMAGE_BYTES, b.getInt(p + 2));
        return p + 6;
    }

    private static void refused(final byte[] image, final int offset, final int value, final String why) {
        final byte[] bad = image.clone();
        new UnsafeBuffer(bad).putInt(sectionAt(image) + offset, value);
        assertRefused(bad, why);
    }

    private static void assertRefused(final byte[] bad, final String why) {
        final IllegalStateException e = assertThrows(why, IllegalStateException.class, () -> restore(bad));
        assertTrue(e.getMessage(), e.getMessage().contains(why));
    }

    private static CoreEngine restore(final byte[] image) {
        final CoreEngine e = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        e.setEventSink(new com.openexchange.core.determinism.RecordingCoreSink());
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image), 0, image.length, e);
        e.verifyRestoredInvariants();
        return e;
    }

    // ---------------------------------------------------------------- the replay

    /** One log through all the states; from every entry on, a restored member goes on exactly like the one that replays it. */
    @Test
    public void aRestoreAtAnyEntryGoesOnLikeTheReplay() {
        final List<Consumer<V3Rig>> log = story();
        final V3Rig all = new Replay().run(V3Rig.open(), log, 0, log.size());
        assertEquals(ExchangeState.SEALED, state(all));
        final V3Rig again = new Replay().run(V3Rig.open(), log, 0, log.size());
        assertArrayEquals(image(all), image(again));
        assertEquals(all.sink.events(), again.sink.events());
        assertEquals(all.sink.holds(), again.sink.holds());
        final java.util.Set<ExchangeState> cutIn = new java.util.HashSet<>();
        for (int cut = 0; cut <= log.size(); cut++) {
            final V3Rig live = new Replay().run(V3Rig.open(), log, 0, cut);
            cutIn.add(state(live));
            final byte[] at = image(live);
            final V3Rig restored = live.fork();
            assertArrayEquals("cut " + cut, at, image(restored));
            final int events = live.sink.events().size(), holds = live.sink.holds().size(), checks = live.sink.startChecks().size();
            new Replay().run(live, log, cut, log.size());
            new Replay().run(restored, log, cut, log.size());
            assertArrayEquals("cut " + cut, image(all), image(live));
            assertArrayEquals("cut " + cut + ": the restored member", image(all), image(restored));
            assertEquals("cut " + cut, live.sink.events().subList(events, live.sink.events().size()), restored.sink.events());
            assertEquals("cut " + cut, live.sink.holds().subList(holds, live.sink.holds().size()), restored.sink.holds());
            assertEquals("cut " + cut, live.sink.startChecks().subList(checks, live.sink.startChecks().size()),
                    restored.sink.startChecks());
        }
        assertEquals("a cut in each state", 3, cutIn.size());
    }

    private static final class Replay {
        V3Rig run(final V3Rig r, final List<Consumer<V3Rig>> log, final int from, final int to) {
            for (int i = from; i < to; i++) {
                r.engine.setLogPosition(1_000 + 64L * i);
                final int before = r.engine.heldMissing();
                log.get(i).accept(r);
                r.engine.announceMissing(before);
            }
            return r;
        }
    }

    private static List<Consumer<V3Rig>> story() {
        final List<Consumer<V3Rig>> l = new ArrayList<>();
        l.add(r -> journal(r, true));
        l.add(r -> r.deposit(1, USD, 1_000_000 * ONE));
        l.add(r -> r.deposit(2, BTC, 1_000 * ONE));
        l.add(r -> r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(1), r.now));
        l.add(r -> r.engine.orders().applyCreate(request(1, 2, 1, 100, 1), r.now)); // order 1
        l.add(r -> r.ack(1, 0, 201));
        l.add(r -> r.engine.orders().applyCreate(request(2, 2, 1, 101, 1), r.now)); // order 2
        l.add(r -> r.ack(2, 0, 202));
        l.add(r -> r.engine.orders().applyCreate(request(3, 1, 0, 101, 2), r.now)); // order 3 takes both
        l.add(r -> {
            final CreateOrderCommand c = request(4, 1, 0, 80, 1); // order 4 expires during the hold
            c.timeInForce = OrderEngine.TIF_GTD;
            c.expiresAtUs = r.now + 1_000;
            r.engine.orders().applyCreate(c, r.now);
        });
        l.add(r -> r.trade(1, 3, 203, 1, 1, 201, 2, 100 * ONE, ONE, true));
        l.add(r -> hold(r, R1));
        l.add(r -> r.engine.orders().applyCreate(request(5, 1, 0, 80, 1), r.now)); // refused
        l.add(r -> {
            r.now += DAY;
            r.engine.sweep(r.now);
        });
        l.add(r -> r.terminal(1, 201, 2, V3Rig.ME_FILLED, 0));
        l.add(r -> r.trade(2, 3, 203, 1, 2, 202, 2, 101 * ONE, ONE, true));
        l.add(r -> seal(r)); // not ready
        l.add(r -> assertTrue(r.engine.onLeadershipTerm(1, 5_000, r.now, TestBuilds.appVersion(0))));
        l.add(r -> r.terminal(2, 202, 2, V3Rig.ME_FILLED, 0));
        l.add(r -> r.terminal(3, 203, 1, V3Rig.ME_FILLED, 0));
        l.add(r -> r.ack(3, 0, 203));
        l.add(r -> {
            r.engine.startCheckEntry(0, 1, r.engine.startCheck().checkTimeUs(0), r.jseq);
            r.engine.applyStartCheckReport(true, 1, r.now);
        });
        l.add(r -> {
            if (r.engine.startCheck().openChecks() != 0) {
                r.engine.startCheckEntry(0, 1, r.engine.startCheck().checkTimeUs(0), r.engine.getJournalSeq());
                r.engine.applyStartCheckReport(false, 1, r.now);
            }
        });
        l.add(V3Rig::operatorPasses);
        l.add(r -> r.engine.orders().applyCancel(cancel(6, 4), r.now)); // refused
        l.add(r -> lift(r, R1));
        l.add(r -> r.engine.sweep(r.now)); // order 4 asks for its end, its create is not answered yet
        l.add(r -> r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(1), r.now)); // the same answer again
        l.add(r -> r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(2), r.now));
        l.add(r -> r.adminGate(GLOBAL, GateState.OPEN, GateReason.ADMIN));
        l.add(r -> hold(r, R2));
        l.add(r -> r.ack(4, 0, 204)); // the cancel goes out while held
        l.add(r -> r.terminal(4, 204, 1, V3Rig.ME_CANCELLED, 0));
        l.add(r -> r.outcome(4, 1, KIND_CANCEL, ReleaseTestSupport.APPLIED, 204, 0, false));
        for (long o = 1; o <= 4; o++) {
            final long order = o;
            l.add(r -> confirm(r, order));
        }
        l.add(r -> assertEquals(0, missing(r)));
        l.add(r -> accepted(seal(r, R2, BRANCH, r.engine.getJournalSeq(), 0)));
        l.add(r -> r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(2), r.now)); // a stored answer, sealed too
        l.add(r -> r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(3), r.now)); // refused
        l.add(r -> assertTrue(r.engine.onLeadershipTerm(2, 9_000, r.now, TestBuilds.appVersion(0))));
        l.add(r -> r.trade(3, 3, 203, 1, 2, 202, 2, 101 * ONE, ONE, true)); // dropped
        l.add(r -> {
            r.now += DAY;
            r.engine.sweep(r.now);
        });
        return l;
    }

    private static CreateOrderCommand request(final long request, final long user, final int side, final long price, final long qty) {
        final CreateOrderCommand c = new CreateOrderCommand();
        c.reset();
        c.correlationId = 7_000 + request;
        c.userId = user;
        c.marketId = MKT;
        c.side = side;
        c.price = price * ONE;
        c.quantity = qty * ONE;
        c.requestIdHigh = 0xAB;
        c.requestIdLow = request;
        return c;
    }

    private static com.openexchange.core.domain.commands.CancelOrderCommand cancel(final long request, final long order) {
        final var c = new com.openexchange.core.domain.commands.CancelOrderCommand();
        c.reset();
        c.correlationId = 7_100 + request;
        c.userId = 1;
        c.orderId = order;
        c.requestIdHigh = 0xAB;
        c.requestIdLow = request;
        return c;
    }
}
