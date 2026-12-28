// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.startcheck;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.TestBuilds;
import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.application.engine.order.OrderEngine;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreBehindCause;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.FeedHaltReason;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.domain.commands.SetMoneyJournalCommand;
import com.openexchange.core.domain.commands.WithdrawCommand;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.ExpandableArrayBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import static com.openexchange.core.application.engine.feed.V3Rig.BTC;
import static com.openexchange.core.application.engine.feed.V3Rig.EPOCH;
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
import static org.junit.Assert.assertTrue;

/**
 * After a leader change: the order ids move up, a start check waits for its answers, and an exchange whose core is
 * older than its match engine or its money database closes for good. The match engine and the two sessions that answer
 * are scripted here; the log is the sequence of calls.
 */
public class StartCheckTest {

    private static final long GENESIS = 1_700_000_000_000L; // V3Rig's first log time, microseconds

    private long position = 1_000;

    // ---------------------------------------------------------------- the log entries

    private void term(final V3Rig r, final long term) {
        assertTrue(r.engine.onLeadershipTerm(term, position += 64, r.now, TestBuilds.appVersion(0)));
    }

    private static StartCheck check(final V3Rig r) {
        return r.engine.startCheck();
    }

    /** The parts that wait for an answer; the operator's own is open as long as a check is. */
    private static int answerable(final V3Rig r) {
        return check(r).openParts() & ~StartCheck.PART_OPERATOR;
    }

    /** The operator at his desk: he passes his part as soon as it is the last one. The tests below about him do it themselves. */
    private static void operator(final V3Rig r) {
        r.operatorPasses();
    }

    /** The match engine's answer for the newest open check. */
    private static void match(final V3Rig r, final long head) {
        final int last = check(r).openChecks() - 1;
        match(r, check(r).checkTerm(last), check(r).checkTimeUs(last), head);
    }

    private static void match(final V3Rig r, final long term, final long time, final long head) {
        r.engine.startCheckEntry(0, term, time, head);
        r.engine.applyStartCheckReport(true, 1, r.now);
        operator(r);
    }

    /** The money database's answer for every open check, oldest first. */
    private static void money(final V3Rig r, final long... seqs) {
        for (int i = 0; i < seqs.length; i++) {
            r.engine.startCheckEntry(i, i < check(r).openChecks() ? check(r).checkTerm(i) : 99,
                    i < check(r).openChecks() ? check(r).checkTimeUs(i) : 99, seqs[i]);
        }
        r.engine.applyStartCheckReport(false, seqs.length, r.now);
        operator(r);
    }

    private static CoreEngineEvent.AdminAck pass(final V3Rig r, final boolean match) {
        final int last = check(r).openChecks() - 1;
        return pass(r, check(r).checkTerm(Math.max(0, last)), check(r).checkTimeUs(Math.max(0, last)), match);
    }

    private static CoreEngineEvent.AdminAck pass(final V3Rig r, final long term, final long time, final boolean match) {
        return pass(r, term, time, match, 0L);
    }

    /** The pass of the match part of the newest check that names {@code head} as never to be read. */
    private static CoreEngineEvent.AdminAck giveUp(final V3Rig r, final long head) {
        final int last = check(r).openChecks() - 1;
        return pass(r, check(r).checkTerm(last), check(r).checkTimeUs(last), true, head);
    }

    private static CoreEngineEvent.AdminAck pass(final V3Rig r, final long term, final long time, final boolean match,
                                                 final long head) {
        r.mark();
        r.engine.applyStartCheckPass(8_400, term, time, match ? StartCheck.PART_MATCH : StartCheck.PART_MONEY, head, r.now);
        final CoreEngineEvent.AdminAck a = r.onlyAck();
        assertEquals(84, a.refTemplateId());
        operator(r);
        return a;
    }

    private static void journalOn(final V3Rig r) {
        final SetMoneyJournalCommand c = new SetMoneyJournalCommand();
        c.reset();
        c.setEnabled(true);
        r.engine.applyCommand(CoreEngine.CMD_SET_MONEY_JOURNAL, c, r.now);
        assertTrue(r.engine.isMoneyJournalEnabled());
    }

    private static CoreEngineEvent withdraw(final V3Rig r, final long user, final long request) {
        final WithdrawCommand w = new WithdrawCommand();
        w.reset();
        w.setCorrelationId(9);
        w.setUserId(user);
        w.setAssetId(USD);
        w.setAmount(ONE);
        w.setRequestIdHigh(0x33);
        w.setRequestIdLow(request);
        r.mark();
        r.engine.applyCommand(CoreEngine.CMD_WITHDRAW, w, r.now);
        return r.events().get(0);
    }

    private static CoreRejectReason refusedCreate(final V3Rig r, final CreateOrderCommand c) {
        r.mark();
        r.engine.orders().applyCreate(c, r.now);
        return r.first(CoreEngineEvent.OrderReject.class).reason();
    }

    private static byte[] image(final V3Rig r) {
        final ExpandableArrayBuffer b = new ExpandableArrayBuffer();
        final byte[] out = new byte[BalanceSnapshotCodec.serialize(r.engine, b, 0)];
        b.getBytes(0, out);
        return out;
    }

    /** An open exchange with two resting orders (ids 1 and 2), a second after the genesis. */
    private static V3Rig running() {
        final V3Rig r = V3Rig.open();
        r.twoParty();
        r.now += 1_000_000;
        return r;
    }

    private static void assertBits(final String what, final V3Rig r, final GateReason... set) {
        for (final GateReason g : new GateReason[] {GateReason.START_CHECK, GateReason.CORE_BEHIND, GateReason.MATCH_BEHIND}) {
            assertEquals(what + ": " + g, List.of(set).contains(g), r.globalHas(g));
        }
    }

    // ---------------------------------------------------------------- the order ids

    @Test
    public void theNextOrderIdIsTheMicrosecondsSinceTheGenesis() {
        final V3Rig r = running();
        assertEquals("nothing jumps without a term event", 3L, r.engine.getNextOrderId());
        final long events = r.engine.getEventSeq();
        term(r, 1);
        assertEquals(1_000_000L, r.engine.getNextOrderId());
        assertEquals("only the order id", events, r.engine.getEventSeq());
        assertEquals(GENESIS, check(r).genesisTimeUs());
        assertEquals(1, check(r).rangeCount());
        assertEquals(3L, check(r).rangeFrom(0));
        assertEquals(1_000_000L, check(r).rangeTo(0));

        r.now += 1;
        term(r, 2);
        assertEquals("every term event", 1_000_001L, r.engine.getNextOrderId());
        r.now -= 500;
        term(r, 3);
        assertEquals("a clock behind moves nothing", 1_000_001L, r.engine.getNextOrderId());
        assertEquals(2, check(r).rangeCount());
        pass(r, true);
        r.now += 1_000;
        assertEquals("the id goes on from there", 1_000_001L, r.create(r.limit(1, 0, 90 * ONE, ONE)));
        assertEquals(0, r.order(1).attempt);
    }

    @Test
    public void anIdAboveTheClockNeverFalls() {
        final V3Rig r = running();
        r.engine.setNextOrderId(5_000_000L);
        term(r, 1);
        assertEquals(5_000_000L, r.engine.getNextOrderId());
        assertEquals(0, check(r).rangeCount());
        assertTrue("the next id itself was never given out", check(r).neverGiven(5_000_000L, r.engine.getNextOrderId()));
        assertFalse(check(r).neverGiven(4_999_999L, r.engine.getNextOrderId()));
    }

    @Test
    public void aCoreWithoutAnOrderSkipsFromOne() {
        final V3Rig r = V3Rig.open();
        r.now += 10;
        term(r, 1);
        assertEquals(10L, r.engine.getNextOrderId());
        assertEquals(1L, check(r).rangeFrom(0));
    }

    @Test
    public void nothingHappensBeforeTheGenesis() {
        final V3Rig r = V3Rig.preGenesis();
        term(r, 1);
        assertEquals(0L, check(r).genesisTimeUs());
        assertEquals(0, check(r).openChecks());
        assertEquals(List.of(), r.sink.startChecks());
    }

    @Test
    public void theLast64RangesAreKeptAndTheOthersCounted() {
        final V3Rig r = running();
        for (int i = 1; i <= 65; i++) {
            r.now += 10;
            r.engine.setNextOrderId(r.engine.getNextOrderId() + 2); // two orders in between
            term(r, i);
        }
        assertEquals(64, check(r).rangeCount());
        assertEquals(1L, check(r).rangesDropped());
        assertFalse("the first range is forgotten", check(r).neverGiven(100, r.engine.getNextOrderId()));
        final long from = check(r).rangeFrom(63);
        assertFalse("given out", check(r).neverGiven(from - 1, r.engine.getNextOrderId()));
        assertTrue(check(r).neverGiven(from, r.engine.getNextOrderId()));
        assertTrue(check(r).neverGiven(check(r).rangeTo(63) - 1, r.engine.getNextOrderId()));
        assertArrayEquals("the image holds them", image(r), image(r.fork()));
    }

    // ---------------------------------------------------------------- the operator's own part

    /** Without the operator at his desk: only the answer itself. */
    private static void answer(final V3Rig r, final boolean match) {
        final int n = match ? 1 : check(r).openChecks();
        for (int i = 0; i < n; i++) {
            final int at = check(r).openChecks() - n + i;
            r.engine.startCheckEntry(i, check(r).checkTerm(at), check(r).checkTimeUs(at), match ? r.cursor() : check(r).checkJournalSeq(at));
        }
        r.engine.applyStartCheckReport(match, n, r.now);
    }

    private static CoreEngineEvent.AdminAck opens(final V3Rig r, final long term, final long time, final long head) {
        r.mark();
        r.engine.applyStartCheckPass(8_402, term, time, StartCheck.PART_OPERATOR, head, r.now);
        return r.onlyAck();
    }

    /** The operator's pass of the newest check. */
    private static CoreEngineEvent.AdminAck opens(final V3Rig r) {
        final int last = check(r).openChecks() - 1;
        return opens(r, check(r).checkTerm(last), check(r).checkTimeUs(last), 0L);
    }

    private static void refused(final String what, final V3Rig r, final CoreRejectReason why, final CoreEngineEvent.AdminAck a) {
        assertEquals(what, AdminResult.REJECTED, a.result());
        assertEquals(what, why.code(), a.reason());
        assertTrue(what, r.globalHas(GateReason.START_CHECK));
    }

    @Test
    public void aCoreThatStoppedAsAWholeStaysClosedAfterBothAnswersUntilTheOperatorPasses() {
        final V3Rig r = runningWithMoney();
        term(r, 1);
        answer(r, true);
        waits(r, 11, RejectReason.START_CHECK);
        answer(r, false);
        assertEquals(StartCheck.PART_OPERATOR, check(r).openParts());
        assertEquals(0, check(r).olderParts());
        assertBits("both answered", r, GateReason.START_CHECK);
        assertEquals(CoreRejectReason.START_CHECK, refusedCreate(r, r.limit(1, 0, 90 * ONE, ONE)));
        assertEquals(RejectReason.START_CHECK, ((CoreEngineEvent.WithdrawReject) withdraw(r, 1, 7)).reason());
        booked(r, 11, ONE); // a deposit waits for the money part only
        r.mark();
        cancel(r, 1);
        assertEquals("a cancel runs", DispatchKind.CANCEL, r.first(CoreEngineEvent.MeDispatch.class).kind());
        answer(r, true);
        answer(r, false);
        assertBits("no answer opens it, however often it comes", r, GateReason.START_CHECK);

        assertEquals(AdminResult.ACCEPTED, opens(r).result());
        assertBits("open", r);
        assertEquals(0, check(r).openChecks());
        assertTrue(withdraw(r, 1, 7) instanceof CoreEngineEvent.WithdrawAck);
        r.create(r.limit(1, 0, 90 * ONE, ONE));
    }

    @Test
    public void aLeaderChangeOfARunningCoreWaitsForNobody() {
        final V3Rig r = runningWithMoney();
        term(r, 1);
        r.engine.onOwnStartCheckPassed(1, r.now);
        assertBits("closed by the leader itself", r);
        r.create(r.limit(1, 0, 90 * ONE, ONE));
    }

    @Test
    public void theOperatorsPassComesLastAndAPassOfAnotherPartIsNotHis() {
        final V3Rig r = runningWithMoney();
        term(r, 1);
        final byte[] before = image(r);
        refused("both parts are open", r, CoreRejectReason.START_CHECK, opens(r));
        final V3Rig matchLeft = r.fork();
        final V3Rig passed = r.fork();
        answer(r, true);
        refused("the money part is open", r, CoreRejectReason.START_CHECK, opens(r));
        answer(matchLeft, false);
        refused("the match part is open", matchLeft, CoreRejectReason.START_CHECK, opens(matchLeft));
        refused("it names no head", r, CoreRejectReason.INVALID, opens(r, 1, check(r).checkTimeUs(0), 5));
        assertArrayEquals("a refused pass changes nothing", before, image(passed));

        for (final int part : new int[] {StartCheck.PART_MATCH, StartCheck.PART_MONEY}) {
            passed.engine.applyStartCheckPass(1, 1, check(passed).checkTimeUs(0), part, 0L, passed.now);
        }
        assertEquals(StartCheck.PART_OPERATOR, check(passed).openParts());
        assertBits("two passes, and his own is missing", passed, GateReason.START_CHECK);
        assertEquals(AdminResult.ACCEPTED, opens(passed).result());
        assertBits("open", passed);
    }

    /** A later answer opens its part again: the pass is judged by what is known when it comes. */
    @Test
    public void theOperatorsPassIsRefusedWhileOneSideIsBehind() {
        final V3Rig older = runningWithMoney();
        older.release();
        term(older, 1);
        answer(older, true);
        answer(older, false);
        final V3Rig unread = older.fork();
        older.engine.startCheckEntry(0, 1, check(older).checkTimeUs(0), older.cursor() + 1);
        older.engine.applyStartCheckReport(true, 1, older.now);
        refused("an entry of the match engine is not read", older, CoreRejectReason.START_CHECK, opens(older));

        final V3Rig match = runningWithMoney();
        match.release();
        term(match, 1);
        answer(match, false);
        match.engine.startCheckEntry(0, 1, check(match).checkTimeUs(0), match.cursor() - 1);
        match.engine.applyStartCheckReport(true, 1, match.now);
        refused("MATCH_BEHIND", match, CoreRejectReason.MATCH_BEHIND, opens(match));

        unread.engine.startCheckEntry(0, 1, check(unread).checkTimeUs(0), check(unread).checkJournalSeq(0) + 1);
        unread.engine.applyStartCheckReport(false, 1, unread.now);
        assertBits("the database is ahead", unread, GateReason.START_CHECK, GateReason.CORE_BEHIND);
        refused("CORE_BEHIND", unread, CoreRejectReason.CORE_BEHIND, opens(unread));
    }

    @Test
    public void aPassOfAnOlderCheckOpensNothingAndANewerCheckAsksAgain() {
        final V3Rig r = runningWithMoney();
        term(r, 1);
        final long first = check(r).checkTimeUs(0);
        answer(r, true);
        answer(r, false);
        r.now += 5;
        term(r, 2);
        refused("the check of term 1 is not the newest", r, CoreRejectReason.INVALID, opens(r, 1, first, 0L));
        refused("the newer one has no answers yet", r, CoreRejectReason.START_CHECK, opens(r));

        // the leader of term 2 had been running: its check closes, the one of term 1 stays and is answered again
        r.engine.onOwnStartCheckPassed(2, r.now);
        assertBits("the stop of the whole core is not passed yet", r, GateReason.START_CHECK);
        refused("asked again", r, CoreRejectReason.START_CHECK, opens(r, 1, first, 0L));
        answer(r, true);
        answer(r, false);
        refused("the closed one", r, CoreRejectReason.INVALID, opens(r, 2, first + 5, 0L));
        assertEquals(AdminResult.ACCEPTED, opens(r, 1, first, 0L).result());
        assertBits("open", r);

        r.now += 5;
        term(r, 3);
        answer(r, true);
        answer(r, false);
        assertBits("the next stop of the whole core asks again", r, GateReason.START_CHECK);
        refused("the pass of the last time", r, CoreRejectReason.INVALID, opens(r, 1, first, 0L));
    }

    @Test
    public void aRestoredMemberWaitsForTheOperatorToo() {
        final V3Rig r = runningWithMoney();
        term(r, 1);
        answer(r, true);
        answer(r, false);
        final V3Rig f = r.fork();
        assertEquals(StartCheck.PART_OPERATOR, check(f).openParts());
        for (final V3Rig x : List.of(r, f)) {
            assertBits("waits", x, GateReason.START_CHECK);
            assertEquals(CoreRejectReason.START_CHECK, refusedCreate(x, x.limit(1, 0, 90 * ONE, ONE)));
            assertEquals(AdminResult.ACCEPTED, opens(x).result());
            assertBits("open", x);
        }
        assertArrayEquals(image(r), image(f));
    }

    // ---------------------------------------------------------------- what waits and what goes on

    @Test
    public void whileACheckIsOpenOrdersAndWithdrawalsWaitAndTheRestGoesOn() {
        final V3Rig r = running();
        assertTrue(withdraw(r, 1, 1) instanceof CoreEngineEvent.WithdrawAck);
        final CreateOrderCommand before = r.limit(1, 0, 90 * ONE, ONE);
        final long known = r.create(before);
        term(r, 1);
        assertBits("opened", r, GateReason.START_CHECK);

        final CreateOrderCommand late = r.limit(1, 0, 90 * ONE, ONE);
        assertEquals(CoreRejectReason.START_CHECK, refusedCreate(r, late));
        r.mark();
        r.amend(1, 1, 0, 3 * ONE);
        assertEquals(CoreRejectReason.START_CHECK, r.first(CoreEngineEvent.OrderReject.class).reason());
        assertEquals(new CoreEngineEvent.WithdrawReject(9, 1, USD, ONE, RejectReason.START_CHECK), withdraw(r, 1, 2));
        final CoreEngineEvent again = withdraw(r, 1, 1);
        assertTrue("an accepted withdrawal keeps its answer", again instanceof CoreEngineEvent.WithdrawAck w && w.duplicate());
        r.mark();
        r.engine.orders().applyCreate(before, r.now);
        final CoreEngineEvent.OrderAck ack = r.first(CoreEngineEvent.OrderAck.class);
        assertTrue("an accepted order keeps its answer", ack.duplicate());
        assertEquals(known, ack.orderId());

        final long usd = r.total(1, USD);
        r.deposit(1, USD, ONE);
        assertEquals("a deposit is applied: the money journal is off, so it takes no number", usd + ONE, r.total(1, USD));
        assertTrue("the feed goes on", r.sellHits(1, ONE));
        assertTrue(r.terminal(2, 202, 2, V3Rig.ME_CANCELLED, 0));
        assertNull(r.order(2));

        match(r, r.cursor());
        assertBits("closed", r);
        assertEquals("the refused request was not remembered", 1_000_000L, r.create(late));
        assertTrue(withdraw(r, 1, 2) instanceof CoreEngineEvent.WithdrawAck);
    }

    @Test
    public void aCancelGoesOnDuringACheck() {
        final V3Rig r = running();
        term(r, 1);
        final var c = new com.openexchange.core.domain.commands.CancelOrderCommand();
        c.reset();
        c.correlationId = 11;
        c.userId = 1;
        c.orderId = 1;
        r.mark();
        r.engine.orders().applyCancel(c, r.now);
        assertEquals(DispatchKind.CANCEL, r.first(CoreEngineEvent.MeDispatch.class).kind());
    }

    @Test
    public void aStopIsNotTriggeredDuringTheCheckAndFiresAtTheFirstTickAfterIt() {
        final V3Rig r = running();
        r.tick(1, 100 * ONE, 101 * ONE, EPOCH);
        final CreateOrderCommand c = r.limit(2, 1, 0L, ONE);
        c.orderType = OrderEngine.TYPE_STOP_LOSS;
        c.stopPrice = 95 * ONE;
        final long stop = r.create(c);
        term(r, 1);
        r.mark();
        r.tick(2, 90 * ONE, 91 * ONE, EPOCH);
        assertEquals("not during the check", 0, r.count(CoreEngineEvent.MeDispatch.class));
        match(r, r.cursor());
        assertEquals("not by the opening itself", 0, r.count(CoreEngineEvent.MeDispatch.class));
        r.tick(3, 90 * ONE, 91 * ONE, EPOCH);
        assertEquals("the first tick after it, without a trade", stop, r.first(CoreEngineEvent.MeDispatch.class).omsOrderId());
    }

    /** A halted market stays halted through a check; the stop still waits for the trade after the reopening. */
    @Test
    public void aCheckIsNoReopeningAndAReopeningDuringACheckStillCounts() {
        final V3Rig r = running();
        r.tick(1, 100 * ONE, 101 * ONE, EPOCH);
        final CreateOrderCommand c = r.limit(2, 1, 0L, ONE);
        c.orderType = OrderEngine.TYPE_STOP_LOSS;
        c.stopPrice = 95 * ONE;
        final long stop = r.create(c);
        r.adminGate(MKT, GateState.SUSPENDED, GateReason.ADMIN);
        term(r, 1);
        r.tick(2, 90 * ONE, 91 * ONE, EPOCH);
        r.adminGate(MKT, GateState.OPEN, GateReason.ADMIN);
        match(r, r.cursor());
        r.mark();
        r.tick(3, 90 * ONE, 91 * ONE, EPOCH);
        assertEquals("no trade since the reopening", 0, r.count(CoreEngineEvent.MeDispatch.class));
        r.engine.orders().applyMarketTick(MKT, 4, 90 * ONE, 91 * ONE, 90 * ONE, 77, EPOCH, r.now);
        assertEquals(stop, r.first(CoreEngineEvent.MeDispatch.class).omsOrderId());
    }

    /** An iceberg that used its slice up during a check gets the next one when the check ends. */
    @Test
    public void anIcebergRefillWaitsForTheEndOfTheCheck() {
        final V3Rig r = V3Rig.open();
        r.deposit(1, USD, 1_000_000 * ONE);
        r.deposit(2, BTC, 1_000 * ONE);
        final long ice = r.create(r.iceberg(1, 0, 100 * ONE, 3 * ONE, ONE));
        r.create(r.limit(2, 1, 100 * ONE, 3 * ONE));
        r.ack(1, 0, 101);
        r.ack(2, 0, 202);
        r.now += 1_000_000;
        term(r, 1);
        r.mark();
        assertTrue(r.sellHits(1, ONE));
        assertEquals("no slice during the check", 0, r.all(CoreEngineEvent.MeDispatch.class).stream()
                .filter(d -> d.kind() == DispatchKind.CREATE).count());
        final CoreOrder o = r.order(ice);
        assertEquals(0L, o.sliceRemainingQty);
        final V3Rig f = r.fork();
        for (final V3Rig x : List.of(r, f)) {
            x.engine.setLogPosition(5_000); // every entry stamps its own
            x.mark();
            match(x, x.cursor());
            assertEquals(ONE, x.order(ice).sliceRemainingQty);
            assertEquals(ice, x.first(CoreEngineEvent.MeDispatch.class).omsOrderId());
        }
        assertArrayEquals(image(r), image(f));
    }

    // ---------------------------------------------------------------- how a check ends

    @Test
    public void theLeadersOwnTimerClosesItsOwnCheckOnly() {
        final V3Rig r = running();
        term(r, 1);
        r.engine.onOwnStartCheckPassed(2, r.now);
        assertEquals("another term's timer", 1, check(r).openChecks());
        r.engine.onOwnStartCheckPassed(1, r.now);
        assertEquals(0, check(r).openChecks());
        assertBits("closed", r);

        term(r, 2);
        r.now += 5;
        term(r, 3);
        r.engine.onOwnStartCheckPassed(2, r.now);
        assertEquals("not the newest", 2, check(r).openChecks());
        r.engine.onOwnStartCheckPassed(3, r.now);
        assertEquals("the older check stays", 1, check(r).openChecks());
        assertEquals(2L, check(r).checkTerm(0));
        assertBits("still open", r, GateReason.START_CHECK);
        r.engine.onOwnStartCheckPassed(3, r.now);
        assertEquals("a second copy closes nothing", 1, check(r).openChecks());
        match(r, r.cursor());
        assertBits("closed by its answer", r);
    }

    @Test
    public void theMatchPartPassesWhenTheCursorReachesTheReportedHead() {
        final V3Rig r = running();
        term(r, 1);
        final long head = r.cursor() + 2;
        match(r, head);
        assertBits("two entries missing", r, GateReason.START_CHECK);
        r.release();
        assertBits("one missing", r, GateReason.START_CHECK);
        r.release();
        operator(r);
        assertBits("reached", r);
    }

    @Test
    public void theMoneyPartNeedsAnAnswerForEveryOpenCheck() {
        final V3Rig r = running();
        journalOn(r);
        r.deposit(1, USD, ONE);
        final long first = r.engine.getJournalSeq();
        term(r, 1);
        r.now += 10;
        assertTrue("a trade of the feed takes the next number", r.sellHits(1, ONE));
        assertEquals(first + 1, r.engine.getJournalSeq());
        term(r, 2);
        match(r, r.cursor());
        assertBits("money is missing", r, GateReason.START_CHECK);
        assertEquals(StartCheck.PART_MONEY, answerable(r));
        money(r, first);
        money(r, first, first + 1, first + 1);
        assertEquals("one and three entries for two checks: neither ends with the newest", 2, check(r).reports(StartCheck.Report.NOT_NEWEST));
        assertBits("still missing", r, GateReason.START_CHECK);
        money(r, first, first + 1);
        assertBits("closed", r);
        assertFalse(check(r).behind());
    }

    @Test
    public void withTheMoneyJournalOffTheMoneyPartDoesNotApply() {
        final V3Rig r = running();
        term(r, 1);
        assertEquals(StartCheck.PART_MATCH, answerable(r));
    }

    @Test
    public void aReportThatDoesNotNameTheNewestCheckIsDroppedAndCounted() {
        final V3Rig r = running();
        match(r, 1, r.now, 1);
        assertEquals(1, check(r).reports(StartCheck.Report.NO_CHECK));
        term(r, 1);
        final long first = r.now;
        r.now += 7;
        term(r, 2);
        final byte[] before = image(r);
        match(r, 1, first, r.cursor());
        match(r, 2, first, r.cursor()); // the same term number at another time
        match(r, 3, r.now, r.cursor()); // another term at the same time
        r.engine.applyStartCheckReport(true, 0, r.now);
        r.engine.startCheckEntry(0, 1, first, r.cursor());
        r.engine.startCheckEntry(1, 2, r.now, r.cursor());
        r.engine.applyStartCheckReport(true, 2, r.now);
        match(r, 2, r.now, -1);
        assertEquals(3, check(r).reports(StartCheck.Report.NOT_NEWEST));
        assertEquals("none, and more than the newest", 2, check(r).reports(StartCheck.Report.NOT_THE_OPEN_ONES));
        assertEquals(1, check(r).reports(StartCheck.Report.INVALID));
        assertArrayEquals("nothing changed", before, image(r));
        match(r, 2, r.now, r.cursor());
        assertBits("closed", r);
    }

    @Test
    public void anAnswerForAnOlderCheckIsForgottenAtTheNextTerm() {
        final V3Rig r = running();
        journalOn(r);
        term(r, 1);
        match(r, r.cursor());
        assertEquals(StartCheck.PART_MONEY, answerable(r));
        r.now += 1;
        term(r, 2);
        assertEquals(StartCheck.PART_MATCH | StartCheck.PART_MONEY, answerable(r));
        money(r, r.engine.getJournalSeq(), r.engine.getJournalSeq());
        assertBits("the match answer of before does not count", r, GateReason.START_CHECK);
    }

    // ---------------------------------------------------------------- an older match engine

    @Test
    public void aMatchEngineOlderThanTheCoreKeepsTheExchangeClosedUntilItAnswersWithAHigherHead() {
        final V3Rig r = running();
        r.release();
        final long opened = r.cursor();
        term(r, 1);
        match(r, opened - 1);
        assertBits("older", r, GateReason.START_CHECK, GateReason.MATCH_BEHIND);
        assertEquals(StartCheck.PART_MATCH, check(r).olderParts());
        assertEquals(CoreRejectReason.MATCH_BEHIND, refusedCreate(r, r.limit(1, 0, 90 * ONE, ONE)));
        assertEquals(RejectReason.START_CHECK, ((CoreEngineEvent.WithdrawReject) withdraw(r, 1, 1)).reason());
        final CoreEngineEvent.AdminAck a = pass(r, true);
        assertEquals(AdminResult.REJECTED, a.result());
        assertEquals(CoreRejectReason.MATCH_BEHIND.code(), a.reason());
        match(r, opened - 2);
        assertBits("a lower head later", r, GateReason.START_CHECK, GateReason.MATCH_BEHIND);
        final V3Rig f = r.fork();
        for (final V3Rig x : List.of(r, f)) {
            match(x, opened);
            assertBits("the head it had when the check opened", x);
        }
        assertArrayEquals(image(r), image(f));
    }

    /** A lower head after a higher one (another member of the match engine answered) takes nothing back. */
    @Test
    public void theHighestHeadReportedForTheCheckHasToBeReached() {
        final V3Rig r = running();
        term(r, 1);
        final long head = r.cursor() + 1;
        match(r, head);
        match(r, head - 1);
        assertBits("the core has not read what match has", r, GateReason.START_CHECK);
        r.release();
        assertEquals(head, r.cursor());
        operator(r);
        assertBits("now it has", r);
    }

    /** The feed goes on during the check: an answer is older than the cursor of the opening, never than the cursor of now. */
    @Test
    public void theHeadIsComparedWithTheCursorOfTheOpening() {
        final V3Rig r = running();
        term(r, 1);
        final long head = r.cursor();
        r.release();
        match(r, head);
        assertBits("not older", r);
    }

    @Test
    public void anOlderAnswerStaysAcrossTheNextTermUntilANewAnswer() {
        final V3Rig r = running();
        term(r, 1);
        match(r, r.cursor() - 1);
        r.now += 1;
        term(r, 2);
        assertBits("no answer for the new check yet", r, GateReason.START_CHECK, GateReason.MATCH_BEHIND);
        assertArrayEquals(image(r), image(r.fork()));
        match(r, r.cursor());
        assertBits("closed", r);
    }

    // ---------------------------------------------------------------- the operator

    @Test
    public void theOperatorPassesAPartThatDoesNotAnswer() {
        final V3Rig r = running();
        journalOn(r);
        term(r, 1);
        assertEquals("another term", CoreRejectReason.INVALID.code(), pass(r, 2, r.now, true).reason());
        assertEquals("another time", CoreRejectReason.INVALID.code(), pass(r, 1, r.now + 1, true).reason());
        assertEquals(AdminResult.ACCEPTED, pass(r, false).result());
        assertBits("the other part", r, GateReason.START_CHECK);
        assertEquals("passed already", AdminResult.DUPLICATE, pass(r, false).result());
        assertArrayEquals(image(r), image(r.fork()));
        assertEquals(AdminResult.ACCEPTED, pass(r, true).result());
        assertBits("closed", r);
        assertEquals("nothing is open", AdminResult.REJECTED, pass(r, 1, r.now, true).result());
        assertEquals(3, check(r).passesRefused());
        assertEquals("match, money and his own", 3, check(r).passes());
    }

    @Test
    public void anOlderAnswerAfterAPassTakesThePassBack() {
        final V3Rig r = running();
        journalOn(r);
        term(r, 1);
        pass(r, true);
        match(r, r.cursor() - 1);
        assertBits("older", r, GateReason.START_CHECK, GateReason.MATCH_BEHIND);
        money(r, r.engine.getJournalSeq());
        assertBits("still", r, GateReason.START_CHECK, GateReason.MATCH_BEHIND);
    }

    private static void refusedAsUnread(final V3Rig r) {
        final byte[] before = image(r);
        final CoreEngineEvent.AdminAck a = pass(r, true);
        assertEquals(AdminResult.REJECTED, a.result());
        assertEquals(CoreRejectReason.START_CHECK.code(), a.reason());
        assertArrayEquals("a refusal changes nothing", before, image(r));
    }

    /** The answer first: the match engine has two entries more than this core has read. */
    @Test
    public void anAnswerWithUnreadEntriesCannotBePassed() {
        final V3Rig r = running();
        term(r, 1);
        match(r, r.cursor() + 2);
        for (final V3Rig x : List.of(r, r.fork())) {
            refusedAsUnread(x);
            x.release();
            refusedAsUnread(x);
            assertEquals(2, check(x).passesRefused());
            x.release();
            operator(x);
            assertBits("read, and closed without a pass of the match part", x);
        }
    }

    /** The pass first, with the money part still open: the answer takes it back, on every member and across a snapshot. */
    @Test
    public void anAnswerWithUnreadEntriesAfterAPassTakesThePassBack() {
        final V3Rig r = running();
        journalOn(r);
        term(r, 1);
        assertEquals(AdminResult.ACCEPTED, pass(r, true).result());
        assertEquals(StartCheck.PART_MONEY, answerable(r));
        final V3Rig f = r.fork();
        final long head = r.cursor() + 2;
        for (final V3Rig x : List.of(r, f)) {
            x.engine.setLogPosition(5_000);
            final int announced = x.sink.startChecks().size();
            match(x, head);
            assertEquals(StartCheck.PART_MATCH | StartCheck.PART_MONEY, answerable(x));
            assertEquals("announced", announced + 1, x.sink.startChecks().size());
            refusedAsUnread(x);
            money(x, x.engine.getJournalSeq());
            assertBits("the money part alone does not close it", x, GateReason.START_CHECK);
        }
        assertArrayEquals(image(r), image(f));
        for (final V3Rig x : List.of(r, f, f.fork())) {
            x.release();
            assertBits("one missing", x, GateReason.START_CHECK);
            x.release();
            operator(x);
            assertBits("closed", x);
        }
        assertArrayEquals(image(r), image(f));
    }

    /** An answer this core has read to the end takes no pass back. */
    @Test
    public void anAnswerThatIsReadKeepsThePass() {
        final V3Rig r = running();
        journalOn(r);
        term(r, 1);
        pass(r, true);
        match(r, r.cursor());
        assertEquals(StartCheck.PART_MONEY, answerable(r));
        money(r, r.engine.getJournalSeq());
        assertBits("closed", r);
    }

    /** Another leader: the pass of the check before is gone, and so is its answer; the unread entries are not. */
    @Test
    public void aNewerCheckStartsWithoutThePassOfTheOneBeforeAndKeepsTheUnreadEntries() {
        final V3Rig answered = running();
        journalOn(answered);
        term(answered, 1);
        final long first = answered.now;
        final long head = answered.cursor() + 2;
        match(answered, head);
        refusedAsUnread(answered);
        answered.now += 1;
        term(answered, 2);
        refusedAsUnread(answered);
        assertEquals(-1L, check(answered).matchHead());
        assertEquals(head, check(answered).unreadHead());
        match(answered, 1, first, head + 1);
        assertEquals("a late answer for the older check does not count", head, check(answered).unreadHead());

        final V3Rig passed = running();
        journalOn(passed);
        term(passed, 1);
        pass(passed, true);
        passed.now += 1;
        term(passed, 2);
        assertEquals("the pass was for the older check", StartCheck.PART_MATCH | StartCheck.PART_MONEY, answerable(passed));

        for (final V3Rig r : List.of(answered, answered.fork(), passed, passed.fork())) {
            match(r, head);
            refusedAsUnread(r);
            money(r, r.engine.getJournalSeq(), r.engine.getJournalSeq());
            assertBits("open", r, GateReason.START_CHECK);
            r.release();
            r.release();
            operator(r);
            assertBits("closed", r);
        }
    }

    /** With a check dropped only the operator can pass, and he too only after the entries are read. */
    @Test
    public void aNinthCheckIsPassedAfterTheEntriesAreRead() {
        final V3Rig r = running();
        for (int i = 1; i <= 9; i++) {
            r.now++;
            term(r, i);
        }
        match(r, r.cursor() + 1);
        refusedAsUnread(r);
        r.release();
        assertBits("no answer passes a part now", r, GateReason.START_CHECK);
        assertEquals(AdminResult.ACCEPTED, pass(r, true).result());
        assertBits("closed", r);
    }

    /** The way out when the feed is halted as well: clear the halt, the feed reads on, the part passes by itself, open the gate. */
    @Test
    public void aHaltedFeedDuringACheckIsClearedFirst() {
        final V3Rig r = running();
        term(r, 1);
        final long cursor = r.cursor();
        match(r, cursor + 2);
        assertFalse("trade 5 is not the next one", r.trade(5, 1, 101, 1, 2, 202, 2, 100 * ONE, ONE, true));
        assertEquals(FeedHaltReason.SETTLE_REFUSED, r.engine.feed().latchReason());
        refusedAsUnread(r);
        assertTrue(r.engine.missingMatchEntries(), r.engine.missingMatchEntries().contains("the feed is halted (SETTLE_REFUSED)"));
        r.engine.applyFeedLatchClear(1, FeedHaltReason.SETTLE_REFUSED, cursor + 1, r.now);
        refusedAsUnread(r);
        assertTrue(r.release());
        operator(r);
        assertBits("the check is over", r);
        assertEquals("the halt waits for the operator's open", 1 << GateReason.BRIDGE_HALT.code(), r.globalReasons());
        r.adminGate(0, GateState.OPEN, GateReason.BRIDGE_HALT);
        assertEquals(0, r.globalReasons());
        assertNull(r.engine.missingMatchEntries());
    }

    /** What /health says: which entries, and what ends it. */
    @Test
    public void theMissingEntriesAreNamed() {
        final V3Rig r = running();
        assertNull(r.engine.missingMatchEntries());
        final long c = r.cursor();
        r.engine.applyFeedHalt(7, 1, FeedHaltReason.GAP, EPOCH, c + 1, c + 9, 0xB2, r.now);
        r.engine.applyFeedHalt(8, 2, FeedHaltReason.GAP, EPOCH, c + 1, c + 5, 0xB1, r.now);
        final String gap = r.engine.missingMatchEntries();
        assertTrue(gap, gap.startsWith("match journal entries " + (c + 1) + " to " + (c + 4) + " are missing"));
        assertTrue(gap, gap.contains("a newer backup") && gap.contains("a new genesis"));
        assertEquals("restored alike", gap, r.fork().engine.missingMatchEntries());
        term(r, 1);
        match(r, c + 12);
        r.engine.applyFeedLatchClear(3, FeedHaltReason.GAP, 0, r.now);
        final String unread = r.engine.missingMatchEntries();
        assertTrue(unread, unread.startsWith("match journal entries " + (c + 1) + " to " + (c + 12) + " are not read yet"));
        assertTrue(unread, unread.contains("names entry " + (c + 12) + " as one that will never be read"));
        match(r, c + 12);
        for (int i = 0; i < 12; i++) {
            r.release();
        }
        assertNull(r.engine.missingMatchEntries());
    }

    /** No entry leaves a pass beside unread entries, so an image that holds one is refused. */
    @Test
    public void anImageWithAPassBesideUnreadEntriesIsRefused() {
        final StartCheck c = new StartCheck();
        c.genesis(1);
        c.open(1, 10, 0, 4, false);
        c.cursorAt(4);
        assertEquals(StartCheck.Report.TAKEN, c.reportMatch(new long[] {1}, new long[] {10}, new long[] {6}, 1));
        assertNull(c.restoreBreach(1, 20, 0, 4));
        final ExpandableArrayBuffer b = new ExpandableArrayBuffer();
        final int length = c.write(b, 0);
        b.putInt(56, b.getInt(56) | 2);
        final StartCheck read = new StartCheck();
        read.read(b, 0, length);
        final String breach = read.restoreBreach(1, 20, 0, 4);
        assertTrue(breach, breach.startsWith("the match part passed by the operator with the match head at 6"));
    }

    /** Each rule of the unread and the given-up head, broken in an image that was good. */
    @Test
    public void anImageWithAnUnreadOrGivenUpHeadThatNoEntryLeavesIsRefused() {
        final StartCheck c = new StartCheck();
        c.genesis(1);
        c.open(1, 10, 0, 4, true);
        c.cursorAt(4);
        c.reportMatch(new long[] {1}, new long[] {10}, new long[] {6}, 1);
        final ExpandableArrayBuffer unread = new ExpandableArrayBuffer();
        final int length = c.write(unread, 0);
        c.giveUp(12);
        final ExpandableArrayBuffer given = new ExpandableArrayBuffer();
        assertEquals(length, c.write(given, 0));
        assertNull(breach(unread, length, b -> { }));
        assertNull(breach(given, length, b -> { }));
        assertBreach("is not kept as unread", breach(unread, length, b -> b.putLong(64, 0)));
        assertBreach("is not kept as unread", breach(unread, length, b -> b.putLong(64, 5)));
        assertBreach("unread match entries up to 4 with the feed at 4", breach(unread, length, b -> b.putLong(64, 4)));
        assertBreach("unread match entries up to -1", breach(unread, length, b -> b.putLong(64, -1)));
        assertBreach("is not kept as unread", breach(given, length, b -> b.putInt(56, b.getInt(56) & ~64)));
        assertBreach("without a pass of the match part", breach(given, length, b -> b.putInt(56, b.getInt(56) & ~2)));
        assertBreach("passed by the operator with", breach(given, length, b -> b.putLong(64, 7)));
        assertBreach("match entries given up {6, 5, 12}", breach(given, length, b -> b.putLong(80, 5)));
        assertBreach("match entries given up {6, 4, 21}", breach(given, length, b -> b.putLong(88, 21)));
        assertBreach("match entries given up {0, 4, 0}", breach(unread, length, b -> b.putLong(80, 4)));
    }

    private static String breach(final ExpandableArrayBuffer image, final int length, final Consumer<ExpandableArrayBuffer> change) {
        final ExpandableArrayBuffer b = new ExpandableArrayBuffer();
        b.putBytes(0, image, 0, length);
        change.accept(b);
        final StartCheck read = new StartCheck();
        read.read(b, 0, length);
        return read.restoreBreach(1, 20, 0, 4);
    }

    private static void assertBreach(final String text, final String breach) {
        assertNotNull(text, breach);
        assertTrue(breach, breach.contains(text));
    }

    // ---------------------------------------------------------------- unread entries across leader changes

    /** The match engine reports three unread entries, then the leader changes: the new check cannot be passed before they are read. */
    @Test
    public void aLeaderChangeDoesNotForgetTheUnreadEntries() {
        final V3Rig first = running();
        term(first, 1);
        final long head = first.cursor() + 3;
        match(first, head);
        first.now += 1;
        term(first, 2);
        for (final V3Rig r : List.of(first, first.fork())) {
            refusedAsUnread(r);
            assertTrue(r.engine.missingMatchEntries(), r.engine.missingMatchEntries().startsWith(
                    "match journal entries " + (head - 2) + " to " + head + " are not read yet"));
            assertEquals(RejectReason.START_CHECK, ((CoreEngineEvent.WithdrawReject) withdraw(r, 1, 1)).reason());
            r.release();
            match(r, r.cursor());
            assertBits("a lower answer for the new check does not end it either", r, GateReason.START_CHECK);
            refusedAsUnread(r);
            r.release();
            r.release();
            assertEquals(head, r.cursor());
            operator(r);
            assertBits("read", r);
            assertEquals(0L, check(r).unreadHead());
            assertNull(r.engine.missingMatchEntries());
        }
    }

    /** The leader that was already running closes its own check: the entries stay known, with no check open as well. */
    @Test
    public void theLeadersOwnTimerDoesNotForgetTheUnreadEntries() {
        final V3Rig first = running();
        term(first, 1);
        final long head = first.cursor() + 2;
        match(first, head);
        first.engine.onOwnStartCheckPassed(1, first.now);
        assertBits("closed", first);
        for (final V3Rig r : List.of(first, first.fork())) {
            assertEquals(head, check(r).unreadHead());
            assertNotNull(r.engine.missingMatchEntries());
            r.now += 1;
            term(r, 2);
            refusedAsUnread(r);
            r.engine.onOwnStartCheckPassed(2, r.now);
            r.release();
            assertEquals(head, check(r).unreadHead());
            r.release();
            assertEquals("reached with no check open", 0L, check(r).unreadHead());
            assertNull(r.engine.missingMatchEntries());
            assertArrayEquals(image(r), image(r.fork()));
            r.now += 1;
            term(r, 3);
            assertEquals("nothing is unread", AdminResult.ACCEPTED, pass(r, true).result());
            assertBits("closed", r);
        }
    }

    /** The exit for a head that is wrong or gone: the operator names it, exactly it, and the core keeps that he did. */
    @Test
    public void aPassThatNamesTheHeadGivesTheEntriesUp() {
        final V3Rig first = running();
        journalOn(first);
        term(first, 1);
        final long cursor = first.cursor();
        final long head = cursor + 3;
        match(first, head);
        first.now += 1;
        term(first, 2);
        for (final V3Rig r : List.of(first, first.fork())) {
            r.engine.setLogPosition(5_000);
            final byte[] before = image(r);
            for (final long wrong : new long[] {0, head - 1, head + 1, cursor, -1, Long.MAX_VALUE}) {
                final CoreEngineEvent.AdminAck a = giveUp(r, wrong);
                assertEquals("" + wrong, AdminResult.REJECTED, a.result());
                assertEquals("" + wrong, CoreRejectReason.START_CHECK.code(), a.reason());
            }
            final int last = 1;
            assertEquals("the money part has no head", CoreRejectReason.INVALID.code(),
                    pass(r, 2, check(r).checkTimeUs(last), false, head).reason());
            assertEquals("the older check", CoreRejectReason.INVALID.code(), pass(r, 1, check(r).checkTimeUs(0), true, head).reason());
            assertArrayEquals("a refusal changes nothing", before, image(r));

            assertEquals(AdminResult.ACCEPTED, giveUp(r, head).result());
            assertEquals(StartCheck.PART_MONEY, answerable(r));
            assertEquals("the feed did not move", cursor, r.cursor());
            assertEquals(head, check(r).gaveUpHead());
            assertEquals(cursor, check(r).gaveUpCursor());
            assertEquals(r.now, check(r).gaveUpAtUs());
            assertEquals(0L, check(r).unreadHead());
            assertNull(r.engine.missingMatchEntries());
            assertEquals("sent twice", AdminResult.DUPLICATE, giveUp(r, head).result());
            assertEquals("another number", CoreRejectReason.INVALID.code(), giveUp(r, head + 1).reason());
            match(r, head);
            assertEquals("the match engine repeats its answer every second", StartCheck.PART_MONEY, answerable(r));
        }
        assertArrayEquals(image(first), image(first.fork()));

        for (final V3Rig r : List.of(first.fork(), first.fork())) {
            match(r, head + 1);
            assertEquals("a higher head is news", StartCheck.PART_MATCH | StartCheck.PART_MONEY, answerable(r));
            refusedAsUnread(r);
            assertEquals("the statement before does not cover it", CoreRejectReason.START_CHECK.code(), giveUp(r, head).reason());
            assertArrayEquals(image(r), image(r.fork()));
        }
        money(first, first.engine.getJournalSeq(), first.engine.getJournalSeq());
        assertBits("closed", first);
        assertEquals("the statement is kept", head, check(first).gaveUpHead());
        assertTrue("the feed goes on with its next entry", first.release());
        assertArrayEquals(image(first), image(first.fork()));
        first.now += 1;
        term(first, 3);
        match(first, head);
        refusedAsUnread(first);
    }

    /** Eight checks are listed and a ninth term came: a pass and an answer that name the eighth are for an older check. */
    @Test
    public void aPassOrAnAnswerForTheEighthCheckDoesNotCountOnceTheNinthTermExists() {
        final V3Rig first = running();
        long eighth = 0;
        for (int i = 1; i <= 9; i++) {
            first.now++;
            eighth = i == 8 ? first.now : eighth;
            term(first, i);
        }
        for (final V3Rig r : List.of(first, first.fork())) {
            final byte[] before = image(r);
            assertEquals(CoreRejectReason.INVALID.code(), pass(r, 8, eighth, true).reason());
            match(r, 8, eighth, r.cursor() + 5);
            assertEquals(1, check(r).reports(StartCheck.Report.NOT_NEWEST));
            assertArrayEquals("nothing changed", before, image(r));
            assertEquals("the ninth is the one an operator sees", 9L, check(r).checkTerm(7));
            assertEquals(r.now, check(r).checkTimeUs(7));
            assertEquals(AdminResult.ACCEPTED, pass(r, 9, r.now, true).result());
            assertBits("closed", r);
        }
    }

    /** A pass of the ninth check is not taken back by a late answer for the eighth, and is by one for the ninth. */
    @Test
    public void aLateAnswerForTheEighthCheckDoesNotTakeThePassOfTheNinthBack() {
        final V3Rig r = running();
        journalOn(r);
        long eighth = 0;
        for (int i = 1; i <= 9; i++) {
            r.now++;
            eighth = i == 8 ? r.now : eighth;
            term(r, i);
        }
        pass(r, true);
        match(r, 8, eighth, r.cursor() + 5);
        assertEquals(StartCheck.PART_MONEY, answerable(r));
        match(r, 9, r.now, r.cursor() + 5);
        assertEquals(StartCheck.PART_MATCH | StartCheck.PART_MONEY, answerable(r));
        assertArrayEquals(image(r), image(r.fork()));
    }

    /** The last entry the match engine reported cannot be read: skipping it completes the match part. */
    @Test
    public void skippingTheLastReportedEntryCompletesTheMatchPart() {
        final V3Rig first = running();
        term(first, 1);
        final long head = first.cursor() + 1;
        match(first, head);
        assertFalse("trade 5 is not the next one", first.trade(5, 1, 101, 1, 2, 202, 2, 100 * ONE, ONE, true));
        for (final V3Rig r : List.of(first, first.fork())) {
            refusedAsUnread(r);
            r.engine.applyFeedLatchClear(1, FeedHaltReason.SETTLE_REFUSED, head, r.now);
            assertEquals(head, r.cursor());
            operator(r);
            assertBits("the check is over", r);
            assertEquals("the operator still has to open", 1 << GateReason.BRIDGE_HALT.code(), r.globalReasons());
            assertEquals(0L, check(r).unreadHead());
        }
    }

    /** One of the unread entries is about an order this core never gave out: the proof the check waited for. */
    @Test
    public void anUnreadEntryCanProveThatTheCoreIsBehindAndNoNameLeadsOut() {
        final V3Rig first = running();
        term(first, 1);
        final long head = first.cursor() + 2;
        match(first, head);
        first.now += 1;
        term(first, 2);
        assertFalse(first.terminal(3, 900, 1, V3Rig.ME_CANCELLED, 0));
        for (final V3Rig r : List.of(first, first.fork())) {
            assertBits("closed for good", r, GateReason.START_CHECK, GateReason.CORE_BEHIND);
            assertEquals(CoreBehindCause.UNKNOWN_ORDER, check(r).behindCause());
            assertEquals(CoreRejectReason.CORE_BEHIND.code(), giveUp(r, head).reason());
            assertEquals(head, check(r).unreadHead());
        }
    }

    @Test
    public void anAdminOpenDoesNotEndACheck() {
        final V3Rig r = running();
        r.adminGate(0, GateState.SUSPENDED, GateReason.ADMIN);
        term(r, 1);
        final byte[] before = image(r);
        r.mark();
        r.adminGate(0, GateState.OPEN, GateReason.ADMIN);
        assertEquals(CoreRejectReason.START_CHECK.code(), r.onlyAck().reason());
        assertArrayEquals(before, image(r));
        match(r, r.cursor() - 1);
        r.mark();
        r.adminGate(0, GateState.OPEN, GateReason.ADMIN);
        assertEquals(CoreRejectReason.MATCH_BEHIND.code(), r.onlyAck().reason());
        match(r, r.cursor());
        assertBits("closed", r);
        assertTrue("the halt from before is still there", r.globalHas(GateReason.ADMIN));
        r.adminGate(0, GateState.OPEN, GateReason.ADMIN);
        assertEquals(0, r.globalReasons());
    }

    @Test
    public void aNinthCheckOpensOnlyByTheOperator() {
        final V3Rig r = running();
        for (int i = 1; i <= 8; i++) {
            r.now++;
            term(r, i);
        }
        assertFalse(check(r).checksDropped());
        r.now++;
        term(r, 9);
        assertTrue(check(r).checksDropped());
        assertEquals(8, check(r).openChecks());
        r.engine.onOwnStartCheckPassed(9, r.now);
        r.engine.onOwnStartCheckPassed(8, r.now);
        assertEquals("no timer closes one now", 8, check(r).openChecks());
        match(r, r.cursor());
        assertBits("no answer passes a part now", r, GateReason.START_CHECK);
        assertArrayEquals(image(r), image(r.fork()));
        assertEquals(AdminResult.ACCEPTED, pass(r, true).result());
        assertBits("closed", r);
        assertFalse(check(r).checksDropped());
    }

    // ---------------------------------------------------------------- proof of an older core

    private interface Entry {
        boolean send(V3Rig r, long orderId);
    }

    /** Close {@code r} by {@code entry} and check the whole state it leaves. */
    private static void assertProves(final String what, final V3Rig r, final long id, final CoreBehindCause cause, final Entry entry) {
        final long usd1 = r.total(1, USD);
        final long btc1 = r.total(1, BTC);
        final long btc2 = r.total(2, BTC);
        final long cursor = r.cursor();
        final long seq = r.jseq + 1;
        r.mark();
        assertFalse(what, entry.send(r, id));
        assertEquals(what, cause, check(r).behindCause());
        assertEquals(what, seq, check(r).behindSeq());
        assertEquals(what, id, check(r).behindOrderId());
        assertEquals(what, r.now, check(r).behindSinceUs());
        assertTrue(what, r.globalHas(GateReason.CORE_BEHIND));
        assertTrue(what, r.globalHas(GateReason.BRIDGE_HALT));
        r.assertLatch(what, FeedHaltReason.CORE_BEHIND, cursor + 1, seq, 0, 0);
        assertEquals(what + ": the feed stopped before the entry", cursor, r.cursor());
        assertEquals(what, usd1, r.total(1, USD));
        assertEquals(what, btc1, r.total(1, BTC));
        assertEquals(what, btc2, r.total(2, BTC));
        assertEquals(what + ": no refusal of one trade", 0, r.count(CoreEngineEvent.SettleRejected.class));
        assertEquals(what, RejectReason.CORE_BEHIND, ((CoreEngineEvent.WithdrawReject) withdraw(r, 1, 50)).reason());
        assertEquals(what, CoreRejectReason.CORE_BEHIND, refusedCreate(r, r.limit(1, 0, 90 * ONE, ONE)));
        assertArrayEquals(what + ": restored alike", image(r), image(r.fork()));
    }

    @Test
    public void anEntryAboutAnOrderThisCoreNeverGaveOutClosesTheExchange() {
        final List<Entry> entries = List.of(
                (r, id) -> r.outcome(id, 0, KIND_CREATE, 0, 900, 0, false),
                (r, id) -> r.outcome(id, 1, KIND_CANCEL, 0, 900, 0, true),
                (r, id) -> r.terminal(id, 900, 1, V3Rig.ME_CANCELLED, 0),
                (r, id) -> r.trade(1, id, 900, 1, 2, 202, 2, 100 * ONE, ONE, true),
                (r, id) -> r.trade(1, 2, 202, 2, id, 900, 1, 100 * ONE, ONE, false));
        for (int i = 0; i < entries.size(); i++) {
            final V3Rig jumped = running();
            term(jumped, 1);
            assertProves("entry " + i + " in a skipped range", jumped, 3, CoreBehindCause.UNKNOWN_ORDER, entries.get(i));
            final V3Rig above = running();
            assertProves("entry " + i + " at the next id, no check open", above, 3, CoreBehindCause.UNKNOWN_ORDER, entries.get(i));
        }
    }

    @Test
    public void anOutcomeWithAnAttemptThisCoreHasNotSentClosesTheExchange() {
        assertProves("a lost amend", running(), 1, CoreBehindCause.NEWER_ATTEMPT,
                (x, id) -> x.outcome(id, 1, KIND_AMEND, 0, 900, 0, true));
        final V3Rig r = running();
        r.amend(1, 1, 0, 3 * ONE);
        assertEquals(1, r.order(1).attempt);
        assertTrue("the last one sent is no proof", r.outcome(1, 1, KIND_AMEND, 0, 102, 0, true));
        assertFalse(check(r).behind());
    }

    /** The match engine journals the end of the order before the outcome of its cancel, so the core is right without it. */
    @Test
    public void aLostCancelIsNoProof() {
        final V3Rig r = running();
        term(r, 1);
        match(r, r.cursor() + 2);
        assertTrue(r.terminal(1, 101, 1, V3Rig.ME_CANCELLED, 0));
        assertNull(r.order(1));
        assertEquals(0L, r.locked(1, USD));
        assertTrue(r.outcome(1, 1, KIND_CANCEL, 0, 101, 0, true));
        assertFalse(check(r).behind());
        operator(r);
        assertBits("closed", r);
    }

    /** A command of this core may take the number of one it lost; the kind tells them apart, also when it was answered. */
    @Test
    public void anOutcomeWithTheLastAttemptAndAnotherKindClosesTheExchange() {
        final V3Rig r = running();
        r.now += 1_000_000;
        term(r, 1);
        match(r, r.cursor() + 1); // the lost amend: leg 303 rests at the match engine
        cancel(r, 1);
        assertEquals("the number of the amend", 1, r.order(1).attempt);
        assertProves("the cancel is pending", r.fork(), 1, CoreBehindCause.NEWER_ATTEMPT,
                (x, id) -> x.outcome(id, 1, KIND_AMEND, 0, 303, 0, true));

        final V3Rig answered = running();
        answered.amend(1, 1, 0, 3 * ONE);
        assertTrue("the match engine refuses it", answered.outcome(1, 1, KIND_AMEND, 1, 101, 3, false));
        assertFalse(answered.order(1).has(CoreOrder.F_DISPATCH_PENDING));
        for (final V3Rig x : List.of(answered, answered.fork())) {
            final V3Rig same = x.fork();
            assertTrue("the same kind again", same.outcome(1, 1, KIND_AMEND, 1, 101, 3, false));
            assertFalse(check(same).behind());
            assertProves("another kind", x, 1, CoreBehindCause.NEWER_ATTEMPT, (y, id) -> y.outcome(id, 1, KIND_CANCEL, 4, 0, 0, false));
        }
    }

    // ---------------------------------------------------------------- an order that waits in the core, during a check

    /** The orders that wait in the core, each made on a running exchange; GTD ones end at {@code until}. */
    private enum Waiting {
        STOP, ICEBERG;

        long make(final V3Rig r, final long until) {
            if (this == ICEBERG) {
                final CreateOrderCommand c = r.iceberg(2, 1, 100 * ONE, 3 * ONE, ONE);
                gtd(c, until);
                final long id = r.create(c);
                assertTrue(r.ack(id, 0, 401));
                r.adminGate(MKT, GateState.SUSPENDED, GateReason.ADMIN);
                assertTrue(r.trade(1, id, 401, 2, 1, 101, 1, 100 * ONE, ONE, false));
                return id;
            }
            final CreateOrderCommand c = r.limit(2, 1, 90 * ONE, ONE);
            c.orderType = OrderEngine.TYPE_STOP_LIMIT;
            c.stopPrice = 95 * ONE;
            gtd(c, until);
            return r.create(c);
        }

        private static void gtd(final CreateOrderCommand c, final long until) {
            if (until != 0) {
                c.timeInForce = OrderEngine.TIF_GTD;
                c.expiresAtUs = until;
            }
        }
    }

    /** An exchange in a check, with one order that waits in the core and whose end was asked for during the check; {@code other} is an older stop. */
    private record Held(V3Rig r, long id, long other, long locked) {
        static Held of(final Waiting what, final boolean expiry, final long missing) {
            final V3Rig r = running();
            r.tick(1, 100 * ONE, 101 * ONE, EPOCH);
            final long other = stop(r, OrderEngine.TYPE_STOP_LOSS);
            final long id = what.make(r, expiry ? r.now + 2_000_000 : 0);
            final long locked = r.locked(2, BTC);
            r.now += 1_000_000;
            assertTrue(r.engine.onLeadershipTerm(1, 90_000, r.now, TestBuilds.appVersion(0)));
            match(r, r.cursor() + missing);
            r.mark();
            if (expiry) {
                r.now += 2_000_000;
                r.engine.sweep(r.now);
            } else {
                cancel(r, id);
                final CoreEngineEvent.OrderAck a = r.first(CoreEngineEvent.OrderAck.class);
                assertEquals(com.openexchange.core.domain.OrderStatus.PENDING_CANCEL, a.status());
                assertEquals("it has not ended", r.order(id).remainingQty, a.remainingQty());
            }
            assertNotNull("kept", r.order(id));
            assertEquals("its hold too", locked, r.locked(2, BTC));
            assertEquals(0, r.count(CoreEngineEvent.OrderEvent.class));
            assertEquals(0, r.count(CoreEngineEvent.MeDispatch.class));
            return new Held(r, id, other, locked);
        }
    }

    private static List<CoreEngineEvent.OrderEvent> ends(final V3Rig r) {
        return r.all(CoreEngineEvent.OrderEvent.class).stream().filter(e -> e.kind() == EventKind.CANCELLED
                || e.kind() == EventKind.EXPIRED).toList();
    }

    /** The whole way: the lost part sent the child or the next slice, the user (or the clock) ends the order, the trade comes. */
    @Test
    public void theTradeOfALostChildFindsAnOrderThatWasCancelledOrExpiredDuringTheCheck() {
        for (final Waiting what : Waiting.values()) {
            for (final boolean expiry : new boolean[] {false, true}) {
                final Held h = Held.of(what, expiry, 2);
                for (final V3Rig r : List.of(h.r, h.r.fork())) {
                    final String at = what + (expiry ? " expired" : " cancelled");
                    final long trade = r.engine.getLastAppliedTradeId() + 1;
                    assertProves(at, r, h.id, CoreBehindCause.NEWER_ATTEMPT,
                            (x, id) -> x.trade(trade, id, 900, 2, 1, 101, 1, 100 * ONE, ONE / 2, false));
                    r.engine.onOwnStartCheckPassed(1, r.now);
                    assertBits(at + ", no check open any more", r, GateReason.CORE_BEHIND);
                    r.mark();
                    r.tick(9, 90 * ONE, 91 * ONE, EPOCH);
                    assertEquals(at + ": it stays", List.of(), ends(r));
                    assertNotNull(r.order(h.id));
                    assertEquals(at, h.locked, r.locked(2, BTC));
                }
            }
        }
    }

    @Test
    public void anOrderThatWaitsInTheCoreDoesNotEndWhenTheCoreIsBehind() {
        final V3Rig r = running();
        r.tick(1, 100 * ONE, 101 * ONE, EPOCH);
        final long id = stop(r, OrderEngine.TYPE_STOP_LOSS);
        assertFalse(r.outcome(900, 0, KIND_CREATE, 0, 900, 0, false));
        assertBits("no check", r, GateReason.CORE_BEHIND);
        cancel(r, id);
        r.mark();
        r.tick(2, 90 * ONE, 91 * ONE, EPOCH);
        assertEquals(List.of(), r.events());
        assertTrue(r.order(id).has(CoreOrder.F_CANCEL_PENDING));
        assertArrayEquals(image(r), image(r.fork()));
    }

    /** Nothing was lost: the order ends at the first tick after the opening, once, and its hold goes back once. */
    @Test
    public void anOrderCancelledOrExpiredDuringACheckEndsAtTheFirstTickAfterIt() {
        for (final Waiting what : Waiting.values()) {
            for (final boolean expiry : new boolean[] {false, true}) {
                final Held h = Held.of(what, expiry, 1);
                final V3Rig f = h.r.fork();
                for (final V3Rig r : List.of(h.r, f)) {
                    final String at = what + (expiry ? " expired" : " cancelled");
                    r.engine.setLogPosition(95_000);
                    final long hold = r.order(h.id).remainingQty;
                    r.mark();
                    r.amend(2, h.id, 0, 5 * ONE);
                    assertEquals(at + ": no amend", 1, r.count(CoreEngineEvent.OrderReject.class));
                    r.tick(2, 90 * ONE, 91 * ONE, EPOCH);
                    cancel(r, h.id);
                    assertEquals(at + ": no tick of the check ends it", List.of(), ends(r));
                    assertTrue(at + ": a second cancel changes nothing", r.first(CoreEngineEvent.OrderAck.class).duplicate());
                    assertArrayEquals(at, image(r), image(r.fork()));
                    assertTrue(r.release());
                    operator(r);
                    assertBits(at, r);
                    r.adminGate(MKT, GateState.OPEN, GateReason.ADMIN);
                    assertEquals(at + ": the opening ends nothing", List.of(), ends(r));
                    assertEquals(at + ": and sends nothing", 0, r.count(CoreEngineEvent.MeDispatch.class));
                    assertArrayEquals(at + ": restored between the opening and the tick", image(r), image(r.fork()));
                    final long locked = r.locked(2, BTC);
                    r.mark();
                    r.engine.orders().applyMarketTick(MKT, 3, 90 * ONE, 91 * ONE, 90 * ONE, 77, EPOCH, r.now);
                    assertEquals(at, 1, ends(r).size());
                    assertEquals(at, expiry ? EventKind.EXPIRED : EventKind.CANCELLED, ends(r).get(0).kind());
                    assertEquals(at + ": before any stop fires", h.id, r.first(CoreEngineEvent.OrderEvent.class).orderId());
                    assertEquals(h.other, r.all(CoreEngineEvent.MeDispatch.class).stream()
                            .filter(d -> d.kind() == DispatchKind.CREATE).findFirst().orElseThrow().omsOrderId());
                    assertNull(r.order(h.id));
                    assertEquals(at + ": its hold, once", locked - hold, r.locked(2, BTC));
                    r.mark();
                    r.tick(4, 90 * ONE, 91 * ONE, EPOCH);
                    assertEquals(at, List.of(), ends(r));
                    assertEquals(at, locked - hold, r.locked(2, BTC));
                }
                assertArrayEquals(image(h.r), image(f));
            }
        }
    }

    /** One end of the held order and its hold, once; nothing is sent to the match engine but the order's release. */
    private static void assertEndedOnce(final String at, final V3Rig r, final long id, final long lockedAfter, final Runnable by) {
        r.mark();
        by.run();
        assertEquals(at, List.of(id), ends(r).stream().map(CoreEngineEvent.OrderEvent::orderId).toList());
        assertNull(at, r.order(id));
        assertEquals(at, lockedAfter, r.locked(2, BTC));
        r.mark();
        r.engine.sweep(r.now);
        r.tick(20, 99 * ONE, 101 * ONE, EPOCH);
        r.engine.sweep(r.now);
        assertEquals(at + ": once", List.of(), ends(r));
        assertEquals(at + ": once", lockedAfter, r.locked(2, BTC));
    }

    /** No tick comes: the next sweep ends the order, whether its market works or not. */
    @Test
    public void aHeldOrderOfAQuietOrHaltedMarketEndsAtTheNextSweep() {
        for (final Waiting what : Waiting.values()) {
            for (final boolean expiry : new boolean[] {false, true}) {
                for (final boolean halted : new boolean[] {false, true}) {
                    final String at = what + (expiry ? " expired" : " cancelled") + (halted ? ", halted" : ", quiet");
                    final Held h = Held.of(what, expiry, 1);
                    final long after = h.locked - h.r.order(h.id).remainingQty;
                    final V3Rig duringCheck = h.r.fork();
                    final List<V3Rig> all = new ArrayList<>(List.of(h.r, duringCheck));
                    for (final V3Rig r : List.of(h.r, duringCheck)) {
                        r.engine.setLogPosition(95_000);
                        r.adminGate(MKT, halted ? GateState.SUSPENDED : GateState.OPEN, GateReason.ADMIN);
                        r.mark();
                        r.engine.sweep(r.now);
                        assertEquals(at + ": not during the check", List.of(), ends(r));
                        assertTrue(r.release());
                        operator(r);
                        assertBits(at, r);
                        assertEquals(at + ": not by the opening", List.of(), ends(r));
                    }
                    final V3Rig afterOpening = h.r.fork();
                    afterOpening.engine.setLogPosition(95_000);
                    all.add(afterOpening);
                    for (final V3Rig r : all) {
                        assertEndedOnce(at, r, h.id, after, () -> r.engine.sweep(r.now));
                        assertArrayEquals(at, image(h.r), image(r));
                    }
                }
            }
        }
    }

    @Test
    public void aTickBeforeTheSweepEndsAHeldOrderAndTheSweepFindsNothing() {
        for (final Waiting what : Waiting.values()) {
            final Held h = Held.of(what, false, 1);
            final long after = h.locked - h.r.order(h.id).remainingQty;
            assertTrue(h.r.release());
            operator(h.r);
            for (final V3Rig r : List.of(h.r, h.r.fork())) {
                assertEndedOnce(what.name(), r, h.id, after, () -> r.tick(3, 99 * ONE, 101 * ONE, EPOCH));
            }
        }
    }

    /** Another leader before the sweep: the order is held again, until that check ends too or proves the core older. */
    @Test
    public void aSecondCheckBeforeTheSweepKeepsTheOrder() {
        for (final Waiting what : Waiting.values()) {
            final Held h = Held.of(what, false, 1);
            final long after = h.locked - h.r.order(h.id).remainingQty;
            assertTrue(h.r.release());
            operator(h.r);
            final V3Rig opened = h.r.fork();
            for (final V3Rig r : List.of(h.r, opened)) {
                assertTrue(r.engine.onLeadershipTerm(2, 96_000, r.now, TestBuilds.appVersion(0)));
                r.mark();
                r.engine.sweep(r.now);
                r.tick(3, 99 * ONE, 101 * ONE, EPOCH);
                assertEquals(what + ": held again", List.of(), ends(r));
                assertEquals(h.locked, r.locked(2, BTC));
                final V3Rig older = r.fork();
                assertFalse(older.outcome(900, 0, KIND_CREATE, 0, 900, 0, false));
                older.engine.onOwnStartCheckPassed(2, older.now);
                assertBits("proved", older, GateReason.CORE_BEHIND);
                for (final V3Rig x : List.of(older, older.fork())) {
                    x.mark();
                    x.engine.sweep(x.now);
                    assertEquals(what + ": nothing ends", List.of(), ends(x));
                    assertNotNull(x.order(h.id));
                }
                match(r, r.cursor());
                assertBits("closed", r);
                assertEndedOnce(what.name(), r, h.id, after, () -> r.engine.sweep(r.now));
            }
        }
    }

    /** The proof can also come between the opening and the sweep. */
    @Test
    public void aProofBeforeTheSweepKeepsTheOrder() {
        final Held h = Held.of(Waiting.STOP, false, 1);
        assertTrue(h.r.release());
        assertFalse(h.r.outcome(900, 0, KIND_CREATE, 0, 900, 0, false));
        for (final V3Rig r : List.of(h.r, h.r.fork())) {
            r.mark();
            r.engine.sweep(r.now);
            assertEquals(List.of(), ends(r));
            assertEquals(h.locked, r.locked(2, BTC));
        }
    }

    /** A cancel is on its way when the slice is used up: the lost part may have sent the next slice under that number. */
    @Test
    public void aSliceUsedUpWithItsCancelOnTheWayDoesNotEndTheIcebergDuringACheck() {
        final V3Rig r = running();
        r.tick(1, 100 * ONE, 101 * ONE, EPOCH);
        final long id = r.create(r.iceberg(2, 1, 100 * ONE, 3 * ONE, ONE));
        assertTrue(r.ack(id, 0, 401));
        r.now += 1_000_000;
        term(r, 1);
        cancel(r, id);
        assertTrue(r.trade(1, id, 401, 2, 1, 101, 1, 100 * ONE, ONE, false));
        assertNotNull(r.order(id));
        assertArrayEquals(image(r), image(r.fork()));
        assertProves("the next slice trades", r.fork(), id, CoreBehindCause.NEWER_ATTEMPT,
                (x, o) -> x.trade(2, 1, 101, 1, o, 402, 2, 100 * ONE, ONE / 2, true));
        assertProves("or it rests", r.fork(), id, CoreBehindCause.NEWER_ATTEMPT,
                (x, o) -> x.outcome(o, 1, KIND_CREATE, 0, 402, 0, false));
        assertTrue("nothing lost: the cancel finds no leg", r.outcome(id, 1, KIND_CANCEL, 4, 0, 0, false));
        match(r, r.cursor());
        assertBits("closed", r);
        assertNotNull(r.order(id));
        r.tick(2, 100 * ONE, 101 * ONE, EPOCH);
        assertNull(r.order(id));
        assertEquals("only the resting order of the setup", r.order(2).remainingQty, r.locked(2, BTC));
    }

    /** The operator's exit of a quarantined order that waits in the core. */
    @Test
    public void aQuarantineExitDuringACheckEndsTheOrderAfterIt() {
        for (final Waiting what : Waiting.values()) {
            final V3Rig r = running();
            r.tick(1, 100 * ONE, 101 * ONE, EPOCH);
            final long id = what.make(r, 0);
            r.engine.orders().applyQuarantine(1, id, r.now);
            r.now += 1_000_000;
            term(r, 1);
            final var c = new com.openexchange.core.domain.commands.CancelOrderCommand();
            c.reset();
            c.userId = 2;
            c.orderId = id;
            c.requestIdHigh = 0xE1;
            c.requestIdLow = 1;
            assertEquals(OrderEngine.ExitResult.WAITING, r.engine.orders().applyQuarantineExit(c, r.now).result());
            c.requestIdLow = 2;
            assertEquals(OrderEngine.ExitResult.DUPLICATE, r.engine.orders().applyQuarantineExit(c, r.now).result());
            assertNotNull(r.order(id));
            final V3Rig f = r.fork();
            assertArrayEquals(image(r), image(f));
            for (final V3Rig x : List.of(r, f)) {
                x.engine.setLogPosition(95_000);
                match(x, x.cursor());
                x.mark();
                x.tick(2, 90 * ONE, 91 * ONE, EPOCH);
                assertEquals(what.name(), 1, ends(x).size());
                assertNull(x.order(id));
                assertEquals(0L, x.engine.orders().quarantinedLive());
            }
            assertArrayEquals(image(r), image(f));
        }
    }

    /** An operator's skip moves the cursor: when it reaches the head of the match engine, the check ends with it. */
    @Test
    public void aSkipOfTheLastMissingEntryEndsTheCheck() {
        final V3Rig r = running();
        term(r, 1);
        match(r, r.cursor() + 1);
        assertFalse(r.trade(1, 2, 202, 2, 1, 0, 1, 100 * ONE, ONE / 2, false));
        assertEquals(FeedHaltReason.SETTLE_REFUSED, r.feed().latchReason());
        assertBits("not reached", r, GateReason.START_CHECK);
        r.clear(FeedHaltReason.SETTLE_REFUSED, r.jseq);
        assertEquals(r.jseq, r.cursor());
        operator(r);
        assertBits("reached", r);
        assertEquals(0, check(r).openChecks());
        assertArrayEquals(image(r), image(r.fork()));
    }

    @Test
    public void anEntryAboutAnOrderThatIsGoneProvesNothing() {
        final V3Rig r = running();
        assertTrue(r.terminal(2, 202, 2, V3Rig.ME_CANCELLED, 0));
        assertNull(r.order(2));
        term(r, 1);
        assertTrue(r.outcome(2, 0, KIND_CREATE, 0, 202, 0, false));
        assertTrue(r.terminal(2, 202, 2, V3Rig.ME_CANCELLED, 0));
        assertFalse(check(r).behind());
        match(r, r.cursor());
        assertBits("closed", r);
    }

    /** Only the entry whose turn it is can prove something: a copy, a later one or a foreign one is judged as ever. */
    @Test
    public void anEntryOutOfTurnProvesNothing() {
        final V3Rig r = running();
        assertFalse(r.outcomeAt(r.jseq + 2, EPOCH, r.egress + 2, 99, 0, KIND_CREATE, 0, 900, 0, false));
        assertFalse(r.outcomeAt(r.jseq + 1, EPOCH + 1, r.egress + 1, 99, 0, KIND_CREATE, 0, 900, 0, false));
        assertFalse(r.outcomeAt(r.jseq, EPOCH, r.egress, 99, 0, KIND_CREATE, 0, 900, 0, false));
        assertFalse(check(r).behind());
    }

    @Test
    public void aMoneyDatabaseThatIsAheadClosesTheExchange() {
        final V3Rig r = running();
        journalOn(r);
        r.deposit(1, USD, ONE);
        final long seq = r.engine.getJournalSeq();
        term(r, 1);
        final long cursor = r.cursor();
        money(r, seq + 1);
        assertEquals(CoreBehindCause.MONEY_AHEAD, check(r).behindCause());
        assertEquals(seq + 1, check(r).behindSeq());
        assertEquals(0L, check(r).behindOrderId());
        assertBits("closed for good", r, GateReason.START_CHECK, GateReason.CORE_BEHIND);
        r.assertLatch("cause 3", FeedHaltReason.CORE_BEHIND, cursor + 1, cursor + 1, 0, 0);
        assertFalse("the feed stops before the next entry", r.sellHits(1, ONE));
        assertEquals(cursor, r.cursor());
        assertEquals("no journal number is written twice", seq, r.engine.getJournalSeq());
        assertEquals(1, r.feed().coreBehindCount());
        assertEquals(CoreRejectReason.CORE_BEHIND.code(), pass(r, false).reason());
        money(r, seq);
        match(r, r.cursor());
        assertTrue("no later answer opens it", check(r).behind());
        assertTrue(r.globalHas(GateReason.CORE_BEHIND));
        assertArrayEquals(image(r), image(r.fork()));
    }

    /** An older check whose records are missing counts as much as the newest. */
    @Test
    public void theMoneyDatabaseIsComparedAtEveryOpenCheck() {
        final V3Rig r = running();
        journalOn(r);
        r.deposit(1, USD, ONE);
        final long seq = r.engine.getJournalSeq();
        term(r, 1);
        r.now += 10;
        assertTrue(r.sellHits(1, ONE));
        assertTrue(r.sellHits(2, ONE));
        assertEquals(seq + 2, r.engine.getJournalSeq());
        term(r, 2);
        money(r, seq + 1, seq + 2);
        assertEquals(CoreBehindCause.MONEY_AHEAD, check(r).behindCause());
        assertEquals(seq + 1, check(r).behindSeq());
    }

    @Test
    public void noCommandLeavesCoreBehind() {
        final V3Rig r = running();
        r.outcome(3, 0, KIND_CREATE, 0, 900, 0, false);
        assertTrue(check(r).behind());
        final byte[] before = image(r);
        for (final int market : new int[] {0, MKT}) {
            r.mark();
            r.adminGate(market, GateState.OPEN, GateReason.ADMIN);
            assertEquals(CoreRejectReason.CORE_BEHIND.code(), r.onlyAck().reason());
        }
        for (final FeedHaltReason reason : FeedHaltReason.values()) {
            r.mark();
            r.clear(reason, r.cursor() + 1);
            assertEquals(CoreRejectReason.CORE_BEHIND.code(), r.onlyAck().reason());
        }
        // a second proof, the entry itself again, the next one, a poisoned one
        r.outcomeAt(r.jseq, EPOCH, r.egress, 3, 0, KIND_CREATE, 0, 900, 0, false);
        r.outcome(4, 0, KIND_CREATE, 0, 900, 0, false);
        r.poison(61, r.cursor() + 1, EPOCH, 5);
        assertArrayEquals("nothing moved", before, image(r));
        // the bridge's own halts are judged as ever, and the gate keeps every reason
        r.mark();
        r.halt(FeedHaltReason.GAP, EPOCH, r.cursor() + 1, r.cursor() + 5, 3);
        assertEquals(AdminResult.ACCEPTED, r.onlyAck().result());
        assertEquals(FeedHaltReason.CORE_BEHIND, r.feed().latchReason());
        r.mark();
        r.halt(FeedHaltReason.CORE_BEHIND, EPOCH, r.cursor() + 1, r.cursor() + 1, 3);
        assertEquals("no bridge sends this reason", CoreRejectReason.INVALID.code(), r.onlyAck().reason());
        r.mark();
        r.adminGate(0, GateState.SUSPENDED, GateReason.ADMIN);
        assertEquals("it can still be closed further", AdminResult.ACCEPTED, r.onlyAck().result());
        term(r, 1);
        r.engine.onOwnStartCheckPassed(1, r.now);
        assertTrue("nor does a leader change", r.globalHas(GateReason.CORE_BEHIND));
        assertEquals(FeedHaltReason.CORE_BEHIND, r.feed().latchReason());
        assertArrayEquals(image(r), image(r.fork()));
    }

    @Test
    public void aDepositAndACancelGoOnWhenTheCoreIsBehindItsMatchEngineOnly() {
        final V3Rig r = running();
        r.outcome(3, 0, KIND_CREATE, 0, 900, 0, false);
        final long usd = r.total(1, USD);
        r.deposit(1, USD, ONE);
        assertEquals(usd + ONE, r.total(1, USD));
        final var c = new com.openexchange.core.domain.commands.CancelOrderCommand();
        c.reset();
        c.userId = 1;
        c.orderId = 1;
        r.mark();
        r.engine.orders().applyCancel(c, r.now);
        assertEquals(DispatchKind.CANCEL, r.first(CoreEngineEvent.MeDispatch.class).kind());
    }

    // ---------------------------------------------------------------- deposits wait for the money part

    private static CoreEngineEvent deposit(final V3Rig r, final long request, final long amount) {
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setCorrelationId(8);
        d.setUserId(1);
        d.setAssetId(USD);
        d.setAmount(amount);
        d.setRequestIdHigh(0x44);
        d.setRequestIdLow(request);
        r.mark();
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, r.now);
        return r.events().get(0);
    }

    private static void booked(final V3Rig r, final long request, final long amount) {
        final long before = r.total(1, USD);
        final long seq = r.engine.getJournalSeq();
        final CoreEngineEvent e = deposit(r, request, amount);
        assertTrue(e.toString(), e instanceof CoreEngineEvent.DepositAck a && !a.duplicate());
        assertEquals(before + amount, r.total(1, USD));
        assertEquals(r.engine.isMoneyJournalEnabled() ? seq + 1 : seq, r.engine.getJournalSeq());
    }

    /** Refused, and the state is the same byte for byte: nothing booked, numbered or remembered. */
    private static void waits(final V3Rig r, final long request, final RejectReason why) {
        final byte[] before = image(r);
        assertEquals(new CoreEngineEvent.DepositReject(8, 1, USD, ONE, why), deposit(r, request, ONE));
        assertEquals("one answer and nothing else", 1, r.events().size());
        assertArrayEquals(before, image(r));
    }

    /** The old answers of what was decided before: a repeat, and the same request with another amount. */
    private static void oldAnswers(final V3Rig r, final long request) {
        final byte[] before = image(r);
        final CoreEngineEvent again = deposit(r, request, ONE);
        assertTrue(again.toString(), again instanceof CoreEngineEvent.DepositAck a && a.duplicate());
        assertEquals(new CoreEngineEvent.DepositReject(8, 1, USD, 2 * ONE, RejectReason.REQUEST_ID_MISMATCH),
                deposit(r, request, 2 * ONE));
        assertArrayEquals(before, image(r));
    }

    private static V3Rig runningWithMoney() {
        final V3Rig r = running();
        journalOn(r);
        r.deposit(1, USD, ONE); // the first record also writes the opening balances
        booked(r, 1, ONE);
        return r;
    }

    @Test
    public void aDepositWaitsUntilTheMoneyPartIsAnsweredAndIsThenBookedOnce() {
        final V3Rig r = runningWithMoney();
        final long seq = r.engine.getJournalSeq();
        term(r, 1);
        waits(r, 2, RejectReason.START_CHECK);
        oldAnswers(r, 1);
        match(r, r.cursor());
        assertEquals(StartCheck.PART_MONEY, answerable(r));
        waits(r, 2, RejectReason.START_CHECK);
        waits(r.fork(), 2, RejectReason.START_CHECK);

        r.now += 5;
        term(r, 2);
        money(r, seq);
        waits(r, 2, RejectReason.START_CHECK); // that answer names one check of two
        money(r, seq, seq);
        assertEquals("only the match part is open", StartCheck.PART_MATCH, answerable(r));
        booked(r, 2, ONE);
        oldAnswers(r, 2);
        assertEquals("orders still wait", CoreRejectReason.START_CHECK, refusedCreate(r, r.limit(1, 0, 90 * ONE, ONE)));

        term(r, 3);
        waits(r, 3, RejectReason.START_CHECK); // a new check asks again
        match(r, r.cursor());
        money(r, seq, seq, seq + 1);
        assertEquals(0, check(r).openChecks());
        booked(r, 3, ONE);
    }

    @Test
    public void theLeadersOwnTimerEndsTheWaitAtOnce() {
        final V3Rig r = runningWithMoney();
        term(r, 1);
        waits(r, 2, RejectReason.START_CHECK);
        r.engine.onOwnStartCheckPassed(1, r.now);
        booked(r, 2, ONE);
    }

    @Test
    public void theOperatorsPassOfTheMoneyPartOpensDepositsAndOnlyForThatCheck() {
        final V3Rig r = runningWithMoney();
        term(r, 1);
        assertEquals(AdminResult.ACCEPTED, pass(r, true).result());
        assertEquals("the match part is not the money part", StartCheck.PART_MONEY, answerable(r));
        waits(r, 2, RejectReason.START_CHECK);
        term(r, 2);
        assertEquals(AdminResult.ACCEPTED, pass(r, false).result());
        booked(r, 2, ONE);
        term(r, 3);
        waits(r, 3, RejectReason.START_CHECK);
    }

    @Test
    public void aDroppedCheckKeepsDepositsWaitingUntilTheOperatorPasses() {
        final V3Rig r = runningWithMoney();
        final long seq = r.engine.getJournalSeq();
        for (int t = 1; t <= StartCheck.MAX_CHECKS + 1; t++) {
            r.now += 5;
            term(r, t);
        }
        money(r, seq, seq, seq, seq, seq, seq, seq, seq);
        waits(r, 2, RejectReason.START_CHECK);
        assertEquals(AdminResult.ACCEPTED, pass(r, false).result());
        booked(r, 2, ONE);
    }

    @Test
    public void aMoneyDatabaseThatIsAheadKeepsDepositsWaitingForGood() {
        final V3Rig r = runningWithMoney();
        final long seq = r.engine.getJournalSeq();
        term(r, 1);
        money(r, seq + 1);
        waits(r, 2, RejectReason.CORE_BEHIND);
        oldAnswers(r, 1);
        assertEquals("no pass leads out", CoreRejectReason.CORE_BEHIND.code(), pass(r, false).reason());
        money(r, seq);
        match(r, r.cursor());
        waits(r, 2, RejectReason.CORE_BEHIND);
        term(r, 2);
        r.engine.onOwnStartCheckPassed(2, r.now);
        waits(r, 2, RejectReason.CORE_BEHIND);
        final V3Rig f = r.fork();
        waits(f, 2, RejectReason.CORE_BEHIND);
        oldAnswers(f, 1);
        assertEquals(seq, f.engine.getJournalSeq());
    }

    /**
     * The feed does not wait for the money database: trades sent again take the numbers it has and pass its last one
     * before it answers. The answer is compared with the number of the check, so the core closes all the same; what those
     * records do to the projector is in its own test ({@code ProjectorJournalBehindTest}).
     */
    @Test
    public void tradesThatPassTheDatabasesLastNumberBeforeItAnswersDoNotHideThatItIsAhead() {
        final V3Rig r = runningWithMoney();
        final long restored = r.engine.getJournalSeq();
        term(r, 1);
        match(r, r.cursor() + 3);
        for (int trade = 1; trade <= 3; trade++) {
            assertTrue("the feed goes on", r.sellHits(trade, ONE / 4));
        }
        assertEquals(restored + 3, r.engine.getJournalSeq());
        waits(r, 2, RejectReason.START_CHECK);
        money(r, restored + 2);
        assertEquals(CoreBehindCause.MONEY_AHEAD, check(r).behindCause());
        assertTrue(r.globalHas(GateReason.CORE_BEHIND));
        waits(r, 2, RejectReason.CORE_BEHIND);
        assertFalse("nothing more is settled", r.sellHits(4, ONE / 4));
        assertEquals(restored + 3, r.engine.getJournalSeq());
    }

    /** The first proof is kept, so the cause alone does not say what the money database answered after it. */
    @Test
    public void afterAProofOfTheMatchEngineTheMoneyPartDecides() {
        final V3Rig r = runningWithMoney();
        final long seq = r.engine.getJournalSeq();
        term(r, 1);
        r.outcome(3, 0, KIND_CREATE, 0, 900, 0, false);
        assertEquals(CoreBehindCause.UNKNOWN_ORDER, check(r).behindCause());
        waits(r, 2, RejectReason.START_CHECK);
        assertEquals(CoreRejectReason.CORE_BEHIND.code(), pass(r, false).reason());
        waits(r, 2, RejectReason.START_CHECK);
        final V3Rig ahead = r.fork();
        money(ahead, seq + 1);
        assertEquals("the first proof is kept", CoreBehindCause.UNKNOWN_ORDER, check(ahead).behindCause());
        waits(ahead, 2, RejectReason.CORE_BEHIND);
        waits(ahead.fork(), 2, RejectReason.CORE_BEHIND);
        money(r, seq);
        booked(r, 2, ONE);
    }

    /**
     * A database that was ahead of a check cannot come back behind it: the lower answer is another database, or one that
     * was restored. The numbers it had stay taken, also where the first proof was another one.
     */
    @Test
    public void aLowerAnswerDoesNotTakeBackThatTheDatabaseIsAhead() {
        final V3Rig r = runningWithMoney();
        final long seq = r.engine.getJournalSeq();
        term(r, 1);
        r.outcome(3, 0, KIND_CREATE, 0, 900, 0, false);
        assertEquals(CoreBehindCause.UNKNOWN_ORDER, check(r).behindCause());
        money(r, seq + 1);
        money(r, seq);
        for (final V3Rig x : List.of(r, r.fork())) {
            assertTrue("still ahead", check(x).moneyOlder());
            assertEquals(StartCheck.PART_MONEY, answerable(x) & StartCheck.PART_MONEY);
            waits(x, 2, RejectReason.CORE_BEHIND);
            assertEquals("no pass either", CoreRejectReason.CORE_BEHIND.code(), pass(x, false).reason());
            term(x, 2);
            money(x, seq, seq);
            waits(x, 2, RejectReason.CORE_BEHIND);
        }
    }

    /** The leader closes the check of its own term, the only one: what the database proved in it stays. */
    @Test
    public void aCheckThatClosesDoesNotTakeBackThatTheDatabaseIsAhead() {
        final V3Rig r = runningWithMoney();
        final long seq = r.engine.getJournalSeq();
        term(r, 1);
        r.outcome(3, 0, KIND_CREATE, 0, 900, 0, false);
        money(r, seq + 1);
        r.engine.onOwnStartCheckPassed(1, r.now);
        for (final V3Rig x : List.of(r, r.fork())) {
            assertEquals(0, check(x).openChecks());
            waits(x, 2, RejectReason.CORE_BEHIND);
        }
    }

    @Test
    public void aGenesisAndAnExchangeWithoutAMoneyJournalDoNotWait() {
        final V3Rig fresh = V3Rig.preGenesis();
        term(fresh, 1); // before the genesis: no check, so its first deposits need no database
        assertNull(check(fresh).depositWait());
        final V3Rig genesis = V3Rig.open();
        journalOn(genesis);
        assertEquals(0, check(genesis).openChecks());
        booked(genesis, 1, ONE);
        assertEquals("the first record", 1L, genesis.engine.getJournalSeq());

        final V3Rig off = running(); // the journal is off: no number can be used twice
        term(off, 1);
        booked(off, 1, ONE);
    }

    /** Deposits go in while only cancels are taken; a hold is named before the check. */
    @Test
    public void aHoldIsNamedFirstAndARestoresDepositsWaitForTheMoneyPartOnly() {
        final V3Rig r = runningWithMoney();
        final long seq = r.engine.getJournalSeq();
        term(r, 1);
        r.engine.applyExchangeHold(8_700, false, "restore-0001", r.now);
        assertEquals(new CoreEngineEvent.DepositReject(8, 1, USD, ONE, RejectReason.EXCHANGE_HELD), deposit(r, 2, ONE));
        oldAnswers(r, 1);
        r.engine.applyExchangeHold(8_701, true, "restore-0001", r.now);
        waits(r, 2, RejectReason.START_CHECK);
        r.adminGate(0, GateState.SUSPENDED, GateReason.CANCELS_ONLY);
        assertTrue(r.globalHas(GateReason.CANCELS_ONLY));
        waits(r, 2, RejectReason.START_CHECK);
        money(r, seq);
        for (int row = 2; row < 93; row++) { // the match part is still open, and only cancels are taken
            booked(r, row, ONE);
        }
        assertEquals(StartCheck.PART_MATCH, answerable(r));
    }

    // ---------------------------------------------------------------- a part of the log is lost

    /** A stop fires and its child trades in the part that is lost: the older core neither fires nor trades it again. */
    @Test
    public void aStopWhoseChildIsInTheLostPartNeverExecutesTwice() {
        final V3Rig r = running();
        r.tick(1, 100 * ONE, 101 * ONE, EPOCH);
        final CreateOrderCommand c = r.limit(2, 1, 0L, ONE);
        c.orderType = OrderEngine.TYPE_STOP_LOSS;
        c.stopPrice = 95 * ONE;
        final long stop = r.create(c);
        final V3Rig older = r.fork(); // what is left after the loss

        r.tick(2, 90 * ONE, 91 * ONE, EPOCH);
        final int attempt = r.order(stop).attempt;
        assertEquals("the child went out", 0L, r.order(stop).currentLegId);
        assertTrue("its attempt is new", attempt > older.order(stop).attempt);

        older.now += 1_000_000;
        term(older, 1);
        older.mark();
        older.tick(3, 90 * ONE, 91 * ONE, EPOCH);
        assertEquals("not sent again during the check", 0, older.count(CoreEngineEvent.MeDispatch.class));
        final long btc = older.total(2, BTC);
        assertFalse(older.outcome(stop, attempt, KIND_CREATE, 0, 900, 0, false));
        assertEquals(CoreBehindCause.NEWER_ATTEMPT, check(older).behindCause());
        older.mark();
        older.tick(4, 80 * ONE, 81 * ONE, EPOCH);
        assertEquals("nor after the proof", 0, older.count(CoreEngineEvent.MeDispatch.class));
        assertEquals(btc, older.total(2, BTC));
    }

    private static long stop(final V3Rig r, final int type) {
        final CreateOrderCommand c = r.limit(2, 1, type == OrderEngine.TYPE_STOP_LIMIT ? 90 * ONE : 0L, ONE);
        c.orderType = type;
        c.stopPrice = 95 * ONE;
        return r.create(c);
    }

    /** The match engine journals a command's trades before its outcome, so the child's trade is the first word about it. */
    @Test
    public void theTradeOfALostStopChildClosesTheExchange() {
        for (final int type : new int[] {OrderEngine.TYPE_STOP_LOSS, OrderEngine.TYPE_STOP_LIMIT}) {
            final V3Rig taker = running();
            taker.tick(1, 100 * ONE, 101 * ONE, EPOCH);
            assertProves("the child takes, type " + type, taker, stop(taker, type), CoreBehindCause.NEWER_ATTEMPT,
                    (r, id) -> r.trade(1, id, 900, 2, 1, 101, 1, 100 * ONE, ONE, false));
        }
        final V3Rig maker = running();
        maker.tick(1, 100 * ONE, 101 * ONE, EPOCH);
        assertProves("the child rested", maker, stop(maker, OrderEngine.TYPE_STOP_LIMIT), CoreBehindCause.NEWER_ATTEMPT,
                (r, id) -> r.trade(1, 1, 101, 1, id, 900, 2, 100 * ONE, ONE, true));
    }

    @Test
    public void theTradeOfALostAmendClosesTheExchange() {
        assertProves("the new leg takes", running(), 1, CoreBehindCause.NEWER_ATTEMPT,
                (r, id) -> r.trade(1, 1, 303, 1, 2, 202, 2, 100 * ONE, ONE, true));
        assertProves("the new leg rested", running(), 1, CoreBehindCause.NEWER_ATTEMPT,
                (r, id) -> r.trade(1, 2, 202, 2, 1, 303, 1, 100 * ONE, ONE, false));
        assertProves("before the settle rules: a later trade id", running(), 1, CoreBehindCause.NEWER_ATTEMPT,
                (r, id) -> r.trade(9, 2, 202, 2, 1, 303, 1, 100 * ONE, ONE, false));
        assertProves("after the unknown ids", running(), 77, CoreBehindCause.UNKNOWN_ORDER,
                (r, id) -> r.trade(1, 1, 303, 1, 77, 900, 2, 100 * ONE, ONE, true));
    }

    /** A batch stops at the entry that proves it: what came before is applied, nothing behind it is. */
    @Test
    public void aBatchWithTheTradeOfALostCommandClosesTheExchange() {
        for (final boolean taker : new boolean[] {true, false}) {
            final V3Rig r = V3Rig.open();
            r.deposit(1, USD, 1_000 * ONE);
            r.deposit(2, BTC, 10 * ONE);
            r.create(r.limit(1, 0, 100 * ONE, 2 * ONE));
            r.create(r.limit(2, 1, 100 * ONE, 2 * ONE));
            r.ack(1, 0, taker ? 101 : 50); // the batch names leg 101 of order 1 and leg 202 of order 2
            r.ack(2, 0, taker ? 150 : 202);
            final long cursor = r.cursor();
            final long btc = r.total(1, BTC);
            r.dispatchTrusted(r.tradeBatch(List.of(new V3Rig.BatchEntry(cursor + 1, EPOCH, 40, 1, 0, ONE),
                    new V3Rig.BatchEntry(cursor + 2, EPOCH, 41, 2, 0, ONE))));
            assertEquals(CoreBehindCause.NEWER_ATTEMPT, check(r).behindCause());
            assertEquals(taker ? 2 : 1, check(r).behindOrderId());
            assertEquals(cursor + 1, check(r).behindSeq());
            assertEquals(cursor, r.cursor());
            assertEquals(btc, r.total(1, BTC));
        }
    }

    /** The whole way of a lost stop child: the check is open, the trade proves it, and no skip gets past the fill. */
    @Test
    public void noSkipGetsPastTheTradeOfALostStopChild() {
        final V3Rig r = running();
        r.tick(1, 100 * ONE, 101 * ONE, EPOCH);
        final long stop = stop(r, OrderEngine.TYPE_STOP_LOSS);
        r.now += 1_000_000;
        term(r, 1);
        match(r, r.cursor() + 2);
        final long btc = r.total(2, BTC);
        final long usd = r.total(1, USD);
        final long at = r.jseq + 1;
        assertFalse(r.trade(1, stop, 900, 2, 1, 101, 1, 90 * ONE, ONE, false));
        assertEquals(CoreBehindCause.NEWER_ATTEMPT, check(r).behindCause());
        for (final FeedHaltReason reason : new FeedHaltReason[] {FeedHaltReason.SETTLE_REFUSED, FeedHaltReason.CORE_BEHIND}) {
            r.mark();
            r.clear(reason, at);
            assertEquals(CoreRejectReason.CORE_BEHIND.code(), r.onlyAck().reason());
        }
        assertEquals("the feed stays before the trade", at - 1, r.cursor());
        r.mark();
        r.tick(2, 90 * ONE, 91 * ONE, EPOCH);
        assertEquals("the stop does not fire", 0, r.count(CoreEngineEvent.MeDispatch.class));
        assertFalse(r.outcome(stop, r.order(stop).attempt + 1, KIND_CREATE, 0, 900, 0, false));
        assertEquals("the first proof is kept", at, check(r).behindSeq());
        assertEquals(btc, r.total(2, BTC));
        assertEquals(usd, r.total(1, USD));
    }

    /** States in which no command of this core can have made a newer leg, though the order is not simply resting. */
    @Test
    public void aNewerLegIsAProofWheneverNoCreateOrAmendIsPending() {
        final V3Rig cancelling = running();
        cancel(cancelling, 1);
        assertTrue(cancelling.order(1).has(CoreOrder.F_DISPATCH_PENDING));
        final V3Rig refused = running();
        refused.amend(1, 1, 0, 3 * ONE);
        assertTrue(refused.outcome(1, 1, KIND_AMEND, 1, 101, 3, false));
        final V3Rig replaced = running();
        replaced.amend(1, 1, 0, 3 * ONE);
        assertTrue(replaced.outcome(1, 1, KIND_AMEND, 0, 250, 0, true));
        for (final V3Rig r : List.of(cancelling, refused, replaced)) {
            assertProves("a newer leg", r, 1, CoreBehindCause.NEWER_ATTEMPT,
                    (x, id) -> x.trade(1, 2, 202, 2, 1, 303, 1, 100 * ONE, ONE, false));
        }
        final V3Rig waiting = running();
        final long iceberg = waitingIceberg(waiting);
        assertProves("an iceberg that waits for its next slice", waiting, iceberg, CoreBehindCause.NEWER_ATTEMPT,
                (x, id) -> x.trade(2, id, 402, 2, 1, 101, 1, 100 * ONE, ONE, false));
    }

    /** An iceberg of user 2 whose first slice (leg 401) is used up while its market is closed: no leg, nothing pending. */
    private static long waitingIceberg(final V3Rig r) {
        final long id = r.create(r.iceberg(2, 1, 100 * ONE, 3 * ONE, ONE));
        assertTrue(r.ack(id, 0, 401));
        r.adminGate(MKT, GateState.SUSPENDED, GateReason.ADMIN);
        assertTrue(r.trade(1, id, 401, 2, 1, 101, 1, 100 * ONE, ONE, false));
        assertEquals(0L, r.order(id).currentLegId);
        assertFalse(r.order(id).has(CoreOrder.F_DISPATCH_PENDING));
        return id;
    }

    private static void cancel(final V3Rig r, final long orderId) {
        final var c = new com.openexchange.core.domain.commands.CancelOrderCommand();
        c.reset();
        c.userId = r.order(orderId).userId;
        c.orderId = orderId;
        r.engine.orders().applyCancel(c, r.now);
    }

    @Test
    public void theFirstTradeOfAPendingCreateOrAmendIsNoProof() {
        final V3Rig create = running();
        final long id = create.create(create.limit(1, 0, 100 * ONE, ONE));
        assertTrue(create.trade(1, 2, 202, 2, id, 303, 1, 100 * ONE, ONE / 2, false));
        assertEquals(303L, create.order(id).currentLegId);
        final V3Rig oldLeg = running();
        oldLeg.amend(1, 1, 0, 3 * ONE);
        final V3Rig newLeg = oldLeg.fork();
        assertTrue("a fill of the old leg", oldLeg.trade(1, 2, 202, 2, 1, 101, 1, 100 * ONE, ONE / 2, false));
        assertTrue("then one of the new", oldLeg.trade(2, 2, 202, 2, 1, 303, 1, 100 * ONE, ONE / 2, false));
        assertTrue("the new leg at once", newLeg.trade(1, 1, 303, 1, 2, 202, 2, 100 * ONE, ONE / 2, true));
        final V3Rig slice = running();
        final long iceberg = slice.create(slice.iceberg(2, 1, 100 * ONE, 3 * ONE, ONE));
        assertTrue(slice.trade(1, 1, 101, 1, iceberg, 401, 2, 100 * ONE, ONE, true));
        assertTrue("the next slice", slice.trade(2, 1, 101, 1, iceberg, 402, 2, 100 * ONE, ONE / 2, true));
        for (final V3Rig r : List.of(create, oldLeg, newLeg, slice)) {
            assertFalse(check(r).behind());
            r.assertNotLatched("applied");
        }
    }

    private static void assertOnlyRefused(final String what, final V3Rig r, final long id, final long leg) {
        final long usd = r.total(1, USD);
        final long btc = r.total(1, BTC);
        final long trade = r.engine.getLastAppliedTradeId() + 1;
        final long seq = r.jseq + 1;
        final boolean buys = id == 1;
        assertFalse(what, buys ? r.trade(trade, 2, 202, 2, id, leg, 1, 100 * ONE, ONE / 2, false)
                : r.trade(trade, 1, 101, 1, id, leg, 2, 100 * ONE, ONE / 2, true));
        assertFalse(what + ": no proof", check(r).behind());
        assertEquals(what, FeedHaltReason.SETTLE_REFUSED, r.feed().latchReason());
        r.clear(FeedHaltReason.SETTLE_REFUSED, seq);
        assertEquals(what + ": the operator can skip it", seq, r.cursor());
        assertEquals(what, usd, r.total(1, USD));
        assertEquals(what, btc, r.total(1, BTC));
    }

    @Test
    public void aTradeOnAnOldLegOrOnABrokenLinkIsOnlyRefused() {
        final V3Rig older = running();
        older.amend(1, 1, 0, 3 * ONE);
        assertTrue(older.outcome(1, 1, KIND_AMEND, 0, 303, 0, true));
        assertOnlyRefused("the leg before the replace", older, 1, 101);

        final V3Rig slice = running();
        assertOnlyRefused("the used-up slice", slice, waitingIceberg(slice), 401);

        assertOnlyRefused("leg 0", running(), 1, 0);

        final V3Rig unseen = running();
        final long id = unseen.create(unseen.limit(2, 1, 100 * ONE, ONE));
        assertTrue(unseen.outcome(id, 0, KIND_CREATE, 2, 0, 0, false));
        assertTrue("a CONFLICT quarantines", unseen.order(id).has(CoreOrder.F_QUARANTINED));
        assertOnlyRefused("a create answered CONFLICT", unseen, id, 900);

        final V3Rig amend = running();
        amend.amend(1, 1, 0, 3 * ONE);
        assertTrue(amend.outcome(1, 1, KIND_AMEND, 2, 0, 0, false));
        assertTrue(amend.order(1).has(CoreOrder.F_QUARANTINED));
        assertOnlyRefused("an amend answered CONFLICT", amend, 1, 900);

        final V3Rig byHand = running();
        byHand.engine.orders().applyQuarantine(1L, 1L, byHand.now);
        assertOnlyRefused("quarantined by the operator", byHand, 1, 900);

        final V3Rig released = running();
        released.amend(1, 1, 0, 3 * ONE);
        assertTrue(released.outcome(1, 1, KIND_AMEND, 7, 0, 0, false));
        assertTrue(released.order(1).has(CoreOrder.F_ME_RELEASED));
        assertOnlyRefused("an amend answered RELEASED", released, 1, 900);

        final V3Rig gone = running();
        final long ended = gone.create(gone.limit(2, 1, 100 * ONE, ONE));
        assertTrue(gone.ack(ended, 0, 303));
        assertTrue(gone.terminal(ended, 303, 2, V3Rig.ME_CANCELLED, 0));
        assertOnlyRefused("an order that ended", gone, ended, 900);
    }

    @Test
    public void aLostOrderIdIsNeverGivenOutAgain() {
        final V3Rig r = running();
        final V3Rig older = r.fork();
        final List<Long> lost = new ArrayList<>();
        for (int i = 0; i < 20; i++) {
            r.now += 100;
            lost.add(r.create(r.limit(1, 0, 90 * ONE, ONE)));
        }
        older.now = r.now + 1_000;
        term(older, 1);
        match(older, older.cursor());
        assertFalse(lost.contains(older.create(older.limit(1, 0, 90 * ONE, ONE))));
    }

    // ---------------------------------------------------------------- a member that restores in the middle

    /** At every cut of the story a restored member says and holds the same as the one that stayed. */
    @Test
    public void aMemberThatRestoresInTheMiddleOfACheckSaysTheSame() {
        final List<Consumer<V3Rig>> story = List.of(
                r -> termAt(r, 1, 20_032),
                r -> r.deposit(1, USD, ONE),
                r -> r.engine.orders().applyCreate(r.limit(1, 0, 90 * ONE, ONE), r.now),
                r -> match(r, r.cursor() - 1),
                r -> termAt(r, 2, 20_160),
                r -> r.sellHits(1, ONE),
                r -> money(r, 1, 2),
                r -> r.engine.onOwnStartCheckPassed(2, r.now),
                r -> money(r, 1),
                r -> match(r, r.cursor() + 1),
                r -> r.release(),
                StartCheckTest::operator,
                r -> r.engine.orders().applyCreate(r.limit(1, 0, 90 * ONE, ONE), r.now),
                r -> termAt(r, 3, 20_416),
                r -> pass(r, false),
                r -> r.outcome(500, 0, KIND_CREATE, 0, 900, 0, false),
                r -> r.engine.orders().applyCreate(r.limit(1, 0, 90 * ONE, ONE), r.now),
                r -> match(r, r.cursor()),
                r -> r.release());
        final V3Rig stayed = started();
        final List<Integer> eventsAt = new ArrayList<>();
        final List<Integer> checksAt = new ArrayList<>();
        final List<V3Rig> forks = new ArrayList<>();
        for (final Consumer<V3Rig> step : story) {
            eventsAt.add(stayed.sink.events().size());
            checksAt.add(stayed.sink.startChecks().size());
            forks.add(stayed.fork());
            stayed.now += 3;
            stayed.engine.setLogPosition(20_000 + 32L * forks.size());
            step.accept(stayed);
        }
        assertEquals("the story ends closed", CoreBehindCause.UNKNOWN_ORDER, check(stayed).behindCause());
        assertEquals(CoreBehindCause.UNKNOWN_ORDER, check(stayed.fork()).behindCause());
        for (int cut = 0; cut < story.size(); cut++) {
            final V3Rig f = forks.get(cut);
            for (int i = cut; i < story.size(); i++) {
                f.now += 3;
                f.engine.setLogPosition(20_000 + 32L * (i + 1));
                story.get(i).accept(f);
            }
            assertArrayEquals("cut " + cut + ": the state", image(stayed), image(f));
            assertEquals("cut " + cut + ": the events", stayed.sink.events().subList(eventsAt.get(cut), stayed.sink.events().size()),
                    f.sink.events());
            assertEquals("cut " + cut + ": the check", stayed.sink.startChecks().subList(checksAt.get(cut), stayed.sink.startChecks().size()),
                    f.sink.startChecks());
        }
    }

    private static V3Rig started() {
        final V3Rig r = running();
        journalOn(r);
        r.deposit(1, USD, ONE);
        return r;
    }

    private static void termAt(final V3Rig r, final long term, final long position) {
        assertTrue(r.engine.onLeadershipTerm(term, position, r.now, TestBuilds.appVersion(0)));
    }

    // ---------------------------------------------------------------- what is announced

    @Test
    public void everyChangeIsAnnouncedOnceAndAnUnchangedAnswerIsNot() {
        final V3Rig r = running();
        term(r, 7);
        final List<String> out = r.sink.startChecks();
        assertEquals(List.of("ALL at " + r.now + " checks 7@" + r.now + " open 5 older 0 dropped false NONE 0 0 0"), out);
        match(r, r.cursor() + 1);
        assertEquals("still missing: nothing to say", 1, out.size());
        match(r, 7, r.now + 1, 1);
        assertEquals("a dropped report", 1, out.size());
        r.outcome(3, 0, KIND_CREATE, 0, 900, 0, false);
        assertEquals("ALL at " + r.now + " checks 7@" + r.now + " open 5 older 0 dropped false UNKNOWN_ORDER " + r.jseq + " 3 "
                + r.now, out.get(1));
        assertEquals(2, out.size());
        r.engine.onOwnStartCheckPassed(7, r.now);
        assertEquals("ALL at " + r.now + " checks open 0 older 0 dropped false UNKNOWN_ORDER " + r.jseq + " 3 " + r.now, out.get(2));
        assertEquals(3, out.size());
    }

    /** A new leader whose clock is behind: a record written during the check must not look older than the check. */
    @Test
    public void theRecordTimesOfTheMoneyJournalNeverFall() {
        final V3Rig r = running();
        journalOn(r);
        final List<Long> times = new ArrayList<>();
        r.engine.setMoneyJournalSink((com.openexchange.core.domain.MoneyJournalSink) java.lang.reflect.Proxy.newProxyInstance(
                StartCheckTest.class.getClassLoader(), new Class<?>[] {com.openexchange.core.domain.MoneyJournalSink.class},
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "onDeposit", "onWithdraw" -> times.add((Long) args[5]);
                        case "onSettle" -> times.add((Long) args[args.length - 2]);
                        default -> { }
                    }
                    return null;
                }));
        r.deposit(1, USD, ONE);
        term(r, 1);
        final long opened = check(r).checkTimeUs(0);
        r.now -= 500_000;
        r.sellHits(1, ONE);
        match(r, r.cursor());
        money(r, r.engine.getJournalSeq() - 1);
        r.deposit(1, USD, ONE);
        assertTrue(withdraw(r, 1, 1) instanceof CoreEngineEvent.WithdrawAck);
        assertEquals(List.of(opened, opened, opened, opened), times);
    }

    @Test
    public void anImageThatContradictsItselfIsRefused() {
        final V3Rig r = running();
        r.outcome(3, 0, KIND_CREATE, 0, 900, 0, false);
        term(r, 1);
        assertNull(check(r).restoreBreach(r.engine.getNextOrderId(), r.now, 0, r.cursor()));
        assertNotNull("the next id is below a skipped range", check(r).restoreBreach(3, r.now, 0, r.cursor()));
        assertNotNull("a check later than the log", check(r).restoreBreach(r.engine.getNextOrderId(), r.now - 1, 0, r.cursor()));
        assertNotNull("a check past the cursor", check(r).restoreBreach(r.engine.getNextOrderId(), r.now, 0, r.cursor() - 1));
        assertNull(check(r).restoreBreach(r.engine.getNextOrderId(), r.now, 0, r.cursor()));
        for (final GateReason g : new GateReason[] {GateReason.START_CHECK, GateReason.CORE_BEHIND, GateReason.MATCH_BEHIND}) {
            final V3Rig x = r.fork();
            if (!x.engine.gate().clearReason(0, g)) {
                x.engine.gate().addReason(0, g);
            }
            final IllegalStateException e = org.junit.Assert.assertThrows(g.name(), IllegalStateException.class,
                    x.engine::verifyRestoredInvariants);
            assertTrue(e.getMessage(), e.getMessage().contains("start check"));
        }
    }
}
