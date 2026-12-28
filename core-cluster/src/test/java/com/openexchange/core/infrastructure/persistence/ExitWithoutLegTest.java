// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.application.engine.config.TestBuilds;
import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.application.engine.order.OrderEngine;
import com.openexchange.core.application.engine.order.ReleaseTestSupport;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.FeedHaltReason;
import com.openexchange.core.domain.OrderFaultKind;
import com.openexchange.core.domain.ReleaseScope;
import com.openexchange.core.infrastructure.generated.SessionClass;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.function.Consumer;

import static com.openexchange.core.application.engine.feed.V3Rig.BTC;
import static com.openexchange.core.application.engine.feed.V3Rig.EPOCH;
import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static com.openexchange.core.application.engine.feed.V3Rig.USD;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.checkInvariants;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.funded;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.image;
import static com.openexchange.core.application.engine.order.ReleaseTestSupport.restingBuy;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * An order whose leg ended at the match engine in an entry an operator skipped: the match engine answers its cancel with
 * UNKNOWN_LEG for ever. It ends, and its hold is released, only by a quarantine exit while the account is locked against
 * withdrawals and new orders; an ADMIN session then books the correction under that lock.
 */
public class ExitWithoutLegTest {

    private static final long CORR = 51_051, OPERATOR = 500;
    private static final int APPLIED = 0, REJECTED = 1, CONFLICT = 2, CAPACITY = 3, UNKNOWN_LEG = 4, NOT_OWNER = 5, UNKNOWN_MARKET = 6, RELEASED = 7, INVALID = 8;
    private static final int LEG = 101;

    private final CoreFrameEncoders enc = new CoreFrameEncoders();

    private static void sendAs(final V3Rig r, final SessionClass cls, final byte[] frame) {
        r.openSession(OPERATOR + cls.value(), cls);
        r.mark();
        r.demuxer.dispatch(OPERATOR + cls.value(), new UnsafeBuffer(frame), 0, frame.length, r.now);
    }

    /** The match entry that comes next cannot be read, and an operator skips it. */
    private static void skip(final V3Rig r, final int template) {
        final long at = r.nextJseq();
        r.egress++;
        r.poison(template, at, EPOCH, 0);
        assertTrue("the feed stands", r.feed().latched());
        r.clear(FeedHaltReason.SOURCE_SCHEMA, at);
        assertFalse("the feed goes on", r.feed().latched());
    }

    private void lock(final V3Rig r, final long user, final int withdrawals, final int orders) {
        final var before = r.engine.account(user).lock();
        final long version = before == null ? 0 : before.version();
        sendAs(r, SessionClass.ADMIN, enc.accountLock(CORR, 7, 1_000 + version, user, version, withdrawals, orders,
                withdrawals + orders == 0 ? 0 : 3));
        assertEquals(AdminResult.ACCEPTED, r.onlyAck().result());
    }

    private void quarantine(final V3Rig r, final long order) {
        sendAs(r, SessionClass.ADMIN, enc.quarantine(CORR, order));
        assertTrue(r.order(order).has(CoreOrder.F_QUARANTINED));
    }

    /** A quarantine exit; whether it sent a cancel. */
    private boolean exit(final V3Rig r, final long request, final long user, final long order) {
        sendAs(r, SessionClass.ADMIN, enc.cancel(CORR, user, order, 9, request));
        assertEquals("" + r.events(), 1, r.all(CoreEngineEvent.OrderAck.class).size());
        return ReleaseTestSupport.dispatches(r, DispatchKind.CANCEL).size() == 1;
    }

    private static void answer(final V3Rig r, final long order, final int result) {
        r.mark();
        assertTrue(r.outcome(order, r.order(order).attempt, V3Rig.KIND_CANCEL, result, 0, 0, false));
    }

    private static List<String> faults(final V3Rig r) {
        final List<String> out = new ArrayList<>();
        for (final CoreEngineEvent.OrderFault f : r.all(CoreEngineEvent.OrderFault.class)) {
            assertEquals(OrderFaultKind.SETTLE, f.kind());
            assertEquals(0, f.tradeId());
            out.add("order " + f.orderId() + " missing " + f.amount());
        }
        return out;
    }

    private static void stays(final V3Rig r, final long order, final long hold, final int missing) {
        assertEquals(List.of("order " + order + " missing " + missing), faults(r));
        final CoreOrder o = r.order(order);
        assertTrue(o.has(CoreOrder.F_QUARANTINED) && o.has(CoreOrder.F_CANCEL_PENDING));
        assertFalse(o.has(CoreOrder.F_DISPATCH_PENDING) || o.has(CoreOrder.F_EXIT_ASKED));
        assertEquals("the hold stays", hold, r.engine.account(o.userId).holdRemaining(order));
        assertTrue("no order ended", r.all(CoreEngineEvent.OrderEvent.class).isEmpty());
        checkInvariants(r, "stays");
    }

    private static void ended(final V3Rig r, final long user, final long order) {
        assertEquals("no fault", List.of(), faults(r));
        assertNull(r.order(order));
        assertEquals(0, r.engine.account(user).holdRemaining(order));
        final CoreEngineEvent.OrderEvent e = r.all(CoreEngineEvent.OrderEvent.class).get(0);
        assertEquals(EventKind.CANCELLED + " " + CoreRejectReason.ME_UNKNOWN_LEG, e.kind() + " " + e.reason());
        checkInvariants(r, "ended");
    }

    private String withdraw(final V3Rig r, final SessionClass cls, final long request, final long user, final int asset, final long amount) {
        final byte[] f = enc.withdraw(CORR, user, asset, amount, request == 0 ? 0 : 8, request);
        if (cls == null) {
            r.mark();
            r.demuxer.dispatchTrusted(new UnsafeBuffer(f), 0, f.length, r.now);
        } else {
            sendAs(r, cls, f);
        }
        for (final CoreEngineEvent e : r.events()) {
            if (e instanceof CoreEngineEvent.WithdrawAck a) {
                return a.duplicate() ? "ACK AGAIN" : "ACK";
            }
            if (e instanceof CoreEngineEvent.WithdrawReject w) {
                return w.reason().name();
            }
            if (e instanceof CoreEngineEvent.OrderReject o) {
                assertEquals(2, o.refTemplateId());
                assertEquals(CORR, o.correlationId());
                return o.reason().name();
            }
        }
        throw new AssertionError("no answer: " + r.events());
    }

    private void deposit(final V3Rig r, final long request, final long user, final int asset, final long amount) {
        sendAs(r, SessionClass.ADMIN, enc.deposit(CORR, user, asset, amount, 8, request));
        assertEquals(1, r.all(CoreEngineEvent.DepositAck.class).size());
    }

    private static String money(final V3Rig r, final long user) {
        final var a = r.engine.account(user);
        return "USD " + a.available(USD) + "+" + a.locked(USD) + " BTC " + a.available(BTC) + "+" + a.locked(BTC);
    }

    /** The end of the leg was skipped, then the owner cancelled: refused, and nothing is ever sent again. */
    private long legGone(final V3Rig r) {
        final long h = restingBuy(r, LEG);
        skip(r, 63);
        final byte[] own = enc.cancel(CORR, 1, h, 9, 99);
        r.demuxer.dispatchTrusted(new UnsafeBuffer(own), 0, own.length, r.now);
        answer(r, h, UNKNOWN_LEG);
        assertEquals("not quarantined: as every other refusal", List.of(), faults(r));
        assertTrue(r.order(h).has(CoreOrder.F_CANCEL_PENDING));
        assertEquals(100 * ONE, r.locked(1, USD));
        return h;
    }

    @Test
    public void aSkippedCancelEndsByAnExitUnderTheLock() {
        final V3Rig r = funded();
        final long h = legGone(r);
        lock(r, 1, 1, 1);
        quarantine(r, h);
        assertTrue("a new cancel goes out", exit(r, 1, 1, h));
        assertTrue(r.order(h).has(CoreOrder.F_EXIT_ASKED));
        assertEquals("nothing is released by the exit", 100 * ONE, r.locked(1, USD));
        answer(r, h, UNKNOWN_LEG);
        ended(r, 1, h);
        assertEquals("USD " + 1_000_000 * ONE + "+0 BTC 0+0", money(r, 1));
        assertEquals("inside the lock", "ACCOUNT_LOCKED", withdraw(r, SessionClass.TREASURY, 1, 1, USD, ONE));
        lock(r, 1, 0, 0);
        assertEquals("ACK", withdraw(r, SessionClass.TREASURY, 1, 1, USD, ONE));
    }

    @Test
    public void withoutTheWholeLockItStaysAndTheFaultSaysWhy() {
        for (int blocks = 0; blocks < 3; blocks++) {
            final int withdrawals = blocks & 1, orders = blocks >> 1;
            final V3Rig r = funded();
            final long h = legGone(r);
            if (blocks != 0) {
                lock(r, 1, withdrawals, orders);
            }
            quarantine(r, h);
            assertTrue(exit(r, 1, 1, h));
            answer(r, h, UNKNOWN_LEG);
            stays(r, h, 100 * ONE, (withdrawals == 1 ? 0 : OrderEngine.WITHDRAWALS_NOT_BLOCKED) | (orders == 1 ? 0 : OrderEngine.NEW_ORDERS_NOT_BLOCKED));
            // the lock at the moment of the answer decides, so the operator completes it and asks again
            lock(r, 1, 1, 1);
            assertEquals("a repeat of the answered exit sends nothing", false, exit(r, 1, 1, h));
            assertTrue("a new exit", exit(r, 2, 1, h));
            answer(r, h, UNKNOWN_LEG);
            ended(r, 1, h);
        }
    }

    @Test
    public void anUnlockBeforeTheAnswerKeepsTheHold() {
        final V3Rig r = funded();
        final long h = legGone(r);
        lock(r, 1, 1, 1);
        quarantine(r, h);
        assertTrue(exit(r, 1, 1, h));
        lock(r, 1, 0, 0);
        answer(r, h, UNKNOWN_LEG);
        stays(r, h, 100 * ONE, 6);
    }

    /** The lock of another account is not this one's. */
    @Test
    public void theLockOfAnotherAccountDoesNotHelp() {
        final V3Rig r = funded();
        final long h = legGone(r);
        lock(r, 2, 1, 1);
        quarantine(r, h);
        assertTrue(exit(r, 1, 1, h));
        answer(r, h, UNKNOWN_LEG);
        stays(r, h, 100 * ONE, 6);
    }

    /** The owner's cancel was on its way when the operator quarantined the order: its answer ends nothing, an exit is needed. */
    @Test
    public void theOwnersCancelOnItsWayEndsNothing() {
        for (final boolean asked : new boolean[] {false, true}) {
            final V3Rig r = funded();
            final long h = restingBuy(r, LEG);
            skip(r, 63);
            final byte[] own = enc.cancel(CORR, 1, h, 9, 99);
            r.demuxer.dispatchTrusted(new UnsafeBuffer(own), 0, own.length, r.now);
            lock(r, 1, 1, 1);
            quarantine(r, h);
            if (asked) {
                assertFalse("a cancel is on its way: this exit asks for none", exit(r, 7, 1, h));
            }
            assertFalse(r.order(h).has(CoreOrder.F_EXIT_ASKED));
            answer(r, h, UNKNOWN_LEG);
            stays(r, h, 100 * ONE, OrderEngine.NO_EXIT_ASKED);
            assertTrue(exit(r, 8, 1, h));
            answer(r, h, UNKNOWN_LEG);
            ended(r, 1, h);
        }
    }

    /**
     * An ended order keeps its place among the open orders until the match engine confirms the release of its end. The
     * refused cancel before has a release of its own, and a late confirmation of that one frees nothing.
     */
    @Test
    public void itsPlaceComesBackWithTheReleaseOfItsEnd() {
        final V3Rig r = funded();
        final long h = restingBuy(r, LEG);
        skip(r, 63);
        final byte[] own = enc.cancel(CORR, 1, h, 9, 99);
        r.demuxer.dispatchTrusted(new UnsafeBuffer(own), 0, own.length, r.now);
        lock(r, 1, 1, 1);
        quarantine(r, h);
        answer(r, h, UNKNOWN_LEG);
        final List<CoreEngineEvent.MeDispatch> refused = ReleaseTestSupport.releases(r);
        assertEquals(1, refused.size());
        assertEquals(ReleaseScope.UP_TO, refused.get(0).releaseScope());
        assertTrue(exit(r, 1, 1, h));
        answer(r, h, UNKNOWN_LEG);
        ended(r, 1, h);
        final List<CoreEngineEvent.MeDispatch> end = ReleaseTestSupport.releases(r);
        assertEquals(1, end.size());
        assertEquals(ReleaseScope.ORDER, end.get(0).releaseScope());
        assertEquals("ended, and it keeps its place", 1, r.engine.orders().openOrderPlaces());
        r.releaseEntry(h, refused.get(0).commandIdLow(), ReleaseTestSupport.UP_TO, ReleaseTestSupport.R_APPLIED);
        assertEquals("not by the release of the refused cancel", 1, r.engine.orders().openOrderPlaces());
        r.releaseEntry(h, end.get(0).commandIdLow(), ReleaseTestSupport.ORDER, ReleaseTestSupport.R_APPLIED);
        assertEquals(0, r.engine.orders().openOrderPlaces());
        checkInvariants(r, "released");
    }

    /** Every other refusal leaves the order quarantined with its hold, also under the lock, and takes the exit's mark with it. */
    @Test
    public void everyOtherRefusalUsesTheExitUpAndANewOneWorks() {
        for (final int result : new int[] {REJECTED, CONFLICT, NOT_OWNER, UNKNOWN_MARKET, RELEASED, INVALID}) {
            final V3Rig r = funded();
            final long h = restingBuy(r, LEG);
            lock(r, 1, 1, 1);
            quarantine(r, h);
            assertTrue(exit(r, 1, 1, h));
            answer(r, h, result);
            final String what = "result " + result;
            assertTrue(what, r.order(h).has(CoreOrder.F_QUARANTINED));
            assertFalse(what, r.order(h).has(CoreOrder.F_EXIT_ASKED));
            assertEquals(what, 100 * ONE, r.locked(1, USD));
            assertNotNull(r.fork().order(h));
            assertTrue(what + ", a new exit", exit(r, 2, 1, h));
            assertTrue(r.order(h).has(CoreOrder.F_EXIT_ASKED));
            answer(r, h, UNKNOWN_LEG);
            assertNull(what, r.order(h));
            assertEquals(what, 0, r.locked(1, USD));
            checkInvariants(r, what);
        }
    }

    /** An exit that waits for a create's answer keeps its mark until the cancel it asked for is answered. */
    @Test
    public void anExitThatWaitsKeepsItsMark() {
        final V3Rig r = funded();
        final long h = r.create(r.limit(1, 0, 100 * ONE, ONE));
        lock(r, 1, 1, 1);
        quarantine(r, h);
        assertFalse(exit(r, 1, 1, h));
        r.ack(h, 0, LEG);
        assertTrue(r.order(h).has(CoreOrder.F_EXIT_ASKED));
        skip(r, 63);
        answer(r, h, UNKNOWN_LEG);
        ended(r, 1, h);
    }

    /** CAPACITY is no refusal: the same cancel is sent again, so the exit still stands behind it. */
    @Test
    public void aFullTableOfTheMatchEngineKeepsTheMark() {
        final V3Rig r = funded();
        final long h = legGone(r);
        lock(r, 1, 1, 1);
        quarantine(r, h);
        assertTrue(exit(r, 1, 1, h));
        answer(r, h, CAPACITY);
        assertTrue(r.order(h).has(CoreOrder.F_DISPATCH_PENDING) && r.order(h).has(CoreOrder.F_EXIT_ASKED));
        assertEquals(100 * ONE, r.locked(1, USD));
        answer(r, h, UNKNOWN_LEG);
        ended(r, 1, h);
    }

    /** The match engine is away between the exit and its answer: nothing is released, over restarts, leader changes and time. */
    @Test
    public void whileTheMatchEngineIsAwayNothingIsReleased() {
        final V3Rig r = funded();
        final long h = legGone(r);
        lock(r, 1, 1, 1);
        quarantine(r, h);
        assertTrue(exit(r, 1, 1, h));
        final V3Rig f = r.fork();
        assertTrue(f.engine.onLeadershipTerm(1, 1_064, f.now, TestBuilds.appVersion(0)));
        for (int i = 0; i < 5; i++) {
            f.mark();
            f.now += 600_000_000L;
            f.engine.sweep(f.now);
            assertTrue(f.order(h).has(CoreOrder.F_EXIT_ASKED) && f.order(h).has(CoreOrder.F_DISPATCH_PENDING));
            assertEquals(100 * ONE, f.locked(1, USD));
            assertTrue(f.all(CoreEngineEvent.OrderEvent.class).isEmpty());
        }
        answer(f, h, UNKNOWN_LEG);
        ended(f, 1, h);
    }

    /**
     * The skipped entries were a fill and the end of both orders. Each hold is released whole inside its lock, the operator
     * books the fill, and after the unlock both users have what they have in a core that read the fill.
     */
    @Test
    public void aSkippedFillIsCorrectedInsideTheLock() {
        final V3Rig r = V3Rig.open();
        r.twoParty();
        final V3Rig right = r.fork();
        assertTrue(right.sellHits(1, 2 * ONE));
        right.terminal(1, 101, 1, V3Rig.ME_FILLED, 0);
        right.terminal(2, 202, 2, V3Rig.ME_FILLED, 0);
        final String before1 = money(r, 1), before2 = money(r, 2);
        lock(r, 1, 1, 1);
        lock(r, 2, 1, 1);
        skip(r, 61);
        skip(r, 63);
        skip(r, 63);
        assertEquals(before1, money(r, 1));
        assertEquals(before2, money(r, 2));
        final long[][] sides = {{1, 1}, {2, 2}}; // user, order
        for (final long[] s : sides) {
            quarantine(r, s[1]);
            assertTrue(exit(r, 1, s[0], s[1]));
            answer(r, s[1], UNKNOWN_LEG);
            ended(r, s[0], s[1]);
        }
        assertEquals("the hold came back whole", "USD " + 1_000_000 * ONE + "+0 BTC 0+0", money(r, 1));
        assertEquals("the customer cannot take what is owed", "ACCOUNT_LOCKED", withdraw(r, SessionClass.TREASURY, 1, 1, USD, 1_000_000 * ONE));
        assertEquals("ACK", withdraw(r, SessionClass.ADMIN, 2, 1, USD, 200 * ONE));
        deposit(r, 3, 1, BTC, 2 * ONE);
        assertEquals("ACK", withdraw(r, SessionClass.ADMIN, 4, 2, BTC, 2 * ONE));
        deposit(r, 5, 2, USD, 200 * ONE);
        lock(r, 1, 0, 0);
        lock(r, 2, 0, 0);
        assertEquals(money(right, 1), money(r, 1));
        assertEquals(money(right, 2), money(r, 2));
        assertEquals("the customer has what is left and no more", "INSUFFICIENT_FUNDS", withdraw(r, SessionClass.TREASURY, 6, 1, USD, 1_000_000 * ONE));
        checkInvariants(r, "corrected");
    }

    /** The exchange covered a shortfall and takes the cover back from the locked account. */
    @Test
    public void aCoverIsTakenBackFromALockedAccount() {
        final V3Rig r = funded();
        final String before = money(r, 1);
        final long total = r.engine.account(1).available(USD);
        deposit(r, 1, 1, USD, 70 * ONE);
        lock(r, 1, 1, 1);
        assertEquals("ACK", withdraw(r, SessionClass.ADMIN, 2, 1, USD, 70 * ONE));
        assertEquals("a repeat takes it once", "ACK AGAIN", withdraw(r, SessionClass.ADMIN, 2, 1, USD, 70 * ONE));
        lock(r, 1, 0, 0);
        assertEquals(before, money(r, 1));
        assertEquals("ACK", withdraw(r, SessionClass.TREASURY, 3, 1, USD, total));
        assertEquals("USD 0+0 BTC 0+0", money(r, 1));
    }

    @Test
    public void onlyAnAdminWithdrawsThroughTheLock() {
        for (final int orders : new int[] {0, 1}) {
            final V3Rig r = funded();
            lock(r, 1, 1, orders);
            final byte[] locked = image(r.engine);
            assertEquals("ACCOUNT_LOCKED", withdraw(r, SessionClass.TREASURY, 1, 1, USD, ONE));
            assertEquals("ACCOUNT_LOCKED", withdraw(r, SessionClass.TOOL, 1, 1, USD, ONE));
            assertEquals("ACCOUNT_LOCKED", withdraw(r, null, 1, 1, USD, ONE)); // the in-process dispatch has no authenticated class
            assertEquals(1_000_000 * ONE, r.engine.account(1).available(USD));
            assertArrayEquals("nothing is remembered", moneyImage(locked), moneyImage(image(r.engine)));
            assertEquals("ACK", withdraw(r, SessionClass.ADMIN, 1, 1, USD, ONE));
            assertEquals("the ADMIN before does not help the next", "ACCOUNT_LOCKED", withdraw(r, SessionClass.TOOL, 2, 1, USD, ONE));
        }
        final V3Rig r = funded();
        lock(r, 1, 1, 1);
        // a gateway cannot withdraw at all, locked or not: it has to register, and then its class is refused
        assertTrue(List.of("UNREGISTERED_SESSION", "UNAUTHORIZED_CLASS").contains(withdraw(r, SessionClass.GATEWAY, 1, 1, USD, ONE)));
        assertEquals(1_000_000 * ONE, r.engine.account(1).available(USD));
    }

    /** The sessions opened above are state too: what is compared is what a withdrawal could have changed. */
    private static byte[] moneyImage(final byte[] whole) {
        final var e = ReleaseTestSupport.restore(whole);
        return (e.account(1).available(USD) + "/" + e.account(1).locked(USD) + "/" + e.orders().requests().size()).getBytes();
    }

    @Test
    public void everythingElseOfAnAdminsWithdrawalStays() {
        final V3Rig r = funded();
        final long h = restingBuy(r, LEG);
        lock(r, 1, 1, 1);
        final long free = r.engine.account(1).available(USD);
        assertEquals("never below what is free, the hold is not touched", "INSUFFICIENT_FUNDS", withdraw(r, SessionClass.ADMIN, 1, 1, USD, free + 1));
        assertEquals("INVALID_AMOUNT", withdraw(r, SessionClass.ADMIN, 1, 1, USD, 0));
        assertEquals("INVALID_AMOUNT", withdraw(r, SessionClass.ADMIN, 1, 1, USD, -1));
        assertEquals("another asset", "INSUFFICIENT_FUNDS", withdraw(r, SessionClass.ADMIN, 1, 1, BTC, 1));
        assertEquals("ACK", withdraw(r, SessionClass.ADMIN, 1, 1, USD, free));
        assertEquals("REQUEST_ID_MISMATCH", withdraw(r, SessionClass.ADMIN, 1, 1, USD, free - 1));
        assertEquals("USD 0+" + 100 * ONE + " BTC 0+0", money(r, 1));
        assertNotNull(r.order(h));
        checkInvariants(r, "withdrawn");
    }

    /** The journal does not say who sent a record, so a correction needs an id to be found again by. */
    @Test
    public void aWithdrawalThroughTheLockNeedsARequestId() {
        final V3Rig r = funded();
        assertEquals("without a lock as ever", "ACK", withdraw(r, SessionClass.ADMIN, 0, 1, USD, ONE));
        lock(r, 1, 1, 1);
        final String before = money(r, 1);
        assertEquals("MISSING_REQUEST_ID", withdraw(r, SessionClass.ADMIN, 0, 1, USD, ONE));
        assertEquals(before, money(r, 1));
        lock(r, 1, 0, 1);
        assertEquals("withdrawals are not blocked", "ACK", withdraw(r, SessionClass.ADMIN, 0, 1, USD, ONE));
    }

    /**
     * A member that restores a snapshot of any moment and reads the rest of the log has the state of one that restored
     * another: the way of a member with its own snapshots and of one that starts from a shadow's.
     */
    @Test
    public void aSnapshotOfAnyMomentLeadsToTheSameState() {
        final long h = 1;
        final List<Consumer<V3Rig>> log = List.of(
                r -> assertEquals(h, restingBuy(r, LEG)),
                r -> skip(r, 63),
                r -> lock(r, 1, 1, 0),
                r -> quarantine(r, h),
                r -> assertTrue(exit(r, 1, 1, h)),
                r -> answer(r, h, UNKNOWN_LEG),
                r -> lock(r, 1, 1, 1),
                r -> assertTrue(exit(r, 2, 1, h)),
                r -> answer(r, h, UNKNOWN_LEG),
                r -> assertEquals("ACK", withdraw(r, SessionClass.ADMIN, 3, 1, USD, 5 * ONE)),
                r -> lock(r, 1, 0, 0));
        final V3Rig live = funded();
        byte[] end = null;
        for (int at = 0; at < log.size(); at++) {
            final V3Rig restored = live.fork();
            for (int i = at; i < log.size(); i++) {
                log.get(i).accept(restored);
            }
            assertNull(restored.order(h));
            assertEquals("USD " + 999_995 * ONE + "+0 BTC 0+0", money(restored, 1));
            final byte[] image = image(restored.engine);
            if (end != null) {
                assertArrayEquals("a snapshot before entry " + at, end, image);
            }
            end = image;
            log.get(at).accept(live);
        }
        assertEquals("USD " + 999_995 * ONE + "+0 BTC 0+0", money(live, 1));
    }

    @Test
    public void anImageWithTheMarkOutsideAnExitIsRefused() {
        for (final int flags : new int[] {CoreOrder.F_EXIT_ASKED, CoreOrder.F_EXIT_ASKED | CoreOrder.F_CANCEL_PENDING}) {
            final V3Rig r = funded();
            r.order(restingBuy(r, LEG)).set(flags);
            final byte[] image = image(r.engine);
            final IllegalStateException e = assertThrows(IllegalStateException.class, () -> ReleaseTestSupport.restore(image));
            assertTrue(e.getMessage(), e.getMessage().contains("asked quarantine exit without"));
        }
        assertEquals(Arrays.asList(1 << 11, (1 << 12) - 1), Arrays.asList(CoreOrder.F_EXIT_ASKED, CoreOrder.KNOWN_STATE_FLAGS));
    }

    @Test
    public void theAnswerThatAppliesStillEndsItWithoutALock() {
        final V3Rig r = funded();
        final long h = restingBuy(r, LEG);
        quarantine(r, h);
        assertTrue(exit(r, 1, 1, h));
        answer(r, h, APPLIED);
        assertNull(r.order(h));
        assertEquals(0, r.locked(1, USD));
        assertEquals(CoreRejectReason.NONE, r.all(CoreEngineEvent.OrderEvent.class).get(0).reason());
    }
}
