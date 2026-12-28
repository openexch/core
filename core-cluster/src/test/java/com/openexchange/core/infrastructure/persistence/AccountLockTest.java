// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.cluster.auth.ClusterPrincipal;
import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.domain.AccountLock;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.infrastructure.generated.AccountLockReason;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.auth.CoreSessionClasses;
import com.openexchange.core.infrastructure.generated.ExchangeHoldAction;
import com.openexchange.core.infrastructure.generated.ExchangeHoldEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.UserBalancesDecoder;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.Arrays;

import static com.openexchange.core.application.engine.feed.V3Rig.BTC;
import static com.openexchange.core.application.engine.feed.V3Rig.MKT;
import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static com.openexchange.core.application.engine.feed.V3Rig.USD;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/** SetAccountLock (79) as frames: what it refuses, what still goes through, and that every copy of the state has it. */
public class AccountLockTest {

    private static final int DEBT = 1, ABUSE = 2, OPERATOR = 3;
    private static final long CORR = 77;

    private final CoreFrameEncoders enc = new CoreFrameEncoders();

    /** User 1 has money and a resting buy (order 1), user 2 has coins. */
    private static V3Rig rig() {
        final V3Rig r = V3Rig.open();
        r.deposit(1, USD, 1_000 * ONE);
        r.deposit(2, BTC, 100 * ONE);
        r.create(r.limit(1, 0, 100 * ONE, 2 * ONE));
        r.ack(1, 0, 101);
        return r;
    }

    private static void send(final V3Rig r, final byte[] frame) {
        r.mark();
        r.demuxer.dispatchTrusted(new UnsafeBuffer(frame), 0, frame.length, r.now);
    }

    private String lock(final V3Rig r, final long request, final long user, final long expected, final int withdrawals,
                        final int orders, final int reason) {
        send(r, enc.accountLock(CORR, 7, request, user, expected, withdrawals, orders, reason));
        final CoreEngineEvent.AdminAck a = r.onlyAck();
        assertEquals(79, a.refTemplateId());
        assertEquals("only the answer goes out", 1, r.events().size());
        return a.result() + " " + Arrays.stream(CoreRejectReason.values()).filter(c -> c.code() == a.reason()).findFirst().orElseThrow()
                + " " + a.configVersion();
    }

    private String withdraw(final V3Rig r, final long request, final long user, final long amount) {
        send(r, enc.withdraw(CORR, user, USD, amount, 8, request));
        for (final CoreEngineEvent e : r.events()) {
            if (e instanceof CoreEngineEvent.WithdrawAck a) {
                return a.duplicate() ? "ACK AGAIN" : "ACK";
            }
            if (e instanceof CoreEngineEvent.WithdrawReject w) {
                assertEquals("a refusal is the only event", 1, r.events().size());
                return w.reason().name();
            }
        }
        throw new AssertionError(r.events());
    }

    private String create(final V3Rig r, final long request, final long user, final int side) {
        send(r, enc.create(CORR, user, 0, 9, request, MKT, side, 0, 0, 100 * ONE, ONE, 0, 0, 0, 0, 0));
        return orderAnswer(r);
    }

    private static String orderAnswer(final V3Rig r) {
        final var no = r.all(CoreEngineEvent.OrderReject.class);
        assertEquals("one answer: " + r.events(), 1, no.size() + r.all(CoreEngineEvent.OrderAck.class).size());
        return no.isEmpty() ? "TAKEN" : no.get(0).reason().name();
    }

    private static byte[] image(final V3Rig r) {
        final ExpandableArrayBuffer out = new ExpandableArrayBuffer();
        final int length = BalanceSnapshotCodec.serialize(r.engine, out, 0);
        final byte[] bytes = new byte[length];
        out.getBytes(0, bytes);
        return bytes;
    }

    @Test
    public void aBlockedWithdrawalMovesNothingAndWorksAfterTheUnlock() {
        final V3Rig r = rig();
        assertEquals("ACK", withdraw(r, 1, 1, 10 * ONE));
        assertEquals("ACCEPTED NONE 1", lock(r, 1, 1, 0, 1, 0, DEBT));
        final byte[] before = image(r);
        assertEquals("ACCOUNT_LOCKED", withdraw(r, 2, 1, 10 * ONE));
        assertEquals("no more than the balance either", "ACCOUNT_LOCKED", withdraw(r, 3, 1, 1_000_000 * ONE));
        assertArrayEquals("nothing was booked and nothing remembered", before, image(r));
        assertEquals("accepted before the lock: its answer stays", "ACK AGAIN", withdraw(r, 1, 1, 10 * ONE));
        assertEquals("REQUEST_ID_MISMATCH", withdraw(r, 1, 1, 11 * ONE));
        assertEquals("orders are not blocked", "TAKEN", create(r, 4, 1, 0));
        assertEquals("nobody else is", "INSUFFICIENT_FUNDS", withdraw(r, 5, 2, ONE));
        assertEquals("ACCEPTED NONE 2", lock(r, 2, 1, 1, 0, 0, 0));
        assertEquals("the same request id", "ACK", withdraw(r, 2, 1, 10 * ONE));
    }

    @Test
    public void blockedNewOrdersLetEverythingElseThrough() {
        final V3Rig r = rig();
        r.create(r.limit(1, 0, 90 * ONE, ONE));
        r.ack(2, 0, 102);
        assertEquals("ACCEPTED NONE 1", lock(r, 1, 1, 0, 0, 1, ABUSE));
        final byte[] before = image(r);
        assertEquals("ACCOUNT_LOCKED", create(r, 1, 1, 0));
        send(r, enc.amend(CORR, 1, 1, 9, 2, 0, ONE));
        assertEquals("an amend to a smaller quantity as well", "ACCOUNT_LOCKED", orderAnswer(r));
        assertArrayEquals("nothing was held, counted or remembered", before, image(r));
        send(r, enc.cancel(CORR, 1, 2, 9, 3));
        assertEquals("a cancel is taken", "TAKEN", orderAnswer(r));
        assertEquals("ACK", withdraw(r, 4, 1, ONE));
        r.deposit(1, USD, 5 * ONE);
        // the resting order fills: user 2 sells into it
        final long held = r.locked(1, USD);
        final long sell = r.create(r.limit(2, 1, 100 * ONE, ONE));
        r.ack(sell, 0, 202);
        assertEquals("another user's order", 3, sell);
        assertTrue(r.trade(1, sell, 202, 2, 1, 101, 1, 100 * ONE, ONE, false));
        assertTrue("the fill was booked", r.locked(1, USD) < held);
        assertEquals("the coins of the fill arrive", ONE, r.engine.account(1).available(BTC));
        assertEquals("ACCEPTED NONE 2", lock(r, 2, 1, 1, 0, 0, 0));
        assertEquals("the same request id", "TAKEN", create(r, 1, 1, 0));
    }

    /** Missing withdrawals of a customer are booked first, then the account is locked. */
    @Test
    public void aWithdrawalThatIsBookedAfterTheLockIsRefusedLikeAnyOther() {
        final V3Rig r = rig();
        assertEquals("ACK", withdraw(r, 1, 1, 100 * ONE));
        assertEquals("ACK", withdraw(r, 2, 1, 200 * ONE));
        assertEquals("ACCEPTED NONE 1", lock(r, 1, 1, 0, 1, 1, DEBT));
        assertEquals("a row that comes late", "ACCOUNT_LOCKED", withdraw(r, 3, 1, 50 * ONE));
        assertEquals("a row that is read again", "ACK AGAIN", withdraw(r, 2, 1, 200 * ONE));
        assertEquals("ACCEPTED NONE 2", lock(r, 2, 1, 1, 0, 0, 0));
        assertEquals("ACK", withdraw(r, 3, 1, 50 * ONE));
    }

    @Test
    public void aLateRepeatNeverUndoesANewerDecision() {
        final V3Rig r = rig();
        assertEquals("ACCEPTED NONE 1", lock(r, 1, 1, 0, 1, 1, OPERATOR));
        assertEquals("DUPLICATE NONE 1", lock(r, 1, 1, 0, 1, 1, OPERATOR));
        assertEquals("ACCEPTED NONE 2", lock(r, 2, 1, 1, 0, 0, 0));
        assertEquals("the first lock again", "STALE NONE 2", lock(r, 1, 1, 0, 1, 1, OPERATOR));
        assertEquals("ACCEPTED NONE 3", lock(r, 3, 1, 2, 1, 0, DEBT));
        final byte[] before = image(r);
        assertEquals("the unlock again", "STALE NONE 3", lock(r, 2, 1, 1, 0, 0, 0));
        assertEquals("a version nobody has seen", "STALE NONE 3", lock(r, 4, 1, 4, 0, 0, 0));
        assertEquals("the last id with other values", "REJECTED REQUEST_ID_PAYLOAD_MISMATCH 3", lock(r, 3, 1, 2, 0, 0, 0));
        assertEquals("the last id with another version", "REJECTED REQUEST_ID_PAYLOAD_MISMATCH 3", lock(r, 3, 1, 3, 1, 0, DEBT));
        assertArrayEquals(before, image(r));
        assertEquals("ACCOUNT_LOCKED", withdraw(r, 1, 1, ONE));
    }

    @Test
    public void aValueThatIsNoneIsRefusedAndNeverTakenForAnother() {
        final V3Rig r = rig();
        final byte[] before = image(r);
        final int[][] bad = {{2, 0, DEBT}, {0, 2, DEBT}, {255, 1, DEBT}, {1, 255, DEBT}, {1, 1, 4}, {1, 1, 255}, // outside the enums
            {1, 0, 0}, {0, 1, 0}, {0, 0, DEBT}}; // a block without a reason, a reason without a block
        for (final int[] b : bad) {
            assertEquals(Arrays.toString(b), "REJECTED INVALID 0", lock(r, 1, 1, 0, b[0], b[1], b[2]));
        }
        send(r, enc.accountLock(CORR, 0, 0, 1, 0, 1, 1, DEBT));
        assertEquals("no request id", CoreRejectReason.INVALID.code(), r.onlyAck().reason());
        assertEquals("REJECTED UNKNOWN_USER 0", lock(r, 1, 3, 0, 1, 1, DEBT));
        assertNull("no account was made", r.engine.account(3));
        assertArrayEquals(before, image(r));
        assertEquals(0, r.engine.lockedAccounts());
    }

    @Test
    public void onlyAnAdminMayLock() {
        for (final SessionClass cls : new SessionClass[] {SessionClass.GATEWAY, SessionClass.TREASURY, SessionClass.TOOL,
            SessionClass.BRIDGE, SessionClass.FORWARDER, SessionClass.ADMIN}) {
            final V3Rig r = rig();
            r.openSession(500, cls);
            final byte[] f = enc.accountLock(CORR, 7, 1, 1, 0, 1, 1, DEBT);
            r.mark();
            r.demuxer.dispatch(500, new UnsafeBuffer(f), 0, f.length, r.now);
            assertEquals(cls.name(), cls == SessionClass.ADMIN ? 1 : 0, r.engine.lockedAccounts());
        }
    }

    /** An ADMIN key can be limited to users: it locks those and nobody else. */
    @Test
    public void anAdminOfOtherUsersMayNotLock() {
        final V3Rig r = rig();
        r.engine.sessions().open(500, ClusterPrincipal.forUsers(CoreSessionClasses.toKit(SessionClass.ADMIN), 4, 2, 9).encode());
        final byte[] before = image(r);
        final byte[] other = enc.accountLock(CORR, 7, 1, 1, 0, 1, 1, DEBT);
        r.mark();
        r.demuxer.dispatch(500, new UnsafeBuffer(other), 0, other.length, r.now);
        final CoreEngineEvent.OrderReject no = r.all(CoreEngineEvent.OrderReject.class).get(0);
        assertEquals("NOT_OWNER 79 77 1", no.reason() + " " + no.refTemplateId() + " " + no.correlationId() + " " + no.userId());
        assertArrayEquals(before, image(r));
        final byte[] own = enc.accountLock(CORR, 7, 1, 2, 0, 1, 1, DEBT);
        r.mark();
        r.demuxer.dispatch(500, new UnsafeBuffer(own), 0, own.length, r.now);
        assertEquals(AdminResult.ACCEPTED, r.onlyAck().result());
        assertEquals(1, r.engine.lockedAccounts());
    }

    @Test
    public void aHeldExchangeTakesALock() {
        final V3Rig r = rig();
        final UnsafeBuffer b = new UnsafeBuffer(new byte[128]);
        new ExchangeHoldEncoder().wrapAndApplyHeader(b, 0, new MessageHeaderEncoder()).correlationId(CORR)
                .action(ExchangeHoldAction.HOLD).restoreId("restore-0001");
        send(r, Arrays.copyOf(b.byteArray(), MessageHeaderEncoder.ENCODED_LENGTH + ExchangeHoldEncoder.BLOCK_LENGTH));
        assertEquals(AdminResult.ACCEPTED, r.onlyAck().result());
        assertEquals("ACCEPTED NONE 1", lock(r, 1, 1, 0, 1, 1, DEBT));
        assertEquals("the hold is named first", "EXCHANGE_HELD", withdraw(r, 1, 1, ONE));
    }

    @Test
    public void theAnswerToABalanceQuestionShowsTheLock() {
        final V3Rig r = rig();
        assertEquals("0 FALSE FALSE NONE", shown(r, 1));
        lock(r, 1, 1, 0, 1, 0, DEBT);
        assertEquals("1 TRUE FALSE UNSETTLED_DEBT", shown(r, 1));
        lock(r, 2, 1, 1, 0, 1, ABUSE);
        assertEquals("2 FALSE TRUE SUSPECTED_ABUSE", shown(r, 1));
        lock(r, 3, 1, 2, 1, 1, OPERATOR);
        assertEquals("3 TRUE TRUE OPERATOR", shown(r, 1));
        lock(r, 4, 1, 3, 0, 0, 0);
        assertEquals("4 FALSE FALSE NONE", shown(r, 1));
        assertEquals("0 FALSE FALSE NONE", shown(r, 2));
        assertEquals("nobody", "0 FALSE FALSE NONE", shown(r, 9));
        assertEquals("the enum of the wire is the range the engine takes", AccountLock.REASON_MAX + 2, AccountLockReason.values().length);
    }

    private static String shown(final V3Rig r, final long user) {
        final String[] out = new String[1];
        final CoreEventPublisher p = new CoreEventPublisher((buffer, offset, length, channel, routing) -> {
            final UserBalancesDecoder d = new UserBalancesDecoder().wrapAndApplyHeader(buffer, offset, new MessageHeaderDecoder());
            out[0] = d.lockVersion() + " " + d.withdrawalsBlocked() + " " + d.newOrdersBlocked() + " " + d.lockReason();
            assertEquals(user, d.userId());
            assertEquals(BoolFlag.TRUE == d.known(), r.engine.account(user) != null);
        });
        p.onUserBalances(CORR, user, r.engine.account(user) != null, 5, r.engine.account(user));
        return out[0];
    }

    @Test
    public void aRestoredMemberHasTheSameLocks() {
        final V3Rig r = rig();
        r.deposit(3, USD, ONE);
        lock(r, 1, 3, 0, 1, 1, OPERATOR);
        lock(r, 2, 1, 0, 1, 0, DEBT);
        lock(r, 3, 2, 0, 0, 1, ABUSE);
        lock(r, 4, 2, 1, 0, 0, 0);
        assertEquals("one was unlocked again", 2, r.engine.lockedAccounts());
        assertEquals(3, r.engine.accountLockCount());
        final V3Rig f = r.fork();
        assertArrayEquals("written, read, written", image(r), image(f));
        assertEquals(2, f.engine.lockedAccounts());
        for (long u = 1; u <= 3; u++) {
            assertEquals(r.engine.account(u).lock(), f.engine.account(u).lock());
        }
        assertEquals("ACCOUNT_LOCKED", withdraw(f, 1, 1, ONE));
        assertEquals("the last request is known", "DUPLICATE NONE 2", lock(f, 4, 2, 1, 0, 0, 0));
        assertEquals("the version goes on", "ACCEPTED NONE 3", lock(f, 5, 2, 2, 0, 1, ABUSE));
    }

    @Test
    public void aDamagedSectionIsRefused() {
        final V3Rig r = rig();
        lock(r, 1, 1, 0, 1, 0, DEBT);
        lock(r, 2, 2, 0, 0, 1, ABUSE);
        final byte[] good = image(r);
        final int at = good.length - 4 - 2 * BalanceSnapshotCodec.ACCOUNT_LOCK_BYTES; // the last section
        assertEquals(2, new UnsafeBuffer(good).getInt(at));
        refused(good, at, 3);
        refused(good, at, 1);
        refused(good, at, -1);
        final int first = at + 4, second = first + BalanceSnapshotCodec.ACCOUNT_LOCK_BYTES;
        refusedLong(good, first, 9); // no account
        refusedLong(good, first, 2); // not ascending
        refused(good, first + 8, 0); // no version
        for (final int[] b : new int[][] {{28, 2}, {29, 2}, {29, -1}, {30, 0}, {30, 4}, {30, -1}, {28, 0}}) {
            final byte[] bad = good.clone();
            bad[first + b[0]] = (byte) b[1];
            assertRefused(Arrays.toString(b), bad);
        }
        final byte[] noId = good.clone();
        new UnsafeBuffer(noId).setMemory(second + 12, 16, (byte) 0);
        assertRefused("no request id", noId);
    }

    private static void refused(final byte[] good, final int at, final int value) {
        final byte[] bad = good.clone();
        new UnsafeBuffer(bad).putInt(at, value);
        assertRefused(at + " = " + value, bad);
    }

    private static void refusedLong(final byte[] good, final int at, final long value) {
        final byte[] bad = good.clone();
        new UnsafeBuffer(bad).putLong(at, value);
        assertRefused(at + " = " + value, bad);
    }

    private static void assertRefused(final String what, final byte[] bad) {
        final var e = new com.openexchange.core.application.engine.CoreEngine(com.openexchange.core.TestClusterTime.US);
        final IllegalStateException x = assertThrows(what, IllegalStateException.class,
                () -> BalanceSnapshotCodec.deserialize(new UnsafeBuffer(bad), 0, bad.length, e));
        assertTrue(x.getMessage(), x.getMessage().contains("ACCOUNT_LOCKS"));
    }

    /** The reason of a refused withdrawal has its own value on the wire. */
    @Test
    public void theReasonsOnTheWire() {
        assertEquals(13, com.openexchange.core.infrastructure.generated.RejectReason.ACCOUNT_LOCKED.value());
        assertEquals(RejectReason.ACCOUNT_LOCKED.name(), com.openexchange.core.infrastructure.generated.RejectReason.get((short) 13).name());
        assertEquals(60, CoreRejectReason.ACCOUNT_LOCKED.code());
        assertEquals("ACCOUNT_LOCKED", com.openexchange.core.infrastructure.generated.CoreRejectReason.get((short) 60).name());
        assertEquals("UNKNOWN_USER", com.openexchange.core.infrastructure.generated.CoreRejectReason.get((short) 61).name());
    }
}
