// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.hold;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.CoreLimits;
import com.openexchange.core.application.engine.config.TestBuilds;
import com.openexchange.core.application.engine.feed.V3Rig;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.application.engine.order.OrderEngine;
import com.openexchange.core.application.engine.order.ReleaseTestSupport;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.CoreEngineEvent.AdminAck;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.infrastructure.generated.CoreLimitsSetEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static com.openexchange.core.application.engine.feed.V3Rig.ONE;
import static com.openexchange.core.application.engine.feed.V3Rig.USD;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/** The bounds of the limits record, the remembered requests and the limits of a sweep in an exchange that is held or cancels only. */
public class HoldAndLimitsTest {

    private static final int GLOBAL = OrderEntryGate.GLOBAL;
    private static final String ID = "restore-0001";
    private static final long SECOND = 1_000_000L, MINUTE = 60 * SECOND;
    /** More than one sweep takes. */
    private static final int MANY = 2 * com.openexchange.core.application.engine.time.DeadlineIndex.MOST_ORDERS + 44;

    private static final long ORDER_TTL = CoreLimits.DEFAULT_ORDER_REQUEST_TTL_MS, MONEY_TTL = CoreLimits.DEFAULT_MONEY_REQUEST_TTL_MS;

    private static AdminAck hold(final V3Rig r, final boolean lift) {
        return hold(r, lift, ID);
    }

    private static AdminAck hold(final V3Rig r, final boolean lift, final String id) {
        r.mark();
        r.engine.applyExchangeHold(1, lift, id, r.now);
        assertEquals(AdminResult.ACCEPTED, r.onlyAck().result());
        return r.onlyAck();
    }

    private static AdminAck gate(final V3Rig r, final GateState state, final GateReason reason) {
        r.mark();
        r.adminGate(GLOBAL, state, reason);
        return r.onlyAck();
    }

    private static void open(final V3Rig r) {
        assertEquals(AdminResult.ACCEPTED, gate(r, GateState.OPEN, GateReason.ADMIN).result());
        assertEquals(0, r.globalReasons());
    }

    /** The record as a frame: what a hold refuses is judged before the decoder and again in the engine. */
    private static AdminAck limits(final V3Rig r, final long version, final long orderTtl, final long moneyTtl, final int ring,
                                   final int remembered, final int users, final int openOrders) {
        final UnsafeBuffer b = new UnsafeBuffer(new byte[128]);
        final int length = new CoreLimitsSetEncoder().wrapAndApplyHeader(b, 0, new MessageHeaderEncoder()).correlationId(7)
                .configVersion(version).orderRequestTtlMs(orderTtl).moneyRequestTtlMs(moneyTtl).orderEventRingCapacity(ring)
                .maxRememberedRequests(remembered).maxUsers(users).maxOpenOrders(openOrders).encodedLength();
        r.mark();
        r.demuxer.dispatchTrusted(b, 0, MessageHeaderEncoder.ENCODED_LENGTH + length, r.now);
        return r.onlyAck();
    }

    private static AdminAck bounds(final V3Rig r, final long version, final int users, final int openOrders) {
        return limits(r, version, ORDER_TTL, MONEY_TTL, r.engine.limits().orderEventRingCapacity(), V3Genesis.REMEMBERED, users,
                openOrders);
    }

    private static void is(final AdminAck a, final CoreRejectReason reason) {
        assertEquals(a.toString(), AdminResult.REJECTED, a.result());
        assertEquals(a.toString(), reason.code(), a.reason());
    }

    private static Object deposit(final V3Rig r, final long user, final long request) {
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setUserId(user);
        d.setAssetId(USD);
        d.setAmount(1_000 * ONE);
        d.setRequestIdHigh(0x55);
        d.setRequestIdLow(request);
        r.mark();
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, r.now);
        if (r.count(CoreEngineEvent.DepositReject.class) != 0) {
            return r.first(CoreEngineEvent.DepositReject.class).reason();
        }
        return r.first(CoreEngineEvent.DepositAck.class).duplicate() ? "duplicate" : "booked";
    }

    private static CoreRejectReason create(final V3Rig r, final CreateOrderCommand c) {
        r.mark();
        r.engine.orders().applyCreate(c, r.now);
        return r.count(CoreEngineEvent.OrderReject.class) == 0 ? CoreRejectReason.NONE
                : r.first(CoreEngineEvent.OrderReject.class).reason();
    }

    private static byte[] image(final V3Rig r) {
        return ReleaseTestSupport.image(r.engine);
    }

    // ---------------------------------------------------------------- the bounds

    /** Every place is taken when the exchange is restored: it gets room while it is still held, then it opens and takes more. */
    @Test
    public void aFullExchangeThatIsHeldGetsRoomBeforeTheLift() {
        final V3Rig r = ReleaseTestSupport.funded();
        ReleaseTestSupport.restingBuy(r, 101);
        final int users = r.engine.accountCount(), orders = r.engine.orders().openOrderPlaces();
        V3Genesis.boundUsersAndOrders(r.engine, users, orders);
        final CreateOrderCommand more = r.limit(1, 0, 90 * ONE, ONE);
        assertEquals(RejectReason.TOO_MANY_USERS, deposit(r, 9, 1));
        assertEquals(CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(r, more));
        hold(r, false);
        final V3Rig restored = r.fork();
        for (final V3Rig x : new V3Rig[] {r, restored}) {
            final long money = x.engine.getJournalSeq();
            final int ring = x.engine.limits().orderEventRingCapacity(), n = V3Genesis.REMEMBERED;
            final byte[] before = image(x);
            is(bounds(x, 1, users - 1, orders), CoreRejectReason.EXCHANGE_HELD);
            is(bounds(x, 1, users + 1, orders - 1), CoreRejectReason.EXCHANGE_HELD);
            is(limits(x, 1, ORDER_TTL, MONEY_TTL, ring, n - 1, users + 1, orders + 1), CoreRejectReason.EXCHANGE_HELD);
            is(limits(x, 1, ORDER_TTL + 1, MONEY_TTL, ring, n, users + 1, orders + 1), CoreRejectReason.EXCHANGE_HELD);
            is(limits(x, 1, ORDER_TTL, MONEY_TTL + 1, ring, n, users + 1, orders + 1), CoreRejectReason.EXCHANGE_HELD);
            is(limits(x, 1, ORDER_TTL, MONEY_TTL, ring - 1, n, users + 1, orders + 1), CoreRejectReason.EXCHANGE_HELD);
            is(bounds(x, 1, CoreLimits.MAX_USERS + 1, orders + 1), CoreRejectReason.INVALID);
            assertArrayEquals("nothing changed", before, image(x));

            assertEquals(AdminResult.ACCEPTED, bounds(x, 1, users + 1, orders + 1).result());
            assertEquals(AdminResult.DUPLICATE, bounds(x, 1, users + 1, orders + 1).result());
            assertEquals(AdminResult.STALE, bounds(x, 1, users + 2, orders + 1).result());
            assertEquals("no money moved", money, x.engine.getJournalSeq());
            assertTrue(x.engine.hold().held());
            assertEquals("and it is still held", RejectReason.EXCHANGE_HELD, deposit(x, 9, 1));
            assertEquals(CoreRejectReason.EXCHANGE_HELD, create(x, more));

            hold(x, true);
            assertEquals("the deposits before the opening", "booked", deposit(x, 9, 1));
            open(x);
            assertEquals(CoreRejectReason.NONE, create(x, more));
            assertEquals(CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(x, x.limit(1, 0, 90 * ONE, ONE)));
            assertEquals("an open one takes any record", AdminResult.ACCEPTED,
                    limits(x, 2, ORDER_TTL + 1, MONEY_TTL, ring, n, users + 1, orders + 1).result());
        }
        assertArrayEquals(ReleaseTestSupport.image(ReleaseTestSupport.restore(image(r))), image(r));
    }

    @Test
    public void aSealedExchangeTakesNoRecord() {
        final V3Rig r = ReleaseTestSupport.funded();
        hold(r, false);
        r.mark();
        r.engine.applyExchangeSeal(2, ID, "successor-0001", r.engine.getJournalSeq(), r.engine.holdView().missing(), r.now);
        assertEquals(AdminResult.ACCEPTED, r.onlyAck().result());
        for (final V3Rig x : new V3Rig[] {r, r.fork()}) {
            final byte[] before = image(x);
            is(bounds(x, 1, V3Genesis.USERS + 1, V3Genesis.OPEN_ORDERS + 1), CoreRejectReason.EXCHANGE_SEALED);
            is(bounds(x, 1, V3Genesis.USERS, V3Genesis.OPEN_ORDERS), CoreRejectReason.EXCHANGE_SEALED);
            is(bounds(x, 1, 1, 1), CoreRejectReason.EXCHANGE_SEALED);
            assertEquals(RejectReason.EXCHANGE_SEALED, deposit(x, 9, 1));
            assertArrayEquals(before, image(x));
        }
    }

    /** Before the first opening: a hold and a missing forwarder change nothing about what may be raised. */
    @Test
    public void beforeTheFirstOpeningTheBoundsMayBeRaisedInEveryState() {
        final V3Rig r = V3Rig.preGenesis();
        r.engine.applyCoreConfig(V3Genesis.config(V3Genesis.GENESIS_CONFIG_VERSION, 5), r.now); // no forwarder and no bridge
        hold(r, false);
        is(bounds(r, 1, 1, 1), CoreRejectReason.EXCHANGE_HELD); // the first record names times too: after the lift
        assertEquals("nothing can be sent again before a record", RejectReason.EXCHANGE_HELD, deposit(r, 1, 1));
        hold(r, true);
        assertEquals(RejectReason.LIMITS_MISSING, deposit(r, 1, 1));
        is(gate(r, GateState.OPEN, GateReason.ADMIN), CoreRejectReason.LIMITS_MISSING);
        assertEquals(AdminResult.ACCEPTED, bounds(r, 1, 1, 1).result());
        assertEquals("booked", deposit(r, 1, 1));
        assertEquals(RejectReason.TOO_MANY_USERS, deposit(r, 2, 2));

        r.now += CoreEngine.NO_MATCHING_AFTER_SECONDS * SECOND;
        r.engine.sweep(r.now);
        assertTrue(r.globalHas(GateReason.NO_MATCHING) && r.globalHas(GateReason.GENESIS));
        is(limits(r, 2, ORDER_TTL + 1, MONEY_TTL, r.engine.limits().orderEventRingCapacity(), V3Genesis.REMEMBERED, 2, 1),
                CoreRejectReason.GATE_CLOSED);
        assertEquals("nothing matches", AdminResult.ACCEPTED, bounds(r, 2, 2, 1).result());
        assertEquals("booked", deposit(r, 2, 2));
        hold(r, false, "restore-0002");
        assertEquals("and held", AdminResult.ACCEPTED, bounds(r, 3, 3, 1).result());
        hold(r, true, "restore-0002");
        assertEquals("booked", deposit(r, 3, 3));
        is(gate(r, GateState.OPEN, GateReason.ADMIN), CoreRejectReason.ME_LANE_INACTIVE);
        assertTrue(r.bindFresh());
        is(gate(r, GateState.OPEN, GateReason.ADMIN), CoreRejectReason.NO_MATCHING);
        assertArrayEquals(image(r), image(r.fork()));
    }

    @Test
    public void anExchangeThatOnlyCancelsTakesEveryRecord() {
        final V3Rig r = ReleaseTestSupport.funded();
        cancelsOnly(r);
        assertEquals(AdminResult.ACCEPTED, bounds(r, 1, V3Genesis.USERS + 1, V3Genesis.OPEN_ORDERS - 1).result());
        assertEquals("a lower one too: it has been open", AdminResult.ACCEPTED, bounds(r, 2, 100, 100).result());
        is(bounds(r, 3, 1, 100), CoreRejectReason.LIMIT_BELOW_USE);
    }

    /** Bound to a table of 100,000: 79,999 open orders are taken and 80,000 are not, whatever closes the gate. */
    @Test
    public void aRecordWithMoreOpenOrdersThanTheTableIsForIsRefused() {
        final V3Rig r = V3Rig.openWithCapacity(100_000);
        assertEquals(AdminResult.ACCEPTED, bounds(r, 1, V3Genesis.USERS, 79_998).result());
        final byte[] before = image(r);
        final AdminAck refused = bounds(r, 2, V3Genesis.USERS, 80_000);
        is(refused, CoreRejectReason.LIMIT_ABOVE_MATCH);
        assertEquals("the recorded version", 1L, refused.configVersion());
        assertArrayEquals("nothing changed", before, image(r));
        final V3Rig restored = r.fork();
        for (final V3Rig x : new V3Rig[] {r, restored}) {
            assertEquals(AdminResult.ACCEPTED, bounds(x, 2, V3Genesis.USERS, 79_999).result());
            hold(x, false);
            is(bounds(x, 3, V3Genesis.USERS, 80_000), CoreRejectReason.LIMIT_ABOVE_MATCH);
            hold(x, true);
            open(x);
            is(bounds(x, 3, V3Genesis.USERS, CoreLimits.MAX_OPEN_ORDERS), CoreRejectReason.LIMIT_ABOVE_MATCH);
            assertEquals(79_999, x.engine.limits().maxOpenOrders());
        }
        assertArrayEquals(image(r), image(restored));
    }

    /** Nobody knows the table before the binding: the record is taken, the opening is not, and no other record helps. */
    @Test
    public void aRecordFromBeforeTheBindingThatDoesNotFitKeepsTheExchangeClosed() {
        for (final int openOrders : new int[] {V3Genesis.OPEN_ORDERS, V3Genesis.OPEN_ORDERS + 1}) {
            final V3Rig r = V3Rig.unbound();
            V3Genesis.boundUsersAndOrders(r.engine, 1, 1);
            assertEquals(AdminResult.ACCEPTED, bounds(r, 1, V3Genesis.USERS, openOrders).result());
            is(gate(r, GateState.OPEN, GateReason.ADMIN), CoreRejectReason.ME_LANE_INACTIVE);
            assertTrue(r.bindFresh());
            final V3Rig restored = r.fork();
            for (final V3Rig x : new V3Rig[] {r, restored}) {
                if (openOrders == V3Genesis.OPEN_ORDERS) {
                    open(x);
                    continue;
                }
                is(gate(x, GateState.OPEN, GateReason.ADMIN), CoreRejectReason.LIMIT_ABOVE_MATCH);
                assertTrue(x.globalHas(GateReason.GENESIS));
                is(bounds(x, 2, V3Genesis.USERS, V3Genesis.OPEN_ORDERS), CoreRejectReason.GATE_CLOSED);
                hold(x, false);
                hold(x, true);
                assertTrue("no lift opens it", x.globalHas(GateReason.GENESIS));
                is(gate(x, GateState.OPEN, GateReason.ADMIN), CoreRejectReason.LIMIT_ABOVE_MATCH);
            }
            assertArrayEquals(image(r), image(restored));
        }
    }

    /** An image of an opened exchange whose bound does not fit is refused: the restore may not open what the opening refuses. */
    @Test
    public void anOpenedExchangeWithABoundThatDoesNotFitIsNotRestored() {
        final V3Rig r = V3Rig.open();
        r.fork();
        V3Genesis.boundUsersAndOrders(r.engine, V3Genesis.USERS, V3Genesis.OPEN_ORDERS + 1);
        try {
            r.fork();
        } catch (final IllegalStateException e) {
            assertTrue(e.getMessage(), e.getMessage().contains("80 percent of the matching engine's table of 4096"));
            return;
        }
        org.junit.Assert.fail("restored");
    }

    /**
     * Ended orders keep their places until the matching engine has confirmed the release. Restored with every place taken by
     * them, the exchange lifts, opens and cancels; only a new order waits, for a confirmation or for a higher bound.
     */
    @Test
    public void aBacklogOfReleasesStopsNeitherTheOpeningNorACancel() {
        final V3Rig r = ReleaseTestSupport.funded();
        r.tick(1, 99 * ONE, 101 * ONE, V3Rig.EPOCH);
        final List<Long> ended = new ArrayList<>();
        for (int i = 0; i < MANY; i++) {
            final CreateOrderCommand stop = r.limit(2, 1, 0L, ONE / 100);
            stop.orderType = OrderEngine.TYPE_STOP_LOSS;
            stop.stopPrice = 90 * ONE;
            r.now += 20_000; // below the rate limit
            ended.add(r.create(stop));
            ReleaseTestSupport.cancel(r, 2, ended.get(i));
        }
        final long live = ReleaseTestSupport.restingBuy(r, 101), stays = ReleaseTestSupport.restingBuy(r, 102);
        for (final long o : new long[] {live, stays}) { // the releases of the answered creates are confirmed
            final var b = ReleaseTestSupport.entry(r, o);
            if (b != null) {
                r.releaseEntry(o, b.floor, b.scope, ReleaseTestSupport.R_APPLIED);
            }
        }
        assertEquals(MANY, r.engine.orders().backlog().size());
        final int places = r.engine.orders().openOrderPlaces();
        assertEquals(MANY + 2, places);
        V3Genesis.boundUsersAndOrders(r.engine, V3Genesis.USERS, places);
        hold(r, false);
        final V3Rig restored = r.fork();
        for (final V3Rig x : new V3Rig[] {r, restored}) {
            assertEquals(places, x.engine.orders().openOrderPlaces());
            x.now += MINUTE;
            hold(x, true);
            open(x);
            x.mark();
            ReleaseTestSupport.cancel(x, 1, live);
            assertEquals(0, x.count(CoreEngineEvent.OrderReject.class));
            assertEquals("the cancel is sent", 1, ReleaseTestSupport.dispatches(x, DispatchKind.CANCEL).size());
            final CreateOrderCommand c = x.limit(1, 0, 90 * ONE, ONE);
            assertEquals(CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(x, c));
            is(bounds(x, 1, V3Genesis.USERS, places - 1), CoreRejectReason.LIMIT_BELOW_USE);
            final var b = ReleaseTestSupport.entry(x, ended.get(0));
            x.releaseEntry(ended.get(0), b.floor, b.scope, ReleaseTestSupport.R_APPLIED);
            assertEquals("one confirmed, one place", CoreRejectReason.NONE, create(x, c));
            assertEquals(CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(x, x.limit(1, 0, 90 * ONE, ONE)));
            assertEquals(AdminResult.ACCEPTED, bounds(x, 1, V3Genesis.USERS, places + 1).result());
            assertEquals(CoreRejectReason.NONE, create(x, x.limit(1, 0, 90 * ONE, ONE)));
            ReleaseTestSupport.checkInvariants(x, "at the end");
        }
    }

    // ---------------------------------------------------------------- the remembered requests

    /** Held long past its time: the repeat gets the old answer, before and after the lift, and nothing is booked twice. */
    @Test
    public void aRepeatOfADueRequestStaysADuplicateWhileHeld() {
        final V3Rig r = ReleaseTestSupport.funded();
        final long over = r.now;
        assertEquals("booked", deposit(r, 1, 1));
        r.now = over + MONEY_TTL * 1_000 - SECOND; // a second is left
        assertEquals("booked", deposit(r, 1, 2));
        hold(r, false);
        final long money = r.total(1, USD);
        r.now += 10 * MONEY_TTL * 1_000;
        for (final V3Rig x : new V3Rig[] {r, r.fork()}) {
            x.engine.observeLogTime(x.now);
            final byte[] before = image(x);
            for (int i = 0; i < 2; i++) {
                assertEquals("duplicate", deposit(x, 1, 1));
                assertEquals("duplicate", deposit(x, 1, 2));
            }
            assertArrayEquals("a repeat forgets nothing", before, image(x));
            hold(x, true);
            assertEquals("duplicate", deposit(x, 1, 1));
            x.now += SECOND - 1;
            assertEquals("duplicate", deposit(x, 1, 1));
            assertEquals(money, x.total(1, USD));
            x.now += 1;
            assertEquals("its second is over", "booked", deposit(x, 1, 1));
            assertEquals("duplicate", deposit(x, 1, 2));
        }
    }

    /** What was over before the hold began is over in it too, and its row stays until the lift. */
    @Test
    public void aRequestThatWasOverBeforeTheHoldIsNew() {
        final V3Rig r = ReleaseTestSupport.funded();
        assertEquals("booked", deposit(r, 1, 1));
        r.now += MONEY_TTL * 1_000; // no sweep has come
        hold(r, false);
        r.now += MINUTE;
        for (final V3Rig x : new V3Rig[] {r, r.fork()}) {
            x.engine.observeLogTime(x.now);
            final byte[] before = image(x);
            assertEquals(RejectReason.EXCHANGE_HELD, deposit(x, 1, 1));
            assertNotNull(x.engine.orders().requests().get(1, 0x55, 1));
            assertArrayEquals(before, image(x));
            hold(x, true);
            assertNull(x.engine.orders().requests().get(1, 0x55, 1));
            assertEquals("booked", deposit(x, 1, 1));
        }
    }

    // ---------------------------------------------------------------- more than one sweep takes

    private static List<Long> creates(final V3Rig r) {
        final List<Long> ids = new ArrayList<>();
        final long ends = r.now + 10 * MINUTE;
        for (int i = 0; i < MANY; i++) {
            final CreateOrderCommand c = r.limit(1 + 2 * (i % 2), 0, 100 * ONE, ONE / 100);
            c.timeInForce = OrderEngine.TIF_GTD;
            c.expiresAtUs = ends;
            r.now += 20_000;
            ids.add(r.create(c)); // the matching engine answers none
        }
        return ids;
    }

    /** The creates and the releases a forwarder gets that asks from the begin. */
    private static List<Long> given(final V3Rig r, final DispatchKind kind) {
        r.mark();
        r.engine.orders().applyRequestPendingDispatch(9, 0L, 100_000);
        final List<Long> out = new ArrayList<>();
        long from = 0;
        while (true) {
            final var end = r.first(CoreEngineEvent.PendingDispatchEnd.class);
            long last = from;
            for (final CoreEngineEvent.MeDispatchReply d : r.all(CoreEngineEvent.MeDispatchReply.class)) {
                if (d.kind() == kind) {
                    out.add(d.commandIdHigh());
                }
                last = Math.max(last, d.dispatchSeq());
            }
            if (end.count() == 0 || last == from) {
                return out;
            }
            from = last;
            r.mark();
            r.engine.orders().applyRequestPendingDispatch(9, from, 100_000);
        }
    }

    private static void nothingIsLeft(final String what, final V3Rig r, final List<Long> expired) {
        assertEquals(what + ": no expired create is given", List.of(), given(r, DispatchKind.CREATE));
        assertEquals(what + ": the matching engine is told to forget each", expired, given(r, DispatchKind.RELEASE_ID));
        assertFalse(what, r.engine.sweepIsBehind());
        r.mark();
        r.engine.sweep(r.now);
        assertEquals(what + ": nothing is left for the sweep", List.of(), r.renders());
    }

    @Test
    public void oneLiftEndsMoreExpiredCreatesThanASweepTakes() {
        final V3Rig r = ReleaseTestSupport.funded();
        final List<Long> expired = creates(r);
        hold(r, false);
        r.now += 11 * MINUTE;
        final V3Rig restored = r.fork();
        assertEquals("due, and it waits", 0, r.engine.sweep(r.now));
        assertFalse("no timer is armed for it", r.engine.sweepIsBehind());
        for (final V3Rig x : new V3Rig[] {r, restored}) {
            hold(x, true);
            nothingIsLeft("lift", x, expired);
            open(x);
            nothingIsLeft("open", x, expired);
        }
        assertArrayEquals(image(r), image(restored));
    }

    private static void cancelsOnly(final V3Rig r) {
        assertTrue(r.engine.onLeadershipTerm(1, 1_064, r.now, TestBuilds.appVersion(0)));
        assertEquals(AdminResult.ACCEPTED, gate(r, GateState.SUSPENDED, GateReason.CANCELS_ONLY).result());
        r.engine.startCheckEntry(0, 1, r.engine.startCheck().checkTimeUs(0), r.jseq);
        r.engine.applyStartCheckReport(true, 1, r.now);
        r.operatorPasses();
        assertEquals(0, r.engine.startCheck().openChecks());
    }

    @Test
    public void oneOpeningAfterCancelsOnlyEndsMoreExpiredCreatesThanASweepTakes() {
        final V3Rig r = ReleaseTestSupport.funded();
        final List<Long> expired = creates(r);
        cancelsOnly(r);
        r.now += 11 * MINUTE;
        final V3Rig restored = r.fork();
        for (final V3Rig x : new V3Rig[] {r, restored}) {
            assertTrue("the control: one sweep would leave some", expired.size()
                    > com.openexchange.core.application.engine.time.DeadlineIndex.MOST_ORDERS);
            open(x);
            nothingIsLeft("open", x, expired);
        }
        assertArrayEquals(image(r), image(restored));
    }
}
