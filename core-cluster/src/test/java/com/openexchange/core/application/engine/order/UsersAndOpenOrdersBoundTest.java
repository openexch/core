// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.CoreLimits;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.OrderStatus;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.domain.commands.AmendOrderCommand;
import com.openexchange.core.domain.commands.CancelOrderCommand;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.domain.commands.WithdrawCommand;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

import static com.openexchange.core.application.engine.order.OrderRig.BTC;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The bounds on users and on open orders. Only a first deposit makes a user, and only it is refused at {@code maxUsers}; only a
 * create is refused at {@code maxOpenOrders}, and nothing that was accepted ends or loses its place because of it.
 */
public class UsersAndOpenOrdersBoundTest {

    private static final long PX = 100 * ONE;
    private static final long STRANGER = 77;
    private static final long NEW_LEG = 9_900;

    // ---------------------------------------------------------------- users

    /** Every command and query that names a user: from a user without an account none of them leaves a row or a byte. */
    @Test
    public void nothingButADepositMakesAUser() {
        final OrderRig r = OrderRig.open();
        r.deposit(1, USD, 1_000 * ONE);
        r.create(r.limit(1, 1, 0, PX, ONE));
        r.tick(1, 99 * ONE, 101 * ONE, 1);
        final Map<String, Consumer<OrderRig>> ways = new LinkedHashMap<>();
        ways.put("limit create", k -> k.create(k.limit(STRANGER, 1, 0, PX, ONE)));
        ways.put("limit sell", k -> k.create(k.limit(STRANGER, 1, 1, PX, ONE)));
        ways.put("market create", k -> k.create(k.market(STRANGER, 1, 0, ONE, 200 * ONE)));
        ways.put("stop create", k -> k.create(new TriggerRig(k).stopLoss(STRANGER, 1, 90 * ONE, ONE)));
        ways.put("trailing create", k -> k.create(new TriggerRig(k).trailing(STRANGER, 1, ONE, ONE, 0)));
        ways.put("iceberg create", k -> {
            final CreateOrderCommand c = k.limit(STRANGER, 1, 0, PX, 4 * ONE);
            c.orderType = OrderEngine.TYPE_ICEBERG;
            c.displayQty = ONE;
            k.create(c);
        });
        ways.put("create with a client id", k -> {
            final CreateOrderCommand c = k.limit(STRANGER, 1, 0, PX, ONE);
            c.clientOrderIdHigh = 5;
            c.clientOrderIdLow = 6;
            k.create(c);
        });
        ways.put("amend of another user's order", k -> assertEquals(CoreRejectReason.NOT_OWNER, amend(k, STRANGER, 1, PX, 2 * ONE, 1)));
        ways.put("amend of no order", k -> assertEquals(CoreRejectReason.UNKNOWN_ORDER, amend(k, STRANGER, 99, PX, ONE, 2)));
        ways.put("cancel of another user's order", k -> k.cancel(STRANGER, 1));
        ways.put("cancel of no order", k -> k.cancel(STRANGER, 99));
        ways.put("cancel by client id", k -> {
            final CancelOrderCommand c = cancelOf(STRANGER, 0, 3);
            c.origClientOrderIdHigh = 5;
            c.origClientOrderIdLow = 6;
            k.orders.applyCancel(c, k.now);
        });
        ways.put("quarantine exit", k -> assertEquals(CoreRejectReason.UNKNOWN_ORDER,
                k.orders.applyQuarantineExit(cancelOf(STRANGER, 99, 4), k.now).reason()));
        ways.put("withdrawal", k -> assertEquals("INSUFFICIENT_FUNDS", withdraw(k, STRANGER)));
        ways.put("refused deposits", k -> {
            assertEquals("INVALID_AMOUNT", deposit(k, STRANGER, 0, 8));
        });
        ways.put("balance query", k -> k.engine.requestUserBalances(1L, STRANGER));
        ways.put("order query", k -> k.orders.applyRequestOrderSnapshot(1L, STRANGER, 0L, false));

        final byte[] before = image(r);
        ways.forEach((name, way) -> {
            r.markNow();
            way.accept(r);
            assertNull(name, r.engine.account(STRANGER));
            assertNull(name, r.orders.user(STRANGER));
            assertArrayEquals(name + " leaves no byte", before, image(r));
            if (name.contains("create") || name.contains("sell")) {
                assertEquals(name, CoreRejectReason.INSUFFICIENT_FUNDS, r.reject().reason());
            }
        });
        // the control: the deposit does, and the same create is judged on its merits
        assertEquals("taken", deposit(r, STRANGER, 1_000 * ONE, 9));
        assertEquals(CoreRejectReason.NONE, create(r, r.limit(STRANGER, 1, 0, PX, ONE)));
        assertNotNull(r.orders.user(STRANGER));
    }

    @Test
    public void atMaxUsersOnlyAFirstDepositIsRefusedAndItWorksLater() {
        final OrderRig r = OrderRig.open();
        assertEquals("taken", deposit(r, 1, 1_000 * ONE, 1));
        assertEquals("taken", deposit(r, 2, 1_000 * ONE, 2));
        r.deposit(2, BTC, 10 * ONE);
        assertEquals(AdminResult.ACCEPTED, limits(r, 1, 2, 100).result());

        final byte[] before = image(r);
        final long journal = r.engine.getJournalSeq();
        assertEquals(RejectReason.TOO_MANY_USERS.toString(), deposit(r, 3, 5 * ONE, 3));
        assertEquals("the refusal is all that is sent", 1, r.events().size());
        assertEquals("without a requestId as well", RejectReason.TOO_MANY_USERS.toString(), deposit(r, 3, 5 * ONE, 0));
        assertNull(r.engine.account(3));
        assertEquals("no entry of the money journal", journal, r.engine.getJournalSeq());
        assertArrayEquals("nothing booked, nothing remembered", before, image(r));

        // the users there are go on: another currency, repeats, orders, amends, cancels, a trade, withdrawals
        assertEquals("duplicate", deposit(r, 1, 1_000 * ONE, 1));
        assertEquals("taken", deposit(r, 1, ONE, 4));
        r.deposit(1, 2, ONE);
        assertEquals(CoreRejectReason.NONE, create(r, r.limit(1, 1, 0, PX, 2 * ONE)));
        final long buy = r.lastAcceptedOrderId();
        OutcomeFeed.ack(r, buy, 501);
        assertEquals(CoreRejectReason.NONE, create(r, r.limit(2, 1, 1, PX, ONE)));
        final long sell = r.lastAcceptedOrderId();
        OutcomeFeed.ack(r, sell, 502);
        new FeedRig(r).trade(1, sell, 502, 2, buy, 501, 1, PX, ONE, false);
        assertEquals(ONE, r.engine.account(1).available(BTC));
        assertEquals(CoreRejectReason.NONE, amend(r, 1, buy, PX - ONE, 3 * ONE, 5));
        assertEquals("NONE", withdraw(r, 2));

        // the sender of the request sends the same one again after the raise
        assertEquals(RejectReason.TOO_MANY_USERS.toString(), deposit(r, 3, 5 * ONE, 3));
        assertEquals("a raise with orders open", AdminResult.ACCEPTED, limits(r, 2, 3, 100).result());
        assertEquals("taken", deposit(r, 3, 5 * ONE, 3));
        assertEquals("duplicate", deposit(r, 3, 5 * ONE, 3));
        assertEquals("booked once", 5 * ONE, r.engine.account(3).available(USD));
        assertEquals(RejectReason.TOO_MANY_USERS.toString(), deposit(r, 4, ONE, 6));
    }

    // ---------------------------------------------------------------- open orders

    @Test
    public void atMaxOpenOrdersACreateWaitsUntilAnOrderHasEnded() {
        final OrderRig r = orders(3);
        assertEquals(AdminResult.ACCEPTED, limits(r, 1, 10, 3).result());
        final byte[] before = image(r);
        final CreateOrderCommand c = r.limit(2, 2, 0, PX, ONE);
        assertEquals("another user, another market: one count", CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(r, c));
        assertEquals("the limit is named", 3, r.reject().detail());
        assertArrayEquals("nothing changed, the rate window included", before, image(r));

        // a cancel that waits for the matching engine still holds its place
        r.cancel(1, 1);
        assertEquals(CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(r, c));
        OutcomeFeed.terminal(r, 1, 501, 2);
        assertNull("the order has ended", r.orders.orders().get(1));
        assertEquals("its release waits for the matching engine", CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(r, c));
        released(r, 1, 0);
        assertEquals("the same request", CoreRejectReason.NONE, create(r, c));
        assertEquals(CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(r, r.limit(1, 1, 0, PX, ONE)));
        assertEquals("a remembered create is answered", CoreRejectReason.NONE, create(r, c));
        assertTrue(r.first(CoreEngineEvent.OrderAck.class).duplicate());
        // quarantine keeps the place too
        r.orders.applyQuarantine(1L, 2, r.now);
        assertEquals(CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(r, r.limit(1, 1, 0, PX, ONE)));
    }

    /** Ended orders keep their places until the matching engine confirms, and creates wait at the bound. */
    @Test
    public void ordersThatEndWhileTheMatchingEngineIsSilentDoNotPileUp() {
        final OrderRig r = OrderRig.open();
        r.deposit(1, USD, 100_000 * ONE);
        r.deposit(1, BTC, 100 * ONE);
        r.tick(1, 99 * ONE, 101 * ONE, 1);
        assertEquals(AdminResult.ACCEPTED, limits(r, 1, 10, 3).result());
        int taken = 0;
        for (int i = 0; i < 50; i++) {
            final long id = Math.max(1, r.engine.getNextOrderId());
            if (create(r, new TriggerRig(r).stopLoss(1, 1, 90 * ONE, ONE)) == CoreRejectReason.NONE) {
                taken++;
                r.orders.applyCancel(cancelOf(1, id, 100 + i), r.now);
                assertNull("the cancel itself is never refused", r.orders.orders().get(id));
            }
        }
        assertEquals(3, taken);
        assertEquals(3, r.orders.backlog().size());
        assertEquals("a waiting release is in use", refused(1), limits(r, 2, 10, 2));

        final byte[] image = image(r);
        final CoreEngine restored = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image), 0, image.length, restored);
        final var sink = new com.openexchange.core.determinism.RecordingCoreSink();
        restored.setEventSink(sink);
        final CreateOrderCommand c = r.limit(1, 1, 0, PX, ONE);
        assertEquals(CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(r, c));
        restored.orders().applyCreate(c, r.now);
        assertEquals("a restored engine counts them too", r.events(), sink.events());

        released(r, 1, 0);
        assertEquals("one confirmed, one place", CoreRejectReason.NONE, create(r, c));
        assertEquals(CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(r, r.limit(1, 1, 0, PX, ONE)));
        // the matching engine still has a leg of the ended order and nobody knows which: the entry is parked and keeps its place
        released(r, 2, 2);
        assertEquals(1, r.orders.backlogParked());
        assertEquals(CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(r, r.limit(1, 2, 0, PX, ONE)));
        assertEquals("the operator makes room for it", AdminResult.ACCEPTED, limits(r, 2, 10, 4).result());
        assertEquals("the market is closed, not full", CoreRejectReason.GATE_CLOSED, create(r, r.limit(1, 1, 0, PX, ONE)));
        assertEquals(CoreRejectReason.NONE, create(r, r.limit(1, 2, 0, PX, ONE)));
        assertEquals(CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(r, r.limit(1, 2, 0, PX, ONE)));
    }

    /** What a live order asks the matching engine to forget belongs to that order: one place, not two. */
    @Test
    public void aReleaseOfALiveOrderTakesNoPlaceOfItsOwn() {
        final OrderRig r = orders(2);
        assertEquals(CoreRejectReason.NONE, amend(r, 1, 1, PX - ONE, 3 * ONE, 1));
        OutcomeFeed.outcome(r, 1, 1, AmendSupport.KIND_AMEND, OutcomeFeed.APPLIED, NEW_LEG, 501);
        assertEquals(2, r.orders.backlog().size());
        assertEquals(2, r.orders.orders().size());
        assertEquals(AdminResult.ACCEPTED, limits(r, 1, 10, 3).result());
        assertEquals(CoreRejectReason.NONE, create(r, r.limit(2, 1, 0, PX, ONE)));
        assertEquals(CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(r, r.limit(2, 1, 0, PX, ONE)));
    }

    /** At the matching engine an amend is a cancel and a create. Here it is the same order before, during and after. */
    @Test
    public void anAmendAtTheBoundKeepsItsPlaceAndTakesNoOther() {
        final OrderRig r = orders(3);
        assertEquals(AdminResult.ACCEPTED, limits(r, 1, 10, 3).result());
        assertEquals("a larger one", CoreRejectReason.NONE, amend(r, 1, 1, PX - ONE, 3 * ONE, 1));
        assertEquals(3, r.orders.orders().size());
        assertEquals("the window gives no place away", CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(r, r.limit(2, 1, 0, PX, ONE)));
        OutcomeFeed.outcome(r, 1, 1, AmendSupport.KIND_AMEND, OutcomeFeed.APPLIED, NEW_LEG, 501);
        assertEquals(3, r.orders.orders().size());
        assertEquals(PX - ONE, r.orders.orders().get(1).price);
        assertEquals(3 * ONE, r.orders.orders().get(1).quantity);
        assertEquals(CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(r, r.limit(2, 1, 0, PX, ONE)));
        // refused by the matching engine: the old order stays, in its place
        assertEquals(CoreRejectReason.NONE, amend(r, 2, 2, PX - ONE, 3 * ONE, 2));
        OutcomeFeed.outcome(r, 2, 1, AmendSupport.KIND_AMEND, AmendSupport.ME_REJECTED, 0, 502);
        assertEquals(3, r.orders.orders().size());
        assertEquals(PX, r.orders.orders().get(2).price);
    }

    @Test
    public void aFiredStopAndTheNextSliceOfAnIcebergNeedNoNewPlace() {
        final TriggerRig t = TriggerRig.quoted(99 * ONE, 101 * ONE);
        final long stop = t.admit(t.stopLoss(2, 1, 95 * ONE, ONE));
        assertEquals(AdminResult.ACCEPTED, limits(t.r, 1, 10, 1).result());
        assertEquals("an armed stop counts", CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(t.r, t.r.limit(1, 1, 0, PX, ONE)));
        t.r.markNow();
        t.tick(94 * ONE, 96 * ONE);
        assertEquals("it fires at the bound", 1, OutcomeFeed.kindCount(t.r, stop, EventKind.TRIGGERED));
        assertEquals(1, t.r.orders.orders().size());

        final IcebergRig k = IcebergRig.buy(3 * ONE, ONE);
        k.ackSlice(0, IcebergRig.S1);
        final long seller = k.seller(IcebergRig.PX, 2 * ONE);
        assertEquals(AdminResult.ACCEPTED, limits(k.r, 1, 10, 2).result());
        k.r.markNow();
        k.sellerTakes(seller, IcebergRig.S1, IcebergRig.PX, ONE);
        assertEquals("the next slice is sent at the bound", 1, k.iceDispatches().stream()
                .filter(d -> d.kind() == com.openexchange.core.domain.DispatchKind.CREATE).count());
        assertEquals("one place for all slices", 2, k.r.orders.orders().size());
        assertEquals(CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(k.r, k.r.limit(2, 1, 1, 200 * ONE, ONE)));
    }

    // ---------------------------------------------------------------- the record

    @Test
    public void bothMayBeRaisedAndNeitherGoesBelowWhatIsInUse() {
        final OrderRig r = orders(4);
        assertEquals("the first record is held to it as well", refused(0), limits(r, 1, 1, 100));
        assertEquals(refused(0), limits(r, 1, 100, 3));
        assertEquals("nothing recorded", 0L, r.engine.limits().version());
        assertEquals("exactly what there is", AdminResult.ACCEPTED, limits(r, 1, 2, 4).result());
        assertEquals(refused(1), limits(r, 2, 1, 4));
        assertEquals(refused(1), limits(r, 2, 2, 3));
        assertEquals(2, r.engine.limits().maxUsers());
        assertEquals(4, r.engine.limits().maxOpenOrders());
        for (final int[] v : new int[][] {{0, 4}, {2, 0}, {-1, 4}, {2, Integer.MIN_VALUE}, {CoreLimits.MAX_USERS + 1, 4},
            {2, CoreLimits.MAX_OPEN_ORDERS + 1}}) { // absent, the SBE null value, too large: no default
            assertEquals(new CoreEngineEvent.AdminAck(700L, 77, AdminResult.REJECTED, CoreRejectReason.INVALID.code(), 1L),
                    limits(r, 2, v[0], v[1]));
        }
        assertEquals("the same version with another bound", AdminResult.STALE, limits(r, 1, 3, 4).result());
        assertEquals(AdminResult.STALE, limits(r, 1, 2, 5).result());
        assertEquals(AdminResult.DUPLICATE, limits(r, 1, 2, 4).result());
        assertEquals(AdminResult.ACCEPTED, limits(r, 2, 3, 5).result());
        assertEquals(CoreRejectReason.NONE, create(r, r.limit(1, 1, 0, PX, ONE)));
        assertEquals("taken", deposit(r, 9, ONE, 1));
        assertEquals("down again, to what is in use", refused(2), limits(r, 3, 2, 5));
        assertEquals(AdminResult.ACCEPTED, limits(r, 3, CoreLimits.MAX_USERS, V3Genesis.OPEN_ORDERS).result());

        final byte[] image = image(r);
        final CoreEngine restored = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image), 0, image.length, restored);
        assertEquals(CoreLimits.MAX_USERS, restored.limits().maxUsers());
        assertEquals(V3Genesis.OPEN_ORDERS, restored.limits().maxOpenOrders());
        assertArrayEquals(image, RecordedCatalogTest.image(restored));
    }

    /** Full of both, restored: nothing has ended, and the restored engine refuses the same. */
    @Test
    public void aFullEngineSurvivesASnapshotWithEverythingInIt() {
        final OrderRig r = orders(4);
        assertEquals(AdminResult.ACCEPTED, limits(r, 1, 2, 4).result());
        final byte[] image = image(r);
        final CoreEngine restored = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image), 0, image.length, restored);
        restored.verifyRestoredInvariants();
        assertEquals(4, restored.orders().orders().size());
        final var sink = new com.openexchange.core.determinism.RecordingCoreSink();
        restored.setEventSink(sink);
        final CreateOrderCommand c = r.limit(1, 1, 0, PX, ONE);
        final DepositCommand d = depositOf(3, ONE, 5);
        r.markNow();
        r.create(c);
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, r.now);
        restored.orders().applyCreate(c, r.now);
        restored.applyCommand(CoreEngine.CMD_DEPOSIT, d, r.now);
        assertEquals(2, r.events().size());
        assertEquals(r.events(), sink.events());
        assertArrayEquals(image, RecordedCatalogTest.image(restored));
    }

    /** Only refusals at or after the start of the node count, by cluster time: a replay brings the older ones again. */
    @Test
    public void refusalsAreCountedFromTheStartOfTheNodeOn() {
        final OrderRig r = orders(3);
        assertEquals(AdminResult.ACCEPTED, limits(r, 1, 2, 3).result());
        final com.openexchange.core.application.engine.config.LimitRefusals n = r.engine.limitRefusals();
        assertEquals(CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(r, r.limit(1, 1, 0, PX, ONE)));
        assertEquals("no start was named", 0, n.openOrders());
        n.countFrom(r.now + 1);
        assertEquals(CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(r, r.limit(1, 1, 0, PX, ONE)));
        assertEquals("an entry from before the start", 0, n.openOrders());
        final byte[] before = image(r);
        r.now++;
        assertEquals(CoreRejectReason.TOO_MANY_OPEN_ORDERS, create(r, r.limit(1, 1, 0, PX, ONE)));
        assertEquals(RejectReason.TOO_MANY_USERS.toString(), deposit(r, 3, ONE, 0));
        assertEquals(RejectReason.TOO_MANY_USERS.toString(), deposit(r, 3, ONE, 0));
        assertEquals(1, n.openOrders());
        assertEquals(2, n.users());
        assertEquals(0, n.rememberedRequests());
        assertEquals("the counts are in no image", before.length, image(r).length);
    }

    /** Nobody has named the bounds yet: no deposit is booked and the gate stays closed. */
    @Test
    public void withoutARecordEveryDepositIsRefusedAndTheGateStaysClosed() {
        final OrderRig r = OrderRig.open();
        r.engine.applyOrderEntryGate(1L, OrderEntryGate.GLOBAL, GateState.SUSPENDED, GateReason.ADMIN, r.now);
        V3Genesis.boundRequests(r.engine, 0);
        assertEquals(0, r.engine.limits().maxUsers());
        final byte[] before = image(r);
        final long journal = r.engine.getJournalSeq();
        for (final long id : new long[] {0, 1, 1}) {
            assertEquals("LIMITS_MISSING", deposit(r, 1, ONE, id));
            assertEquals("the refusal is all that is sent", 1, r.events().size());
        }
        assertEquals(journal, r.engine.getJournalSeq());
        assertArrayEquals("nothing booked, nothing remembered", before, image(r));
        r.markNow();
        r.engine.applyOrderEntryGate(2L, OrderEntryGate.GLOBAL, GateState.OPEN, GateReason.ADMIN, r.now);
        assertEquals(List.of(new CoreEngineEvent.AdminAck(2L, 73, AdminResult.REJECTED, CoreRejectReason.LIMITS_MISSING.code(), 0L)),
                r.events());
        assertFalse(r.engine.gate().admits(1));
        assertEquals(AdminResult.REJECTED, limits(r, 1, 0, 5).result());
        assertEquals("LIMITS_MISSING", deposit(r, 1, ONE, 1));
        assertEquals(AdminResult.ACCEPTED, limits(r, 1, 1, 5).result());
        assertEquals("the same request", "taken", deposit(r, 1, ONE, 1));
        r.markNow();
        r.engine.applyOrderEntryGate(3L, OrderEntryGate.GLOBAL, GateState.OPEN, GateReason.ADMIN, r.now);
        assertTrue(r.engine.gate().admits(1));
    }

    /** Opening balances for more users than the first record allows: the bounds go up, everything else stays as checked. */
    @Test
    public void beforeTheOpeningTheBoundsMayOnlyBeRaised() {
        final OrderRig r = new OrderRig();
        assertTrue(r.engine.catalogGenesisHeld());
        assertEquals(AdminResult.ACCEPTED, limits(r, 1, 1, 100).result());
        assertEquals("taken", deposit(r, 1, ONE, 1));
        assertEquals("TOO_MANY_USERS", deposit(r, 2, ONE, 2));
        final CoreEngineEvent.AdminAck held =
                new CoreEngineEvent.AdminAck(700L, 77, AdminResult.REJECTED, CoreRejectReason.GATE_CLOSED.code(), 1L);
        assertEquals("open orders down", held, limits(r, 2, 2, 99));
        assertEquals("requests down", held, record(r, 2, 60_000L, 900_000L, 100, V3Genesis.REMEMBERED - 1, 2, 100));
        assertEquals("order time", held, record(r, 2, 60_001L, 900_000L, 100, V3Genesis.REMEMBERED, 2, 100));
        assertEquals("money time", held, record(r, 2, 60_000L, 900_001L, 100, V3Genesis.REMEMBERED, 2, 100));
        assertEquals("ring", held, record(r, 2, 60_000L, 900_000L, 101, V3Genesis.REMEMBERED, 2, 100));
        assertEquals("TOO_MANY_USERS", deposit(r, 2, ONE, 2));
        assertEquals(AdminResult.ACCEPTED, limits(r, 2, 2, 100).result());
        assertTrue("the raise opens nothing", r.engine.catalogGenesisHeld());
        assertEquals("the same request", "taken", deposit(r, 2, ONE, 2));
        assertEquals(new CoreEngineEvent.AdminAck(700L, 77, AdminResult.REJECTED, CoreRejectReason.GATE_CLOSED.code(), 2L),
                limits(r, 3, 1, 100));
        assertEquals(AdminResult.ACCEPTED, record(r, 3, 60_000L, 900_000L, 100, V3Genesis.REMEMBERED + 1, 3, 101).result());
    }

    // ---------------------------------------------------------------- helpers

    /** Users 1 and 2 with money and {@code n} acknowledged buys of two each, legs 501 and on. */
    private static OrderRig orders(final int n) {
        final OrderRig r = OrderRig.open();
        r.deposit(1, USD, 100_000 * ONE);
        r.deposit(2, USD, 100_000 * ONE);
        for (int i = 1; i <= n; i++) {
            assertEquals(CoreRejectReason.NONE, create(r, r.limit(1 + (i + 1) % 2, 1, 0, PX, 2 * ONE)));
            OutcomeFeed.ack(r, i, 500 + i);
            assertEquals(OrderStatus.NEW.code(), r.orders.orders().get(i).status);
        }
        return r;
    }

    private static CoreEngineEvent.AdminAck limits(final OrderRig r, final long version, final int users, final int openOrders) {
        return record(r, version, 60_000L, 900_000L, 100, V3Genesis.REMEMBERED, users, openOrders);
    }

    private static CoreEngineEvent.AdminAck record(final OrderRig r, final long version, final long orderTtlMs, final long moneyTtlMs,
                                                   final int ring, final int remembered, final int users, final int openOrders) {
        r.markNow();
        r.engine.applyCoreLimitsSet(700L, version, orderTtlMs, moneyTtlMs, ring, remembered, users, openOrders, r.now);
        return r.first(CoreEngineEvent.AdminAck.class);
    }

    /** The matching engine answers the release of {@code order}: 0 forgotten, 2 a leg of it still rests. */
    private static void released(final OrderRig r, final long order, final int result) {
        final MeReleaseView v = new MeReleaseView();
        v.ledgerCapacity = V3Genesis.ME_CAPACITY;
        r.orders.applyReleaseV3(v.add(order, r.orders.backlog().get(order).floor, ReleaseBacklog.SCOPE_ORDER, result, 1), r.now);
    }

    private static CoreEngineEvent.AdminAck refused(final long recorded) {
        return new CoreEngineEvent.AdminAck(700L, 77, AdminResult.REJECTED, CoreRejectReason.LIMIT_BELOW_USE.code(), recorded);
    }

    private static CoreRejectReason create(final OrderRig r, final CreateOrderCommand c) {
        r.markNow();
        r.create(c);
        return refusal(r);
    }

    private static CoreRejectReason refusal(final OrderRig r) {
        return r.count(CoreEngineEvent.OrderReject.class) == 0 ? CoreRejectReason.NONE : r.reject().reason();
    }

    private static CoreRejectReason amend(final OrderRig r, final long user, final long orderId, final long price, final long quantity,
                                          final long id) {
        final AmendOrderCommand c = new AmendOrderCommand();
        c.reset();
        c.userId = user;
        c.orderId = orderId;
        c.requestIdHigh = 0xA0;
        c.requestIdLow = id;
        c.newPrice = price;
        c.newQuantity = quantity;
        r.markNow();
        r.orders.applyAmend(c, r.now);
        return refusal(r);
    }

    private static CancelOrderCommand cancelOf(final long user, final long orderId, final long id) {
        final CancelOrderCommand c = new CancelOrderCommand();
        c.reset();
        c.userId = user;
        c.orderId = orderId;
        c.requestIdHigh = 0xC0;
        c.requestIdLow = id;
        return c;
    }

    private static DepositCommand depositOf(final long user, final long amount, final long id) {
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setUserId(user);
        d.setAssetId(USD);
        d.setAmount(amount);
        d.setRequestIdHigh(id == 0 ? 0 : 0xD0);
        d.setRequestIdLow(id);
        return d;
    }

    private static String deposit(final OrderRig r, final long user, final long amount, final long id) {
        r.markNow();
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, depositOf(user, amount, id), r.now);
        if (r.count(CoreEngineEvent.DepositReject.class) > 0) {
            return r.first(CoreEngineEvent.DepositReject.class).reason().toString();
        }
        return r.first(CoreEngineEvent.DepositAck.class).duplicate() ? "duplicate" : "taken";
    }

    private static String withdraw(final OrderRig r, final long user) {
        final WithdrawCommand w = new WithdrawCommand();
        w.reset();
        w.setUserId(user);
        w.setAssetId(USD);
        w.setAmount(3);
        w.setRequestIdHigh(0xD1);
        w.setRequestIdLow(user);
        r.markNow();
        r.engine.applyCommand(CoreEngine.CMD_WITHDRAW, w, r.now);
        return r.count(CoreEngineEvent.WithdrawReject.class) == 0 ? "NONE" : r.first(CoreEngineEvent.WithdrawReject.class).reason().toString();
    }

    private static byte[] image(final OrderRig r) {
        return RecordedCatalogTest.image(r.engine);
    }
}
