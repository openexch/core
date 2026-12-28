// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import org.junit.Test;

import static com.openexchange.core.application.engine.order.AmendSupport.APPLIED;
import static com.openexchange.core.application.engine.order.AmendSupport.KIND_AMEND;
import static com.openexchange.core.application.engine.order.AmendSupport.LEG;
import static com.openexchange.core.application.engine.order.AmendSupport.ME_REJECTED;
import static com.openexchange.core.application.engine.order.AmendSupport.NEW_LEG;
import static com.openexchange.core.application.engine.order.AmendSupport.PRICE;
import static com.openexchange.core.application.engine.order.AmendSupport.SELL_LEG;
import static com.openexchange.core.application.engine.order.OrderEngine.SIDE_BUY;
import static com.openexchange.core.application.engine.order.OrderEngine.SIDE_SELL;
import static com.openexchange.core.application.engine.order.OrderRig.BTC;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;
import static com.openexchange.core.application.engine.order.RecordedCatalogTest.image;
import static com.openexchange.core.application.engine.order.RecordedCatalogTest.restore;
import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

public class ReservedPositionTest {
    private static void cap(final OrderRig r, final int market, final long limit) {
        final var config = r.riskConfig(market, r.orders.market(market).configVersion + 1);
        config.maxPositionPerMarket = limit;
        r.markNow();
        r.setRisk(config);
        assertEquals(AdminResult.ACCEPTED, r.first(CoreEngineEvent.AdminAck.class).result());
    }

    private static void accept(final OrderRig r, final CreateOrderCommand command) {
        r.markNow();
        r.create(command);
        assertEquals(r.events().toString(), 1L, r.count(CoreEngineEvent.OrderAck.class));
    }

    private static void reject(final OrderRig r, final int side, final long quantity, final long endpoint) {
        r.markNow();
        r.create(r.limit(1, 1, side, PRICE, quantity));
        assertEquals(CoreRejectReason.POSITION_LIMIT, r.reject().reason());
        assertEquals(endpoint, r.reject().detail());
    }

    @Test
    public void pendingOrdersReserveEachSideIndependentlyAndCancelWaitsForTerminal() {
        final AmendSupport s = AmendSupport.base();
        final OrderRig r = s.r;
        cap(r, 1, 2 * ONE);
        r.deposit(1, BTC, 4 * ONE);
        final var second = r.limit(1, 1, SIDE_BUY, PRICE, ONE);
        accept(r, second);
        r.create(second);
        accept(r, r.limit(1, 1, SIDE_SELL, PRICE, 2 * ONE));
        reject(r, SIDE_BUY, ONE, 3 * ONE);
        reject(r, SIDE_SELL, ONE, -3 * ONE);
        r.cancel(1, 1);
        assertTrue(s.order(1).has(CoreOrder.F_CANCEL_PENDING));
        reject(r, SIDE_BUY, ONE, 3 * ONE);
        s.terminal(LEG, 1, 1, 3);
        assertNull(s.order(1));
        accept(r, r.limit(1, 1, SIDE_BUY, PRICE, ONE));
        reject(r, SIDE_BUY, ONE, 3 * ONE);
        assertEquals(2 * PRICE, s.acct(1).locked(USD));
    }

    @Test
    public void partialFillTransfersExposureAndOnlyTheCancellationRemainderIsFreed() {
        final AmendSupport s = AmendSupport.base();
        final OrderRig r = s.r;
        s.sellSide();
        cap(r, 1, ONE);
        s.fillBase(ONE / 2);
        reject(r, SIDE_BUY, ONE / 2, ONE + ONE / 2);
        s.terminal(LEG, 1, 1, 3);
        accept(r, r.limit(1, 1, SIDE_BUY, PRICE, ONE / 2));
        reject(r, SIDE_BUY, ONE / 2, ONE + ONE / 2);
        r.deposit(1, BTC, ONE);
        accept(r, r.limit(1, 1, SIDE_SELL, PRICE, ONE + ONE / 2));
        reject(r, SIDE_SELL, ONE, -2 * ONE);
    }

    @Test
    public void amendCountsOtherOrdersBeforeHoldAndRefusalReturnsOnlyTheIncrease() {
        final AmendSupport s = AmendSupport.base();
        final OrderRig r = s.r;
        cap(r, 1, 3 * ONE);
        accept(r, r.limit(1, 1, SIDE_BUY, PRICE, ONE));
        r.markNow();
        s.amend(1, 1, PRICE, 3 * ONE);
        assertEquals(CoreRejectReason.POSITION_LIMIT, s.rejectOnly("over cap"));
        assertEquals(4 * ONE, r.reject().detail());
        assertFalse(s.order(1).has(CoreOrder.F_REPLACE_PENDING));
        assertEquals(2 * PRICE, s.acct(1).locked(USD));
        final var cmd = s.amend(1, 1, PRICE, 2 * ONE);
        s.amend(cmd);
        assertTrue(s.order(1).has(CoreOrder.F_REPLACE_PENDING));
        reject(r, SIDE_BUY, ONE, 4 * ONE);
        s.outcome(1, 1, 1, KIND_AMEND, ME_REJECTED, 0, LEG);
        accept(r, r.limit(1, 1, SIDE_BUY, PRICE, ONE));
        reject(r, SIDE_BUY, ONE, 4 * ONE);
    }

    @Test
    public void pendingReductionKeepsOldQuantityUntilAppliedEvenWithPartialFills() {
        final AmendSupport s = AmendSupport.base();
        final OrderRig r = s.r;
        s.sellSide();
        cap(r, 1, ONE);
        s.fillBase(ONE / 4);
        s.amend(1, 1, PRICE, ONE / 2);
        assertTrue(s.order(1).has(CoreOrder.F_REPLACE_PENDING));
        reject(r, SIDE_BUY, ONE / 2, ONE + ONE / 2);
        s.outcome(1, 1, 1, KIND_AMEND, APPLIED, NEW_LEG, LEG);
        accept(r, r.limit(1, 1, SIDE_BUY, PRICE, ONE / 2));
        reject(r, SIDE_BUY, ONE / 2, ONE + ONE / 2);
    }

    @Test
    public void oldLegFillAndPendingIncreaseRecoverWithTheSameAdmissionAndTerminalRelease() {
        final AmendSupport s = AmendSupport.base();
        final OrderRig r = s.r;
        s.sellSide();
        cap(r, 1, 2 * ONE);
        s.amend(1, 1, PRICE, 2 * ONE);
        s.fillBase(ONE / 2);
        final byte[] before = image(r.engine);
        final var recovered = restore(before);
        assertArrayEquals(before, image(recovered));
        final var sink = new RecordingCoreSink();
        recovered.setEventSink(sink);
        final var extra = r.limit(1, 1, SIDE_BUY, PRICE, ONE / 2);
        r.markNow();
        r.create(extra);
        recovered.orders().applyCreate(extra, r.now);
        assertEquals(CoreRejectReason.POSITION_LIMIT, r.reject().reason());
        assertEquals(2 * ONE + ONE / 2, r.reject().detail());
        assertEquals(r.events(), sink.events());
        assertArrayEquals(image(r.engine), image(recovered));
        s.fillBase(ONE / 2);
        assertNull(s.order(1));
        accept(r, r.limit(1, 1, SIDE_BUY, PRICE, ONE));
        reject(r, SIDE_BUY, ONE, 3 * ONE);
    }

    @Test
    public void newLegFillBeforeTheOutcomeResolvesTheReductionExactlyOnce() {
        final AmendSupport s = AmendSupport.base();
        final OrderRig r = s.r;
        s.sellSide();
        cap(r, 1, ONE);
        s.amend(1, 1, PRICE, ONE / 2);
        OutcomeFeed.trade(r, 1, 1, 2, SELL_LEG, 2, 1, NEW_LEG, 1, PRICE, ONE / 4, false);
        assertEquals(ONE / 4, s.order(1).remainingQty);
        accept(r, r.limit(1, 1, SIDE_BUY, PRICE, ONE / 2));
        reject(r, SIDE_BUY, ONE / 2, ONE + ONE / 2);
    }

    @Test
    public void wholeIcebergArmedStopAndImmediateOrdersAllConsumeRoom() {
        final OrderRig r = OrderRig.open();
        r.deposit(1, USD, 1_000 * ONE);
        cap(r, 1, 5 * ONE);
        final var iceberg = r.limit(1, 1, SIDE_BUY, PRICE, 2 * ONE);
        iceberg.orderType = OrderEngine.TYPE_ICEBERG;
        iceberg.displayQty = ONE / 2;
        accept(r, iceberg);
        final var stop = r.limit(1, 1, SIDE_BUY, PRICE, ONE);
        stop.orderType = OrderEngine.TYPE_STOP_LIMIT;
        stop.stopPrice = PRICE;
        accept(r, stop);
        r.tick(1, PRICE - 2 * ONE, PRICE - ONE, 1); // a market order needs the quote it takes; the stop is not reached
        final var market = r.market(1, 1, SIDE_BUY, ONE, PRICE);
        market.timeInForce = OrderEngine.TIF_IOC;
        accept(r, market);
        final var limit = r.limit(1, 1, SIDE_BUY, PRICE, ONE);
        limit.timeInForce = OrderEngine.TIF_FOK;
        accept(r, limit);
        reject(r, SIDE_BUY, ONE, 6 * ONE);
        r.cancel(1, 2);
        accept(r, r.limit(1, 1, SIDE_BUY, PRICE, ONE));
    }

    @Test
    public void loweringLimitChecksBothEndpointsAndLeavesPreviousConfigOnRefusal() {
        final AmendSupport s = AmendSupport.base();
        final OrderRig r = s.r;
        r.deposit(1, BTC, 3 * ONE);
        accept(r, r.limit(1, 1, SIDE_SELL, PRICE, 3 * ONE));
        cap(r, 1, 3 * ONE);
        final var config = r.riskConfig(1, 2);
        config.maxPositionPerMarket = 2 * ONE;
        r.markNow();
        r.setRisk(config);
        final var ack = r.only(CoreEngineEvent.AdminAck.class);
        assertEquals(AdminResult.REJECTED, ack.result());
        assertEquals(CoreRejectReason.POSITION_LIMIT.code(), ack.reason());
        assertEquals(1, r.orders.market(1).configVersion);
        assertEquals(3 * ONE, r.orders.market(1).maxPositionPerMarket);
        s.createOutcome(1, 2, 99);
        r.markNow();
        s.amend(1, 2, PRICE, 4 * ONE);
        assertEquals(CoreRejectReason.POSITION_LIMIT, s.rejectOnly("sell increase"));
        assertEquals(-4 * ONE, r.reject().detail());
    }

    @Test
    public void catalogSlotsAreIndependentAndOverLimitSnapshotsAreRefused() {
        final OrderRig r = OrderRig.open(RecordedCatalogTest.catalog(8));
        r.deposit(1, 7, 5 * PRICE);
        r.deposit(1, USD, 5 * PRICE);
        cap(r, 8, 2 * ONE);
        accept(r, r.limit(1, 8, SIDE_BUY, PRICE, ONE));
        accept(r, r.limit(1, 8, SIDE_BUY, PRICE, ONE));
        accept(r, r.limit(1, 1, SIDE_BUY, PRICE, 3 * ONE));
        final var recovered = restore(image(r.engine));
        assertEquals(2 * ONE, recovered.orders().user(1).projected(8, SIDE_BUY, 0));
        assertEquals(3 * ONE, recovered.orders().user(1).projected(1, SIDE_BUY, 0));
        r.orders.market(8).maxPositionPerMarket = ONE;
        assertThrows(IllegalStateException.class, () -> restore(image(r.engine)));
    }

    @Test
    public void failedHoldDoesNotConsumeRoomAndOverLimitFilledPositionFailsRecovery() {
        final AmendSupport s = AmendSupport.base();
        final OrderRig r = s.r;
        s.sellSide();
        cap(r, 1, 2 * ONE);
        r.markNow();
        s.amend(1, 1, 6 * PRICE, 2 * ONE);
        assertEquals(CoreRejectReason.INSUFFICIENT_FUNDS, s.rejectOnly("failed hold"));
        accept(r, r.limit(1, 1, SIDE_BUY, PRICE, ONE));
        s.fillBase(ONE);
        assertNull(s.order(2));
        r.orders.user(2).setPosition(1, -3 * ONE);
        assertThrows(IllegalStateException.class, () -> restore(image(r.engine)));
    }

    @Test
    public void duplicateRiskRowsCannotOverwriteThePositionBeforeReservationsAreRebuilt() {
        final OrderRig r = OrderRig.open();
        final long first = 0x123456789abcdef0L;
        r.orders.userOrCreate(first).setPosition(1, 10);
        r.orders.userOrCreate(first + 1);
        final byte[] bytes = image(r.engine);
        assertEquals(10L, restore(bytes).orders().userOrCreate(first).position(1));
        final var buffer = new org.agrona.concurrent.UnsafeBuffer(bytes);
        final int stride = UserRisk.snapshotBytes(r.engine.coreConfig().marketSlots());
        int second = -1;
        for (int pos = stride; pos <= bytes.length - Long.BYTES; pos++) {
            if (buffer.getLong(pos) == first + 1 && buffer.getLong(pos - stride) == first) {
                second = pos;
                break;
            }
        }
        assertTrue("the two risk rows", second >= 0);
        for (long invalid : new long[]{first, first - 1, 0}) {
            buffer.putLong(second, invalid);
            final var failure = assertThrows(IllegalStateException.class, () -> restore(bytes));
            assertTrue(failure.getMessage(), failure.getMessage().contains("USER_RISK"));
        }
    }

    @Test
    public void fullReversalsCanReserveMoreThanSignedLongWithoutWrapping() {
        for (final int side : new int[] {SIDE_BUY, SIDE_SELL}) {
            final UserRisk u = new UserRisk(1);
            final long end = side == SIDE_BUY ? Long.MAX_VALUE : -Long.MAX_VALUE;
            u.setPosition(1, -end);
            assertEquals(0, u.projected(1, side, Long.MAX_VALUE));
            u.reserve(1, side, Long.MAX_VALUE);
            assertEquals(end, u.projected(1, side, Long.MAX_VALUE));
            u.reserve(1, side, Long.MAX_VALUE);
            assertEquals(Long.MIN_VALUE, u.projected(1, side, 1));
            assertTrue(u.withinLimit(1, Long.MAX_VALUE));
            assertFalse(u.withinLimit(1, Long.MAX_VALUE - 1));
            u.release(1, side, Long.MAX_VALUE);
            assertEquals(0, u.projected(1, side, 0));
            u.release(1, side, Long.MAX_VALUE);
            assertEquals(-end, u.projected(1, side, 0));
        }
    }
}
