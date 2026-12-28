// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.CoreLimits;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.AdminResult;
import com.openexchange.core.domain.ConfigKind;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import org.agrona.ExpandableArrayBuffer;
import org.junit.Test;

import java.util.List;

import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;

/**
 * The core limits record (CoreLimitsSet): how long an order request and a money request are remembered and the order-event
 * ring capacity are replicated settings with genesis defaults, not constants. A time applies to requests remembered after
 * the record; the version is monotonic. The control of the time row runs without the record and must keep the genesis time.
 */
public class CoreLimitsRecordTest {

    private static final int T_LIMITS = 77;
    private static final long ORDER_TTL = CoreLimits.DEFAULT_ORDER_REQUEST_TTL_MS;
    private static final int MOST = V3Genesis.REMEMBERED;
    private static final long MONEY_TTL = CoreLimits.DEFAULT_MONEY_REQUEST_TTL_MS;

    private static OrderRig funded() {
        final OrderRig r = OrderRig.open();
        r.deposit(1, USD, 1_000_000 * ONE);
        return r;
    }

    private static CoreEngineEvent.AdminAck set(final OrderRig r, final long version, final long orderTtl, final long moneyTtl,
                                                final int ring) {
        r.markNow();
        r.engine.applyCoreLimitsSet(770L + version, version, orderTtl, moneyTtl, ring, MOST, V3Genesis.USERS, V3Genesis.OPEN_ORDERS, r.now);
        final CoreEngineEvent.AdminAck ack = r.first(CoreEngineEvent.AdminAck.class);
        assertEquals("the ack names CoreLimitsSet", T_LIMITS, ack.refTemplateId());
        assertEquals(770L + version, ack.correlationId());
        return ack;
    }

    private static CoreRejectReason createOnce(final OrderRig r) {
        final CreateOrderCommand c = r.limit(1, 1, 0, ONE, ONE);
        r.markNow();
        r.create(c);
        r.advanceMs(50);
        for (final CoreEngineEvent e : r.events()) {
            if (e instanceof CoreEngineEvent.OrderReject rej) {
                return rej.reason();
            }
        }
        return CoreRejectReason.NONE;
    }

    private static DepositCommand deposit(final long requestLow) {
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setUserId(1);
        d.setAssetId(USD);
        d.setAmount(ONE);
        d.setRequestIdHigh(9);
        d.setRequestIdLow(requestLow);
        return d;
    }

    @Test
    public void genesisIsTheDefaultRecordAtVersionZero() {
        final CoreLimits l = new CoreEngine(com.openexchange.core.TestClusterTime.US).limits();
        assertEquals(0L, l.version());
        assertEquals(60_000L, l.orderRequestTtlMs());
        assertEquals(900_000L, l.moneyRequestTtlMs());
        assertEquals(65_536, l.orderEventRingCapacity());
        assertEquals("no bound, and no default", 0, l.maxRememberedRequests());
        assertEquals(65_536, new CoreEngine(com.openexchange.core.TestClusterTime.US).orders().eventRing().capacity());
    }

    @Test
    public void aTimeAppliesToTheRequestsOfItsKindRememberedAfterTheRecord() {
        for (final boolean applied : new boolean[] {true, false}) { // false: the control
            final OrderRig r = funded();
            final CreateOrderCommand before = r.limit(1, 1, 0, ONE, ONE);
            r.create(before);
            r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(1), r.now);
            final long orderExpiry = r.now + ORDER_TTL * 1_000L;
            final long moneyExpiry = r.now + MONEY_TTL * 1_000L;
            r.advance(100);
            if (applied) {
                assertEquals(AdminResult.ACCEPTED, set(r, 1, 10_000L, 60_000L, 1_024).result());
            }
            assertEquals("a request remembered before the record keeps its deadline", orderExpiry,
                    r.orders.requests().get(1, before.requestIdHigh, before.requestIdLow).expiresAtUs);
            assertEquals(moneyExpiry, r.orders.requests().get(1, 9, 1).expiresAtUs);
            final CreateOrderCommand after = r.limit(1, 1, 0, ONE, ONE);
            r.create(after);
            r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, deposit(2), r.now);
            assertEquals(applied ? r.now + 10_000_000L : orderExpiry + 100,
                    r.orders.requests().get(1, after.requestIdHigh, after.requestIdLow).expiresAtUs);
            assertEquals(applied ? r.now + 60_000_000L : moneyExpiry + 100, r.orders.requests().get(1, 9, 2).expiresAtUs);
            r.advanceMs(10_000);
            r.sweep();
            assertEquals(applied, r.orders.requests().get(1, after.requestIdHigh, after.requestIdLow) == null);
            assertNotNull("the money request has its own time", r.orders.requests().get(1, 9, 2));
            r.markNow();
            r.create(before);
            assertTrue("the old one is still answered", r.only(CoreEngineEvent.OrderAck.class).duplicate());
            r.advanceMs(50_000);
            r.sweep();
            assertEquals(applied, r.orders.requests().get(1, 9, 2) == null);
        }
    }

    @Test
    public void theVersionIsMonotonicAndInvalidRecordsChangeNothing() {
        final OrderRig r = funded();
        final CoreEngineEvent.AdminAck first = set(r, 5, 60_000L, 90_000L, 100);
        assertEquals(AdminResult.ACCEPTED, first.result());
        assertEquals(5L, first.configVersion());
        assertEquals("ConfigApplied{LIMITS, market 0, version 5}", new CoreEngineEvent.ConfigApplied(ConfigKind.LIMITS, 0, 5L),
                r.first(CoreEngineEvent.ConfigApplied.class));
        r.markNow();
        r.engine.applyCoreLimitsSet(1L, 5, 60_000L, 90_000L, 100, MOST, V3Genesis.USERS, V3Genesis.OPEN_ORDERS, r.now);
        assertEquals("equal version, equal values", List.of(new CoreEngineEvent.AdminAck(1L, T_LIMITS, AdminResult.DUPLICATE, 0, 5L)),
                r.events());
        r.markNow();
        r.engine.applyCoreLimitsSet(2L, 5, 60_000L, 90_001L, 100, MOST, V3Genesis.USERS, V3Genesis.OPEN_ORDERS, r.now);
        assertEquals("equal version, other values", List.of(new CoreEngineEvent.AdminAck(2L, T_LIMITS, AdminResult.STALE, 0, 5L)),
                r.events());
        r.markNow();
        r.engine.applyCoreLimitsSet(8L, 5, 60_000L, 90_000L, 100, MOST - 1, V3Genesis.USERS, V3Genesis.OPEN_ORDERS, r.now);
        assertEquals("equal version, another bound", List.of(new CoreEngineEvent.AdminAck(8L, T_LIMITS, AdminResult.STALE, 0, 5L)),
                r.events());
        r.markNow();
        r.engine.applyCoreLimitsSet(3L, 4, 60_000L, 90_000L, 0, MOST, V3Genesis.USERS, V3Genesis.OPEN_ORDERS, r.now);
        assertEquals("a lower version", List.of(new CoreEngineEvent.AdminAck(3L, T_LIMITS, AdminResult.STALE, 0, 5L)), r.events());
        final long[][] invalid = {{0, 90_000, 100, MOST}, {9_999, 90_000, 100, MOST}, {900_001, 90_000, 100, MOST},
            {Long.MAX_VALUE, 90_000, 100, MOST}, {60_000, 0, 100, MOST}, {60_000, 59_999, 100, MOST},
            {60_000, 86_400_001, 100, MOST}, {60_000, Long.MIN_VALUE, 100, MOST}, {60_000, 90_000, -1, MOST},
            {60_000, 90_000, CoreLimits.MAX_ORDER_EVENT_RING_CAPACITY + 1L, MOST}, {60_000, 90_000, Integer.MAX_VALUE, MOST},
            {60_000, 90_000, 100, 0}, {60_000, 90_000, 100, Integer.MIN_VALUE}, // absent and the SBE null value: no default
            {60_000, 90_000, 100, 999}, {60_000, 90_000, 100, 16_000_001}};
        for (final long[] v : invalid) {
            r.markNow();
            r.engine.applyCoreLimitsSet(4L, 6, v[0], v[1], (int) v[2], (int) v[3], V3Genesis.USERS, V3Genesis.OPEN_ORDERS, r.now);
            assertEquals("invalid " + java.util.Arrays.toString(v), List.of(new CoreEngineEvent.AdminAck(4L, T_LIMITS,
                    AdminResult.REJECTED, CoreRejectReason.INVALID.code(), 5L)), r.events());
        }
        final CoreLimits l = r.engine.limits();
        assertEquals(5L, l.version());
        assertEquals(60_000L, l.orderRequestTtlMs());
        assertEquals(90_000L, l.moneyRequestTtlMs());
        assertEquals(100, l.orderEventRingCapacity());
        assertEquals(MOST, l.maxRememberedRequests());
        assertEquals(100, r.orders.eventRing().capacity());
    }

    @Test
    public void theLargestValuesAreTakenAndSurviveASnapshot() {
        assertEquals("the bound is the image format's: a 32-bit section length, a 16-byte head, 192 bytes per event",
                (Integer.MAX_VALUE - BalanceSnapshotCodec.ORDER_EVENT_RING_HEAD_BYTES) / OrderEventRing.RECORD_BYTES,
                CoreLimits.MAX_ORDER_EVENT_RING_CAPACITY);
        for (final long[] v : new long[][] {{10_000, 60_000, 0, 1_000},
            {900_000, 86_400_000, CoreLimits.MAX_ORDER_EVENT_RING_CAPACITY, 16_000_000}}) {
            final OrderRig r = funded();
            r.markNow();
            r.engine.applyCoreLimitsSet(1L, 1, v[0], v[1], (int) v[2], (int) v[3], V3Genesis.USERS, V3Genesis.OPEN_ORDERS, r.now);
            assertEquals(AdminResult.ACCEPTED, r.first(CoreEngineEvent.AdminAck.class).result());
            final CreateOrderCommand c = r.limit(1, 1, 0, ONE, ONE);
            r.create(c);
            assertEquals(r.now + v[0] * 1_000L, r.orders.requests().get(1, c.requestIdHigh, c.requestIdLow).expiresAtUs);
            final ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
            final int length = BalanceSnapshotCodec.serialize(r.engine, buf, 0);
            final CoreEngine restored = new CoreEngine(com.openexchange.core.TestClusterTime.US);
            BalanceSnapshotCodec.deserialize(buf, 0, length, restored);
            assertEquals(v[0], restored.limits().orderRequestTtlMs());
            assertEquals(v[1], restored.limits().moneyRequestTtlMs());
            assertEquals(v[2], restored.orders().eventRing().capacity());
            assertEquals(v[3], restored.limits().maxRememberedRequests());
            assertEquals(v[2] == 0 ? 0 : 1, restored.orders().eventRing().count());
        }
    }

    @Test
    public void theRecordAndItsDecisionsSurviveASnapshot() {
        final OrderRig r = funded();
        set(r, 3, 15_000L, 70_000L, 16);
        for (int i = 0; i < 4; i++) {
            createOnce(r);
        }
        final ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
        final int length = BalanceSnapshotCodec.serialize(r.engine, buf, 0);
        final CoreEngine restored = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        BalanceSnapshotCodec.deserialize(buf, 0, length, restored);
        restored.verifyRestoredInvariants();
        assertEquals(3L, restored.limits().version());
        assertEquals(15_000L, restored.limits().orderRequestTtlMs());
        assertEquals(70_000L, restored.limits().moneyRequestTtlMs());
        assertEquals(16, restored.limits().orderEventRingCapacity());
        assertEquals(16, restored.orders().eventRing().capacity());
        assertEquals(4, restored.orders().eventRing().count());
        final ExpandableArrayBuffer again = new ExpandableArrayBuffer();
        assertEquals("the image is a function of state", length, BalanceSnapshotCodec.serialize(restored, again, 0));
        for (int i = 0; i < length; i++) {
            assertEquals("image byte " + i, buf.getByte(i), again.getByte(i));
        }
        // the same next command gets the same decision on the restored engine and on the original
        final CreateOrderCommand fifth = r.limit(1, 1, 0, ONE, ONE);
        final com.openexchange.core.determinism.RecordingCoreSink sink = new com.openexchange.core.determinism.RecordingCoreSink();
        restored.setEventSink(sink);
        restored.orders().applyCreate(fifth, r.now);
        r.markNow();
        r.create(fifth);
        assertEquals("under the restored time", r.now + 15_000_000L,
                restored.orders().requests().get(1, fifth.requestIdHigh, fifth.requestIdLow).expiresAtUs);
        assertEquals(r.events(), sink.events());
    }
}
