// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.OrderFaultKind;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.infrastructure.generated.MeCommandOutcomeEncoder;
import com.openexchange.core.infrastructure.generated.MeJournalTerminalEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderStatus;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The v7 tails of the ME feed templates 63-64 are range-checked at decode: MeCommandOutcome result 9 and timeInForce 3
 * and MeJournalTerminal.rejectReason 255 are decode poison, never applied (at the exactly-next journalSeq the poison
 * latches the feed, 5.4); the legal neighbours (timeInForce 1 and 2, rejectReason 254) decode. The rig runs past the
 * behaviour-4 genesis and the ME's FRESH bind; every frame carries the bound epoch and journalSeq 2. What the core does
 * with the decoded tails (the outcome rows 7 and 8, the ME reject reason, the dense journalSeq) is behaviour and lives in
 * the order-engine suites.
 */
public class MeFeedV7DecodeTest {

    private static final long TS = 1_700_000_000_000L;
    private static final int HEADER = MessageHeaderEncoder.ENCODED_LENGTH;
    private static final long ONE = 100_000_000L;
    private static final int USD = 0;
    private static final int BTC = 1;
    private static final int MKT = 1;
    private static final long PX = 100 * ONE;
    private static final long LEG_BUY = 101L;
    private static final long LEG_SELL = 202L;

    private static final class Rig {
        final CoreEngine engine = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        final RecordingCoreSink sink = new RecordingCoreSink();
        final CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine);
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[8192]);
        final MessageHeaderEncoder header = new MessageHeaderEncoder();
        private long nextRequest = 1;
        int mark;

        Rig() {
            engine.setEventSink(sink);
            V3Genesis.boot(engine, TS);
            engine.gate().clearAll(OrderEntryGate.GLOBAL);
            engine.orders().workingChanged(OrderEntryGate.GLOBAL);
        }

        void deposit(final long user, final int asset, final long amount) {
            final DepositCommand d = new DepositCommand();
            d.reset();
            d.setUserId(user);
            d.setAssetId(asset);
            d.setAmount(amount);
            engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, TS);
        }

        long limit(final long user, final int side, final long qty) {
            final CreateOrderCommand c = new CreateOrderCommand();
            c.reset();
            c.correlationId = 7_000 + nextRequest;
            c.userId = user;
            c.marketId = MKT;
            c.side = side;
            c.price = PX;
            c.quantity = qty;
            c.requestIdHigh = 0xABCDL;
            c.requestIdLow = nextRequest++;
            engine.orders().applyCreate(c, TS);
            return engine.getNextOrderId() - 1;
        }

        /** A MeCommandOutcome (64) for (orderId, attempt 0, CREATE) with every v7 tail field set, at journalSeq 2. */
        int outcome(final long orderId, final long userId, final long legId, final int result, final int tif) {
            buf.setMemory(0, buf.capacity(), (byte) 0);
            final MeCommandOutcomeEncoder e = new MeCommandOutcomeEncoder().wrapAndApplyHeader(buf, 0, header)
                    .egressSeq(5).commandIdHigh(orderId).commandIdLow(0).userId(userId).omsOrderId(orderId).oldOrderId(0)
                    .price(PX).quantity(ONE).budget(0).marketId(MKT).commandKind((short) 0).orderType((short) 0)
                    .orderSide((short) 0).appliedPosition(5).meTimestampUs(TS).orderId(legId).status(0).reason(0)
                    .oldCancelled((short) 0).result(result).meEpoch(V3Genesis.GENESIS_ID)
                    .journalSeq(2).timeInForce((short) tif).expectedOldRemaining(0).ledgerSize(1).ledgerCapacity(100_000)
                    .behaviorVersion(2);
            return HEADER + e.encodedLength();
        }

        int terminal(final long leg, final long user, final int status, final int rejectReason) {
            buf.setMemory(0, buf.capacity(), (byte) 0);
            final MeJournalTerminalEncoder e = new MeJournalTerminalEncoder().wrapAndApplyHeader(buf, 0, header)
                    .egressSeq(7).orderId(leg).userId(user).marketId(MKT).status(OrderStatus.get((short) status))
                    .meTimestampUs(TS).omsOrderId(1).meEpoch(V3Genesis.GENESIS_ID).journalSeq(2).rejectReason((short) rejectReason);
            return HEADER + e.encodedLength();
        }

        void dispatch(final int length) {
            demuxer.dispatchTrusted(buf, 0, length, TS);
        }

        void markNow() {
            mark = sink.events().size();
        }

        List<CoreEngineEvent> events() {
            return new ArrayList<>(sink.events().subList(mark, sink.events().size()));
        }

        /** Nothing applied: the cursor stays at the FRESH bind and only the latch of a poisoned entry is emitted. */
        void assertNothingApplied() {
            assertEquals("the cursor stays at the bind", 1L, engine.feed().lastAppliedJournalSeq());
            for (final CoreEngineEvent e : events()) {
                assertTrue("only the latch is emitted: " + events(), e instanceof CoreEngineEvent.AdmissionState
                        || e instanceof CoreEngineEvent.FeedLatch || (e instanceof CoreEngineEvent.OrderFault f
                        && f.kind() == OrderFaultKind.FEED_HALT));
            }
        }
    }

    /** user 1 BUY order 1 still PENDING_NEW with its CREATE dispatch outstanding (attempt 0). */
    private static Rig pendingCreate() {
        final Rig r = new Rig();
        r.deposit(1, USD, 1_000 * ONE);
        assertEquals(1, r.limit(1, 0, ONE));
        assertTrue("precondition: the CREATE dispatch is pending",
                r.engine.orders().orders().get(1).has(CoreOrder.F_DISPATCH_PENDING));
        r.markNow();
        return r;
    }

    /** Orders 1 (BUY, leg 101) and 2 (SELL, leg 202) acknowledged, crossing at PX. */
    private static Rig crossedPair(final long qty) {
        final Rig r = new Rig();
        r.deposit(1, USD, 1_000 * ONE);
        r.deposit(2, BTC, 10 * ONE);
        assertEquals(1, r.limit(1, 0, qty));
        assertEquals(2, r.limit(2, 1, qty));
        // acked in the order engine directly (no feed entry: the cursor stays at the bind)
        r.engine.orders().applyOutcome(0L, 1, 0L, 1, 1, 0L, 0L, 0L, 0L, MKT, 0, 0, LEG_BUY, 0, TS, 0L, TS);
        r.engine.orders().applyOutcome(0L, 2, 0L, 2, 2, 0L, 0L, 0L, 0L, MKT, 0, 0, LEG_SELL, 0, TS, 0L, TS);
        r.markNow();
        return r;
    }

    @Test
    public void resultNineAndTimeInForceThreeAreDecodeRejects() {
        final Rig r = pendingCreate();
        r.dispatch(r.outcome(1, 1, LEG_BUY, 9, 0));
        assertEquals(1, r.demuxer.decodeRejectCount());
        r.dispatch(r.outcome(1, 1, LEG_BUY, 0, 3));
        assertEquals(2, r.demuxer.decodeRejectCount());
        r.dispatch(r.outcome(1, 1, LEG_BUY, -1, 0));
        assertEquals(3, r.demuxer.decodeRejectCount());
        assertEquals(0, r.demuxer.applyErrorCount());
        final CoreOrder o = r.engine.orders().orders().get(1);
        assertTrue("never reached the order: still pending", o.has(CoreOrder.F_DISPATCH_PENDING));
        assertEquals(0L, o.currentLegId);
        r.assertNothingApplied();
        // timeInForce 0..2 all decode
        for (final int tif : new int[] {1, 2}) {
            r.dispatch(r.outcome(1, 1, LEG_BUY, 0, tif));
        }
        assertEquals(3, r.demuxer.decodeRejectCount());
    }

    @Test
    public void terminalRejectReason255IsPoisonAnd254IsALegalMeCode() {
        final Rig c = crossedPair(ONE);
        c.dispatch(c.terminal(LEG_BUY, 1, OrderStatus.CANCELLED.value(), 255));
        assertEquals(1, c.demuxer.decodeRejectCount());
        assertEquals(0, c.demuxer.applyErrorCount());
        assertEquals("the leg stays live", LEG_BUY, c.engine.orders().orders().get(1).currentLegId);
        c.assertNothingApplied();

        final Rig d = crossedPair(ONE);
        d.dispatch(d.terminal(LEG_BUY, 1, OrderStatus.CANCELLED.value(), 254));
        assertEquals("254 is a legal ME code", 0, d.demuxer.decodeRejectCount());
        assertEquals("the terminal applied", 2L, d.engine.feed().lastAppliedJournalSeq());
        assertTrue("the terminal applied: " + d.events(), d.events().stream()
                .anyMatch(e -> e instanceof CoreEngineEvent.OrderEvent oe && oe.kind() == EventKind.CANCELLED));
    }
}
