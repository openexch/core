// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.gate.OrderEntryGate;
import com.openexchange.core.application.engine.order.CoreOrder;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.DispatchKind;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.GateReason;
import com.openexchange.core.domain.GateState;
import com.openexchange.core.domain.OrderFaultKind;
import com.openexchange.core.domain.FeedHaltReason;
import com.openexchange.core.domain.OrderStatus;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.MeJournalTradeBatchEncoder;
import com.openexchange.core.infrastructure.generated.MeJournalTradeEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderFaultDecoder;
import com.openexchange.core.infrastructure.generated.OrderSnapshotBatchDecoder;
import com.openexchange.core.infrastructure.generated.OrderSnapshotEndDecoder;
import com.openexchange.core.infrastructure.generated.PendingDispatchEndDecoder;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * Wire seams the engine-level suites do not pin: MeJournalTradeBatch (62) and MeJournalTrade (61) through
 * the demuxer's K5 fence into the order engine (contract 3.1), and the egress frames (OrderFault 113,
 * OrderSnapshotBatch 106, OrderSnapshotEnd 107, PendingDispatchEnd 108; contract section 4) through the publisher
 * and back off the wire. Modelled on {@link IngressFenceTest}'s rig.
 */
public class MeJournalBatchDemuxerTest {

    private static final long TS = 1_700_000_000_000L;
    private static final int HEADER = MessageHeaderEncoder.ENCODED_LENGTH;
    private static final long ONE = 100_000_000L;
    private static final int USD = 0;
    private static final int BTC = 1;
    private static final int MKT = 1;
    private static final long PX = 100 * ONE;
    private static final long LEG_BUY = 101L;
    private static final long LEG_SELL = 202L;

    /**
     * Engine + demuxer + recording sink past the behaviour-4 genesis and the ME's FRESH bind (journalSeq 1), with the order
     * gate open and a crossed BUY/SELL pair. Trade {@code t} rides journalSeq {@code t + 1} of the bound epoch.
     */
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
            d.setCorrelationId(0);
            d.setUserId(user);
            d.setAssetId(asset);
            d.setAmount(amount);
            engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, TS);
        }

        long limit(final long user, final int side, final long price, final long qty) {
            final CreateOrderCommand c = new CreateOrderCommand();
            c.reset();
            c.correlationId = 7_000 + nextRequest;
            c.userId = user;
            c.marketId = MKT;
            c.side = side;
            c.orderType = 0;
            c.timeInForce = 0;
            c.price = price;
            c.quantity = qty;
            c.requestIdHigh = 0xABCDL;
            c.requestIdLow = nextRequest++;
            engine.orders().applyCreate(c, TS);
            return engine.getNextOrderId() - 1;
        }

        /** CREATE APPLIED outcome for attempt 0 (contract 3.3): the core learns the leg. */
        void ack(final long orderId, final long userId, final long legId) {
            engine.orders().applyOutcome(0L, orderId, 0L, userId, orderId, 0L, 0L, 0L, 0L, MKT, 0, 0, legId, 0, TS, 0L, TS);
        }

        /** One MeJournalTrade (61): order 2 (SELL, leg 202, user 2) takes against resting order 1 (BUY, leg 101, user 1). */
        int trade(final long tradeId, final long qty) {
            final MeJournalTradeEncoder e = new MeJournalTradeEncoder().wrapAndApplyHeader(buf, 0, header)
                    .egressSeq(1_000 + tradeId).tradeId(tradeId).marketId(MKT)
                    .takerOrderId(LEG_SELL).takerUserId(2).makerOrderId(LEG_BUY).makerUserId(1)
                    .price(PX).quantity(qty).takerIsBuy(BoolFlag.FALSE).meTimestampUs(TS)
                    .takerOmsOrderId(2).makerOmsOrderId(1).meEpoch(V3Genesis.GENESIS_ID).journalSeq(tradeId + 1);
            return HEADER + e.encodedLength();
        }

        /** A MeJournalTradeBatch (62) of {@code n} dense trades from {@code firstTradeId}, same parties as {@link #trade}. */
        int tradeBatch(final int n, final long firstTradeId, final long qty) {
            final MeJournalTradeBatchEncoder e = new MeJournalTradeBatchEncoder().wrapAndApplyHeader(buf, 0, header);
            final MeJournalTradeBatchEncoder.TradesEncoder g = e.tradesCount(n);
            for (int i = 0; i < n; i++) {
                final long id = firstTradeId + i;
                g.next().egressSeq(1_000 + id).tradeId(id).marketId(MKT)
                        .takerOrderId(LEG_SELL).takerUserId(2).makerOrderId(LEG_BUY).makerUserId(1)
                        .price(PX).quantity(qty).takerIsBuy(BoolFlag.FALSE).meTimestampUs(TS)
                        .takerOmsOrderId(2).makerOmsOrderId(1).meEpoch(V3Genesis.GENESIS_ID).journalSeq(id + 1);
            }
            return HEADER + e.encodedLength();
        }

        /** Byte offset of entry {@code i}'s takerIsBuy inside a MeJournalTradeBatch frame at offset 0. */
        static int batchTakerIsBuyOffset(final int i) {
            return HEADER + MeJournalTradeBatchEncoder.BLOCK_LENGTH + MeJournalTradeBatchEncoder.TradesEncoder.sbeHeaderSize()
                    + i * MeJournalTradeBatchEncoder.TradesEncoder.sbeBlockLength()
                    + MeJournalTradeBatchEncoder.TradesEncoder.takerIsBuyEncodingOffset();
        }

        void dispatch(final int length) {
            demuxer.dispatchTrusted(buf, 0, length, TS);
        }

        void markNow() {
            mark = sink.events().size();
        }

        List<CoreEngineEvent> events() {
            return sink.events().subList(mark, sink.events().size());
        }

        long count(final Class<? extends CoreEngineEvent> type) {
            return events().stream().filter(type::isInstance).count();
        }

        List<CoreEngineEvent.OrderEvent> fills(final long orderId) {
            final List<CoreEngineEvent.OrderEvent> out = new ArrayList<>();
            for (final CoreEngineEvent e : events()) {
                if (e instanceof CoreEngineEvent.OrderEvent oe && oe.orderId() == orderId && oe.kind() == EventKind.FILL) {
                    out.add(oe);
                }
            }
            return out;
        }

        List<Long> settledTradeIds() {
            final List<Long> out = new ArrayList<>();
            for (final CoreEngineEvent e : events()) {
                if (e instanceof CoreEngineEvent.Settled s) {
                    out.add(s.tradeId());
                }
            }
            return out;
        }
    }

    /** user 1: 1000 USD, BUY LIMIT 100 x qty (order 1, leg 101); user 2: 10 BTC, SELL LIMIT 100 x qty (order 2, leg 202). */
    private static Rig crossedPair(final long qty) {
        final Rig r = new Rig();
        r.deposit(1, USD, 1_000 * ONE);
        r.deposit(2, BTC, 10 * ONE);
        assertEquals(1, r.limit(1, 0, PX, qty));
        assertEquals(2, r.limit(2, 1, PX, qty));
        r.ack(1, 1, LEG_BUY);
        r.ack(2, 2, LEG_SELL);
        assertEquals("precondition (3.3): order 1 learned leg 101", LEG_BUY, r.engine.orders().orders().get(1).currentLegId);
        assertEquals("precondition (3.3): order 2 learned leg 202", LEG_SELL, r.engine.orders().orders().get(2).currentLegId);
        assertEquals(0, r.engine.getLastAppliedTradeId());
        r.markNow();
        return r;
    }

    /** Capturing egress: copies every frame (the publisher reuses its scratch) with its channel and routing. */
    private static final class CapturingEgress implements CoreEventPublisher.Egress {
        final List<byte[]> frames = new ArrayList<>();
        final List<Integer> channels = new ArrayList<>();
        final List<CoreEventPublisher.Routing> routings = new ArrayList<>();

        @Override
        public void emit(final MutableDirectBuffer buffer, final int offset, final int length, final int channel,
                         final CoreEventPublisher.Routing routing) {
            final byte[] copy = new byte[length];
            buffer.getBytes(offset, copy);
            frames.add(copy);
            channels.add(channel);
            routings.add(routing);
        }

        UnsafeBuffer frame(final int i) {
            return new UnsafeBuffer(frames.get(i));
        }

        int templateId(final int i) {
            return new MessageHeaderDecoder().wrap(frame(i), 0).templateId();
        }
    }

    // contract 3.1 via 62: three dense trades in one batch apply in group order, money first, then both legs
    @Test
    public void tradeBatchOfThreeDenseTradesAppliesAllThreeInGroupOrder() {
        final Rig r = crossedPair(3 * ONE);
        r.dispatch(r.tradeBatch(3, 1, ONE));
        assertEquals(0, r.demuxer.decodeRejectCount());
        assertEquals(0, r.demuxer.applyErrorCount());
        assertEquals("the resume key advanced through the whole group", 3, r.engine.getLastAppliedTradeId());
        assertEquals("SETTLED x3 in group order", List.of(1L, 2L, 3L), r.settledTradeIds());
        for (final long orderId : new long[] {1, 2}) {
            final List<CoreEngineEvent.OrderEvent> fills = r.fills(orderId);
            assertEquals("one FILL per trade on order " + orderId + ", got " + r.events(), 3, fills.size());
            for (int i = 0; i < 3; i++) {
                assertEquals("trade id in group order", i + 1, fills.get(i).tradeId());
                assertEquals(ONE, fills.get(i).lastQty());
                assertEquals(PX, fills.get(i).lastPrice());
                assertEquals((i + 1) * ONE, fills.get(i).filledQty());
                assertEquals((2 - i) * ONE, fills.get(i).remainingQty());
                assertEquals(i < 2 ? OrderStatus.PARTIALLY_FILLED : OrderStatus.FILLED, fills.get(i).status());
            }
            assertEquals("the terminal FILL event carries holdRemaining 0 (3.8 #12)", 0L, fills.get(2).holdRemaining());
            assertNull("FILLED removes the record (3.1 step 3)", r.engine.orders().orders().get(orderId));
        }
        assertEquals("user 1 paid 300 USD and holds 3 BTC", 700 * ONE, r.engine.account(1).available(USD));
        assertEquals(3 * ONE, r.engine.account(1).available(BTC));
        assertEquals(0L, r.engine.account(1).locked(USD));
        assertEquals("user 2 sold 3 BTC for 300 USD", 300 * ONE, r.engine.account(2).available(USD));
        assertEquals(7 * ONE, r.engine.account(2).available(BTC));
        assertEquals(0L, r.engine.account(2).locked(BTC));
        assertEquals(3 * ONE, r.engine.orders().user(1).position[MKT]);
        assertEquals(-3 * ONE, r.engine.orders().user(2).position[MKT]);
        assertEquals(0, r.engine.orders().orderFaultCount());
    }

    // K5 at the 62 boundary (3.5): the batch is judged entry by entry. The well-formed exactly-next entry 0 applies; an
    // invalid enum byte in the SECOND entry is a decode reject that latches the feed at that entry, and neither it nor
    // entry 2 applies
    @Test
    public void poisonInTheSecondEntryOfATradeBatchStopsTheBatchAtThatEntry() {
        final Rig r = crossedPair(3 * ONE);
        final int len = r.tradeBatch(3, 1, ONE);
        r.buf.putByte(Rig.batchTakerIsBuyOffset(1), (byte) 7);
        r.dispatch(len);
        assertEquals("a decode reject", 1, r.demuxer.decodeRejectCount());
        assertEquals("not an apply failure", 0, r.demuxer.applyErrorCount());
        assertEquals("entry 0 applied, entries 1 and 2 did not", 1, r.engine.getLastAppliedTradeId());
        assertEquals(List.of(1L), r.settledTradeIds());
        assertEquals("the cursor stops before the poisoned entry", 2L, r.engine.feed().lastAppliedJournalSeq());
        assertEquals("the poisoned entry latched the feed", FeedHaltReason.SOURCE_SCHEMA, r.engine.feed().latchReason());
        assertEquals(3L, r.engine.feed().latchSeenSeq());
        final CoreOrder o1 = r.engine.orders().orders().get(1);
        assertNotNull(o1);
        assertEquals("one fill only", ONE, o1.filledQty);
        assertEquals(2 * ONE, o1.remainingQty);
        assertEquals(OrderStatus.PARTIALLY_FILLED.code(), o1.status);
        assertEquals("money moved for entry 0 only", 200 * ONE, r.engine.account(1).locked(USD));
        assertEquals(700 * ONE, r.engine.account(1).available(USD));
        assertEquals(2 * ONE, r.engine.account(2).locked(BTC));
        assertEquals(100 * ONE, r.engine.account(2).available(USD));
        assertEquals(ONE, r.engine.orders().user(1).position[MKT]);
        r.engine.verifyRestoredInvariants();
    }

    // K5 at the 61 boundary: an invalid takerIsBuy byte on a single trade is a decode reject, never a throw or a half-apply;
    // at the exactly-next journalSeq it latches the feed (5.4) and nothing of the trade applies
    @Test
    public void singleTradeWithAnInvalidTakerIsBuyByteIsADecodeReject() {
        final Rig r = crossedPair(ONE);
        final int len = r.trade(1, ONE);
        r.buf.putByte(HEADER + MeJournalTradeEncoder.takerIsBuyEncodingOffset(), (byte) 7);
        r.dispatch(len);
        assertEquals(1, r.demuxer.decodeRejectCount());
        assertEquals(0, r.demuxer.applyErrorCount());
        assertEquals(0, r.engine.getLastAppliedTradeId());
        assertEquals(0, r.count(CoreEngineEvent.Settled.class));
        assertEquals(1L, r.engine.feed().lastAppliedJournalSeq());
        assertEquals(FeedHaltReason.SOURCE_SCHEMA, r.engine.feed().latchReason());
        for (final CoreEngineEvent e : r.events()) {
            assertTrue("only the latch is emitted, got " + r.events(), e instanceof CoreEngineEvent.AdmissionState
                    || e instanceof CoreEngineEvent.FeedLatch || e instanceof CoreEngineEvent.OrderFault);
        }
        assertEquals(0L, r.engine.orders().orders().get(1).filledQty);
        assertEquals(100 * ONE, r.engine.account(1).locked(USD));
        // control: the clean frame on a twin rig applies
        final Rig clean = crossedPair(ONE);
        clean.dispatch(clean.trade(1, ONE));
        assertEquals(1, clean.engine.getLastAppliedTradeId());
        assertEquals(List.of(1L), clean.settledTradeIds());
        assertNull("1 x 1 fills order 1 completely", clean.engine.orders().orders().get(1));
        assertEquals(0, clean.demuxer.decodeRejectCount());
    }

    // contract section 4: OrderFault (113) on CH_CONTROL, BROADCAST, field for field
    @Test
    public void orderFaultReachesTheWireAsTemplate113OnControlBroadcast() {
        final CapturingEgress egress = new CapturingEgress();
        final CoreEventPublisher p = new CoreEventPublisher(egress, () -> false);
        p.onOrderFault(OrderFaultKind.SETTLE, 7L, 3L, MKT, 42L, 5 * ONE, 99L);
        assertEquals("one frame", 1, egress.frames.size());
        assertEquals(OrderFaultDecoder.TEMPLATE_ID, egress.templateId(0));
        assertEquals(113, egress.templateId(0));
        final MessageHeaderDecoder h = new MessageHeaderDecoder().wrap(egress.frame(0), 0);
        assertEquals(OrderFaultDecoder.SCHEMA_ID, h.schemaId());
        assertEquals(OrderFaultDecoder.SCHEMA_VERSION, h.version());
        final OrderFaultDecoder d = new OrderFaultDecoder().wrapAndApplyHeader(egress.frame(0), 0, h);
        assertEquals(com.openexchange.core.infrastructure.generated.OrderFaultKind.SETTLE, d.kind());
        assertEquals(7L, d.orderId());
        assertEquals(3L, d.userId());
        assertEquals(MKT, d.marketId());
        assertEquals(42L, d.tradeId());
        assertEquals(5 * ONE, d.amount());
        assertEquals(99L, d.logPosition());
        assertEquals("CH_CONTROL", CoreEventPublisher.CH_CONTROL, (int) egress.channels.get(0));
        assertEquals("BROADCAST", CoreEventPublisher.Routing.BROADCAST, egress.routings.get(0));
        // every domain kind maps onto its wire code
        for (final OrderFaultKind k : OrderFaultKind.values()) {
            p.onOrderFault(k, 1L, 1L, MKT, 0L, 0L, 0L);
            final int i = egress.frames.size() - 1;
            final OrderFaultDecoder dk = new OrderFaultDecoder().wrapAndApplyHeader(egress.frame(i), 0, new MessageHeaderDecoder().wrap(egress.frame(i), 0));
            assertEquals("wire code of " + k, k.code(), dk.kind().value());
        }
    }

    private static CoreOrder[] page(final int n) {
        final CoreOrder[] page = new CoreOrder[n];
        for (int i = 0; i < n; i++) {
            final CoreOrder o = new CoreOrder();
            o.clear();
            o.orderId = i + 1;
            o.userId = 1 + (i % 3);
            o.marketId = MKT;
            o.status = (byte) (i % 2 == 0 ? OrderStatus.NEW.code() : OrderStatus.PARTIALLY_FILLED.code());
            o.side = (byte) (i % 2);
            o.price = (100 + i) * ONE;
            o.quantity = (i + 1) * ONE;
            o.filledQty = i % 2 == 0 ? 0L : ONE / 2;
            o.remainingQty = o.quantity - o.filledQty;
            o.holdAssetId = i % 2 == 0 ? USD : BTC;
            o.holdAmount = (i + 1) * 10 * ONE;
            o.currentLegId = 1_000 + i;
            o.attempt = i % 3;
            o.clientOrderIdHigh = i;
            o.clientOrderIdLow = 2L * i;
            o.createdAtUs = TS;
            o.updatedAtUs = TS + i;
            page[i] = o;
        }
        return page;
    }

    // "publisher: 106 frames of <= 42" on CH_SNAPSHOTS ORIGIN: 60 entries = one frame of 42 and one of 18
    @Test
    public void orderSnapshotBatchOfSixtyEntriesIsChunkedIntoFramesOf42And18OnSnapshotsOrigin() {
        final CapturingEgress egress = new CapturingEgress();
        final CoreEventPublisher p = new CoreEventPublisher(egress, () -> false);
        final CoreOrder[] page = page(60);
        p.onOrderSnapshotBatch(0x5A, page, 60);
        assertEquals("two frames", 2, egress.frames.size());
        final int[] expectedCounts = {42, 18};
        int next = 0;
        for (int f = 0; f < 2; f++) {
            assertEquals(OrderSnapshotBatchDecoder.TEMPLATE_ID, egress.templateId(f));
            assertEquals("CH_SNAPSHOTS", CoreEventPublisher.CH_SNAPSHOTS, (int) egress.channels.get(f));
            assertEquals("ORIGIN", CoreEventPublisher.Routing.ORIGIN, egress.routings.get(f));
            final UnsafeBuffer frame = egress.frame(f);
            final OrderSnapshotBatchDecoder d = new OrderSnapshotBatchDecoder().wrapAndApplyHeader(frame, 0, new MessageHeaderDecoder().wrap(frame, 0));
            final OrderSnapshotBatchDecoder.OrdersDecoder g = d.orders();
            assertEquals("frame " + f + " entry count", expectedCounts[f], g.count());
            while (g.hasNext()) {
                g.next();
                final CoreOrder o = page[next++];
                assertEquals("orderId in page order", o.orderId, g.orderId());
                assertEquals(o.userId, g.userId());
                assertEquals(o.marketId, g.marketId());
                assertEquals(o.status, (byte) g.status().value());
                assertEquals(o.side, (byte) g.side().value());
                assertEquals(o.price, g.price());
                assertEquals(o.quantity, g.quantity());
                assertEquals(o.filledQty, g.filledQty());
                assertEquals(o.remainingQty, g.remainingQty());
                assertEquals(o.holdAssetId, g.holdAssetId());
                assertEquals(o.holdAmount, g.holdAmount());
                assertEquals(o.currentLegId, g.meOrderId());
                assertEquals(o.attempt, g.sliceSeq());
                assertEquals(o.clientOrderIdHigh, g.clientOrderIdHigh());
                assertEquals(o.clientOrderIdLow, g.clientOrderIdLow());
                assertEquals(o.updatedAtUs, g.updatedAtUs());
            }
        }
        assertEquals("all 60 entries went out", 60, next);
        // exactly 42 is one frame; 43 is two
        p.onOrderSnapshotBatch(0x5A, page, 42);
        assertEquals(3, egress.frames.size());
        p.onOrderSnapshotBatch(0x5A, page, 43);
        assertEquals(5, egress.frames.size());
        final UnsafeBuffer last = egress.frame(4);
        assertEquals(1, new OrderSnapshotBatchDecoder().wrapAndApplyHeader(last, 0, new MessageHeaderDecoder().wrap(last, 0)).orders().count());
    }

    // contract section 4: OrderSnapshotEnd (107) and PendingDispatchEnd (108) decode back exactly, ORIGIN
    @Test
    public void pendingDispatchEndAndOrderSnapshotEndDecodeBackExactly() {
        final CapturingEgress egress = new CapturingEgress();
        final CoreEventPublisher p = new CoreEventPublisher(egress, () -> false);
        p.onOrderSnapshotEnd(0x5B, 60, 60L, 777L);
        assertEquals(1, egress.frames.size());
        assertEquals(OrderSnapshotEndDecoder.TEMPLATE_ID, egress.templateId(0));
        assertEquals(107, egress.templateId(0));
        final OrderSnapshotEndDecoder se = new OrderSnapshotEndDecoder().wrapAndApplyHeader(egress.frame(0), 0, new MessageHeaderDecoder().wrap(egress.frame(0), 0));
        assertEquals(0x5B, se.correlationId());
        assertEquals(60, se.entryCount());
        assertEquals(60L, se.nextOrderId());
        assertEquals(777L, se.asOfLogPosition());
        assertEquals("CH_SNAPSHOTS", CoreEventPublisher.CH_SNAPSHOTS, (int) egress.channels.get(0));
        assertEquals("ORIGIN", CoreEventPublisher.Routing.ORIGIN, egress.routings.get(0));

        p.onMeDispatchReply(5L, 9L, 1L, DispatchKind.CANCEL, 1L, 9L, 77L, MKT, 0, 0, 0L, 0L, 0L, 0);
        p.onPendingDispatchEnd(0x5C, 7, 123L);
        assertEquals(3, egress.frames.size());
        assertEquals(PendingDispatchEndDecoder.TEMPLATE_ID, egress.templateId(2));
        assertEquals(108, egress.templateId(2));
        final PendingDispatchEndDecoder pe = new PendingDispatchEndDecoder().wrapAndApplyHeader(egress.frame(2), 0, new MessageHeaderDecoder().wrap(egress.frame(2), 0));
        assertEquals(0x5C, pe.correlationId());
        assertEquals(7, pe.count());
        assertEquals(123L, pe.headDispatchSeq());
        assertEquals("ORIGIN", CoreEventPublisher.Routing.ORIGIN, egress.routings.get(2));
        assertEquals("the end frame rides the same channel as the DISPATCHREPLY frames it terminates",
                egress.channels.get(1), egress.channels.get(2));
        assertEquals("the DISPATCHREPLY frame is ORIGIN too", CoreEventPublisher.Routing.ORIGIN, egress.routings.get(1));
        assertTrue("a zero page still has an end frame",
                decodesPendingEnd(p, egress, 0x5D, 0, 0L));
    }

    private static boolean decodesPendingEnd(final CoreEventPublisher p, final CapturingEgress egress, final long corr, final int count, final long head) {
        p.onPendingDispatchEnd(corr, count, head);
        final int i = egress.frames.size() - 1;
        final PendingDispatchEndDecoder d = new PendingDispatchEndDecoder().wrapAndApplyHeader(egress.frame(i), 0, new MessageHeaderDecoder().wrap(egress.frame(i), 0));
        return d.correlationId() == corr && d.count() == count && d.headDispatchSeq() == head;
    }
}
