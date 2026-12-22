// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.application.engine.order;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.domain.CoreEventSink;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.domain.EventKind;
import com.openexchange.core.domain.OrderFaultKind;
import com.openexchange.core.domain.OrderJournalSink;
import com.openexchange.core.domain.commands.AmendOrderCommand;
import com.openexchange.core.domain.commands.CancelOrderCommand;
import com.openexchange.core.domain.commands.CreateOrderCommand;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.OrderAckDecoder;
import com.openexchange.core.infrastructure.generated.OrderEventDecoder;
import com.openexchange.core.infrastructure.generated.OrderSnapshotBatchDecoder;
import com.openexchange.core.infrastructure.persistence.BalanceSnapshotCodec;
import com.openexchange.core.infrastructure.publisher.CoreEventPublisher;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.MutableDirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static com.openexchange.core.application.engine.order.AmendSupport.APPLIED;
import static com.openexchange.core.application.engine.order.AmendSupport.KIND_AMEND;
import static com.openexchange.core.application.engine.order.AmendSupport.LEG;
import static com.openexchange.core.application.engine.order.AmendSupport.ME_REJECTED;
import static com.openexchange.core.application.engine.order.AmendSupport.NEW_LEG;
import static com.openexchange.core.application.engine.order.FeedRig.LEG1;
import static com.openexchange.core.application.engine.order.FeedRig.LEG2;
import static com.openexchange.core.application.engine.order.FeedRig.MKT;
import static com.openexchange.core.application.engine.order.OrderRig.ONE;
import static com.openexchange.core.application.engine.order.OrderRig.USD;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * Money schema 11 carries real values: the fill's liquidity, the order's cumQuoteQty (the ledger's own per-fill quote
 * term, truncated to 10^-8, summed exactly), the clientOrderId on the other side of a replace, the OrderAck's live
 * quantities and the OrderSnapshotBatch's correlationId and cumQuoteQty. Every check reads the production publisher's
 * frames, decoded with the generated decoders, next to the engine's recorded events.
 */
public class MoneySchemaV11ValuesTest {

    private static final long CID_HI = 0xC1D0L;

    // ------------------------------------------------------------------------------------------ the wire capture

    /** Every frame the production publisher emits, copied. */
    private static final class Frames implements CoreEventPublisher.Egress {
        final List<byte[]> all = new ArrayList<>();

        @Override
        public void emit(final MutableDirectBuffer buffer, final int offset, final int length, final int channel,
                         final CoreEventPublisher.Routing routing) {
            final byte[] copy = new byte[length];
            buffer.getBytes(offset, copy);
            all.add(copy);
        }

        int mark() {
            return all.size();
        }

        List<UnsafeBuffer> of(final int templateId, final int from) {
            final List<UnsafeBuffer> out = new ArrayList<>();
            for (final byte[] f : all.subList(from, all.size())) {
                final UnsafeBuffer b = new UnsafeBuffer(f);
                if (new MessageHeaderDecoder().wrap(b, 0).templateId() == templateId) {
                    out.add(b);
                }
            }
            return out;
        }

        List<OrderEventDecoder> events(final long orderId, final int from) {
            final List<OrderEventDecoder> out = new ArrayList<>();
            for (final UnsafeBuffer b : of(OrderEventDecoder.TEMPLATE_ID, from)) {
                final OrderEventDecoder d = new OrderEventDecoder().wrapAndApplyHeader(b, 0, new MessageHeaderDecoder());
                if (d.orderId() == orderId) {
                    out.add(d);
                }
            }
            return out;
        }

        List<OrderAckDecoder> acks(final int from) {
            final List<OrderAckDecoder> out = new ArrayList<>();
            for (final UnsafeBuffer b : of(OrderAckDecoder.TEMPLATE_ID, from)) {
                out.add(new OrderAckDecoder().wrapAndApplyHeader(b, 0, new MessageHeaderDecoder()));
            }
            return out;
        }
    }

    /** The rig's recording sink and the production publisher, both called for every sink call. */
    private static Frames wire(final OrderRig r) {
        final Frames frames = new Frames();
        r.engine.setEventSink(tee(r.sink, new CoreEventPublisher(frames, () -> false)));
        return frames;
    }

    private static CoreEventSink tee(final CoreEventSink recording, final CoreEventSink publisher) {
        return (CoreEventSink) Proxy.newProxyInstance(CoreEventSink.class.getClassLoader(), new Class<?>[] {CoreEventSink.class},
                (proxy, method, args) -> {
                    try {
                        method.invoke(publisher, args);
                        return method.invoke(recording, args);
                    } catch (final InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
    }

    private static long egress = 10_000;

    /**
     * A trade the way production applies it: through {@link CoreEngine#onMeTrade}, which names the ME record (and so the
     * taker and the maker) for the events of the apply. The order engine's own {@code applyTrade} is the inner half.
     */
    private static void meTrade(final OrderRig r, final long tradeId, final long takerOrder, final long takerLeg,
                                final long takerUser, final long makerOrder, final long makerLeg, final long makerUser,
                                final long px, final long qty, final boolean takerIsBuy) {
        final long e = ++egress;
        // the feed admits the exactly-next journalSeq of the bound ME epoch
        assertTrue("the trade applied", r.engine.onMeTrade(e, ++r.jseq, tradeId, MKT, takerLeg, takerUser, makerLeg, makerUser, px,
                qty, takerIsBuy, r.now, takerOrder, makerOrder, com.openexchange.core.determinism.V3Genesis.GENESIS_ID, r.now));
    }

    /** The ledger's quote term of one fill, computed independently: floor(price * qty / 10^8), both positive. */
    private static long term(final long price, final long qty) {
        return BigInteger.valueOf(price).multiply(BigInteger.valueOf(qty)).divide(BigInteger.valueOf(ONE)).longValueExact();
    }

    // ------------------------------------------------------------------------------------------ cumQuoteQty, liquidity

    /**
     * Three fills of one BUY (a partial whose quote truncates, a partial, then the full fill): every FILL event carries
     * the running sum of the per-fill terms, exactly, on the wire and on the record; the full fill's event carries the
     * total; the seller's credited quote equals the sell order's cumQuoteQty (no OVERFILL here, so the sum of the terms is what the ledger moved). The
     * resting BUY is MAKER and the SELL that hits it TAKER, on every fill.
     */
    @Test
    public void cumQuoteQtyAccumulatesExactlyOverPartialAndFullFillsAndLiquidityNamesMakerAndTaker() {
        final FeedRig f = FeedRig.pair(2_000 * ONE, 10 * ONE, 101 * ONE, 4 * ONE, 99 * ONE, 4 * ONE); // fills between 99 and 101
        final Frames frames = wire(f.r);
        final int from = frames.mark();
        final long[][] fills = {
            {10_033_333_333L, 3L},             // 100.33333333 x 0.00000003 = 300.99999999e-8: the term truncates to 300
            {9_999_999_999L, ONE + 7},         // 99.99999999 x 1.00000007
            {100 * ONE, 4 * ONE - 3 - ONE - 7}, // the rest: the full fill
        };
        long sum = 0;
        final List<Long> running = new ArrayList<>();
        long tradeId = 1;
        for (final long[] fill : fills) {
            meTrade(f.r, tradeId++, 2, LEG2, 2, 1, LEG1, 1, fill[0], fill[1], false);
            sum += term(fill[0], fill[1]);
            running.add(sum);
        }
        assertEquals("the first term truncates (300.99999999e-8 -> 300e-8)", 300L, term(fills[0][0], fills[0][1]));

        for (final long orderId : new long[] {1, 2}) {
            final List<OrderEventDecoder> wireFills = new ArrayList<>();
            for (final OrderEventDecoder d : frames.events(orderId, from)) {
                if (d.eventKind() == com.openexchange.core.infrastructure.generated.EventKind.FILL) {
                    wireFills.add(d);
                }
            }
            assertEquals("three FILL events for order " + orderId, 3, wireFills.size());
            final List<CoreEngineEvent.OrderEvent> recorded = new ArrayList<>();
            for (final CoreEngineEvent.OrderEvent e : f.orderEvents(orderId)) {
                if (e.kind() == EventKind.FILL) {
                    recorded.add(e);
                }
            }
            for (int i = 0; i < 3; i++) {
                assertEquals("order " + orderId + " fill " + i + " cumQuoteQty on the wire", (long) running.get(i),
                        wireFills.get(i).cumQuoteQty());
                assertEquals("order " + orderId + " fill " + i + " cumQuoteQty recorded", (long) running.get(i),
                        recorded.get(i).cumQuoteQty());
                final int liquidity = orderId == 1 ? OrderJournalSink.LIQUIDITY_MAKER : OrderJournalSink.LIQUIDITY_TAKER;
                assertEquals("order " + orderId + " fill " + i + " liquidity", liquidity, wireFills.get(i).liquidityRaw());
                assertEquals(liquidity, recorded.get(i).liquidity());
                assertEquals("no replace: 0/0", 0L, wireFills.get(i).replaceClientOrderIdHigh());
                assertEquals(0L, wireFills.get(i).replaceClientOrderIdLow());
            }
            assertEquals("the last fill is the terminal one", com.openexchange.core.infrastructure.generated.OrderStatus.FILLED,
                    wireFills.get(2).status());
        }
        assertEquals("the seller was credited exactly the sell order's cumQuoteQty", sum,
                f.r.engine.account(2).available(USD));
    }

    /** The other way round: the BUY takes (TAKER), the resting SELL is MAKER; every non-fill event carries NONE. */
    @Test
    public void theTakerIsTakerAndEveryNonFillEventCarriesNoLiquidity() {
        final FeedRig f = FeedRig.open();
        final Frames frames = wire(f.r);
        final int from = frames.mark();
        f.r.deposit(1, USD, 1_000 * ONE);
        f.r.deposit(2, OrderRig.BTC, 10 * ONE);
        f.r.create(f.r.limit(1, MKT, 0, 100 * ONE, 2 * ONE));
        f.r.create(f.r.limit(2, MKT, 1, 100 * ONE, 2 * ONE));
        f.ack(1, 1, LEG1);
        f.ack(2, 2, LEG2);
        meTrade(f.r, 1, 1, LEG1, 1, 2, LEG2, 2, 100 * ONE, ONE, true);
        int fills = 0;
        int others = 0;
        for (final long orderId : new long[] {1, 2}) {
            for (final OrderEventDecoder d : frames.events(orderId, from)) {
                if (d.eventKind() == com.openexchange.core.infrastructure.generated.EventKind.FILL) {
                    assertEquals("order " + orderId, orderId == 1 ? OrderJournalSink.LIQUIDITY_TAKER
                            : OrderJournalSink.LIQUIDITY_MAKER, d.liquidityRaw());
                    assertEquals(100 * ONE, d.cumQuoteQty());
                    fills++;
                } else {
                    assertEquals("order " + orderId + " " + d.eventKind(), OrderJournalSink.LIQUIDITY_NONE, d.liquidityRaw());
                    assertEquals("nothing filled yet", 0L, d.cumQuoteQty());
                    others++;
                }
            }
        }
        assertEquals(2, fills);
        assertEquals("ACCEPTED and ACK_NEW of both orders", 4, others);
    }

    /**
     * A cumQuoteQty that would reach Long.MAX_VALUE saturates there, and an OrderFault CUM_QUOTE_OVERFLOW names the term
     * not counted; the money moves as always.
     */
    @Test
    public void aCumQuoteQtyThatWouldReachLongMaxSaturatesAndSaysSo() {
        final FeedRig f = FeedRig.pair(2_000 * ONE, 10 * ONE, 100 * ONE, 4 * ONE, 100 * ONE, 4 * ONE);
        final Frames frames = wire(f.r);
        f.r.orders.orders().get(1L).cumQuoteQty = Long.MAX_VALUE - 5; // the state a long history would leave
        f.r.markNow();
        final int from = frames.mark();
        meTrade(f.r, 1, 2, LEG2, 2, 1, LEG1, 1, 100 * ONE, ONE, false);
        assertEquals(Long.MAX_VALUE, f.r.orders.orders().get(1L).cumQuoteQty);
        final CoreEngineEvent.OrderFault fault = f.r.first(CoreEngineEvent.OrderFault.class);
        assertEquals(OrderFaultKind.CUM_QUOTE_OVERFLOW, fault.kind());
        assertEquals(1L, fault.orderId());
        assertEquals(1L, fault.tradeId());
        assertEquals("the term not counted", 100 * ONE, fault.amount());
        assertEquals(Long.MAX_VALUE, frames.events(1, from).get(0).cumQuoteQty());
        assertEquals("the counterparty is not saturated", 100 * ONE, frames.events(2, from).get(0).cumQuoteQty());
        assertEquals("the money moved", 100 * ONE, f.r.engine.account(2).available(USD));
        // saturated: a later term is reported again and the value stays
        meTrade(f.r, 2, 2, LEG2, 2, 1, LEG1, 1, 100 * ONE, ONE, false);
        assertEquals(Long.MAX_VALUE, f.r.orders.orders().get(1L).cumQuoteQty);
        assertEquals(2, f.r.count(CoreEngineEvent.OrderFault.class));
    }

    // ------------------------------------------------------------------------------------------ OrderAck

    /** OrderAck carries the live record's quantities after the apply, and 0 once the record is gone. */
    @Test
    public void theOrderAckCarriesTheLiveQuantitiesAndZeroOnceTheRecordIsGone() {
        final FeedRig f = FeedRig.open();
        final Frames frames = wire(f.r);
        f.r.deposit(1, USD, 1_000 * ONE);
        f.r.deposit(2, OrderRig.BTC, 10 * ONE);
        int from = frames.mark();
        f.r.create(f.r.limit(1, MKT, 0, 100 * ONE, 4 * ONE));
        OrderAckDecoder ack = frames.acks(from).get(0);
        assertEquals(List.of(0L, 4 * ONE, 0L), List.of(ack.filledQty(), ack.remainingQty(), ack.cumQuoteQty()));
        f.r.create(f.r.limit(2, MKT, 1, 100 * ONE, 4 * ONE));
        f.ack(1, 1, LEG1);
        f.ack(2, 2, LEG2);
        f.sellHits(1, 100 * ONE, ONE);

        final CancelOrderCommand c = new CancelOrderCommand();
        c.reset();
        c.correlationId = 31;
        c.userId = 1;
        c.orderId = 1;
        c.requestIdHigh = 0xCA;
        c.requestIdLow = 1;
        from = frames.mark();
        f.r.orders.applyCancel(c, f.r.now);
        ack = frames.acks(from).get(0);
        assertEquals("the cancel ack: the record after the apply",
                List.of(ONE, 3 * ONE, 100 * ONE), List.of(ack.filledQty(), ack.remainingQty(), ack.cumQuoteQty()));
        f.terminal(1, 1, LEG1, FeedRig.ME_CANCELLED);
        assertEquals("the order is gone", null, f.r.orders.orders().get(1L));
        from = frames.mark();
        f.r.orders.applyCancel(c, f.r.now); // the same requestId: the stored acceptance replays
        ack = frames.acks(from).get(0);
        assertEquals("a duplicate", com.openexchange.core.infrastructure.generated.BoolFlag.TRUE, ack.duplicate());
        assertEquals("the record is gone: 0", List.of(0L, 0L, 0L),
                List.of(ack.filledQty(), ack.remainingQty(), ack.cumQuoteQty()));
    }

    // ------------------------------------------------------------------------------------------ replace

    /** User 1: BUY LIMIT 100 x 2 (orderId 1) with clientOrderId CID_HI/1, leg 77 learned. */
    private static AmendSupport replaceBase() {
        final AmendSupport s = new AmendSupport(OrderRig.open());
        s.r.deposit(1, USD, 1_000 * ONE);
        final CreateOrderCommand c = s.r.limit(1, 1, 0, AmendSupport.PRICE, 2 * ONE);
        c.clientOrderIdHigh = CID_HI;
        c.clientOrderIdLow = 1;
        s.r.create(c);
        s.createOutcome(1, 1, LEG);
        return s;
    }

    private static AmendOrderCommand amendWithId(final AmendSupport s, final long newPrice, final long cidLow) {
        final AmendOrderCommand c = s.amendCmd(1, 1, newPrice, 0L);
        c.newClientOrderIdHigh = CID_HI;
        c.newClientOrderIdLow = cidLow;
        return c;
    }

    private static CreateOrderCommand createWithId(final AmendSupport s, final long cidLow) {
        final CreateOrderCommand c = s.r.limit(1, 1, 0, AmendSupport.PRICE, ONE);
        c.clientOrderIdHigh = CID_HI;
        c.clientOrderIdLow = cidLow;
        return c;
    }

    private static void assertIds(final String what, final OrderEventDecoder d, final long cidLow, final long otherHigh,
                                  final long otherLow) {
        assertEquals(what + ": clientOrderIdHigh", CID_HI, d.clientOrderIdHigh());
        assertEquals(what + ": clientOrderIdLow", cidLow, d.clientOrderIdLow());
        assertEquals(what + ": replaceClientOrderIdHigh", otherHigh, d.replaceClientOrderIdHigh());
        assertEquals(what + ": replaceClientOrderIdLow", otherLow, d.replaceClientOrderIdLow());
    }

    /**
     * A replace that names a new clientOrderId and resolves: the DISPATCHED event of the window carries the current id
     * and the new one on the other side; the REPLACED event carries the new id and the old one on the other side; the
     * next event carries 0/0. The new id is reserved during the window and the old one is free after it.
     */
    @Test
    public void aResolvedReplaceCarriesBothClientOrderIds() {
        final AmendSupport s = replaceBase();
        final Frames frames = wire(s.r);
        int from = frames.mark();
        s.amend(amendWithId(s, 99 * ONE, 2));
        assertEquals("the window is open", com.openexchange.core.infrastructure.generated.OrderStatus.PENDING_REPLACE,
                frames.events(1, from).get(0).status());
        assertIds("DISPATCHED of the window", frames.events(1, from).get(0), 1, CID_HI, 2);
        assertEquals("the new id is reserved for the order", 1L, s.r.orders.orders().activeByClientId(1, CID_HI, 2));
        assertEquals("and the current one still names it", 1L, s.r.orders.orders().activeByClientId(1, CID_HI, 1));

        // a create naming the reserved id is a duplicate of order 1
        s.r.markNow();
        s.r.create(createWithId(s, 2));
        assertEquals(CoreRejectReason.DUPLICATE_CLIENT_ORDER_ID, s.r.reject().reason());
        assertEquals(1L, s.r.reject().detail());

        from = frames.mark();
        s.outcome(1, 1, 1, KIND_AMEND, APPLIED, NEW_LEG, LEG);
        final OrderEventDecoder replaced = frames.events(1, from).get(0);
        assertEquals(com.openexchange.core.infrastructure.generated.EventKind.REPLACED, replaced.eventKind());
        assertEquals(com.openexchange.core.infrastructure.generated.CoreRejectReason.NONE, replaced.reason());
        assertIds("REPLACED (resolved)", replaced, 2, CID_HI, 1);
        final CoreOrder o = s.order(1);
        assertEquals(2L, o.clientOrderIdLow);
        assertEquals("the other side rides the REPLACED event only", 0L, o.pendingClientOrderIdHigh | o.pendingClientOrderIdLow);
        assertEquals(1L, s.r.orders.orders().activeByClientId(1, CID_HI, 2));
        assertEquals("the old id is free", 0L, s.r.orders.orders().activeByClientId(1, CID_HI, 1));

        // the next event of the order: 0/0 (a counterparty SELL at 99, inside the new leg's limit 99)
        s.r.deposit(2, OrderRig.BTC, ONE);
        s.r.create(s.r.limit(2, 1, 1, 99 * ONE, ONE));
        s.createOutcome(2, 2, AmendSupport.SELL_LEG);
        from = frames.mark();
        meTrade(s.r, 1, 2, AmendSupport.SELL_LEG, 2, 1, NEW_LEG, 1, 99 * ONE, ONE / 2, false);
        assertIds("the FILL after the replace", frames.events(1, from).get(0), 2, 0L, 0L);
        assertEquals(OrderJournalSink.LIQUIDITY_MAKER, frames.events(1, from).get(0).liquidityRaw());

        // and the old id is free for a new order
        s.r.markNow();
        s.r.create(createWithId(s, 1));
        assertEquals(0L, s.r.count(CoreEngineEvent.OrderReject.class));
    }

    /** A replace refused by the ME: the REPLACED event carries the kept id and the refused one; the refused id is free. */
    @Test
    public void anAbortedReplaceCarriesTheKeptAndTheRefusedClientOrderId() {
        final AmendSupport s = replaceBase();
        final Frames frames = wire(s.r);
        s.amend(amendWithId(s, 99 * ONE, 2));
        final int from = frames.mark();
        s.outcome(1, 1, 1, KIND_AMEND, ME_REJECTED, 0L, LEG);
        final OrderEventDecoder replaced = frames.events(1, from).get(0);
        assertEquals(com.openexchange.core.infrastructure.generated.EventKind.REPLACED, replaced.eventKind());
        assertEquals(com.openexchange.core.infrastructure.generated.CoreRejectReason.ME_REJECTED, replaced.reason());
        assertIds("REPLACED (aborted)", replaced, 1, CID_HI, 2);
        final CoreOrder o = s.order(1);
        assertEquals(1L, o.clientOrderIdLow);
        assertEquals(0L, o.pendingClientOrderIdHigh | o.pendingClientOrderIdLow);
        assertEquals("the refused id is free", 0L, s.r.orders.orders().activeByClientId(1, CID_HI, 2));
        assertEquals(1L, s.r.orders.orders().activeByClientId(1, CID_HI, 1));
    }

    /**
     * An amend naming an id another active order holds is refused (DUPLICATE_CLIENT_ORDER_ID, detail = that order) and
     * opens no window; naming the order's own id, or 0/0, keeps it: the window's events carry 0/0.
     */
    @Test
    public void anAmendNamingAHeldIdIsRefusedAndTheOwnIdKeepsIt() {
        final AmendSupport s = replaceBase();
        s.r.create(createWithId(s, 5)); // orderId 2 holds CID_HI/5
        s.r.markNow();
        s.amend(amendWithId(s, 99 * ONE, 5));
        assertEquals(CoreRejectReason.DUPLICATE_CLIENT_ORDER_ID, s.rejectOnly("a held id"));
        assertEquals(2L, s.r.reject().detail());
        assertEquals("no window", 0, s.order(1).stateFlags & CoreOrder.F_REPLACE_PENDING);

        final Frames frames = wire(s.r);
        final int from = frames.mark();
        s.amend(amendWithId(s, 99 * ONE, 1)); // its own id
        assertIds("DISPATCHED, own id", frames.events(1, from).get(0), 1, 0L, 0L);
        s.outcome(1, 1, 1, KIND_AMEND, APPLIED, NEW_LEG, LEG);
        final List<OrderEventDecoder> e = frames.events(1, from);
        assertIds("REPLACED, own id", e.get(e.size() - 1), 1, 0L, 0L);
    }

    /** The amend's fingerprint covers the new id: the same requestId with another new id is a payload mismatch. */
    @Test
    public void theAmendFingerprintCoversTheNewClientOrderId() {
        final AmendOrderCommand keep = new AmendOrderCommand();
        keep.reset();
        keep.userId = 1;
        keep.orderId = 2;
        keep.newPrice = 3;
        final long v10 = keep.fingerprint();
        final AmendOrderCommand named = new AmendOrderCommand();
        named.reset();
        named.userId = 1;
        named.orderId = 2;
        named.newPrice = 3;
        named.newClientOrderIdLow = 9;
        assertTrue("a new id changes the fingerprint", named.fingerprint() != v10);
        named.newClientOrderIdLow = 0;
        assertEquals("0/0 fingerprints as before v11", v10, named.fingerprint());
    }

    /**
     * An open window that names a new id survives a snapshot: the restored engine reserves the id, and resolving the
     * window on the live and the restored engine gives the same events and the same image.
     */
    @Test
    public void anOpenWindowWithANewIdRestoresAndResolvesTheSameWay() {
        final AmendSupport s = replaceBase();
        s.amend(amendWithId(s, 99 * ONE, 2));
        final byte[] image = image(s.r.engine);
        final CoreEngine restored = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image), 0, image.length, restored);
        restored.verifyRestoredInvariants();
        assertTrue("the image is a function of state", Arrays.equals(image, image(restored)));
        assertEquals("the restored engine reserves the new id", 1L, restored.orders().orders().activeByClientId(1, CID_HI, 2));

        final RecordingCoreSink live = new RecordingCoreSink();
        final RecordingCoreSink back = new RecordingCoreSink();
        s.r.engine.setEventSink(live);
        restored.setEventSink(back);
        final CreateOrderCommand dup = createWithId(s, 2);
        for (final CoreEngine e : new CoreEngine[] {s.r.engine, restored}) {
            e.orders().applyCreate(dup, s.r.now);
            e.orders().applyOutcome(700, 1, (1L << 2) | KIND_AMEND, 1, 1, LEG, 0L, 0L, 0L, 1, KIND_AMEND, APPLIED,
                    NEW_LEG, 0, s.r.now, 0L, s.r.now);
        }
        assertEquals("the same events, the v11 fields included", live.events(), back.events());
        assertTrue("a duplicate reject, then the REPLACED event", live.events().get(0) instanceof CoreEngineEvent.OrderReject);
        boolean sawReplaced = false;
        for (final CoreEngineEvent ev : live.events()) {
            if (ev instanceof CoreEngineEvent.OrderEvent oe && oe.kind() == EventKind.REPLACED) {
                assertEquals(CID_HI, oe.replaceClientOrderIdHigh());
                assertEquals(1L, oe.replaceClientOrderIdLow());
                sawReplaced = true;
            }
        }
        assertTrue(sawReplaced);
        assertTrue("the same image after", Arrays.equals(image(s.r.engine), image(restored)));
    }

    private static byte[] image(final CoreEngine engine) {
        final ExpandableArrayBuffer buf = new ExpandableArrayBuffer();
        final int length = BalanceSnapshotCodec.serialize(engine, buf, 0);
        return Arrays.copyOf(buf.byteArray(), length);
    }

    // ------------------------------------------------------------------------------------------ the replace rules

    /** Cancel by origClientOrderId inside the window: the accepted id names the order, the reserved one does not. */
    private static CancelOrderCommand cancelByCid(final long cidLow, final long requestLow) {
        final CancelOrderCommand c = new CancelOrderCommand();
        c.reset();
        c.correlationId = 600 + requestLow;
        c.userId = 1;
        c.orderId = 0;
        c.origClientOrderIdHigh = CID_HI;
        c.origClientOrderIdLow = cidLow;
        c.requestIdHigh = 0xCC;
        c.requestIdLow = requestLow;
        return c;
    }

    /**
     * The reserved new id is no cancel handle while the window is open (UNKNOWN_ORDER, detail 0, nothing changes); once
     * the replace resolves it names the order, and the old id no longer does.
     */
    @Test
    public void theReservedIdIsNoCancelHandleUntilTheReplaceResolves() {
        final AmendSupport s = replaceBase();
        s.amend(amendWithId(s, 99 * ONE, 2));
        final byte[] before = image(s.r.engine);
        s.r.markNow();
        s.r.orders.applyCancel(cancelByCid(2, 1), s.r.now);
        assertEquals(CoreRejectReason.UNKNOWN_ORDER, s.r.reject().reason());
        assertEquals(0L, s.r.reject().detail());
        assertEquals("no cancel pending", 0, s.order(1).stateFlags & CoreOrder.F_CANCEL_PENDING);
        assertEquals("the reservation stands", 1L, s.r.orders.orders().activeByClientId(1, CID_HI, 2));
        assertTrue("the refused cancel changes no state", Arrays.equals(before, image(s.r.engine)));

        s.outcome(1, 1, 1, KIND_AMEND, APPLIED, NEW_LEG, LEG);
        s.r.markNow();
        s.r.orders.applyCancel(cancelByCid(1, 2), s.r.now);
        assertEquals("the old id no longer names it", CoreRejectReason.UNKNOWN_ORDER, s.r.reject().reason());
        s.r.markNow();
        s.r.orders.applyCancel(cancelByCid(2, 3), s.r.now);
        assertEquals("the resolved id names the order", 1L, s.r.first(CoreEngineEvent.OrderAck.class).orderId());
        assertTrue(s.order(1).has(CoreOrder.F_CANCEL_PENDING));
    }

    /** The same inside the window, then the replace aborts: the refused id still names nothing, the kept id the order. */
    @Test
    public void theReservedIdIsNoCancelHandleAndAnAbortKeepsItThatWay() {
        final AmendSupport s = replaceBase();
        s.amend(amendWithId(s, 99 * ONE, 2));
        s.r.markNow();
        s.r.orders.applyCancel(cancelByCid(2, 1), s.r.now);
        assertEquals(CoreRejectReason.UNKNOWN_ORDER, s.r.reject().reason());
        s.outcome(1, 1, 1, KIND_AMEND, ME_REJECTED, 0L, LEG);
        s.r.markNow();
        s.r.orders.applyCancel(cancelByCid(2, 2), s.r.now);
        assertEquals("the refused id names nothing", CoreRejectReason.UNKNOWN_ORDER, s.r.reject().reason());
        s.r.markNow();
        s.r.orders.applyCancel(cancelByCid(1, 3), s.r.now);
        assertEquals("the kept id names the order", 1L, s.r.first(CoreEngineEvent.OrderAck.class).orderId());
    }

    /** Inside the window the accepted id still names the order: the cancel is accepted. */
    @Test
    public void theAcceptedIdNamesTheOrderInsideTheWindow() {
        final AmendSupport s = replaceBase();
        s.amend(amendWithId(s, 99 * ONE, 2));
        s.r.markNow();
        s.r.orders.applyCancel(cancelByCid(1, 1), s.r.now);
        assertEquals(1L, s.r.first(CoreEngineEvent.OrderAck.class).orderId());
        assertEquals(0L, s.r.count(CoreEngineEvent.OrderReject.class));
    }

    /** The SBE int64 null value in either half is no id: INVALID, nothing reserved, no window. */
    @Test
    public void aNullHalfOfTheNewClientOrderIdIsAnInvalidAmend() {
        assertEquals("the command's null is the generated decoder's",
                com.openexchange.core.infrastructure.generated.AmendOrderDecoder.newClientOrderIdHighNullValue(),
                AmendOrderCommand.CLIENT_ORDER_ID_NULL);
        assertEquals(com.openexchange.core.infrastructure.generated.AmendOrderDecoder.newClientOrderIdLowNullValue(),
                AmendOrderCommand.CLIENT_ORDER_ID_NULL);
        final long[][] ids = {{Long.MIN_VALUE, 5}, {CID_HI, Long.MIN_VALUE}, {Long.MIN_VALUE, Long.MIN_VALUE},
            {Long.MIN_VALUE, 0}, {0, Long.MIN_VALUE}};
        for (final long[] id : ids) {
            final AmendSupport s = replaceBase();
            final byte[] before = image(s.r.engine);
            final AmendOrderCommand c = s.amendCmd(1, 1, 99 * ONE, 0L);
            c.newClientOrderIdHigh = id[0];
            c.newClientOrderIdLow = id[1];
            s.r.markNow();
            s.amend(c);
            final String w = id[0] + "/" + id[1];
            assertEquals(w, CoreRejectReason.INVALID, s.rejectOnly(w));
            assertEquals(w, AmendOrderCommand.CLIENT_ORDER_ID_NULL, s.r.reject().detail());
            assertEquals(w + ": no window", 0, s.order(1).stateFlags & CoreOrder.F_REPLACE_PENDING);
            assertEquals(w + ": nothing reserved", 0L, s.order(1).pendingClientOrderIdHigh | s.order(1).pendingClientOrderIdLow);
            assertEquals(w + ": nothing reserved", 0L, s.r.orders.orders().activeByClientId(1, id[0], id[1]));
            assertTrue(w + ": no state change (not remembered)", Arrays.equals(before, image(s.r.engine)));
        }
    }

    /** A restored window whose pending id equals the order's own is refused (live admission never writes one). */
    @Test
    public void aRestoredPendingIdEqualToTheOwnIdIsRefused() {
        final AmendSupport s = replaceBase();
        s.amend(amendWithId(s, 99 * ONE, 2));
        s.order(1).pendingClientOrderIdLow = 1; // the order's own id
        final byte[] image = image(s.r.engine);
        final CoreEngine restored = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        try {
            BalanceSnapshotCodec.deserialize(new UnsafeBuffer(image), 0, image.length, restored);
            restored.verifyRestoredInvariants();
        } catch (final IllegalStateException expected) {
            assertTrue(expected.getMessage(), expected.getMessage().contains("has a pending clientOrderId equal to its own"));
            return;
        }
        org.junit.Assert.fail("a pending clientOrderId equal to the own id was restored");
    }

    // ------------------------------------------------------------------------------------------ acks with a live record

    /**
     * The production OrderAck frames of an accepted amend, a duplicate amend and a duplicate create while the record
     * is live carry its quantities after the apply.
     */
    @Test
    public void theAmendAckAndTheDuplicateAcksCarryTheLiveQuantities() {
        final AmendSupport s = replaceBase();
        s.sellSide();
        meTrade(s.r, 1, 2, AmendSupport.SELL_LEG, 2, 1, LEG, 1, AmendSupport.PRICE, ONE / 4, false);
        final Frames frames = wire(s.r);
        final long filled = ONE / 4;
        final long remaining = 2 * ONE - ONE / 4;
        final long cum = term(AmendSupport.PRICE, ONE / 4);

        int from = frames.mark();
        final AmendOrderCommand amend = amendWithId(s, 99 * ONE, 2);
        s.amend(amend);
        OrderAckDecoder ack = frames.acks(from).get(0);
        assertEquals("the amend ack", com.openexchange.core.infrastructure.generated.BoolFlag.FALSE, ack.duplicate());
        assertEquals(List.of(filled, remaining, cum), List.of(ack.filledQty(), ack.remainingQty(), ack.cumQuoteQty()));

        from = frames.mark();
        s.amend(amend); // the same requestId and payload
        ack = frames.acks(from).get(0);
        assertEquals("a duplicate amend", com.openexchange.core.infrastructure.generated.BoolFlag.TRUE, ack.duplicate());
        assertEquals(List.of(filled, remaining, cum), List.of(ack.filledQty(), ack.remainingQty(), ack.cumQuoteQty()));

        // the create of order 1 replayed under its requestId (CreateOrder's own fixture command, the same payload)
        final CreateOrderCommand create = s.r.limit(1, 1, 0, AmendSupport.PRICE, 2 * ONE);
        create.clientOrderIdHigh = CID_HI;
        create.clientOrderIdLow = 1;
        create.requestIdLow = 1;   // replaceBase's create took the rig's first requestId
        create.correlationId = 7_001;
        from = frames.mark();
        s.r.create(create);
        ack = frames.acks(from).get(0);
        assertEquals("a duplicate create", com.openexchange.core.infrastructure.generated.BoolFlag.TRUE, ack.duplicate());
        assertEquals(1L, ack.orderId());
        assertEquals(List.of(filled, remaining, cum), List.of(ack.filledQty(), ack.remainingQty(), ack.cumQuoteQty()));
    }

    // ------------------------------------------------------------------------------------------ OrderSnapshotBatch

    /**
     * RequestOrderSnapshot over more orders than one frame holds: every OrderSnapshotBatch chunk carries the request's
     * correlationId, and every entry the order's cumQuoteQty, decoded from the production frames.
     */
    @Test
    public void theSnapshotBatchRoundTripCarriesTheCorrelationIdAndCumQuoteQty() {
        final FeedRig f = FeedRig.open();
        f.r.setRisk(f.r.riskConfig(MKT, 1));
        f.r.deposit(1, USD, 100_000 * ONE);
        f.r.deposit(2, OrderRig.BTC, 100 * ONE);
        final int orders = CoreEventPublisher.ORDER_SNAPSHOT_FRAME_CAP + 3;
        for (int i = 0; i < orders; i++) {
            f.r.create(f.r.limit(1, MKT, 0, 100 * ONE, 2 * ONE));
            f.r.advance(1_000);
        }
        // fill some of them, each by a different amount, so every cumQuoteQty is its own value
        final long sell = orders + 1L;
        f.r.create(f.r.limit(2, MKT, 1, 100 * ONE, 100 * ONE));
        f.ack(sell, 2, 9_000);
        long tradeId = 1;
        for (long id = 1; id <= orders; id++) {
            f.ack(id, 1, 1_000 + id);
            if (id % 3 == 0) {
                meTrade(f.r, tradeId++, sell, 9_000, 2, id, 1_000 + id, 1, 100 * ONE, id * 1_000, false);
            }
        }
        final Frames frames = wire(f.r);
        final int from = frames.mark();
        f.r.orders.applyRequestOrderSnapshot(0x5EED_C0DEL, 1, 0L, false);
        final List<UnsafeBuffer> chunks = frames.of(OrderSnapshotBatchDecoder.TEMPLATE_ID, from);
        assertEquals("two chunks", 2, chunks.size());
        int seen = 0;
        for (final UnsafeBuffer b : chunks) {
            final OrderSnapshotBatchDecoder d = new OrderSnapshotBatchDecoder().wrapAndApplyHeader(b, 0, new MessageHeaderDecoder());
            assertEquals("every chunk names the request", 0x5EED_C0DEL, d.correlationId());
            for (final OrderSnapshotBatchDecoder.OrdersDecoder e : d.orders()) {
                final long id = e.orderId();
                final long expected = id % 3 == 0 ? term(100 * ONE, id * 1_000) : 0L;
                assertEquals("order " + id + " cumQuoteQty", expected, e.cumQuoteQty());
                assertEquals("order " + id + " cumQuoteQty is the record's", f.r.orders.orders().get(id).cumQuoteQty,
                        e.cumQuoteQty());
                seen++;
            }
        }
        assertEquals(orders, seen);
        assertTrue("some entries carry a nonzero value", term(100 * ONE, 3_000) > 0);
    }
}
