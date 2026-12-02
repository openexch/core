// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.CoreEventSink;
import com.openexchange.core.domain.RejectReason;
import com.openexchange.core.domain.SettleRejectReason;
import com.openexchange.core.domain.commands.DepositCommand;
import com.openexchange.core.domain.commands.HoldCommand;
import com.openexchange.core.domain.commands.WithdrawCommand;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.CreateOrderEncoder;
import com.openexchange.core.infrastructure.generated.CoreConfigEncoder;
import com.openexchange.core.infrastructure.generated.DepositEncoder;
import com.openexchange.core.infrastructure.generated.HoldEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderType;
import com.openexchange.core.infrastructure.generated.SetMoneyJournalEncoder;
import com.openexchange.core.infrastructure.generated.SettleBatchEncoder;
import com.openexchange.core.infrastructure.generated.Side;
import com.openexchange.core.infrastructure.generated.TimeInForce;
import com.openexchange.core.infrastructure.generated.WithdrawEncoder;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.nio.ByteOrder;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * (K5 fence, RED first): the ME's ingress fence (23090c6) ported to the core. Malformed wire
 * input is dropped deterministically BEFORE any application callback and counted; an exception after a
 * mutation latches the demuxer so a partially applied command can never become an applied prefix; a
 * rejected command creates no account. Scenario ids follow the contract B5 (RED-F1..F12). Every rig runs past the
 * behaviour-4 genesis CoreConfig (nothing is applied before it); its holds are external ones (orderId &lt;= 0: the
 * core owns every orderId &gt;= 1 and refuses a Hold naming one).
 */
public class IngressFenceTest {

    private static final long TS = 1_000L;
    private static final int HEADER = MessageHeaderEncoder.ENCODED_LENGTH;

    /** Engine + projector + demuxer + recording sink, the in-process shape every corpus test uses. */
    private static final class Rig {
        final CoreEngine engine = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        final RecordingCoreSink sink = new RecordingCoreSink();
        final CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine);
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[1024]);
        final MessageHeaderEncoder header = new MessageHeaderEncoder();

        Rig() {
            engine.setEventSink(sink);
            V3Genesis.adopt(engine, TS);
            markNow();
        }

        int deposit(long user, int asset, long amount) {
            final DepositEncoder e = new DepositEncoder().wrapAndApplyHeader(buf, 0, header)
                    .correlationId(1).userId(user).assetId(asset).amount(amount).requestIdHigh(0).requestIdLow(0);
            return HEADER + e.encodedLength();
        }

        int hold(long user, long order, int asset, long amount) {
            final HoldEncoder e = new HoldEncoder().wrapAndApplyHeader(buf, 0, header)
                    .correlationId(2).orderId(order).userId(user).assetId(asset).amount(amount)
                    .omsManagedRelease(BoolFlag.FALSE);
            return HEADER + e.encodedLength();
        }

        void dispatch(int length) {
            demuxer.dispatchTrusted(buf, 0, length, TS);
        }

        /** Events recorded since the last {@link #markNow()}: the recorder's list is read-only. */
        int mark;

        void markNow() {
            mark = sink.events().size();
        }

        List<CoreEngineEvent> events() {
            return sink.events().subList(mark, sink.events().size());
        }

        long count(Class<? extends CoreEngineEvent> type) {
            return events().stream().filter(type::isInstance).count();
        }
    }

    private static Rig funded() {
        final Rig r = new Rig();
        r.dispatch(r.deposit(1, 0, 1_000_000_000L)); // user 1: 10.0 USD
        r.dispatch(r.deposit(2, 1, 1_000_000_000L)); // user 2: 10.0 BTC
        assertEquals(2, r.engine.accountCount());
        r.markNow();
        return r;
    }

    // ---- RED-F1 / F2 / bounds ----

    @Test
    public void truncatedFrameCannotReadStaleBackingBytes() {
        final Rig r = funded();
        final int full = r.hold(1, -7, 0, 100);
        r.dispatch(full); // control: the full frame places the hold
        assertEquals(1, r.count(CoreEngineEvent.HoldAck.class));
        r.markNow();
        final int before = r.engine.accountCount();
        r.hold(1, -8, 0, 100);  // the backing buffer holds a complete Hold...
        r.dispatch(10);         // ...but THIS frame is 10 bytes long
        assertEquals("truncated frame is a decode reject", 1, r.demuxer.decodeRejectCount());
        assertEquals(0, r.demuxer.applyErrorCount());
        assertEquals(0, r.count(CoreEngineEvent.HoldAck.class));
        assertEquals(before, r.engine.accountCount());
        assertTrue("order -8 must not be held", r.engine.account(1).holdAssetId(-8) < 0);
    }

    @Test
    public void shortDeclaredBlockCannotHideFullStalePayload() {
        final Rig r = new Rig();
        final int len = r.deposit(1, 0, 100);
        r.buf.putShort(0, (short) 1, ByteOrder.LITTLE_ENDIAN); // blockLength = 1
        r.dispatch(len);
        assertEquals(1, r.demuxer.decodeRejectCount());
        assertEquals(0, r.engine.accountCount());
        assertTrue(r.events().isEmpty());
    }

    @Test
    public void invalidPhysicalBoundsAreDroppedBeforeHeaderAccess() {
        final Rig r = new Rig();
        final UnsafeBuffer tiny = new UnsafeBuffer(new byte[4]);
        r.demuxer.dispatchTrusted(tiny, 0, 8, TS);
        r.demuxer.dispatchTrusted(tiny, Integer.MAX_VALUE, 8, TS);
        assertEquals(2, r.demuxer.decodeRejectCount());
        assertEquals(0, r.demuxer.applyErrorCount());
        r.dispatch(r.deposit(1, 0, 100)); // the healthy engine continues
        assertEquals(1, r.engine.accountCount());
    }

    @Test
    public void validFrameAtNonzeroOffsetStillApplies() {
        final Rig r = new Rig();
        final int len = r.deposit(1, 0, 100);
        final UnsafeBuffer shifted = new UnsafeBuffer(new byte[512]);
        shifted.putBytes(17, r.buf, 0, len);
        r.demuxer.dispatchTrusted(shifted, 17, len, TS);
        assertEquals(1, r.engine.accountCount());
        assertEquals(0, r.demuxer.decodeRejectCount());
    }

    // ---- RED-F3 / F4: the header gate ----

    @Test
    public void wrongSchemaIdIsDroppedBeforeAnyBodyDecode() {
        final Rig r = new Rig();
        final int len = r.deposit(1, 0, 100);
        r.buf.putShort(4, (short) 1, ByteOrder.LITTLE_ENDIAN); // schemaId = 1 (the ME's)
        r.dispatch(len);
        assertEquals(1, r.demuxer.schemaRejectCount());
        assertEquals(0, r.demuxer.decodeRejectCount());
        assertEquals(0, r.engine.accountCount());
    }

    @Test
    public void versionOutsideTheJarRangeIsDropped() {
        // This jar speaks [10, 11]; a v7 to v9 producer is not half-understood, it is dropped and counted, and so is a
        // v12 one: the genesis records the ceiling 11, which decides first (an above-ceiling drop).
        final Rig r = new Rig();
        for (final int version : new int[] {0, 7, 8, 9, 12}) {
            final int len = r.deposit(1, 0, 100);
            r.buf.putShort(6, (short) version, ByteOrder.LITTLE_ENDIAN);
            r.dispatch(len);
        }
        assertEquals(4, r.demuxer.schemaRejectCount());
        assertEquals(1, r.demuxer.aboveCeilingDropCount());
        assertEquals(0, r.engine.accountCount());
        r.dispatch(r.deposit(1, 0, 100)); // this jar's version applies
        assertEquals(1, r.engine.accountCount());
    }

    /**
     * The jar floor is this jar's version (money schema 11, the only genesis schema): a well-formed frame of the previous
     * version (v10, the same deposit block) is below the floor, a schema drop that changes nothing.
     */
    @Test
    public void aFrameOfThePreviousVersionIsBelowTheFloor() {
        final Rig r = new Rig();
        final int previous = CoreSbeDemuxer.EXPECTED_SCHEMA_VERSION - 1;
        assertEquals("fixture: the floor is this jar's version", CoreSbeDemuxer.EXPECTED_SCHEMA_VERSION,
                CoreSbeDemuxer.MIN_SUPPORTED_SCHEMA_VERSION);
        final int len = r.deposit(1, 0, 100);
        r.buf.putShort(6, (short) previous, ByteOrder.LITTLE_ENDIAN);
        r.dispatch(len);
        assertEquals(1, r.demuxer.schemaRejectCount());
        assertEquals(0, r.demuxer.decodeRejectCount());
        assertEquals("the v" + previous + " deposit is not applied", 0, r.engine.accountCount());
    }

    // ---- RED-F5: invalid enum bytes are poison, never a throw ----

    @Test
    public void invalidBoolFlagByteIsDecodePoisonNotAThrow() {
        final Rig r = funded();
        // Hold.omsManagedRelease = 2
        final int len = r.hold(1, -9, 0, 100);
        r.buf.putByte(HEADER + HoldEncoder.omsManagedReleaseEncodingOffset(), (byte) 2);
        r.dispatch(len);
        assertEquals(1, r.demuxer.decodeRejectCount());
        assertEquals(0, r.demuxer.applyErrorCount());
        assertEquals(0, r.count(CoreEngineEvent.HoldAck.class));
        assertEquals(1_000_000_000L, r.engine.account(1).available(0));
        // SetMoneyJournal.enabled = 2
        final SetMoneyJournalEncoder sj = new SetMoneyJournalEncoder().wrapAndApplyHeader(r.buf, 0, r.header)
                .correlationId(3).enabled(BoolFlag.TRUE);
        r.buf.putByte(HEADER + SetMoneyJournalEncoder.enabledEncodingOffset(), (byte) 2);
        r.dispatch(HEADER + sj.encodedLength());
        assertEquals(2, r.demuxer.decodeRejectCount());
        assertFalse(r.engine.isMoneyJournalEnabled());
        // the healthy engine continues
        r.dispatch(r.hold(1, -9, 0, 100));
        assertEquals(1, r.count(CoreEngineEvent.HoldAck.class));
    }

    // ---- RED-F7: the group bounds of a SettleBatch are checked before the legacy money refusal ----

    private int settleBatch(Rig r, int entries) {
        final SettleBatchEncoder e = new SettleBatchEncoder().wrapAndApplyHeader(r.buf, 0, r.header);
        final SettleBatchEncoder.SettlesEncoder g = e.settlesCount(entries);
        for (int i = 0; i < entries; i++) {
            g.next().tradeId(i + 1).marketId(1).takerOrderId(11).takerUserId(1).makerOrderId(22).makerUserId(2)
                    .price(100_000_000L).quantity(10_000_000L).takerIsBuy(BoolFlag.TRUE).journalPosition(10 + i);
        }
        return HEADER + e.encodedLength();
    }

    @Test
    public void settleBatchCountBeyondTheFrameIsAFrameBoundsReject() {
        final Rig r = funded();
        final int len = settleBatch(r, 2);
        r.buf.putShort(HEADER + SettleBatchEncoder.BLOCK_LENGTH + 2, (short) 0xFFFF, ByteOrder.LITTLE_ENDIAN);
        r.dispatch(len);
        assertEquals(1, r.demuxer.decodeRejectCount());
        assertEquals(0, r.engine.getLastAppliedTradeId());
        assertEquals(0, r.count(CoreEngineEvent.Settled.class));
    }

    // ---- RED-F9: a rejected command creates no account ----

    @Test
    public void outOfRangeAssetIdIsRejectedAtBothLayersAndCreatesNoAccount() {
        final Rig r = new Rig();
        r.dispatch(r.deposit(5, 6, 1)); // demuxer: assetId 6 is outside [0, Asset.count())
        assertEquals(1, r.demuxer.decodeRejectCount());
        assertEquals(0, r.demuxer.applyErrorCount());
        assertEquals(0, r.engine.accountCount());
        // engine level, demuxer bypassed: a reject, never an AIOOBE, and still no account
        final DepositCommand c = new DepositCommand();
        c.reset();
        c.setUserId(5);
        c.setAssetId(6);
        c.setAmount(1);
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, c, TS);
        assertEquals(0, r.engine.accountCount());
        assertTrue(r.events().isEmpty());
    }

    @Test
    public void rejectedDepositWithdrawAndHoldCreateNoAccount() {
        final Rig r = new Rig();
        final DepositCommand d = new DepositCommand();
        d.reset();
        d.setUserId(5);
        d.setAssetId(0);
        d.setAmount(0);
        r.engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, TS);
        assertEquals("rejected deposit must not create an account", 0, r.engine.accountCount());
        assertEquals("the refusal is typed, not silent", RejectReason.INVALID_AMOUNT,
                ((CoreEngineEvent.DepositReject) r.events().get(0)).reason());

        final WithdrawCommand w = new WithdrawCommand();
        w.reset();
        w.setCorrelationId(9);
        w.setUserId(6);
        w.setAssetId(0);
        w.setAmount(100);
        r.engine.applyCommand(CoreEngine.CMD_WITHDRAW, w, TS);
        assertEquals(0, r.engine.accountCount());
        assertEquals(RejectReason.INSUFFICIENT_FUNDS, ((CoreEngineEvent.WithdrawReject) r.events().get(1)).reason());

        final HoldCommand h = new HoldCommand();
        h.reset();
        h.setCorrelationId(10);
        h.setOrderId(-1); // an external hold (orderId >= 1 is a core order: refused before any account lookup)
        h.setUserId(7);
        h.setAssetId(0);
        h.setAmount(100);
        r.engine.applyCommand(CoreEngine.CMD_HOLD, h, TS);
        assertEquals(0, r.engine.accountCount());
        assertEquals(RejectReason.INSUFFICIENT_FUNDS, ((CoreEngineEvent.HoldReject) r.events().get(2)).reason());
        assertNull(r.engine.account(5));
        assertNull(r.engine.account(6));
        assertNull(r.engine.account(7));
    }

    // ---- RED-F10: unknown and unhandled templates are visible ----

    @Test
    public void unknownTemplateIsCountedNotSilent() {
        final Rig r = new Rig();
        final int len = r.deposit(1, 0, 100);
        r.buf.putShort(2, (short) 200, ByteOrder.LITTLE_ENDIAN); // templateId = 200
        r.dispatch(len);
        assertEquals(1, r.demuxer.unknownTemplateCount());
        assertEquals(0, r.demuxer.decodeRejectCount());
        assertEquals(0, r.engine.accountCount());
    }

    @Test
    public void knownButUnservedV6TemplateIsCountedNotApplied() {
        // Retires the probe: CoreConfig (70) was the last unserved template in 50-114, so this frame is now
        // served (the engine's decision table) and the unhandled counter stays 0. Kept under its old name so the
        // counter's history stays readable; CoreConfigWireTest owns the served behaviour.
        final Rig r = new Rig();
        final long decided = r.engine.coreConfig().adoptedCount() + r.engine.coreConfig().rejectCount();
        final CoreConfigEncoder e = new CoreConfigEncoder().wrapAndApplyHeader(r.buf, 0, r.header)
                .correlationId(1).configVersion(1).behaviorVersion(1);
        e.marketsCount(0);
        e.assetsCount(0);
        r.dispatch(HEADER + e.encodedLength());
        assertEquals(0, r.demuxer.unhandledTemplateCount());
        assertEquals(0, r.demuxer.unknownTemplateCount());
        assertEquals(0, r.demuxer.applyErrorCount());
        assertEquals(0, r.engine.accountCount());
        assertEquals("served: the engine took a decision", decided + 1,
                r.engine.coreConfig().adoptedCount() + r.engine.coreConfig().rejectCount());
    }

    // ---- RED-F11 / F12: mutation then throw is an apply failure, never poison ----

    private static CoreEventSink failingSink(final Throwable failure) {
        return new CoreEventSink() {
            private void fail() {
                if (failure instanceof RuntimeException e) {
                    throw e;
                }
                throw (Error) failure;
            }
            public void onDepositAck(long c, long u, int a, long amt, long n, boolean dup) { }
            public void onWithdrawAck(long c, long u, int a, long amt, long n, boolean dup) { }
            public void onHoldAck(long c, long o, long u, int a, long amt) { }
            public void onHoldReject(long c, long o, long u, int a, long amt, RejectReason r) { }
            public void onBalanceUpdate(long u, int a, long av, long l) { fail(); }
            public void onSettlementApplied(long t, long b, long s) { }
            public void onWithdrawReject(long c, long u, int a, long amt, RejectReason r) { }
            public void onBalanceSnapshotEnd(long c, int n) { }
            public void onHoldSnapshotEntry(long o, long u, int a, long rem) { }
            public void onHoldSnapshotEnd(long c, int n) { }
            public void onFeedPositionReport(long c, long p, long t, boolean j) { }
            public void onSettleFault(long t, long o, long u, int a, long d, long un) { }
            public void onSettleRejected(long t, int m, long p, SettleRejectReason r, long d) { }
            public void onOrderReject(long c, long rh, long rl, long u, long o, int m, int ref, com.openexchange.core.domain.CoreRejectReason r, int me, long d, long t) { }
            public void onAdminAck(long c, int ref, com.openexchange.core.domain.AdminResult r, int reason, long cfg) { }
            public void onAdmissionState(int m, com.openexchange.core.domain.GateState gs, com.openexchange.core.domain.GateReason gr, boolean b, long at, long lp, boolean o) { }
            public void onOrderAck(long c, long rh, long rl, long o, long u, int m, com.openexchange.core.domain.OrderStatus st, boolean dup, int ha, long hm, long at, long seq) { }
            public void onOrderEvent(long seq, long lp, com.openexchange.core.domain.CoreOrderView o, com.openexchange.core.domain.EventKind k, com.openexchange.core.domain.CoreRejectReason r, long lpx, long lq, long t, long hr, long up) { }
            public void onMeDispatch(long ds, long ih, long il, com.openexchange.core.domain.DispatchKind k, long u, long o, long old, int m, int ot, int sd, long px, long q, long b, int tif) { }
            public void onDepositReject(long c, long rh, long rl, long u, int a, long amt, com.openexchange.core.domain.RejectReason r) { }
            public void onConfigApplied(com.openexchange.core.domain.ConfigKind k, int m, long v, long lp) { }
        };
    }

    private static void assertApplyFailure(final Throwable failure) {
        final Rig r = new Rig();
        r.engine.setEventSink(failingSink(failure));
        final int len = r.deposit(1, 0, 100);
        assertSame(failure, assertThrows(failure.getClass(), () -> r.dispatch(len)));
        assertEquals("the failure happened AFTER the credit", 100, r.engine.account(1).available(0));
        assertEquals(1, r.demuxer.applyErrorCount());
        assertEquals("apply exceptions are not poison input", 0, r.demuxer.decodeRejectCount());
        r.engine.setEventSink(new RecordingCoreSink());
        final int again = r.deposit(2, 0, 100);
        assertThrows(IllegalStateException.class, () -> r.dispatch(again));
        assertEquals("a failed instance must never apply another command", 1, r.engine.accountCount());
        assertEquals("one underlying failure, not one per blocked retry", 1, r.demuxer.applyErrorCount());
    }

    @Test public void publisherRuntimeFailureEscapes() { assertApplyFailure(new IllegalStateException("injected")); }
    @Test public void applyIllegalArgumentIsNotDecodePoison() { assertApplyFailure(new IllegalArgumentException("injected")); }
    @Test public void applyBoundsFailureIsNotDecodePoison() { assertApplyFailure(new IndexOutOfBoundsException("injected")); }
    @Test public void applyErrorAlsoLatches() { assertApplyFailure(new AssertionError("injected")); }

    @Test
    public void poisonInputDoesNotFenceTheHealthyEngine() {
        final Rig r = funded();
        final int len = r.hold(1, -9, 0, 100);
        r.buf.putByte(HEADER + HoldEncoder.omsManagedReleaseEncodingOffset(), (byte) 99);
        r.dispatch(len);
        assertEquals(1, r.demuxer.decodeRejectCount());
        assertEquals(0, r.demuxer.applyErrorCount());
        r.dispatch(r.hold(1, -9, 0, 100));
        assertEquals(1, r.count(CoreEngineEvent.HoldAck.class));
        // a withdraw frame still decodes and applies after the poison
        final WithdrawEncoder w = new WithdrawEncoder().wrapAndApplyHeader(r.buf, 0, r.header)
                .correlationId(4).userId(1).assetId(0).amount(100).requestIdHigh(0).requestIdLow(0);
        r.dispatch(HEADER + w.encodedLength());
        assertEquals(1, r.count(CoreEngineEvent.WithdrawAck.class));
    }

    @Test
    public void queryClassificationCoversTheV6Queries() {
        assertTrue(CoreSbeDemuxer.isQuery(com.openexchange.core.infrastructure.generated.RequestOrderSnapshotDecoder.TEMPLATE_ID));
        assertTrue(CoreSbeDemuxer.isQuery(com.openexchange.core.infrastructure.generated.RequestPendingDispatchDecoder.TEMPLATE_ID));
        assertTrue(CoreSbeDemuxer.isQuery(com.openexchange.core.infrastructure.generated.RequestRiskConfigDecoder.TEMPLATE_ID));
        assertFalse(CoreSbeDemuxer.isQuery(CreateOrderEncoder.TEMPLATE_ID));
        assertFalse(CoreSbeDemuxer.isQuery(com.openexchange.core.infrastructure.generated.RegisterSessionDecoder.TEMPLATE_ID));
    }
}
