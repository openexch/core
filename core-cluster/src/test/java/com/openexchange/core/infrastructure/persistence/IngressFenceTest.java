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
import com.openexchange.core.domain.commands.WithdrawCommand;
import com.openexchange.core.infrastructure.generated.BoolFlag;
import com.openexchange.core.infrastructure.generated.CreateOrderEncoder;
import com.openexchange.core.infrastructure.generated.CoreConfigEncoder;
import com.openexchange.core.infrastructure.generated.DepositEncoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.OrderType;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.SetMoneyJournalEncoder;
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
 * behaviour-5 genesis CoreConfig (nothing is applied before it).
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

        int withdraw(long user, int asset, long amount) {
            final WithdrawEncoder e = new WithdrawEncoder().wrapAndApplyHeader(buf, 0, header)
                    .correlationId(2).userId(user).assetId(asset).amount(amount).requestIdHigh(0).requestIdLow(0);
            return HEADER + e.encodedLength();
        }

        /** A SetMoneyJournal frame whose BoolFlag byte is {@code raw}. */
        int setMoneyJournalRaw(byte raw) {
            final SetMoneyJournalEncoder e = new SetMoneyJournalEncoder().wrapAndApplyHeader(buf, 0, header)
                    .correlationId(3).enabled(BoolFlag.TRUE);
            buf.putByte(HEADER + SetMoneyJournalEncoder.enabledEncodingOffset(), raw);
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
        final int full = r.withdraw(1, 0, 100);
        r.dispatch(full); // control: the full frame applies the withdrawal
        assertEquals(1, r.count(CoreEngineEvent.WithdrawAck.class));
        r.markNow();
        final int before = r.engine.accountCount();
        r.withdraw(1, 0, 100);  // the backing buffer holds a complete Withdraw...
        r.dispatch(10);         // ...but THIS frame is 10 bytes long
        assertEquals("truncated frame is a decode reject", 1, r.demuxer.decodeRejectCount());
        assertEquals(0, r.demuxer.applyErrorCount());
        assertEquals(0, r.count(CoreEngineEvent.WithdrawAck.class));
        assertEquals(before, r.engine.accountCount());
        assertEquals("only the first withdrawal moved", 1_000_000_000L - 100, r.engine.account(1).available(0));
    }

    @Test
    public void shortDeclaredBlockCannotHideFullStalePayload() {
        final Rig r = new Rig();
        final int len = r.deposit(1, 0, 100);
        r.buf.putShort(0, (short) 1, ByteOrder.LITTLE_ENDIAN); // blockLength = 1
        r.dispatch(len);
        assertEquals(1, r.demuxer.decodeRejectCount());
        assertEquals(0, r.engine.accountCount());
        assertEquals("only the refusal answer", List.of(new CoreEngineEvent.OrderReject(1L, 0L, 0L, 0, 1,
                com.openexchange.core.domain.CoreRejectReason.INVALID, 1L)), r.events());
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
        // This jar speaks [15, 15]; a v7 to v14 producer is not half-understood, it is dropped and counted, and so is
        // a v16 one: the genesis records the ceiling 15, which decides first (an above-ceiling drop).
        final Rig r = new Rig();
        for (final int version : new int[] {0, 7, 11, 12, 13, 14, 16}) {
            final int len = r.deposit(1, 0, 100);
            r.buf.putShort(6, (short) version, ByteOrder.LITTLE_ENDIAN);
            r.dispatch(len);
        }
        assertEquals(6, r.demuxer.schemaRejectCount());
        assertEquals(1, r.demuxer.aboveCeilingDropCount());
        assertEquals(0, r.engine.accountCount());
        r.dispatch(r.deposit(1, 0, 100)); // this jar's version applies
        assertEquals(1, r.engine.accountCount());
    }

    /**
     * The jar floor is this jar's version (money schema 15, the only genesis schema): a well-formed frame of the previous
     * version (v14, the same deposit block) is below the floor, a schema drop that changes nothing.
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
        // SetMoneyJournal.enabled = 2
        r.dispatch(r.setMoneyJournalRaw((byte) 2));
        assertEquals(1, r.demuxer.decodeRejectCount());
        assertEquals(0, r.demuxer.applyErrorCount());
        assertFalse(r.engine.isMoneyJournalEnabled());
        // the healthy engine continues
        r.dispatch(r.withdraw(1, 0, 100));
        assertEquals(1, r.count(CoreEngineEvent.WithdrawAck.class));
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
    public void rejectedDepositAndWithdrawCreateNoAccount() {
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
        assertNull(r.engine.account(5));
        assertNull(r.engine.account(6));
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

    /** An exactly shaped frame of a template that the money schema defines, at this build's version. */
    private static int marketListingFrame(final UnsafeBuffer buf, final int templateId) {
        buf.setMemory(0, buf.capacity(), (byte) 0);
        final MessageHeaderEncoder h = new MessageHeaderEncoder();
        if (templateId == com.openexchange.core.infrastructure.generated.MeMarketAddedEncoder.TEMPLATE_ID) {
            return HEADER + new com.openexchange.core.infrastructure.generated.MeMarketAddedEncoder()
                    .wrapAndApplyHeader(buf, 0, h).egressSeq(2).journalSeq(2).meEpoch(V3Genesis.GENESIS_ID).configVersion(2)
                    .marketId(6).symbol("AAA-USD").minPrice(1).maxPrice(1_000).tickSize(1).encodedLength();
        }
        final com.openexchange.core.infrastructure.generated.AddMarketEncoder e =
                new com.openexchange.core.infrastructure.generated.AddMarketEncoder().wrapAndApplyHeader(buf, 0, h)
                        .correlationId(5).genesisId(V3Genesis.GENESIS_ID)
                        .expectedConfigVersion(V3Genesis.GENESIS_CONFIG_VERSION).marketId(6).symbol("AAA-USD");
        e.newAssetsCount(1).next().assetId(4).code("AAA").scale((short) 8);
        return HEADER + e.encodedLength();
    }

    /**
     * AddMarket 78 is an ADMIN command and MeMarketAdded 69 a feed frame of a registered BRIDGE; every other class is
     * refused by name. Before the genesis the command is answered GATE_CLOSED, the feed frame is dropped, and both change nothing.
     */
    @Test
    public void theMarketListingTemplatesHaveOneClassEach() {
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[512]);
        for (final SessionClass cls : new SessionClass[] {null, SessionClass.BRIDGE, SessionClass.ADMIN, SessionClass.GATEWAY,
                SessionClass.FORWARDER, SessionClass.TOOL, SessionClass.TREASURY}) {
            for (final boolean genesis : new boolean[] {false, true}) {
                for (final int templateId : new int[] {69, 78}) {
                    final String where = cls + " sends " + templateId + (genesis ? " after" : " before") + " the genesis";
                    final CoreEngine engine = new CoreEngine(com.openexchange.core.TestClusterTime.US);
                    final RecordingCoreSink sink = new RecordingCoreSink();
                    engine.setEventSink(sink);
                    final CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine);
                    if (genesis) {
                        V3Genesis.boot(engine, TS);
                    }
                    if (cls != null) {
                        engine.sessions().open(90L, com.openexchange.cluster.auth.ClusterPrincipal.anyUser(
                                com.openexchange.core.auth.CoreSessionClasses.toKit(cls), 9).encode());
                    }
                    final int len = marketListingFrame(buf, templateId);
                    if (cls == SessionClass.BRIDGE || cls == SessionClass.GATEWAY || cls == SessionClass.FORWARDER) {
                        demuxer.dispatch(90L, buf, 0, len, TS);
                        final var last = (CoreEngineEvent.OrderReject) sink.events().get(sink.events().size() - 1);
                        assertEquals(where, com.openexchange.core.domain.CoreRejectReason.UNREGISTERED_SESSION, last.reason());
                        engine.applyRegisterSession(90L, 1, cls, 1, true, 0, 7, genesis ? V3Genesis.GENESIS_ID : 0, TS);
                    }
                    final byte[] before = image(engine);
                    final int events = sink.events().size();
                    if (cls == null) {
                        demuxer.dispatchTrusted(buf, 0, len, TS);
                    } else {
                        demuxer.dispatch(90L, buf, 0, len, TS);
                    }
                    final java.util.List<CoreEngineEvent> answers = sink.events().subList(events, sink.events().size());
                    final boolean allowed = cls == null || cls == (templateId == 69 ? SessionClass.BRIDGE : SessionClass.ADMIN);
                    if (allowed && genesis && templateId == 69) {
                        assertEquals(where, 2, engine.feed().lastAppliedJournalSeq());
                        continue;
                    }
                    org.junit.Assert.assertArrayEquals(where + ": nothing applied", before, image(engine));
                    if (allowed && !genesis && templateId == 69) {
                        assertEquals(where, java.util.List.of(), answers);
                    } else if (allowed && genesis) {
                        assertEquals(where, com.openexchange.core.domain.CoreRejectReason.GATE_CLOSED.code(),
                                ((CoreEngineEvent.AdminAck) answers.get(0)).reason()); // never opened: the catalog is the genesis
                    } else {
                        final CoreEngineEvent.OrderReject reject = (CoreEngineEvent.OrderReject) answers.get(0);
                        assertEquals(where, templateId, reject.refTemplateId());
                        assertEquals(where, allowed ? com.openexchange.core.domain.CoreRejectReason.GATE_CLOSED
                                : com.openexchange.core.domain.CoreRejectReason.UNAUTHORIZED_CLASS, reject.reason());
                    }
                    assertEquals(where, 0, demuxer.unknownTemplateCount() + demuxer.unhandledTemplateCount()
                            + demuxer.decodeRejectCount() + demuxer.applyErrorCount());
                }
            }
        }
    }

    @Test
    public void aMarketListingFrameIsExactlyItsLayout() {
        for (final int templateId : new int[] {69, 78}) {
            final CoreEngine engine = new CoreEngine(com.openexchange.core.TestClusterTime.US);
            engine.setEventSink(new RecordingCoreSink());
            final CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine);
            V3Genesis.boot(engine, TS);
            final byte[] before = image(engine);
            final UnsafeBuffer buf = new UnsafeBuffer(new byte[512]);
            final int len = marketListingFrame(buf, templateId);
            demuxer.dispatchTrusted(buf, 0, len - 1, TS);
            demuxer.dispatchTrusted(buf, 0, len + 1, TS);
            assertEquals(2, demuxer.frameShapeRejectCount());
            if (templateId == 78) {
                // an unprintable byte in the symbol, then in the code of the new asset (the first byte after its id)
                buf.putByte(HEADER + com.openexchange.core.infrastructure.generated.AddMarketEncoder.symbolEncodingOffset(), (byte) 7);
                demuxer.dispatchTrusted(buf, 0, len, TS);
                marketListingFrame(buf, templateId);
                buf.putByte(len - 9, (byte) 7);
                demuxer.dispatchTrusted(buf, 0, len, TS);
                assertEquals(4, demuxer.decodeRejectCount());
            }
            org.junit.Assert.assertArrayEquals(before, image(engine));
        }
    }

    private static byte[] image(final CoreEngine engine) {
        final org.agrona.ExpandableArrayBuffer b = new org.agrona.ExpandableArrayBuffer();
        final byte[] out = new byte[BalanceSnapshotCodec.serialize(engine, b, 0)];
        b.getBytes(0, out);
        return out;
    }

    /**
     * Money schema 12 removed Hold 3, Release 4, Settle 5, TerminalRelease 6, InitTradeHighWater 30 and SettleBatch 33:
     * a frame naming one is an unknown template for every authority (the trusted path, BRIDGE, TOOL, ADMIN, GATEWAY),
     * before and after the genesis. Each is counted once, nothing is emitted, and the feed cursor, the consume
     * position, the balances and a live order's hold do not move.
     */
    @Test
    public void theTemplatesSchema12RemovedAreUnknownForEveryAuthorityBeforeAndAfterTheGenesis() {
        final int[] removed = {3, 4, 5, 6, 30, 33};
        final SessionClass[] classes = {null, SessionClass.BRIDGE, SessionClass.TOOL, SessionClass.ADMIN, SessionClass.GATEWAY};
        for (final boolean genesis : new boolean[] {false, true}) {
            for (final SessionClass cls : classes) {
                final String where = (cls == null ? "trusted" : cls.name()) + (genesis ? " after" : " before") + " the genesis";
                final CoreEngine engine = new CoreEngine(com.openexchange.core.TestClusterTime.US);
                final RecordingCoreSink sink = new RecordingCoreSink();
                engine.setEventSink(sink);
                final CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine);
                if (genesis) {
                    // past the genesis and the ME bind, GLOBAL open, user 1 funded and one resting order holding USD
                    V3Genesis.boot(engine, TS);
                    engine.gate().clearAll(com.openexchange.core.application.engine.gate.OrderEntryGate.GLOBAL);
                    engine.orders().workingChanged(com.openexchange.core.application.engine.gate.OrderEntryGate.GLOBAL);
                    final DepositCommand d = new DepositCommand();
                    d.reset();
                    d.setUserId(1);
                    d.setAssetId(0);
                    d.setAmount(1_000_000_000L);
                    engine.applyCommand(CoreEngine.CMD_DEPOSIT, d, TS);
                    final com.openexchange.core.domain.commands.CreateOrderCommand c =
                            new com.openexchange.core.domain.commands.CreateOrderCommand();
                    c.reset();
                    c.userId = 1;
                    c.marketId = 1;
                    c.side = 0;
                    c.price = 100_000_000L;
                    c.quantity = 100_000_000L;
                    c.requestIdHigh = 0xF3L;
                    c.requestIdLow = 1;
                    engine.orders().applyCreate(c, TS);
                    assertEquals(where + ": fixture, the order's hold", 1, engine.account(1).holdCount());
                }
                final long session = 90L;
                if (cls != null) {
                    engine.sessions().open(session, com.openexchange.cluster.auth.ClusterPrincipal.anyUser(
                            com.openexchange.core.auth.CoreSessionClasses.toKit(cls), 9).encode());
                }
                final int events = sink.events().size();
                final long cursor = engine.feed().lastAppliedJournalSeq();
                final long consumed = engine.getConsumePosition();
                final long tradeId = engine.getLastAppliedTradeId();
                final int accounts = engine.accountCount();
                final long available = genesis ? engine.account(1).available(0) : 0L;
                final long locked = genesis ? engine.account(1).locked(0) : 0L;
                final UnsafeBuffer buf = new UnsafeBuffer(new byte[256]);
                for (final int templateId : removed) {
                    final int len = HEADER + new WithdrawEncoder().wrapAndApplyHeader(buf, 0, new MessageHeaderEncoder())
                            .correlationId(5).userId(1).assetId(0).amount(100).requestIdHigh(0).requestIdLow(0)
                            .encodedLength();
                    buf.putShort(2, (short) templateId, ByteOrder.LITTLE_ENDIAN);
                    if (cls == null) {
                        demuxer.dispatchTrusted(buf, 0, len, TS);
                    } else {
                        demuxer.dispatch(session, buf, 0, len, TS);
                    }
                }
                assertEquals(where, removed.length, demuxer.unknownTemplateCount());
                assertEquals(where, 0, demuxer.decodeRejectCount());
                assertEquals(where, 0, demuxer.applyErrorCount());
                // the refusal answer goes to the classes that take ORIGIN replies; a feed session gets none
                final int answers = cls == SessionClass.BRIDGE ? 0 : removed.length;
                assertEquals(where + ": only the refusal answers", events + answers, sink.events().size());
                for (final CoreEngineEvent e : sink.events().subList(events, sink.events().size())) {
                    assertTrue(where + ": " + e, e instanceof CoreEngineEvent.OrderReject o
                            && o.reason() == com.openexchange.core.domain.CoreRejectReason.INVALID && o.userId() == 0L);
                }
                assertEquals(where + ": feed cursor", cursor, engine.feed().lastAppliedJournalSeq());
                assertEquals(where + ": consume position", consumed, engine.getConsumePosition());
                assertEquals(where + ": trade high-water", tradeId, engine.getLastAppliedTradeId());
                assertEquals(where + ": accounts", accounts, engine.accountCount());
                if (genesis) {
                    assertEquals(where + ": available", available, engine.account(1).available(0));
                    assertEquals(where + ": locked", locked, engine.account(1).locked(0));
                    assertEquals(where + ": the order's hold stands", 1, engine.account(1).holdCount());
                    assertEquals(where + ": hold remaining", locked, engine.account(1).holdRemaining(1L));
                }
            }
        }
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
            public void onBalanceUpdate(long u, int a, long av, long l) { fail(); }
            public void onSettlementApplied(long t, long b, long s) { }
            public void onWithdrawReject(long c, long u, int a, long amt, RejectReason r) { }
            public void onLedgerUser(long c, com.openexchange.core.domain.Account a, int b, int h) { }
            public void onLedgerPageEnd(long c, int u, int b, int h, long n, long at, long ch, long p, long t, long j) { }
            public void onFeedPositionReport(long c, long p, long t, boolean j) { }
            public void onSettleFault(long t, long o, long u, int a, long d, long un) { }
            public void onSettleRejected(long t, int m, long p, SettleRejectReason r, long d) { }
            public void onOrderReject(long c, long rh, long rl, long u, long o, int m, int ref, com.openexchange.core.domain.CoreRejectReason r, int me, long d, long t) { }
            public void onAdminAck(long c, int ref, com.openexchange.core.domain.AdminResult r, int reason, long cfg) { }
            public void onAdmissionState(int m, com.openexchange.core.domain.GateState gs, com.openexchange.core.domain.GateReason gr, com.openexchange.core.domain.HaltedBy b, long at, long lp, boolean o, int reasons) { }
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
        r.dispatch(r.setMoneyJournalRaw((byte) 99));
        assertEquals(1, r.demuxer.decodeRejectCount());
        assertEquals(0, r.demuxer.applyErrorCount());
        r.dispatch(r.setMoneyJournalRaw((byte) 1));
        assertTrue("the next SetMoneyJournal applies", r.engine.isMoneyJournalEnabled());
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
        assertFalse(CoreSbeDemuxer.isQuery(CreateOrderEncoder.TEMPLATE_ID));
        assertFalse(CoreSbeDemuxer.isQuery(com.openexchange.core.infrastructure.generated.RegisterSessionDecoder.TEMPLATE_ID));
    }
}
