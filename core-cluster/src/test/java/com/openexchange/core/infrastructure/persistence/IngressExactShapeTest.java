// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.determinism.CoreEngineEvent;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import com.openexchange.core.domain.CoreRejectReason;
import com.openexchange.core.infrastructure.MoneySchemaLayout;
import com.openexchange.core.infrastructure.generated.DepositEncoder;
import com.openexchange.core.infrastructure.generated.MeJournalTradeBatchDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.nio.ByteOrder;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

/**
 * The ingress frame is exactly its version's layout (strict input): the root block of exactly the template's length
 * at the header's version, group entries of exactly their length, and no byte past the message. One byte more or less
 * anywhere is refused. An unknown template or a version out of range is refused loudly and answered, never
 * applied, and the engine keeps serving.
 */
public class IngressExactShapeTest {

    private static final long TS = 1_000L;
    private static final int HEADER = MessageHeaderEncoder.ENCODED_LENGTH;
    private static final int DEPOSIT = 1;

    private static final class Rig {
        final CoreEngine engine = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        final RecordingCoreSink sink = new RecordingCoreSink();
        final CoreSbeDemuxer demuxer = new CoreSbeDemuxer(engine);
        final UnsafeBuffer buf = new UnsafeBuffer(new byte[8192]);
        int mark;

        Rig() {
            engine.setEventSink(sink);
            V3Genesis.adopt(engine, TS);
            mark = sink.events().size();
        }

        /** A v12 deposit of {@code amount} to user 1, correlationId 7; returns its exact length. */
        int deposit(final long amount) {
            final DepositEncoder e = new DepositEncoder().wrapAndApplyHeader(buf, 0, new MessageHeaderEncoder())
                    .correlationId(7).userId(1).assetId(0).amount(amount).requestIdHigh(0).requestIdLow(0);
            return HEADER + e.encodedLength();
        }

        /** An exactly sized v12 MeJournalTradeBatch frame with zeroed entries. */
        int tradeBatchShape(final int count) {
            final int root = MeJournalTradeBatchDecoder.BLOCK_LENGTH;
            final int entry = MeJournalTradeBatchDecoder.TradesDecoder.sbeBlockLength();
            final int length = HEADER + root + 4 + count * entry;
            buf.setMemory(0, length, (byte) 0);
            buf.putShort(0, (short) root, ByteOrder.LITTLE_ENDIAN);
            buf.putShort(2, (short) MeJournalTradeBatchDecoder.TEMPLATE_ID, ByteOrder.LITTLE_ENDIAN);
            buf.putShort(4, (short) CoreSbeDemuxer.EXPECTED_SCHEMA_ID, ByteOrder.LITTLE_ENDIAN);
            buf.putShort(6, (short) 12, ByteOrder.LITTLE_ENDIAN);
            buf.putShort(HEADER + root, (short) entry, ByteOrder.LITTLE_ENDIAN);
            buf.putShort(HEADER + root + 2, (short) count, ByteOrder.LITTLE_ENDIAN);
            return length;
        }

        void dispatch(final int length) {
            demuxer.dispatchTrusted(buf, 0, length, TS);
        }

        void dispatchAs(final long session, final int length) {
            demuxer.dispatch(session, buf, 0, length, TS);
        }

        void open(final long session, final SessionClass c) {
            engine.sessions().open(session, com.openexchange.cluster.auth.ClusterPrincipal.anyUser(
                    com.openexchange.core.auth.CoreSessionClasses.toKit(c), 9).encode());
        }

        long available() {
            return engine.account(1) == null ? 0L : engine.account(1).available(0);
        }

        List<CoreEngineEvent> events() {
            final List<CoreEngineEvent> out = List.copyOf(sink.events().subList(mark, sink.events().size()));
            mark = sink.events().size();
            return out;
        }
    }

    private static void assertOnlyReject(final List<CoreEngineEvent> events, final long correlationId,
                                         final int refTemplateId, final long detail) {
        assertEquals(events.toString(), 1, events.size());
        assertEquals(new CoreEngineEvent.OrderReject(correlationId, 0L, 0L, 0, refTemplateId, CoreRejectReason.INVALID,
                detail), events.get(0));
    }

    @Test
    public void theExactFrameIsApplied() {
        final Rig r = new Rig();
        assertEquals("fixture: the v12 deposit root", 44, MoneySchemaLayout.blockLength(DEPOSIT, 12));
        r.dispatch(r.deposit(100));
        assertEquals(100, r.available());
        assertEquals(0, r.demuxer.frameShapeRejectCount());
        assertEquals(0, r.demuxer.refusalRepliesCount());
    }

    @Test
    public void aRootOneByteLargerIsRefusedEvenWithTheBytesPresent() {
        final Rig r = new Rig();
        final int exact = r.deposit(100);
        r.buf.putShort(0, (short) 45, ByteOrder.LITTLE_ENDIAN); // blockLength 45, and the frame carries 45 bytes
        r.dispatch(exact + 1);
        assertEquals(0, r.available());
        assertEquals(1, r.demuxer.frameShapeRejectCount());
        assertEquals(1, r.demuxer.decodeRejectCount());
        assertOnlyReject(r.events(), 7L, DEPOSIT, 45);
        r.dispatch(r.deposit(100)); // the engine keeps serving
        assertEquals(100, r.available());
    }

    @Test
    public void aRootOneByteShorterIsRefused() {
        final Rig r = new Rig();
        final int exact = r.deposit(100);
        r.buf.putShort(0, (short) 43, ByteOrder.LITTLE_ENDIAN);
        r.dispatch(exact - 1);
        assertEquals(0, r.available());
        assertEquals(1, r.demuxer.frameShapeRejectCount());
        assertOnlyReject(r.events(), 7L, DEPOSIT, 43);
    }

    @Test
    public void aTrailingByteIsRefused() {
        final Rig r = new Rig();
        final int exact = r.deposit(100);
        for (final int extra : new int[] {1, 8, 100}) {
            r.dispatch(exact + extra);
            assertOnlyReject(r.events(), 7L, DEPOSIT, exact + extra);
        }
        assertEquals(0, r.available());
        assertEquals(3, r.demuxer.frameShapeRejectCount());
    }

    @Test
    public void aGroupedFrameEndsExactlyAfterItsEntries() {
        final Rig r = new Rig();
        final int template = MeJournalTradeBatchDecoder.TEMPLATE_ID;
        final int root = MeJournalTradeBatchDecoder.BLOCK_LENGTH;
        final int entry = MeJournalTradeBatchDecoder.TradesDecoder.sbeBlockLength();
        final UnsafeBuffer b = r.buf;
        b.setMemory(0, 256, (byte) 0);
        b.putShort(0, (short) root, ByteOrder.LITTLE_ENDIAN);
        b.putShort(2, (short) template, ByteOrder.LITTLE_ENDIAN);
        b.putShort(4, (short) CoreSbeDemuxer.EXPECTED_SCHEMA_ID, ByteOrder.LITTLE_ENDIAN);
        b.putShort(6, (short) 12, ByteOrder.LITTLE_ENDIAN);
        b.putShort(HEADER + root, (short) entry, ByteOrder.LITTLE_ENDIAN);
        b.putShort(HEADER + root + 2, (short) 0, ByteOrder.LITTLE_ENDIAN);
        final int exact = HEADER + root + 4;
        r.dispatch(exact);
        assertEquals("an empty batch of the exact shape passes the gate", 0, r.demuxer.frameShapeRejectCount());
        r.dispatch(exact + 1);
        assertEquals("a byte after the last group", 1, r.demuxer.frameShapeRejectCount());
        b.putShort(HEADER + root, (short) (entry + 1), ByteOrder.LITTLE_ENDIAN);
        r.dispatch(exact);
        assertEquals("an entry one byte longer than its version's", 2, r.demuxer.frameShapeRejectCount());
        b.putShort(HEADER + root, (short) entry, ByteOrder.LITTLE_ENDIAN);
        b.putShort(HEADER + root + 2, (short) 1, ByteOrder.LITTLE_ENDIAN);
        r.dispatch(exact + entry - 1);
        assertEquals("an entry cut short", 3, r.demuxer.frameShapeRejectCount());
    }

    @Test
    public void aTradeBatchAccepts64EntriesAndRefuses65BeforeDecode() {
        final Rig atCap = new Rig();
        atCap.open(90L, SessionClass.GATEWAY);
        atCap.dispatchAs(90L, atCap.tradeBatchShape(CoreSbeDemuxer.TRADE_BATCH_GROUP_CAP));
        assertEquals("the documented 64-entry batch reaches the authority gate", 0,
                atCap.demuxer.frameShapeRejectCount());
        assertEquals("the unregistered control proves frame validation completed", 1,
                atCap.demuxer.unauthorisedCount());

        final Rig aboveCap = new Rig();
        aboveCap.open(91L, SessionClass.GATEWAY);
        final int length = aboveCap.tradeBatchShape(CoreSbeDemuxer.TRADE_BATCH_GROUP_CAP + 1);
        aboveCap.dispatchAs(91L, length);
        assertEquals("65 entries are a frame-shape refusal", 1, aboveCap.demuxer.frameShapeRejectCount());
        assertEquals("the refusal is counted as a decode rejection", 1, aboveCap.demuxer.decodeRejectCount());
        assertEquals("the oversized frame stops before authority or body decode", 0,
                aboveCap.demuxer.unauthorisedCount());
        assertOnlyReject(aboveCap.events(), 0L, MeJournalTradeBatchDecoder.TEMPLATE_ID, length);
    }

    @Test
    public void anUnknownTemplateIsRefusedAnsweredAndNothingIsApplied() {
        final Rig r = new Rig();
        for (final int templateId : new int[] {999, 101, 0, 65_535}) { // unknown, egress-only, zero, the top
            final int len = r.deposit(100);
            r.buf.putShort(2, (short) templateId, ByteOrder.LITTLE_ENDIAN);
            r.dispatch(len);
            assertOnlyReject(r.events(), 0L, templateId, 0L);
        }
        assertEquals(4, r.demuxer.unknownTemplateCount());
        assertEquals(0, r.demuxer.applyErrorCount());
        assertEquals(0, r.available());
        r.dispatch(r.deposit(100)); // still serving
        assertEquals(100, r.available());
    }

    @Test
    public void aVersionOutOfRangeOrAForeignSchemaIsRefusedAndAnswered() {
        final Rig r = new Rig();
        int len = r.deposit(100);
        r.buf.putShort(6, (short) 11, ByteOrder.LITTLE_ENDIAN); // below the floor
        r.dispatch(len);
        assertOnlyReject(r.events(), 7L, DEPOSIT, 11);
        len = r.deposit(100);
        r.buf.putShort(6, (short) 13, ByteOrder.LITTLE_ENDIAN); // above the recorded ceiling 12
        r.dispatch(len);
        assertOnlyReject(r.events(), 7L, DEPOSIT, 13);
        len = r.deposit(100);
        r.buf.putShort(4, (short) 1, ByteOrder.LITTLE_ENDIAN); // the ME's schema id
        r.dispatch(len);
        assertOnlyReject(r.events(), 7L, DEPOSIT, 12);
        assertEquals(2, r.demuxer.schemaRejectCount());
        assertEquals(1, r.demuxer.aboveCeilingDropCount());
        assertEquals(0, r.available());
        assertEquals(3, r.demuxer.refusalRepliesCount());
    }

    @Test
    public void onlySessionsThatTakeOriginRepliesAreAnswered() {
        final Rig r = new Rig();
        long session = 50;
        for (final SessionClass c : new SessionClass[] {SessionClass.GATEWAY, SessionClass.ADMIN, SessionClass.TOOL,
                SessionClass.TREASURY}) {
            r.open(++session, c);
            final int len = r.deposit(100);
            r.buf.putShort(2, (short) 999, ByteOrder.LITTLE_ENDIAN);
            r.dispatchAs(session, len);
            assertOnlyReject(r.events(), 0L, 999, 0L);
        }
        for (final SessionClass c : new SessionClass[] {SessionClass.FORWARDER, SessionClass.BRIDGE,
                SessionClass.REPLICA}) {
            r.open(++session, c);
            final int len = r.deposit(100);
            r.buf.putShort(2, (short) 999, ByteOrder.LITTLE_ENDIAN);
            r.dispatchAs(session, len);
            assertTrue(c + ": a feed or replica session gets no ORIGIN reply", r.events().isEmpty());
        }
        final int len = r.deposit(100);
        r.buf.putShort(2, (short) 999, ByteOrder.LITTLE_ENDIAN);
        r.dispatchAs(4242L, len); // a session the registry never saw
        assertTrue(r.events().isEmpty());
        assertEquals(8, r.demuxer.unknownTemplateCount());
        assertEquals(4, r.demuxer.refusalRepliesCount());
    }
}
