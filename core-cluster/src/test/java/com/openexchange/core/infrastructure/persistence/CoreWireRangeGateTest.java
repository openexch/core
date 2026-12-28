// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.application.engine.CoreEngine;
import com.openexchange.core.application.engine.config.TestBuilds;
import com.openexchange.core.determinism.RecordingCoreSink;
import com.openexchange.core.determinism.V3Genesis;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;

/**
 * The ingress wire gate: the schema id, then a frame above the recorded ceiling is dropped from its header alone
 * whatever the jar, then the jar range. The jar range is [15, 15]: money schema 15 is the only genesis schema, so a v14
 * frame is below the floor. A jar that could decode the frame (the seam stands in for the next jar, money-schema 16)
 * drops it exactly like a jar at the ceiling (this jar, money-schema 15) until the raise is applied. The minimum block of
 * every frame is the root of its header's version.
 */
public class CoreWireRangeGateTest {

    private static final long ONE = 100_000_000L;

    /** One member: an engine and the demuxer of a jar whose top supported version is {@code jarMax}. */
    private static final class Member {
        final CoreEngine engine = new CoreEngine(com.openexchange.core.TestClusterTime.US);
        final CoreSbeDemuxer demuxer;
        final List<String> stops = new ArrayList<>();

        Member(final int jarMax) {
            engine.setEventSink(new RecordingCoreSink());
            TestBuilds.install(engine, TestBuilds.ofWire(jarMax));
            engine.setConfigFailFast(() -> stops.add("stop"));
            demuxer = new CoreSbeDemuxer(engine, jarMax);
        }

        void dispatch(final byte[] frame) {
            demuxer.dispatchTrusted(new UnsafeBuffer(frame), 0, frame.length, 1L);
        }

        long available(final long user) {
            return engine.account(user) == null ? 0L : engine.account(user).available(0);
        }
    }

    private final WireVersionFrames f = new WireVersionFrames();

    @Test
    public void v14IsAcceptedAndV15IsDroppedAboveTheCeilingByBothJarsUntilTheRaise() {
        final Member atThis = new Member(15);
        final Member atNext = new Member(16);
        for (final Member m : List.of(atThis, atNext)) {
            m.dispatch(f.coreConfig(15, 1, 1, 5, 15));
            V3Genesis.boundRequests(m.engine, V3Genesis.REMEMBERED);
            assertEquals(15L, m.engine.coreConfig().recordedMaxWireVersion());
            m.dispatch(f.deposit(15, 2, 1, 0, 5 * ONE));
            assertEquals("v15 accepted", 5 * ONE, m.available(1));
            m.dispatch(f.deposit(16, 3, 1, 0, 7 * ONE));
            assertEquals("v16 above the recorded ceiling: no state change", 5 * ONE, m.available(1));
            assertEquals(1L, m.demuxer.aboveCeilingDropCount());
            assertEquals("never the jar's schema drop", 0L, m.demuxer.schemaRejectCount());
            // a raise encoded at v16 is itself above the ceiling: dropped, nothing recorded, no ack
            m.dispatch(f.coreConfig(16, 4, 2, 5, 16));
            assertEquals(2L, m.demuxer.aboveCeilingDropCount());
            assertEquals(15L, m.engine.coreConfig().recordedMaxWireVersion());
            assertEquals(1L, m.engine.coreConfig().recorded().configVersion);
        }
        assertEquals(List.of(), atThis.stops);
        assertEquals(List.of(), atNext.stops);

        // the raise, encoded at v15 (by this jar's admin tool)
        atThis.dispatch(f.coreConfig(15, 5, 2, 5, 16));
        atNext.dispatch(f.coreConfig(15, 5, 2, 5, 16));
        assertEquals("refused by both while this build leads", 15L, atNext.engine.coreConfig().recordedMaxWireVersion());
        assertEquals(List.of(), atThis.stops);
        TestBuilds.term(atThis.engine.coreConfig(), 1);
        TestBuilds.term(atNext.engine.coreConfig(), 1);
        atThis.dispatch(f.coreConfig(15, 5, 2, 5, 16));
        atNext.dispatch(f.coreConfig(15, 5, 2, 5, 16));
        assertEquals("nothing changed on the one that stops", 15L, atThis.engine.coreConfig().recordedMaxWireVersion());
        assertEquals(16L, atNext.engine.coreConfig().recordedMaxWireVersion());
assertEquals("the earlier jar stops at the raise", List.of("stop"), atThis.stops);
        assertEquals(List.of(), atNext.stops);

        // after the raise the next jar applies v16, and v17 is above the new ceiling
        atNext.dispatch(f.deposit(16, 6, 1, 0, 7 * ONE));
        assertEquals(12 * ONE, atNext.available(1));
        atNext.dispatch(f.deposit(17, 7, 1, 0, ONE));
        assertEquals(12 * ONE, atNext.available(1));
        assertEquals(3L, atNext.demuxer.aboveCeilingDropCount());
        assertEquals(0L, atNext.demuxer.schemaRejectCount());
    }

    @Test
    public void theCeilingDecidesBeforeTheJarRangeOnEitherJar() {
        // a ceiling of 15 recorded; the next jar (seam 16) and this jar (15) agree on every header version
        final Member atThis = new Member(15);
        final Member atNext = new Member(16);
        for (final Member m : List.of(atThis, atNext)) {
            m.dispatch(f.coreConfig(15, 1, 1, 5, 15));
            V3Genesis.boundRequests(m.engine, V3Genesis.REMEMBERED);
            for (final int v : new int[] {16, 17, 65_535}) {
                m.dispatch(f.deposit(v, 10 + v, 1, 0, ONE));
            }
            assertEquals(3L, m.demuxer.aboveCeilingDropCount());
            assertEquals(0L, m.demuxer.schemaRejectCount());
            assertEquals(0L, m.available(1));
        }
    }

    @Test
    public void withNothingRecordedEveryJarTakesTheLowestVersionOnly() {
        for (final Member m : List.of(new Member(15), new Member(16))) {
            for (final int v : new int[] {16, 17, 65_535}) {
                m.dispatch(f.deposit(v, v, 1, 0, ONE));
            }
            assertEquals(3L, m.demuxer.aboveCeilingDropCount());
            assertEquals("dropped before the genesis rule", 0L, m.demuxer.unconfiguredRefusedCount());
            m.dispatch(f.deposit(15, 1, 1, 0, ONE));
            assertEquals("the header is taken, the genesis rule refuses it", 1L, m.demuxer.unconfiguredRefusedCount());
            m.dispatch(f.deposit(14, 1, 1, 0, ONE));
            assertEquals("below the floor: the jar range", 1L, m.demuxer.schemaRejectCount());
            assertEquals(3L, m.demuxer.aboveCeilingDropCount());
            assertEquals(0L, m.available(1));
        }
    }

    @Test
    public void outOfRangeWrongSchemaAndShortBlockAreOneRuleEach() {
        final Member m = new Member(15);
        m.dispatch(f.coreConfig(15, 1, 1, 5, 15));
        V3Genesis.boundRequests(m.engine, V3Genesis.REMEMBERED);
        // below the floor: the jar range, not the ceiling (v14, the schema before the only genesis schema, included)
        m.dispatch(f.deposit(13, 2, 1, 0, ONE));
        assertEquals(1L, m.demuxer.schemaRejectCount());
        m.dispatch(f.deposit(14, 2, 1, 0, ONE));
        assertEquals(2L, m.demuxer.schemaRejectCount());
        assertEquals(0L, m.demuxer.aboveCeilingDropCount());
        // another schema id above the ceiling version is a schema drop: the ceiling applies to schema 2 only
        final byte[] foreign = f.deposit(16, 3, 1, 0, ONE);
        new UnsafeBuffer(foreign).putShort(4, (short) 1, ByteOrder.LITTLE_ENDIAN);
        m.dispatch(foreign);
        assertEquals(3L, m.demuxer.schemaRejectCount());
        assertEquals(0L, m.demuxer.aboveCeilingDropCount());
        // a v15 frame whose declared block is shorter than the v15 block: the frame-bounds rule
        final byte[] shortBlock = f.deposit(15, 4, 1, 0, ONE);
        new UnsafeBuffer(shortBlock).putShort(0, (short) 8, ByteOrder.LITTLE_ENDIAN);
        m.dispatch(shortBlock);
        assertEquals(1L, m.demuxer.decodeRejectCount());
        assertEquals(0L, m.available(1));
        assertNull(m.engine.account(1));
    }

    /**
     * The floor is a jar constant, so two jars with different floors would apply and drop the same frame. It moves only
     * together with a member compatibility generation change (a clean genesis), never with a routine bump.
     */
    @Test
    public void theFloorIsPinned() {
        assertEquals("the jar floor moves only with a clean genesis", 15, CoreSbeDemuxer.MIN_SUPPORTED_SCHEMA_VERSION);
        assertEquals(15, CoreSbeDemuxer.EXPECTED_SCHEMA_VERSION);
    }

    // ---------------------------------------------------------------- the minimum block follows the header's version

    private static final int HEADER = com.openexchange.core.infrastructure.generated.MessageHeaderDecoder.ENCODED_LENGTH;
    /** The AmendOrder root of money-schema v10: correlationId .. newQuantity, seven int64 fields. */
    private static final int AMEND_V10_BLOCK = 56;
    /** The AmendOrder root of money-schema v15 (v11 appended newClientOrderId). */
    private static final int AMEND_ROOT = com.openexchange.core.infrastructure.generated.AmendOrderDecoder.BLOCK_LENGTH;

    /** A resting BUY of user 1 (acked by the ME at leg 101) in a rig whose recorded ceiling is this jar's top. */
    private static com.openexchange.core.application.engine.feed.V3Rig restingBuy() {
        final com.openexchange.core.application.engine.feed.V3Rig r = com.openexchange.core.application.engine.feed.V3Rig.open();
        assertEquals("fixture: the genesis records the jar top as the ceiling",
                (long) CoreSbeDemuxer.EXPECTED_SCHEMA_VERSION, r.engine.coreConfig().recordedMaxWireVersion());
        r.deposit(1, com.openexchange.core.application.engine.feed.V3Rig.USD, 1_000_000 * ONE);
        final long id = r.create(r.limit(1, 0, 100 * ONE, ONE));
        r.ack(id, 0, 101);
        assertEquals("fixture: the order rests", com.openexchange.core.domain.OrderStatus.NEW.code(), r.order(id).status);
        return r;
    }

    /** An AmendOrder for {@code orderId} cut to {@code block} root bytes under a {@code version} header. */
    private static byte[] amendAt(final int version, final int block, final long orderId) {
        final byte[] full = new com.openexchange.core.feedharness.CoreFrames().amend(52_001L, 1L, orderId, 0xABCDL, 900L,
                0L, 2 * ONE);
        final byte[] cut = java.util.Arrays.copyOf(full, HEADER + block);
        final UnsafeBuffer b = new UnsafeBuffer(cut);
        b.putShort(0, (short) block, ByteOrder.LITTLE_ENDIAN);
        b.putShort(6, (short) version, ByteOrder.LITTLE_ENDIAN);
        return cut;
    }

    private static void dispatch(final com.openexchange.core.application.engine.feed.V3Rig r, final byte[] frame) {
        r.demuxer.dispatchTrusted(new UnsafeBuffer(frame), 0, frame.length, r.now);
    }

    /**
     * A well-formed v14 AmendOrder (the v14 root, 72 bytes) is below the jar floor: the v15 jar drops it by the jar
     * range before any decode, so nothing of the order changes.
     */
    @Test
    public void v13AmendIsBelowTheFloorOfTheV14Jar() {
        final com.openexchange.core.application.engine.feed.V3Rig r = restingBuy();
        final long id = 1L;
        final long decodeBefore = r.demuxer.decodeRejectCount();
        final long schemaBefore = r.demuxer.schemaRejectCount();
        dispatch(r, amendAt(14, AMEND_ROOT, id));
        assertEquals("AmendOrder v14: a schema (range) drop", schemaBefore + 1, r.demuxer.schemaRejectCount());
        assertEquals("never a bounds reject", decodeBefore, r.demuxer.decodeRejectCount());
        assertEquals("nothing applied: no replace window", com.openexchange.core.domain.OrderStatus.NEW.code(),
                r.order(id).status);
    }

    /** A v15 AmendOrder naming a new clientOrderId reaches the engine through the demuxer: the window carries it. */
    @Test
    public void v14AmendCarriesTheNewClientOrderIdThroughTheDemuxer() {
        final com.openexchange.core.application.engine.feed.V3Rig r = restingBuy();
        final long id = 1L;
        final byte[] frame = new byte[HEADER + com.openexchange.core.infrastructure.generated.AmendOrderDecoder.BLOCK_LENGTH];
        final int length = new com.openexchange.core.infrastructure.generated.AmendOrderEncoder()
                .wrapAndApplyHeader(new UnsafeBuffer(frame), 0,
                        new com.openexchange.core.infrastructure.generated.MessageHeaderEncoder())
                .correlationId(52_002L).userId(1L).orderId(id).requestIdHigh(0xABCDL).requestIdLow(901L).newPrice(0L)
                .newQuantity(2 * ONE).newClientOrderIdHigh(0x77L).newClientOrderIdLow(0x78L).encodedLength();
        assertEquals(frame.length, HEADER + length);
        dispatch(r, frame);
        assertEquals(com.openexchange.core.domain.OrderStatus.PENDING_REPLACE.code(), r.order(id).status);
        assertEquals(0x77L, r.order(id).pendingClientOrderIdHigh);
        assertEquals(0x78L, r.order(id).pendingClientOrderIdLow);
        assertEquals("reserved for the order", id, r.engine.orders().orders().activeByClientId(1L, 0x77L, 0x78L));
    }

    /**
     * A v15 AmendOrder whose newClientOrderId halves are the int64 null value (what an encoder that never set them
     * writes) is an INVALID amend: nothing is reserved and no window opens.
     */
    @Test
    public void v14AmendWithANullNewClientOrderIdIsInvalid() {
        final com.openexchange.core.application.engine.feed.V3Rig r = restingBuy();
        final long id = 1L;
        final byte[] frame = new byte[HEADER + com.openexchange.core.infrastructure.generated.AmendOrderDecoder.BLOCK_LENGTH];
        new com.openexchange.core.infrastructure.generated.AmendOrderEncoder()
                .wrapAndApplyHeader(new UnsafeBuffer(frame), 0,
                        new com.openexchange.core.infrastructure.generated.MessageHeaderEncoder())
                .correlationId(52_003L).userId(1L).orderId(id).requestIdHigh(0xABCDL).requestIdLow(902L).newPrice(0L)
                .newQuantity(2 * ONE)
                .newClientOrderIdHigh(com.openexchange.core.infrastructure.generated.AmendOrderEncoder.newClientOrderIdHighNullValue())
                .newClientOrderIdLow(com.openexchange.core.infrastructure.generated.AmendOrderEncoder.newClientOrderIdLowNullValue());
        r.mark();
        dispatch(r, frame);
        final com.openexchange.core.determinism.CoreEngineEvent.OrderReject rej =
                r.first(com.openexchange.core.determinism.CoreEngineEvent.OrderReject.class);
        assertEquals(com.openexchange.core.domain.CoreRejectReason.INVALID, rej.reason());
        assertEquals("no window", com.openexchange.core.domain.OrderStatus.NEW.code(), r.order(id).status);
        assertEquals("nothing reserved", 0L, r.order(id).pendingClientOrderIdHigh | r.order(id).pendingClientOrderIdLow);
        assertEquals(0L, r.engine.orders().orders().activeByClientId(1L, Long.MIN_VALUE, Long.MIN_VALUE));
    }

    /** One rule for every version: a block below the root of the header's version is a bounds reject. */
    @Test
    public void aBlockBelowTheRootOfItsVersionIsRefused() {
        final com.openexchange.core.application.engine.feed.V3Rig r = restingBuy();
        final long id = 1L;
        dispatch(r, amendAt(15, AMEND_ROOT - 1, id));
        assertEquals("v15 block 71: bounds reject", 1L, r.demuxer.decodeRejectCount());
        dispatch(r, amendAt(15, AMEND_V10_BLOCK, id));
        assertEquals("v15 header with the v10 block 56: bounds reject (the v15 root is 72)", 2L,
                r.demuxer.decodeRejectCount());
        assertEquals("neither was applied", com.openexchange.core.domain.OrderStatus.NEW.code(), r.order(id).status);
        dispatch(r, amendAt(15, AMEND_ROOT, id));
        assertEquals("the v15 root is applied", com.openexchange.core.domain.OrderStatus.PENDING_REPLACE.code(),
                r.order(id).status);
        assertEquals(2L, r.demuxer.decodeRejectCount());
    }

    /** Grouped ingress: an entry of the header's version is in bounds and one byte short of it is not. */
    @Test
    public void groupEntriesAtTheirVersionLengthAreInBounds() {
        final com.openexchange.core.application.engine.feed.V3Rig r = com.openexchange.core.application.engine.feed.V3Rig.open();
        long expectedRejects = r.demuxer.decodeRejectCount();
        final int template = com.openexchange.core.infrastructure.generated.MeJournalTradeBatchDecoder.TEMPLATE_ID;
        final int root = com.openexchange.core.infrastructure.generated.MeJournalTradeBatchDecoder.BLOCK_LENGTH;
        final int entry = com.openexchange.core.infrastructure.generated.MeJournalTradeBatchDecoder.TradesDecoder.sbeBlockLength();
        // an empty group whose header declares the v15 entry length
        final byte[] frame = new byte[HEADER + root + 4];
        final UnsafeBuffer b = new UnsafeBuffer(frame);
        b.putShort(0, (short) root, ByteOrder.LITTLE_ENDIAN);
        b.putShort(2, (short) template, ByteOrder.LITTLE_ENDIAN);
        b.putShort(4, (short) CoreSbeDemuxer.EXPECTED_SCHEMA_ID, ByteOrder.LITTLE_ENDIAN);
        b.putShort(6, (short) 15, ByteOrder.LITTLE_ENDIAN);
        b.putShort(HEADER + root, (short) entry, ByteOrder.LITTLE_ENDIAN);
        b.putShort(HEADER + root + 2, (short) 0, ByteOrder.LITTLE_ENDIAN);
        dispatch(r, frame);
        assertEquals("template " + template + " v15 entry " + entry + ": in bounds", expectedRejects,
                r.demuxer.decodeRejectCount());
        b.putShort(HEADER + root, (short) (entry - 1), ByteOrder.LITTLE_ENDIAN);
        dispatch(r, frame);
        expectedRejects++;
        assertEquals("template " + template + " v15 entry " + (entry - 1) + ": bounds reject", expectedRejects,
                r.demuxer.decodeRejectCount());
    }

    /**
     * The group bounds follow the header's version too. The jar range holds one version, so the next jar (seam 16,
     * ceiling 16) stands in, with a stand-in schema whose MeJournalTradeBatch entry grows by 8 bytes at version 16. A v15
     * frame whose group declares the v15 entry is in bounds; one byte shorter is not; a v16 frame with the v15 entry is
     * not. A check against the compiled entry length would refuse the valid v15 frame.
     */
    @Test
    public void aGroupEntryOfAnEarlierVersionIsInBoundsWhenTheEntryGrew() {
        final Member m = new Member(16);
        TestBuilds.term(m.engine.coreConfig(), 1);
        m.dispatch(f.coreConfig(15, 1, 1, 5, 16));
        assertEquals("fixture: the ceiling is 16", 16L, m.engine.coreConfig().recordedMaxWireVersion());
        final int template = com.openexchange.core.infrastructure.generated.MeJournalTradeBatchDecoder.TEMPLATE_ID;
        final int group = 20; // the trades group id
        final int compiled = com.openexchange.core.infrastructure.generated.MeJournalTradeBatchDecoder.TradesDecoder.sbeBlockLength();
        final int grown = compiled + 8;
        m.demuxer.setEntryLengthsForTest((t, g, v) -> t == template && g == group
                ? (v >= 16 ? grown : compiled)
                : com.openexchange.core.infrastructure.MoneySchemaLayout.entryLength(t, g, v));
        final int root = com.openexchange.core.infrastructure.generated.MeJournalTradeBatchDecoder.BLOCK_LENGTH;
        long expected = m.demuxer.decodeRejectCount();
        // {header version, declared entry length, in bounds}
        final int[][] rows = {{15, compiled, 1}, {15, compiled - 1, 0}, {16, compiled, 0}, {16, grown, 1}};
        for (final int[] row : rows) {
            final byte[] frame = new byte[HEADER + root + 4];
            final UnsafeBuffer b = new UnsafeBuffer(frame);
            b.putShort(0, (short) root, ByteOrder.LITTLE_ENDIAN);
            b.putShort(2, (short) template, ByteOrder.LITTLE_ENDIAN);
            b.putShort(4, (short) CoreSbeDemuxer.EXPECTED_SCHEMA_ID, ByteOrder.LITTLE_ENDIAN);
            b.putShort(6, (short) row[0], ByteOrder.LITTLE_ENDIAN);
            b.putShort(HEADER + root, (short) row[1], ByteOrder.LITTLE_ENDIAN);
            m.dispatch(frame);
            expected += row[2] == 1 ? 0 : 1;
            assertEquals("MeJournalTradeBatch v" + row[0] + " entry " + row[1]
                    + (row[2] == 1 ? ": in bounds" : ": bounds reject"), expected, m.demuxer.decodeRejectCount());
        }
    }

    @Test
    public void theAboveCeilingDropIsCountedAndLoggedFirstThenOneInAThousand() {
        final Member m = new Member(16);
        m.dispatch(f.coreConfig(15, 1, 1, 5, 15));
        final PrintStream err = System.err;
        final ByteArrayOutputStream captured = new ByteArrayOutputStream();
        System.setErr(new PrintStream(captured, true));
        try {
            for (int i = 0; i < 1_001; i++) {
                m.dispatch(f.deposit(16, 100 + i, 1, 0, ONE));
            }
        } finally {
            System.setErr(err);
        }
        final String log = captured.toString();
        assertTrue(log, log.contains("INGRESS REFUSED (above ceiling): templateId=1 version=16 is above the recorded"
                + " maxWireVersion=15 session=-1; aboveCeilingDrops=1"));
        assertEquals(1_001L, m.demuxer.aboveCeilingDropCount());
        assertEquals("first, then one in every thousand", 2, log.split("INGRESS REFUSED \\(above ceiling\\)", -1).length - 1);
    }
}
