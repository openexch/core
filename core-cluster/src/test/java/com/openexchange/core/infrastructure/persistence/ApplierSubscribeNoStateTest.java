// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.infrastructure.generated.DepositDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderDecoder;
import com.openexchange.core.infrastructure.generated.MessageHeaderEncoder;
import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.generated.SubscribeDecoder;
import com.openexchange.core.infrastructure.generated.SubscribeEncoder;
import com.openexchange.core.infrastructure.metrics.CoreNodeMetrics;
import com.openexchange.core.infrastructure.persistence.ApplierParityRig.ApplierArm;
import com.openexchange.core.infrastructure.persistence.ApplierParityRig.ServiceArm;
import com.openexchange.core.infrastructure.persistence.SessionedLog.LogStep;
import io.aeron.cluster.service.Cluster;
import org.agrona.DirectBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * A well-formed Subscribe is a transport concern the applier refuses to see. It returns false
 * and changes nothing: not the snapshot image, not the engine's log position, not the event stream, not a counter,
 * not the session table. A malformed Subscribe is an engine frame like any other: it stamps the position and the
 * demuxer drops and counts it. The classification is the service's four conditions, with the version condition being
 * the demuxer's own wire verdict: a header version in this jar's range and not above the recorded ceiling, and a block
 * of exactly Subscribe's root at that version. So a Subscribe of the previous version is transport on this jar, and a
 * Subscribe above the recorded ceiling is an engine frame that every jar drops. The service arm characterizes the live
 * path (unchanged image, no metrics sample) and the one known edge: a LEADER handed a Subscribe with no session
 * dereferences it (the container never does that; keeps the body byte-identical).
 */
public class ApplierSubscribeNoStateTest {

    private static final long SENTINEL = 12_345L;
    private static final long REGISTERED = SessionedLog.sessionOf(SessionClass.GATEWAY);
    private static final long UNKNOWN = 4_242L;
    private static final int HEADER = MessageHeaderDecoder.ENCODED_LENGTH;
    private static final int WIRE_TOP = com.openexchange.core.infrastructure.routed.MessageHeaderDecoder.SCHEMA_VERSION;
    private static final int BLOCK = SubscribeDecoder.BLOCK_LENGTH;

    /** A Subscribe at {@code offset} in a larger buffer, with the header fields overridden and the frame cut to {@code length}. */
    private static UnsafeBuffer subscribe(final int offset, final int templateId, final int schemaId, final int version,
                                          final int blockLength) {
        final UnsafeBuffer buffer = new UnsafeBuffer(new byte[offset + 64]);
        final SubscribeEncoder e = new SubscribeEncoder().wrapAndApplyHeader(buffer, offset, new MessageHeaderEncoder());
        e.channels().clear().acks(true).balances(true);
        buffer.putShort(offset, (short) blockLength, java.nio.ByteOrder.LITTLE_ENDIAN);
        buffer.putShort(offset + 2, (short) templateId, java.nio.ByteOrder.LITTLE_ENDIAN);
        buffer.putShort(offset + 4, (short) schemaId, java.nio.ByteOrder.LITTLE_ENDIAN);
        buffer.putShort(offset + 6, (short) version, java.nio.ByteOrder.LITTLE_ENDIAN);
        return buffer;
    }

    private static UnsafeBuffer wellFormed() {
        return subscribe(0, SubscribeDecoder.TEMPLATE_ID, SubscribeDecoder.SCHEMA_ID, MessageHeaderDecoder.SCHEMA_VERSION, BLOCK);
    }

    /**
     * The reference predicate: the service's four conditions, where the version condition is the jar range
     * {@code [MIN_SUPPORTED_SCHEMA_VERSION, WIRE_TOP]} (no ceiling is recorded on the fresh applier it is used
     * with). Subscribe's root has not grown since it was introduced, so its block length is the compiled one.
     */
    private static boolean reference(final DirectBuffer buffer, final int offset, final int length) {
        final MessageHeaderDecoder peekHeaderDecoder = new MessageHeaderDecoder();
        if (length < MessageHeaderDecoder.ENCODED_LENGTH) {
            return false;
        }
        peekHeaderDecoder.wrap(buffer, offset);
        if (peekHeaderDecoder.templateId() != SubscribeDecoder.TEMPLATE_ID
                || peekHeaderDecoder.schemaId() != SubscribeDecoder.SCHEMA_ID) {
            return false;
        }
        if (peekHeaderDecoder.version() < CoreSbeDemuxer.MIN_SUPPORTED_SCHEMA_VERSION
                || peekHeaderDecoder.version() > WIRE_TOP
                || length != MessageHeaderDecoder.ENCODED_LENGTH + SubscribeDecoder.BLOCK_LENGTH
                || peekHeaderDecoder.blockLength() != SubscribeDecoder.BLOCK_LENGTH) {
            return false;
        }
        return true;
    }

    /**
     * An applier with the prefix sessions open and registered, the behaviour-4 genesis CoreConfig and one deposit applied
     * (a non-trivial image: before the genesis the deposit would be refused and the image empty).
     */
    private static ApplierArm seeded() {
        final ApplierArm arm = new ApplierArm();
        for (final LogStep s : setupLog()) {
            arm.apply(s);
        }
        assertEquals("fixture: the genesis is recorded", 4L, arm.engine().recordedBehaviorVersion());
        assertEquals("fixture: the deposit applied", 50 * CoreFrameStory.ONE, arm.engine().account(3).available(0));
        arm.engine().setLogPosition(SENTINEL);
        return arm;
    }

    private static List<LogStep> setupLog() {
        final List<LogStep> prefix = genesisLog(MessageHeaderDecoder.SCHEMA_VERSION);
        prefix.add(SessionedLog.message(SessionedLog.sessionOf(SessionClass.ADMIN), CoreFrameStory.T0,
                new CoreFrameEncoders().deposit(1, 3, 0, 50 * CoreFrameStory.ONE, 0xD0L, 1)));
        return SessionedLog.renumber(prefix);
    }

    /** The prefix sessions, then the genesis CoreConfig (ADOPT at behaviour 4) recording wire ceiling {@code ceiling}. */
    private static List<LogStep> genesisLog(final int ceiling) {
        final List<LogStep> prefix = new java.util.ArrayList<>(SessionedLog.from(List.of()));
        prefix.add(SessionedLog.message(SessionedLog.sessionOf(SessionClass.ADMIN), CoreFrameStory.T0,
                new WireVersionFrames().coreConfig(CoreSbeDemuxer.MIN_SUPPORTED_SCHEMA_VERSION, 9_100L, 1, 4, ceiling)));
        return prefix;
    }

    private record State(byte[] image, long logPosition, long calls, String counters, String sessions) { }

    private static State state(final ApplierArm a) {
        return new State(a.image(), a.engine().getLogPosition(), a.sink.calls, Arrays.toString(ApplierParityRig.counters(a)),
                a.engine().sessions().sessionIds().toString());
    }

    @Test
    public void aWellFormedSubscribeChangesNothingWhoeverSendsIt() {
        for (final long session : new long[] {REGISTERED, UNKNOWN, -1L}) {
            final ApplierArm arm = seeded();
            final State before = state(arm);
            assertTrue("fixture: the session table is not empty", before.sessions().contains(String.valueOf(REGISTERED)));
            final UnsafeBuffer frame = wellFormed();
            assertFalse("session " + session, arm.applier.onSessionMessage(session, 99_999_968L, CoreFrameStory.T0 + 5,
                    frame, 0, HEADER + BLOCK));
            final State after = state(arm);
            assertArrayEquals("image, session " + session, before.image(), after.image());
            assertEquals("logPosition, session " + session, SENTINEL, after.logPosition());
            assertEquals("sink calls, session " + session, before.calls(), after.calls());
            assertEquals("counters, session " + session, before.counters(), after.counters());
            assertEquals("sessions, session " + session, before.sessions(), after.sessions());
        }
    }

    @Test
    public void aMalformedSubscribeIsAnEngineFrameThatIsStampedAndDropped() {
        final int v = MessageHeaderDecoder.SCHEMA_VERSION;
        final int t = SubscribeDecoder.TEMPLATE_ID;
        final int sc = SubscribeDecoder.SCHEMA_ID;
        // name, schema reject delta, decode reject delta, ceiling drop delta, frame, length
        final Object[][] cases = {
                {"version below the jar floor", 1, 0, 0, subscribe(0, t, sc, CoreSbeDemuxer.MIN_SUPPORTED_SCHEMA_VERSION - 1, BLOCK),
                        HEADER + BLOCK},
                // This legacy genesis records a v12 ceiling. Both v13 and any future version must be dropped.
                {"version above the recorded ceiling", 0, 0, 1, subscribe(0, t, sc, v + 1, BLOCK), HEADER + BLOCK},
                {"version above the jar top", 0, 0, 1, subscribe(0, t, sc, WIRE_TOP + 1, BLOCK), HEADER + BLOCK},
                {"foreign schemaId", 1, 0, 0, subscribe(0, t, sc + 1, v, BLOCK), HEADER + BLOCK},
                {"blockLength < BLOCK_LENGTH", 0, 1, 0, subscribe(0, t, sc, v, BLOCK - 1), HEADER + BLOCK},
                {"frame shorter than header + BLOCK_LENGTH", 0, 1, 0, subscribe(0, t, sc, v, BLOCK), HEADER + BLOCK - 1},
        };
        long position = 100_000_032L;
        for (final Object[] c : cases) {
            final ApplierArm arm = seeded();
            final State before = state(arm);
            final long schema = arm.demuxer().schemaRejectCount();
            final long decode = arm.demuxer().decodeRejectCount();
            final long above = arm.demuxer().aboveCeilingDropCount();
            position += 32;
            assertTrue((String) c[0], arm.applier.onSessionMessage(REGISTERED, position, CoreFrameStory.T0 + 5,
                    (UnsafeBuffer) c[4], 0, (Integer) c[5]));
            assertEquals(c[0] + ": the position IS stamped", position, arm.engine().getLogPosition());
            assertEquals(c[0] + ": schema rejects", schema + (Integer) c[1], arm.demuxer().schemaRejectCount());
            assertEquals(c[0] + ": decode rejects", decode + (Integer) c[2], arm.demuxer().decodeRejectCount());
            assertEquals(c[0] + ": above-ceiling drops", above + (Integer) c[3],
                    arm.demuxer().aboveCeilingDropCount());
            assertArrayEquals(c[0] + ": image", before.image(), arm.image());
            assertEquals(c[0] + ": only the refusal answer to the gateway", before.calls() + 1, arm.sink.calls);
            assertRefusalAnswer((String) c[0], arm, t);
            assertEquals(c[0] + ": sessions", before.sessions(), arm.engine().sessions().sessionIds().toString());
        }
    }

    @Test
    public void theClassificationIsExactlyTheServicesFourConditions() {
        final CoreLogApplier applier = com.openexchange.core.TestClusterTime.bound(new CoreLogApplier(() -> { }));
        int positives = 0;
        for (int mask = 0; mask < 16; mask++) {
            final boolean fullHeader = (mask & 1) != 0;
            final boolean identity = (mask & 2) != 0;
            final boolean version = (mask & 4) != 0;
            final boolean block = (mask & 8) != 0;
            final int offset = 16;
            final UnsafeBuffer frame = subscribe(offset, identity ? SubscribeDecoder.TEMPLATE_ID : DepositDecoder.TEMPLATE_ID,
                    SubscribeDecoder.SCHEMA_ID, version ? WIRE_TOP : WIRE_TOP + 1,
                    block ? BLOCK : BLOCK - 1);
            final int length = fullHeader ? HEADER + BLOCK : HEADER - 1;
            final boolean expected = reference(frame, offset, length);
            assertEquals("combination " + mask, expected, applier.isTransportSubscribe(frame, offset, length));
            assertEquals("combination " + mask + ": only all four make a Subscribe", mask == 15, expected);
            positives += expected ? 1 : 0;
        }
        assertEquals(1, positives);
        // The two halves of the identity and of the size condition, each on its own.
        final UnsafeBuffer foreignSchema = subscribe(0, SubscribeDecoder.TEMPLATE_ID, SubscribeDecoder.SCHEMA_ID + 1,
                MessageHeaderDecoder.SCHEMA_VERSION, BLOCK);
        assertEquals(reference(foreignSchema, 0, HEADER + BLOCK), applier.isTransportSubscribe(foreignSchema, 0, HEADER + BLOCK));
        assertFalse(applier.isTransportSubscribe(foreignSchema, 0, HEADER + BLOCK));
        final UnsafeBuffer ok = wellFormed();
        assertEquals(reference(ok, 0, HEADER + BLOCK - 1), applier.isTransportSubscribe(ok, 0, HEADER + BLOCK - 1));
        assertFalse(applier.isTransportSubscribe(ok, 0, HEADER + BLOCK - 1));
        assertTrue(applier.isTransportSubscribe(ok, 0, HEADER + BLOCK));
        assertFalse("trailing bytes: an engine frame, refused by the exact-shape gate",
                applier.isTransportSubscribe(ok, 0, HEADER + BLOCK + 8));
    }

    /** An older Subscribe is an engine frame, stamped and dropped by the jar range. */
    @Test
    public void aSubscribeBelowTheFloorIsDropped() {
        final int previous = CoreSbeDemuxer.MIN_SUPPORTED_SCHEMA_VERSION - 1;
        final UnsafeBuffer frame = subscribe(0, SubscribeDecoder.TEMPLATE_ID, SubscribeDecoder.SCHEMA_ID, previous, BLOCK);
        assertFalse("v" + previous + " Subscribe on the v" + WIRE_TOP + " jar is not transport",
                com.openexchange.core.TestClusterTime.bound(new CoreLogApplier(() -> { })).isTransportSubscribe(frame, 0, HEADER + BLOCK));
        final ApplierArm arm = seeded();
        final State before = state(arm);
        final long schema = arm.demuxer().schemaRejectCount();
        assertTrue("v" + previous + " Subscribe is an engine frame",
                arm.applier.onSessionMessage(REGISTERED, 99_999_968L, CoreFrameStory.T0 + 5, frame, 0, HEADER + BLOCK));
        assertEquals("the position IS stamped", 99_999_968L, arm.engine().getLogPosition());
        assertEquals("a schema (range) drop", schema + 1, arm.demuxer().schemaRejectCount());
        assertArrayEquals("image", before.image(), arm.image());
        assertEquals("only the refusal answer to the gateway", before.calls() + 1, arm.sink.calls);
        assertRefusalAnswer("previous version", arm, SubscribeDecoder.TEMPLATE_ID);
    }

    /** The last event is the gate's ORIGIN answer to a refused frame: OrderReject INVALID naming the template. */
    private static void assertRefusalAnswer(final String what, final ApplierArm arm, final int templateId) {
        final java.util.List<com.openexchange.core.determinism.CoreEngineEvent> events = arm.sink.events();
        final com.openexchange.core.determinism.CoreEngineEvent last = events.get(events.size() - 1);
        assertTrue(what + ": " + last, last instanceof com.openexchange.core.determinism.CoreEngineEvent.OrderReject r
                && r.reason() == com.openexchange.core.domain.CoreRejectReason.INVALID && r.refTemplateId() == templateId
                && r.userId() == 0L && r.orderId() == 0L);
    }

    /**
     * The prefix sessions and a genesis CoreConfig recording {@code ceiling} (the ceiling only rises, so it is the
     * genesis that records it); the recorded config is the non-trivial image.
     */
    private static ApplierArm seededWithCeiling(final int ceiling) {
        final ApplierArm arm = new ApplierArm();
        for (final LogStep s : SessionedLog.renumber(genesisLog(ceiling))) {
            arm.apply(s);
        }
        assertEquals("fixture: the ceiling is recorded", (long) ceiling, arm.engine().coreConfig().recordedMaxWireVersion());
        arm.engine().setLogPosition(SENTINEL);
        return arm;
    }

    /** Every supported Subscribe remains transport at its recorded ceiling or any higher supported ceiling. */
    @Test
    public void aSubscribeUnderARecordedCeilingOfItsVersionIsTransport() {
        for (int version = CoreSbeDemuxer.MIN_SUPPORTED_SCHEMA_VERSION; version <= WIRE_TOP; version++) {
            for (int ceiling = version; ceiling <= WIRE_TOP; ceiling++) {
                assertTransport(version, ceiling);
            }
        }
    }

    private static void assertTransport(final int version, final int ceiling) {
        final ApplierArm arm = seededWithCeiling(ceiling);
        final State before = state(arm);
        final UnsafeBuffer frame = subscribe(0, SubscribeDecoder.TEMPLATE_ID, SubscribeDecoder.SCHEMA_ID, version,
                com.openexchange.core.infrastructure.MoneySchemaLayout.blockLength(SubscribeDecoder.TEMPLATE_ID, version));
        assertTrue("v" + version + " Subscribe under ceiling " + ceiling + " is transport",
                arm.applier.isTransportSubscribe(frame, 0, HEADER + BLOCK));
        assertFalse("it never reaches the engine",
                arm.applier.onSessionMessage(REGISTERED, 99_999_968L, CoreFrameStory.T0 + 5, frame, 0, HEADER + BLOCK));
        final State after = state(arm);
        assertArrayEquals("image", before.image(), after.image());
        assertEquals("logPosition", SENTINEL, after.logPosition());
        assertEquals("counters", before.counters(), after.counters());
    }

    /**
     * A Subscribe above the recorded ceiling is not transport on either jar seam (this jar, and the next jar standing in
     * through the demuxer's seam): it is an engine frame, stamped and dropped above the ceiling by every member.
     */
    @Test
    public void aSubscribeAboveTheRecordedCeilingIsDroppedOnEitherJar() {
        final int ceiling = MessageHeaderDecoder.SCHEMA_VERSION;
        final int above = MessageHeaderDecoder.SCHEMA_VERSION + 1;
        long position = 100_000_032L;
        for (final int jarTop : new int[] {MessageHeaderDecoder.SCHEMA_VERSION, MessageHeaderDecoder.SCHEMA_VERSION + 1}) {
            final ApplierArm arm = seededWithCeiling(ceiling);
            arm.demuxer().setMaxSupportedVersionForTest(jarTop);
            final State before = state(arm);
            final long drops = arm.demuxer().aboveCeilingDropCount();
            final long schema = arm.demuxer().schemaRejectCount();
            final UnsafeBuffer frame = subscribe(0, SubscribeDecoder.TEMPLATE_ID, SubscribeDecoder.SCHEMA_ID, above, BLOCK);
            assertFalse("jar " + jarTop + ": v" + above + " above ceiling " + ceiling + " is not transport",
                    arm.applier.isTransportSubscribe(frame, 0, HEADER + BLOCK));
            position += 32;
            assertTrue("jar " + jarTop + ": an engine frame", arm.applier.onSessionMessage(REGISTERED, position,
                    CoreFrameStory.T0 + 5, frame, 0, HEADER + BLOCK));
            assertEquals("jar " + jarTop + ": the position IS stamped", position, arm.engine().getLogPosition());
            assertEquals("jar " + jarTop + ": dropped above the ceiling", drops + 1, arm.demuxer().aboveCeilingDropCount());
            assertEquals("jar " + jarTop + ": never the jar's schema drop", schema, arm.demuxer().schemaRejectCount());
            assertArrayEquals("jar " + jarTop + ": image", before.image(), arm.image());
        }
    }

    @Test
    public void aClashingOpenIsRefusedAndLatchesTheApplier() {
        final ApplierArm arm = seeded();
        final byte[] principal = SessionedLog.principalOf(SessionClass.GATEWAY);
        final IllegalStateException clash = assertThrows(IllegalStateException.class,
                () -> arm.applier.onSessionOpen(REGISTERED, 4_096, CoreFrameStory.T0, principal));
        assertTrue(clash.getMessage(), clash.getMessage().contains("clashing open clusterSessionId=" + REGISTERED));
        assertTrue("a refusal latches the instance", arm.applier.failed());
        assertThrows(IllegalStateException.class, () -> arm.applier.onSessionMessage(REGISTERED, 4_160, CoreFrameStory.T0,
                wellFormed(), 0, HEADER + BLOCK));
    }

    // ---------------------------------------------------------------- the service arm (characterization)

    private static int sampleTick(final ServiceArm arm) {
        final Object metrics = ApplierParityRig.read(arm.service, CoreClusteredService.class, "nodeMetrics");
        return (Integer) ApplierParityRig.read(metrics, CoreNodeMetrics.class, "sampleTick");
    }

    private static ServiceArm seededService(final Cluster.Role role) {
        final ServiceArm arm = new ServiceArm(role);
        for (final LogStep s : setupLog()) {
            arm.apply(s);
        }
        return arm;
    }

    @Test
    public void theServiceTakesTheSameFramesWithoutStateOrSample() {
        final long position = setupLog().get(setupLog().size() - 1).logPosition() + 64;
        for (final Cluster.Role role : new Cluster.Role[] {Cluster.Role.FOLLOWER, Cluster.Role.LEADER}) {
            // A session-less Subscribe only on the FOLLOWER (on a LEADER it is the characterized edge below).
            final long[] sessions = role == Cluster.Role.FOLLOWER ? new long[] {REGISTERED, UNKNOWN, -1L} : new long[] {REGISTERED};
            for (final long session : sessions) {
                final ServiceArm arm = seededService(role);
                final byte[] image = arm.image();
                final int ticks = sampleTick(arm);
                final long calls = arm.sink.calls;
                final byte[] bytes = new byte[HEADER + BLOCK];
                wellFormed().getBytes(0, bytes);
                arm.apply(new LogStep(SessionedLog.Kind.MESSAGE, session, CoreFrameStory.T0 + 5, bytes, position, 0L));
                assertArrayEquals(role + " session " + session, image, arm.image());
                assertEquals(role + " session " + session + ": no metrics sample for a Subscribe", ticks, sampleTick(arm));
                assertEquals(role + " session " + session, calls, arm.sink.calls);
                assertEquals(0, arm.failFastCalls[0]);
            }
        }
    }

    @Test
    public void aLeaderHandedASessionlessSubscribeDereferencesItAsAtTheBase() {
        final ServiceArm arm = seededService(Cluster.Role.LEADER);
        final byte[] image = arm.image();
        final byte[] bytes = new byte[HEADER + BLOCK];
        wellFormed().getBytes(0, bytes);
        final long position = setupLog().get(setupLog().size() - 1).logPosition() + 64;
        assertThrows(NullPointerException.class, () -> arm.apply(
                new LogStep(SessionedLog.Kind.MESSAGE, -1L, CoreFrameStory.T0 + 5, bytes, position, 0L)));
        assertEquals("the apply fence stops the node once", 1, arm.failFastCalls[0]);
        assertArrayEquals("no state was touched", image, arm.image());
        assertFalse("the applier never saw it", arm.service.applier().failed());
    }
}
