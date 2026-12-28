// SPDX-License-Identifier: Apache-2.0
package com.openexchange.core.infrastructure.persistence;

import com.openexchange.core.infrastructure.generated.SessionClass;
import com.openexchange.core.infrastructure.persistence.SessionedLog.LogStep;
import com.openexchange.cluster.SnapshotEnvelope;
import io.aeron.cluster.codecs.CloseReason;
import org.agrona.ExpandableArrayBuffer;
import org.agrona.concurrent.UnsafeBuffer;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

import static org.junit.Assert.assertArrayEquals;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

/**
 * The entry rules a replayer relies on once the service's
 * own fence is not around it. A fresh applier applies without any wiring (default no-op sink); any exception latches
 * the instance and every later entry refuses; {@code restore} and {@code genesis} need a pristine instance, and a
 * candidate the envelope refuses (nothing decoded) leaves it pristine and retryable while a refusal after the CRC
 * latches it.
 */
public class CoreLogApplierEntryContractTest {

    private static final long ADMIN = SessionedLog.sessionOf(SessionClass.ADMIN);
    private static final String DISCARD = "core applier failed; discard the instance";

    private static List<LogStep> fundLog() {
        final CoreFrameEncoders enc = new CoreFrameEncoders();
        final List<LogStep> log = new ArrayList<>(SessionedLog.from(List.of()));
        log.add(SessionedLog.message(ADMIN, CoreFrameStory.T0, enc.coreConfig(9, 1, 5, 500_000, 500_000, 1_000_000_000_000_000L, 1))); // genesis
        log.add(SessionedLog.message(ADMIN, CoreFrameStory.T0, enc.limits(10, 1, 60_000L, 900_000L, 1_024)));
        log.add(SessionedLog.message(ADMIN, CoreFrameStory.T0, enc.deposit(1, 7, 0, 1_000 * CoreFrameStory.ONE, 0xD0L, 1)));
        log.add(SessionedLog.message(ADMIN, CoreFrameStory.T0 + 1, enc.withdraw(2, 7, 0, 400 * CoreFrameStory.ONE, 0xD0L, 2)));
        return SessionedLog.renumber(log);
    }

    private static void drive(final CoreLogApplier applier, final List<LogStep> log) {
        final UnsafeBuffer frame = new UnsafeBuffer(new byte[0]);
        for (final LogStep s : log) {
            switch (s.kind()) {
                case OPEN -> applier.onSessionOpen(s.sessionId(), s.logPosition(), s.timestamp(), s.bytes());
                case MESSAGE -> {
                    frame.wrap(s.bytes());
                    applier.onSessionMessage(s.sessionId(), s.logPosition(), s.timestamp(), frame, 0, s.bytes().length);
                }
                default -> throw new IllegalStateException("kind " + s.kind());
            }
        }
    }

    private static byte[] image(final CoreLogApplier applier) {
        final ExpandableArrayBuffer buffer = new ExpandableArrayBuffer();
        final int length = applier.serialize(buffer);
        final byte[] bytes = new byte[length];
        buffer.getBytes(0, bytes);
        return bytes;
    }

    private static byte[] fundedImage() {
        final CoreLogApplier source = com.openexchange.core.TestClusterTime.bound(new CoreLogApplier(() -> { }));
        drive(source, fundLog());
        return image(source);
    }

    private static void assertLatched(final CoreLogApplier applier) {
        assertTrue(applier.failed());
        final UnsafeBuffer frame = new UnsafeBuffer(new byte[64]);
        for (final org.junit.function.ThrowingRunnable entry : new org.junit.function.ThrowingRunnable[] {
                () -> applier.onSessionOpen(77, 64, 1, new byte[0]),
                () -> applier.onSessionClose(77, 64, 1, CloseReason.CLIENT_ACTION),
                () -> applier.onSessionMessage(77, 64, 1, frame, 0, 64),
                () -> applier.onTimerEvent(CoreLogApplier.SWEEP_TIMER_BASE, 64, 1),
                () -> applier.onNewLeadershipTermEvent(1, 64, 1, java.util.concurrent.TimeUnit.MICROSECONDS, 0),
                () -> applier.restore(frame, 64),
                applier::genesis,
                () -> applier.serialize(new ExpandableArrayBuffer())}) {
            assertEquals(DISCARD, assertThrows(IllegalStateException.class, entry).getMessage());
        }
    }

    @Test
    public void aFreshApplierAppliesWithoutAnySinkWired() {
        final CoreLogApplier applier = com.openexchange.core.TestClusterTime.bound(new CoreLogApplier(() -> { }));
        drive(applier, fundLog()); // the deposit and withdrawal emit acks and balance updates
        assertEquals(600 * CoreFrameStory.ONE, applier.engine().account(7).available(0));
        assertFalse(applier.failed());
        assertEquals(CoreLogApplier.ENGINE_ID_CORE, applier.engineId());
        assertThrows(NullPointerException.class, () -> new CoreLogApplier(null));
        assertThrows(NullPointerException.class, () -> applier.setEventSink(null));
    }

    @Test
    public void anApplyFailureLatchesEveryEntry() {
        final CoreLogApplier applier = com.openexchange.core.TestClusterTime.bound(new CoreLogApplier(() -> { }));
        final IllegalStateException injected = new IllegalStateException("injected sink");
        applier.setEventSink((com.openexchange.core.domain.CoreEventSink) java.lang.reflect.Proxy.newProxyInstance(
                getClass().getClassLoader(), new Class<?>[] {com.openexchange.core.domain.CoreEventSink.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("onWithdrawReject")) {
                        throw injected;
                    }
                    return null;
                }));
        final List<LogStep> log = fundLog();
        drive(applier, log.subList(0, log.size() - 2)); // sessions and the genesis only
        final CoreFrameEncoders enc = new CoreFrameEncoders();
        final byte[] tooMuch = enc.withdraw(3, 7, 0, 1L, 0xD0L, 3); // no balance: rejected, the sink throws
        assertSame(injected, assertThrows(IllegalStateException.class, () -> applier.onSessionMessage(ADMIN, 4_096,
                CoreFrameStory.T0, new UnsafeBuffer(tooMuch), 0, tooMuch.length)));
        assertLatched(applier);
    }

    @Test
    public void restoreAndGenesisNeedAPristineInstance() {
        final byte[] image = fundedImage();

        final CoreLogApplier applied = com.openexchange.core.TestClusterTime.bound(new CoreLogApplier(() -> { }));
        applied.onSessionOpen(901, 64, CoreFrameStory.T0, SessionedLog.principalOf(SessionClass.BRIDGE));
        assertTrue(assertThrows(IllegalStateException.class, () -> applied.restore(new UnsafeBuffer(image), image.length))
                .getMessage().contains("pristine"));
        assertTrue(assertThrows(IllegalStateException.class, applied::genesis).getMessage().contains("pristine"));
        assertFalse("a precondition refusal decodes nothing and does not latch", applied.failed());

        final CoreLogApplier twice = com.openexchange.core.TestClusterTime.bound(new CoreLogApplier(() -> { }));
        assertNull(twice.lastRestored());
        twice.restore(new UnsafeBuffer(image), image.length);
        assertNotNull(twice.lastRestored());
        assertArrayEquals("restore round-trips", image, image(twice));
        assertTrue("a second restore would merge two states", assertThrows(IllegalStateException.class,
                () -> twice.restore(new UnsafeBuffer(image), image.length)).getMessage().contains("pristine"));
        assertArrayEquals(image, image(twice));

        final CoreLogApplier genesis = com.openexchange.core.TestClusterTime.bound(new CoreLogApplier(() -> { }));
        genesis.genesis();
        assertThrows(IllegalStateException.class, genesis::genesis);
        assertThrows(IllegalStateException.class, () -> genesis.restore(new UnsafeBuffer(image), image.length));
    }

    @Test
    public void aCandidateTheEnvelopeRefusesLeavesThePristineInstanceRetryable() {
        final byte[] image = fundedImage();
        final byte[] flipped = image.clone();
        flipped[SnapshotEnvelope.payloadOffset() + 20] ^= 1;
        final CoreLogApplier applier = com.openexchange.core.TestClusterTime.bound(new CoreLogApplier(() -> { }));
        assertTrue(assertThrows(IllegalStateException.class, () -> applier.restore(new UnsafeBuffer(flipped), flipped.length))
                .getMessage().contains("CRC32C"));
        assertThrows(IllegalStateException.class, () -> applier.restore(new UnsafeBuffer(new byte[8]), 0)); // empty
        assertFalse(applier.failed());
        assertEquals("nothing was decoded", 0, applier.engine().accountCount());
        applier.restore(new UnsafeBuffer(image), image.length); // the next candidate
        assertArrayEquals(image, image(applier));
    }

    @Test
    public void aRefusalAfterTheCrcLatchesTheInstance() {
        // A CRC-valid image that lies about the ledger (locked != sum of holds), as SnapshotEnvelopeAdoptionTest builds it.
        final com.openexchange.core.application.engine.CoreEngine source = new com.openexchange.core.application.engine.CoreEngine(com.openexchange.core.TestClusterTime.US);
        source.setEventSink(new SnapshotEnvelopeAdoptionTest.NoopSink());
        com.openexchange.core.determinism.V3Genesis.adopt(source, 9);
        final com.openexchange.core.domain.commands.DepositCommand d = new com.openexchange.core.domain.commands.DepositCommand();
        d.reset();
        d.setUserId(7);
        d.setAssetId(0);
        d.setAmount(1_000);
        source.applyCommand(com.openexchange.core.application.engine.CoreEngine.CMD_DEPOSIT, d, 10);
        source.account(7).hold(1L, 0, 400); // a hold on the account: the image carries it like an order's
        final ExpandableArrayBuffer payload = new ExpandableArrayBuffer();
        final int payloadLength = BalanceSnapshotCodec.serialize(source, payload, SnapshotEnvelope.payloadOffset());
        final int catalog = SnapshotEnvelope.payloadOffset() + BalanceSnapshotCodec.UNIT_OFFSET + 1 + 4;
        final int accounts = catalog + 6 + payload.getInt(catalog + 2);
        assertEquals("fixture: the accounts follow the catalog", BalanceSnapshotCodec.SECTION_ACCOUNTS, payload.getShort(accounts));
        final int lockedOffset = accounts + 6 + 4 + 8 + 4 + 8;
        payload.putLong(lockedOffset, payload.getLong(lockedOffset) + 1);
        final int length = new SnapshotEnvelope().seal(payload, payloadLength);

        final CoreLogApplier applier = com.openexchange.core.TestClusterTime.bound(new CoreLogApplier(() -> { }));
        assertTrue(assertThrows(IllegalStateException.class, () -> applier.restore(payload, length)).getMessage()
                .contains("locked"));
        assertNull(applier.lastRestored());
        assertLatched(applier);
    }

    @Test
    public void timerKindsAreTheServicesIds() {
        assertEquals(CoreLogApplier.TIMER_DRAIN, CoreLogApplier.timerKind(CoreClusteredService.EGRESS_DRAIN_TIMER_ID));
        assertEquals(CoreLogApplier.TIMER_DRAIN, CoreLogApplier.timerKind(CoreLogApplier.LIVENESS_TIMER_BASE - 1));
        assertEquals(CoreLogApplier.TIMER_LIVENESS, CoreLogApplier.timerKind(CoreClusteredService.LIVENESS_TIMER_ID));
        assertEquals(CoreLogApplier.TIMER_LIVENESS, CoreLogApplier.timerKind(CoreLogApplier.SWEEP_TIMER_BASE - 1));
        assertEquals(CoreLogApplier.TIMER_SWEEP, CoreLogApplier.timerKind(CoreClusteredService.SWEEP_TIMER_ID));
        assertEquals(CoreLogApplier.TIMER_SWEEP, CoreLogApplier.timerKind(
                CoreClusteredService.SWEEP_TIMER_BASE + 7 * CoreClusteredService.TIMER_ID_TERM_STRIDE));
        final CoreLogApplier applier = com.openexchange.core.TestClusterTime.bound(new CoreLogApplier(() -> { }));
        assertEquals(CoreLogApplier.TIMER_DRAIN, applier.onTimerEvent(CoreLogApplier.EGRESS_DRAIN_TIMER_BASE, 64, 1));
        assertEquals(CoreLogApplier.TIMER_LIVENESS, applier.onTimerEvent(CoreLogApplier.LIVENESS_TIMER_BASE, 128, 2));
        assertEquals("only a session message stamps the position (rule 1.3)", 0, applier.engine().getLogPosition());
    }

    /** Every band has an end: an id outside all of them is a timer of a build this one is not, so the member stops. */
    @Test
    public void aTimerIdInNoKnownBandIsRefusedByNameAndLatches() {
        assertEquals(CoreLogApplier.TIMER_SWEEP, CoreLogApplier.timerKind(CoreLogApplier.SWEEP_TIMER_END - 1));
        assertEquals(CoreLogApplier.TIMER_START_CHECK, CoreLogApplier.timerKind(CoreLogApplier.START_CHECK_TIMER_BASE));
        for (final long id : new long[] {Long.MIN_VALUE, -1L, 0L, 1L, CoreLogApplier.EGRESS_DRAIN_TIMER_BASE - 1,
                CoreLogApplier.START_CHECK_TIMER_BASE + 1, CoreLogApplier.START_CHECK_TIMER_END - 1,
                CoreLogApplier.START_CHECK_TIMER_END, Long.MAX_VALUE}) {
            final CoreLogApplier applier = com.openexchange.core.TestClusterTime.bound(new CoreLogApplier(() -> { }));
            final IllegalStateException refused = assertThrows(IllegalStateException.class, () -> applier.onTimerEvent(id, 64, 1));
            assertEquals("[TIMER-ID] timer id " + id + " is in no band this build knows", refused.getMessage());
            assertLatched(applier);
        }
    }

    /**
     * The cluster time unit is bound from the log, never assumed: every entry kind before the bind is refused by name and
     * latches the instance; the first term event binds its unit, a later term event of another unit (or a unit that is
     * not a cluster time unit) is refused by name and latches, and the bound unit stays.
     */
    @Test
    public void anEntryBeforeTheClusterTimeUnitIsBoundIsRefusedByNameAndLatches() {
        final String before = " before the cluster time unit was bound (no snapshot and no term event)";
        final CoreLogApplier open = new CoreLogApplier(() -> { });
        assertEquals("[CLUSTER-TIME] session open" + before, assertThrows(IllegalStateException.class,
                () -> open.onSessionOpen(1, 64, 1, SessionedLog.principalOf(SessionClass.ADMIN))).getMessage());
        assertLatched(open);
        final CoreLogApplier close = new CoreLogApplier(() -> { });
        assertEquals("[CLUSTER-TIME] session close" + before, assertThrows(IllegalStateException.class,
                () -> close.onSessionClose(1, 64, 1, CloseReason.CLIENT_ACTION)).getMessage());
        assertLatched(close);
        final CoreLogApplier message = new CoreLogApplier(() -> { });
        assertEquals("[CLUSTER-TIME] session message" + before, assertThrows(IllegalStateException.class,
                () -> message.onSessionMessage(1, 64, 1, new UnsafeBuffer(new byte[16]), 0, 16)).getMessage());
        assertLatched(message);
        final CoreLogApplier timer = new CoreLogApplier(() -> { });
        assertEquals("[CLUSTER-TIME] timer event" + before, assertThrows(IllegalStateException.class,
                () -> timer.onTimerEvent(CoreLogApplier.SWEEP_TIMER_BASE, 64, 1)).getMessage());
        assertLatched(timer);
    }

    @Test
    public void theFirstTermEventBindsItsUnitAndAnotherUnitLaterIsRefusedByName() {
        final CoreLogApplier applier = new CoreLogApplier(() -> { });
        assertNull(applier.clusterTime());
        applier.onNewLeadershipTermEvent(0, 64, 1, java.util.concurrent.TimeUnit.MICROSECONDS, 0);
        assertEquals(java.util.concurrent.TimeUnit.MICROSECONDS, applier.clusterTime().unit());
        assertEquals("term 0 event", applier.clusterTimeSource());
        applier.onNewLeadershipTermEvent(1, 128, 2, java.util.concurrent.TimeUnit.MICROSECONDS, 0); // re-checked: the same
        assertEquals("[CLUSTER-TIME] log unit MILLISECONDS != bound MICROSECONDS (term 2 event)",
                assertThrows(IllegalStateException.class, () -> applier.onNewLeadershipTermEvent(2, 192, 3,
                        java.util.concurrent.TimeUnit.MILLISECONDS, 0)).getMessage());
        assertEquals("the bound unit stays", java.util.concurrent.TimeUnit.MICROSECONDS, applier.clusterTime().unit());
        assertLatched(applier);

        final CoreLogApplier nanos = new CoreLogApplier(() -> { });
        assertEquals("[CLUSTER-TIME] cluster time unit NANOSECONDS is not supported: only MILLISECONDS or MICROSECONDS"
                + " (term 0 event)", assertThrows(IllegalStateException.class,
                () -> nanos.onNewLeadershipTermEvent(0, 64, 1, java.util.concurrent.TimeUnit.NANOSECONDS, 0)).getMessage());
        assertNull(nanos.clusterTime());
        assertLatched(nanos);
    }
}
